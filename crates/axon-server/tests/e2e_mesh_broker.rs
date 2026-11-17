use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use axon_protocol::bytes::{self, Bytes};
use axon_protocol::codec::{Decoder, Encoder, Framed};
use axon_protocol::json as serde_json;
use webergency_stack_core::consensus::BasicNode;
use webergency_stack_core::net::TcpStream;
use webergency_stack_core::rt::{Runtime, sleep, spawn, timeout};

async fn read_to_end(stream: &mut TcpStream, buf: &mut Vec<u8>) -> std::io::Result<usize> {
    let mut chunk = [0u8; 4096];
    let mut total = 0;
    loop {
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
        total += n;
    }
    Ok(total)
}

async fn read_to_string(stream: &mut TcpStream, out: &mut String) -> std::io::Result<usize> {
    let mut buf = Vec::new();
    let n = read_to_end(stream, &mut buf).await?;
    *out = String::from_utf8_lossy(&buf).into_owned();
    Ok(n)
}

use axon_mesh::network::MeshNetworkHub;
use axon_protocol::{
    AxonFrame, AxonFrameCodec, CompactFrame, CompactOpcode, StandardFrame, StandardOpcode,
};
use axon_server::AxonServer;
use axon_server::admin::AdminRequest;
use axon_server::config::{
    AclConfig, AuthConfig, AuthProviderConfig, ClusterConfig, ConnectorsConfig,
    HighThroughputConfig, HttpMetricsConfig, LowBandwidthConfig, PeerConfig, QueueConfigEntry,
    ServerConfig, TlsConfig, TokenEntryConfig, WebSocketConfig,
};

struct TempDir {
    path: std::path::PathBuf,
}

impl TempDir {
    fn new() -> Self {
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let seq = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "axon-server-test-{}-{}-{}",
            std::process::id(),
            seq,
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self { path }
    }

    fn path(&self) -> &std::path::Path {
        &self.path
    }
}

fn unique_test_data_dir(node_id: u64) -> String {
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let seq = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let p = std::env::temp_dir().join(format!(
        "axon-node-test-{}-{}-{}-{}",
        std::process::id(),
        node_id,
        seq,
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::create_dir_all(&p);
    p.to_string_lossy().into_owned()
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

async fn create_test_server(node_id: u64, peers: Vec<u64>, hub: MeshNetworkHub) -> AxonServer {
    create_test_server_with_tls(node_id, peers, hub, None).await
}

async fn create_test_server_with_tls(
    node_id: u64,
    peers: Vec<u64>,
    hub: MeshNetworkHub,
    tls: Option<TlsConfig>,
) -> AxonServer {
    let peer_configs: Vec<PeerConfig> = peers
        .into_iter()
        .map(|pid| PeerConfig {
            node_id: pid,
            addr: format!("127.0.0.1:920{}", pid),
        })
        .collect();

    let config = ServerConfig {
        node_id,
        data_dir: unique_test_data_dir(node_id),
        cluster: ClusterConfig {
            secret: "test-cluster-secret-32-bytes-long".into(),
            peers: peer_configs,
            listen_addr: format!("127.0.0.1:920{}", node_id),
            shards: 360,
        },
        connectors: ConnectorsConfig {
            high_throughput: Some(HighThroughputConfig {
                enabled: true,
                listen_addr: "127.0.0.1:0".into(),
                max_frame_size: 1048576,
                batch_enabled: true,
                pipelining_enabled: true,
                auth_timeout_ms: 5000,
                tls: tls.clone(),
            }),
            low_bandwidth: Some(LowBandwidthConfig {
                enabled: true,
                listen_addr: "127.0.0.1:0".into(),
                max_frame_size: 65536,
                tcp_nodelay: true,
                heartbeat_interval_ms: 1000,
                heartbeat_timeout_ms: 5000,
                default_grace_period_ms: 60000,
                auth_timeout_ms: 5000,
                tls: None,
            }),
            websocket: Some(WebSocketConfig {
                enabled: true,
                listen_addr: "127.0.0.1:0".into(),
                max_frame_size: 65536,
                tls: None,
            }),
            mqtt: None,
            http: None,
            tls,
        },
        tenants: Vec::new(),
        auth: AuthConfig {
            providers: vec![AuthProviderConfig {
                provider_type: "api_token".into(),
                tokens: Some(vec![
                    TokenEntryConfig::new("admin-token-secret", "admin", "admin-operator"),
                    TokenEntryConfig::new("device-token-secret", "device", "device-7"),
                    TokenEntryConfig::new(
                        "worker-readonly-token",
                        "worker-readonly",
                        "worker-readonly",
                    ),
                    TokenEntryConfig::new("worker-billing-token", "worker", "worker-billing"),
                ]),
                algorithm: None,
                secret: None,
                issuer: None,
            }],
        },
        acls: vec![
            AclConfig::new(
                "admin",
                vec!["admin".into(), "publish".into(), "consume".into()],
                "*",
            ),
            AclConfig::new(
                "device",
                vec!["publish".into(), "consume".into()],
                "sensors/#",
            ),
            AclConfig::new("device", vec!["publish".into(), "consume".into()], "iot/#"),
            AclConfig::new("worker-readonly", vec!["consume".into()], "orders.stream"),
            AclConfig::new("worker", vec!["publish".into(), "consume".into()], "jobs.*"),
        ],
        queues: vec![
            QueueConfigEntry {
                name: "iot.telemetry".into(),
                queue_type: "pubsub".into(),
                storage_tier: "memory".into(),
                max_messages: 50000,
                max_bytes: 67108864,
                overflow_policy: "drop-oldest".into(),
                lease_timeout_ms: None,
                max_retries: None,
                dlq: None,
                retention_hours: None,
                ack_mode: Some("quorum".into()),
            },
            QueueConfigEntry {
                name: "orders.stream".into(),
                queue_type: "multi_consumer".into(),
                storage_tier: "memory".into(),
                max_messages: 50000,
                max_bytes: 67108864,
                overflow_policy: "reject-publish".into(),
                lease_timeout_ms: None,
                max_retries: None,
                dlq: None,
                retention_hours: None,
                ack_mode: Some("quorum".into()),
            },
        ],
        auto_migrate: true,
    };

    AxonServer::start(config, Some(hub)).await.unwrap()
}

async fn setup_three_node_cluster() -> (AxonServer, AxonServer, AxonServer, MeshNetworkHub) {
    let hub = MeshNetworkHub::new();
    let s1 = create_test_server(1, vec![2, 3], hub.clone()).await;
    let s2 = create_test_server(2, vec![1, 3], hub.clone()).await;
    let s3 = create_test_server(3, vec![1, 2], hub.clone()).await;

    // Initialize 3-node cluster
    let mut members = BTreeMap::new();
    members.insert(
        1,
        BasicNode {
            addr: "127.0.0.1:9201".into(),
        },
    );
    members.insert(
        2,
        BasicNode {
            addr: "127.0.0.1:9202".into(),
        },
    );
    members.insert(
        3,
        BasicNode {
            addr: "127.0.0.1:9203".into(),
        },
    );

    s1.raft.initialize(members).await.unwrap();

    // Wait for leader election to propagate across all 3 Raft nodes
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        let l1 = s1.raft.metrics().borrow().current_leader;
        let l2 = s2.raft.metrics().borrow().current_leader;
        let l3 = s3.raft.metrics().borrow().current_leader;
        if l1.is_some() && l2.is_some() && l3.is_some() {
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }

    (s1, s2, s3, hub)
}

// Client TCP Helpers

type ClientStream = Framed<TcpStream, AxonFrameCodec>;

async fn connect_client(addr: std::net::SocketAddr) -> ClientStream {
    let stream = TcpStream::connect(addr).await.unwrap();
    Framed::new(stream, AxonFrameCodec::default())
}

async fn send_auth(
    client: &mut ClientStream,
    token: &str,
    grace_ms: u64,
    resume_token: Option<&str>,
    subject: Option<&str>,
) -> serde_json::Value {
    let mut auth_json = serde_json::json!({
        "token": token,
        "grace_ms": grace_ms,
    });
    if let Some(r) = resume_token {
        auth_json["resume_token"] = serde_json::Value::String(r.into());
    }
    if let Some(s) = subject {
        auth_json["subject"] = serde_json::Value::String(s.into());
    }

    let payload = serde_json::to_vec(&auth_json).unwrap();
    let frame = StandardFrame::new(StandardOpcode::Auth, 1, Bytes::from(payload));
    client.send(AxonFrame::Standard(frame)).await.unwrap();

    let resp = client.next().await.unwrap().unwrap();
    match resp {
        AxonFrame::Standard(f) => {
            if f.opcode == StandardOpcode::AuthOk {
                serde_json::from_slice(&f.payload).unwrap()
            } else {
                panic!(
                    "Auth failed with opcode {:?}: {:?}",
                    f.opcode,
                    String::from_utf8_lossy(&f.payload)
                );
            }
        }
        _ => panic!("Expected standard frame"),
    }
}

async fn send_publish(
    client: &mut ClientStream,
    corr_id: u32,
    queue: &str,
    topic: &str,
    payload: &[u8],
    retain: bool,
) -> AxonFrame {
    let pub_json = serde_json::json!({
        "queue": queue,
        "topic": topic,
        "payload": payload,
    });
    let body = serde_json::to_vec(&pub_json).unwrap();
    let mut frame = StandardFrame::new(StandardOpcode::Publish, corr_id, Bytes::from(body));
    if retain {
        frame.flags.retain = true;
    }
    client.send(AxonFrame::Standard(frame)).await.unwrap();
    client.next().await.unwrap().unwrap()
}

async fn send_subscribe(
    client: &mut ClientStream,
    corr_id: u32,
    queue: &str,
    pattern: &str,
) -> AxonFrame {
    let sub_json = serde_json::json!({
        "queue": queue,
        "pattern": pattern,
    });
    let body = serde_json::to_vec(&sub_json).unwrap();
    let frame = StandardFrame::new(StandardOpcode::Subscribe, corr_id, Bytes::from(body));
    client.send(AxonFrame::Standard(frame)).await.unwrap();
    client.next().await.unwrap().unwrap()
}

async fn send_admin(
    client: &mut ClientStream,
    corr_id: u32,
    req: AdminRequest,
) -> Result<serde_json::Value, String> {
    let body = serde_json::to_vec(&req).unwrap();
    let frame = StandardFrame::new(StandardOpcode::Admin, corr_id, Bytes::from(body));
    client.send(AxonFrame::Standard(frame)).await.unwrap();
    let resp = client.next().await.unwrap().unwrap();
    match resp {
        AxonFrame::Standard(f) => {
            if f.opcode == StandardOpcode::AdminOk {
                Ok(serde_json::from_slice(&f.payload).unwrap())
            } else {
                Err(String::from_utf8_lossy(&f.payload).to_string())
            }
        }
        _ => Err("Invalid frame".into()),
    }
}

// -------------------------------------------------------------
// ACCEPTANCE EXAMPLES TESTS (AE1 - AE6)
// -------------------------------------------------------------

#[test]
fn test_ae1_reconnect_within_grace_period_drains_missed_across_nodes() {
    Runtime::new().unwrap().block_on(async {
        let (s1, s2, s3, _hub) = setup_three_node_cluster().await;

        // 1. Connect client device-7 to Node 1's Low-Bandwidth connector
        let mut client1 = connect_client(s1.lb_addr.unwrap()).await;
        let auth_resp = send_auth(
            &mut client1,
            "device-token-secret",
            60_000,
            None,
            Some("device-7"),
        )
        .await;
        let resume_token = auth_resp["resume_token"].as_str().unwrap().to_string();

        // Subscribe to sensors/+/alerts
        let sub_resp = send_subscribe(&mut client1, 2, "iot.telemetry", "sensors/+/alerts").await;
        if let AxonFrame::Standard(f) = sub_resp {
            assert_eq!(f.opcode, StandardOpcode::SubAck);
        }

        // 2. Drop client1 socket (simulate unexpected disconnect)
        drop(client1);
        sleep(Duration::from_millis(150)).await;

        // 3. Publish 3 alert messages via Node 2 from publisher client
        let mut pub_client = connect_client(s2.ht_addr.unwrap()).await;
        let _ = send_auth(&mut pub_client, "admin-token-secret", 0, None, None).await;

        for i in 1..=3 {
            let payload = format!("Alert payload #{}", i).into_bytes();
            let pub_resp = send_publish(
                &mut pub_client,
                100 + i as u32,
                "iot.telemetry",
                "sensors/kitchen/alerts",
                &payload,
                false,
            )
            .await;
            if let AxonFrame::Standard(f) = pub_resp {
                assert_eq!(f.opcode, StandardOpcode::PubAck);
            }
        }

        sleep(Duration::from_millis(150)).await;

        // 4. Reconnect to Node 3 using resume_token within grace period
        let mut client3 = connect_client(s3.lb_addr.unwrap()).await;
        let resume_resp = send_auth(
            &mut client3,
            "device-token-secret",
            60_000,
            Some(&resume_token),
            Some("device-7"),
        )
        .await;

        assert_eq!(resume_resp["status"].as_str(), Some("ok"));
        assert_eq!(resume_resp["missed_count"].as_u64(), Some(3));

        // Verify all 3 buffered alert messages drain in order
        for i in 1..=3 {
            let frame = timeout(Duration::from_secs(2), client3.next())
                .await
                .expect("Drain timeout")
                .unwrap()
                .unwrap();

            if let AxonFrame::Standard(f) = frame {
                assert_eq!(f.opcode, StandardOpcode::Deliver);
                let s = String::from_utf8_lossy(&f.payload);
                assert!(
                    s.contains(&format!("Alert payload #{}", i)),
                    "Expected message {}, got {}",
                    i,
                    s
                );
            } else {
                panic!("Expected deliver frame");
            }
        }

        s1.shutdown().await;
        s2.shutdown().await;
        s3.shutdown().await;
    });
}

#[test]
fn test_ae2_expired_reconnect_grace_period_cleans_up_session() {
    Runtime::new().unwrap().block_on(async {
        let (s1, _s2, s3, _hub) = setup_three_node_cluster().await;

        // Connect with a very short grace period: 100ms
        let mut client1 = connect_client(s1.lb_addr.unwrap()).await;
        let auth_resp = send_auth(
            &mut client1,
            "device-token-secret",
            100, // 100ms grace window
            None,
            Some("device-7"),
        )
        .await;
        let resume_token = auth_resp["resume_token"].as_str().unwrap().to_string();

        drop(client1);

        // Wait 300ms so the 100ms grace period expires and leader timer expires it
        sleep(Duration::from_millis(500)).await;

        // Attempt to resume session on Node 3
        let mut client3 = connect_client(s3.lb_addr.unwrap()).await;
        let auth_json = serde_json::json!({
            "token": "device-token-secret",
            "grace_ms": 60000,
            "resume_token": resume_token,
            "subject": "device-7",
        });

        let payload = serde_json::to_vec(&auth_json).unwrap();
        let frame = StandardFrame::new(StandardOpcode::Auth, 1, Bytes::from(payload));
        client3.send(AxonFrame::Standard(frame)).await.unwrap();

        let resp = client3.next().await.unwrap().unwrap();
        if let AxonFrame::Standard(f) = resp {
            // Expired session MUST be rejected with Error opcode
            assert_eq!(f.opcode, StandardOpcode::Error);
            let msg = String::from_utf8_lossy(&f.payload);
            assert!(
                msg.contains("expired") || msg.contains("Resume failed"),
                "Expected expiry error, got: {}",
                msg
            );
        } else {
            panic!("Expected error frame");
        }

        s1.shutdown().await;
        s3.shutdown().await;
    });
}

#[test]
fn test_ae3_single_consumer_lease_expiry_and_dead_letter_transition() {
    Runtime::new().unwrap().block_on(async {
        let (s1, _s2, _s3, hub) = setup_three_node_cluster().await;

        let mut admin_client = connect_client(s1.ht_addr.unwrap()).await;
        let _ = send_auth(&mut admin_client, "admin-token-secret", 0, None, None).await;

        // 1. Provision jobs.billing via ADMIN frame with dlq=jobs.billing.dlq
        let create_req = AdminRequest::CreateQueue {
            name: "jobs.billing".into(),
            queue_type: "single_consumer".into(),
            max_messages: 1000,
            max_bytes: 1048576,
            overflow_policy: "reject-publish".into(),
            dlq: Some("jobs.billing.dlq".into()),
            storage_tier: Some("memory".into()),
            partitions: None,
        };
        let resp = send_admin(&mut admin_client, 10, create_req).await.unwrap();
        assert_eq!(resp["status"].as_str(), Some("ok"));

        // 2. Publish job M1
        let pub_resp = send_publish(
            &mut admin_client,
            11,
            "jobs.billing",
            "",
            b"Invoice #999",
            false,
        )
        .await;
        if let AxonFrame::Standard(f) = pub_resp {
            assert_eq!(f.opcode, StandardOpcode::PubAck);
        }

        // 3. Worker 1 claims message M1
        let mut worker1 = connect_client(s1.lb_addr.unwrap()).await;
        let _ = send_auth(
            &mut worker1,
            "worker-billing-token",
            0,
            None,
            Some("worker-1"),
        )
        .await;

        let sub_resp = send_subscribe(&mut worker1, 20, "jobs.billing", "").await;
        if let AxonFrame::Standard(f) = sub_resp {
            assert_eq!(f.opcode, StandardOpcode::SubAck);
        }

        let job_frame = worker1.next().await.unwrap().unwrap();
        let msg_id = if let AxonFrame::Standard(f) = job_frame {
            assert_eq!(f.opcode, StandardOpcode::Deliver);
            let q_len = u16::from_be_bytes([f.payload[0], f.payload[1]]) as usize;
            let m_idx = 2 + q_len;
            u64::from_be_bytes(f.payload[m_idx..m_idx + 8].try_into().unwrap())
        } else {
            panic!("Expected Deliver for worker 1");
        };

        // 4. Worker 1 crashes (socket dropped without ACK)
        drop(worker1);

        // 5. Lease expires (simulated deadline passing): proposed via Raft consensus
        let expire_cmd = axon_mesh::types::MeshCommand::ExpireLease {
            queue: "jobs.billing".into(),
            now_ms: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64
                + 20_000,
            max_retries: 2,
        };
        axon_mesh::write_or_forward(&s1.raft, &hub, expire_cmd)
            .await
            .unwrap();

        // 6. Worker 2 connects and claims re-queued M1 (attempt 2)
        let mut worker2 = connect_client(s1.lb_addr.unwrap()).await;
        let _ = send_auth(
            &mut worker2,
            "worker-billing-token",
            0,
            None,
            Some("worker-2"),
        )
        .await;

        let sub_w2 = send_subscribe(&mut worker2, 30, "jobs.billing", "").await;
        if let AxonFrame::Standard(f) = sub_w2 {
            assert_eq!(f.opcode, StandardOpcode::SubAck);
        }

        let w2_job = worker2.next().await.unwrap().unwrap();
        let msg_id_2 = if let AxonFrame::Standard(f) = w2_job {
            assert_eq!(f.opcode, StandardOpcode::Deliver);
            let q_len = u16::from_be_bytes([f.payload[0], f.payload[1]]) as usize;
            let m_idx = 2 + q_len;
            u64::from_be_bytes(f.payload[m_idx..m_idx + 8].try_into().unwrap())
        } else {
            panic!("Expected Deliver for worker 2");
        };
        assert_eq!(msg_id_2, msg_id);

        // 7. Worker 2 sends NACK for M1 (attempt 2 >= max_retries 2 -> dead-lettered into DLQ)
        let nack_json = serde_json::json!({
            "queue": "jobs.billing",
            "message_id": msg_id_2,
            "max_retries": 2,
        });
        let nack_frame = StandardFrame::new(
            StandardOpcode::Nack,
            35,
            Bytes::from(serde_json::to_vec(&nack_json).unwrap()),
        );
        worker2.send(AxonFrame::Standard(nack_frame)).await.unwrap();

        let nack_ack = worker2.next().await.unwrap().unwrap();
        if let AxonFrame::Standard(f) = nack_ack {
            assert_eq!(f.opcode, StandardOpcode::CmdAck);
        }

        // 8. Worker 2 subscribes to jobs.billing.dlq and receives the dead-lettered job
        let sub_dlq = send_subscribe(&mut worker2, 40, "jobs.billing.dlq", "").await;
        if let AxonFrame::Standard(f) = sub_dlq {
            assert_eq!(f.opcode, StandardOpcode::SubAck);
        }

        let dlq_job = worker2.next().await.unwrap().unwrap();
        if let AxonFrame::Standard(f) = dlq_job {
            assert_eq!(f.opcode, StandardOpcode::Deliver);
            let s = String::from_utf8_lossy(&f.payload);
            assert!(
                s.contains("Invoice #999"),
                "Expected Invoice #999 in DLQ, got: {}",
                s
            );
        } else {
            panic!("Expected Deliver from DLQ");
        }

        s1.shutdown().await;
    });
}

#[test]
fn test_ae4_high_throughput_burst_does_not_starve_low_bandwidth_ping() {
    Runtime::new().unwrap().block_on(async {
        let (s1, _s2, _s3, _hub) = setup_three_node_cluster().await;

        // 1. Connect low-bandwidth client
        let mut lb_client = connect_client(s1.lb_addr.unwrap()).await;
        let _ = send_auth(
            &mut lb_client,
            "device-token-secret",
            60_000,
            None,
            Some("iot-client"),
        )
        .await;

        // 2. High-throughput client floods queue
        let mut ht_client = connect_client(s1.ht_addr.unwrap()).await;
        let _ = send_auth(&mut ht_client, "admin-token-secret", 0, None, None).await;

        spawn(async move {
            for i in 0..500 {
                let _ = send_publish(
                    &mut ht_client,
                    i,
                    "iot.telemetry",
                    "sensors/bulk/stream",
                    b"flood-payload-bytes",
                    false,
                )
                .await;
            }
        });

        // 3. During the flood, low-bandwidth client sends compact 2-byte PING frames
        for _ in 0..5 {
            let ping = AxonFrame::Compact(CompactFrame::new_ping(false));
            let start = Instant::now();
            lb_client.send(ping).await.unwrap();

            let resp = lb_client.next().await.unwrap().unwrap();
            let elapsed = start.elapsed();

            match resp {
                AxonFrame::Compact(c) => {
                    assert_eq!(c.opcode, CompactOpcode::Pong);
                    assert!(
                        elapsed < Duration::from_millis(50),
                        "PONG latency was {:?}, expected < 50ms",
                        elapsed
                    );
                }
                AxonFrame::Standard(_) => {
                    // If standard frames arrived, read until Pong
                    let pong = lb_client.next().await.unwrap().unwrap();
                    if let AxonFrame::Compact(c) = pong {
                        assert_eq!(c.opcode, CompactOpcode::Pong);
                    }
                }
            }
            sleep(Duration::from_millis(10)).await;
        }

        s1.shutdown().await;
    });
}

#[test]
fn test_ae5_quorum_durability_survives_single_node_crash() {
    Runtime::new().unwrap().block_on(async {
        let (s1, s2, s3, _hub) = setup_three_node_cluster().await;

        // Publish message M99 with quorum acknowledgment to Node 1
        let mut client1 = connect_client(s1.ht_addr.unwrap()).await;
        let _ = send_auth(&mut client1, "admin-token-secret", 0, None, None).await;

        let pub_resp = send_publish(
            &mut client1,
            99,
            "orders.stream",
            "",
            b"Order-M99-payload",
            false,
        )
        .await;
        if let AxonFrame::Standard(f) = pub_resp {
            assert_eq!(f.opcode, StandardOpcode::PubAck);
        }

        // Immediately shut down Node 1 (simulating crash)
        s1.shutdown().await;
        drop(client1);

        // Wait for remaining nodes (2 & 3) to elect a new leader and continue serving
        for _ in 0..30 {
            let leader = s2.raft.metrics().borrow().current_leader;
            if leader == Some(2) || leader == Some(3) {
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }

        // Connect to Node 2 and fetch stream from offset 0
        let mut client2 = connect_client(s2.ht_addr.unwrap()).await;
        let _ = send_auth(&mut client2, "admin-token-secret", 0, None, None).await;

        let fetch_json = serde_json::json!({
            "queue": "orders.stream",
            "group_id": "auditors",
            "offset": 0,
            "max_count": 10,
        });
        let fetch_frame = StandardFrame::new(
            StandardOpcode::FetchOffset,
            100,
            Bytes::from(serde_json::to_vec(&fetch_json).unwrap()),
        );
        client2
            .send(AxonFrame::Standard(fetch_frame))
            .await
            .unwrap();

        let fetch_resp = client2.next().await.unwrap().unwrap();
        if let AxonFrame::Standard(f) = fetch_resp {
            assert_eq!(f.opcode, StandardOpcode::FetchResp);
            let records = axon_protocol::decode_fetch_batch(&f.payload).unwrap();
            assert!(!records.is_empty(), "Expected at least 1 record");
            assert_eq!(records[0].payload.as_ref(), b"Order-M99-payload");
        } else {
            panic!("Expected FetchResp");
        }

        s2.shutdown().await;
        s3.shutdown().await;
    });
}

#[test]
fn test_ae6_acl_blocks_unauthorized_queue_publish() {
    Runtime::new().unwrap().block_on(async {
        let (s1, _s2, _s3, _hub) = setup_three_node_cluster().await;

        // Connect worker-readonly: has 'consume' on orders.stream, but NO 'publish'
        let mut client = connect_client(s1.lb_addr.unwrap()).await;
        let _ = send_auth(
            &mut client,
            "worker-readonly-token",
            0,
            None,
            Some("worker-ro"),
        )
        .await;

        // Attempt to PUBLISH to orders.stream
        let pub_resp = send_publish(
            &mut client,
            42,
            "orders.stream",
            "",
            b"malicious-injected-order",
            false,
        )
        .await;

        if let AxonFrame::Standard(f) = pub_resp {
            // ACL MUST reject with Error opcode
            assert_eq!(f.opcode, StandardOpcode::Error);
            let err_msg = String::from_utf8_lossy(&f.payload);
            assert!(
                err_msg.contains("Unauthorized"),
                "Expected Unauthorized error, got: {}",
                err_msg
            );
        } else {
            panic!("Expected standard error frame");
        }

        // Verify session remains open for permitted consume operations (FetchOffset)
        let fetch_json = serde_json::json!({
            "queue": "orders.stream",
            "group_id": "worker-ro-group",
            "offset": 0,
            "max_count": 5,
        });
        let fetch_frame = StandardFrame::new(
            StandardOpcode::FetchOffset,
            43,
            Bytes::from(serde_json::to_vec(&fetch_json).unwrap()),
        );
        client.send(AxonFrame::Standard(fetch_frame)).await.unwrap();

        let fetch_resp = client.next().await.unwrap().unwrap();
        if let AxonFrame::Standard(f) = fetch_resp {
            assert_eq!(f.opcode, StandardOpcode::FetchResp);
            let records = axon_protocol::decode_fetch_batch(&f.payload).unwrap();
            assert!(records.is_empty());
        } else {
            panic!("Expected FetchResp on authorized session");
        }

        s1.shutdown().await;
    });
}

#[test]
fn test_ae7_delayed_tasks_deduplication_and_websocket_gateway() {
    Runtime::new().unwrap().block_on(async {
        let hub = MeshNetworkHub::new();
        let s1 = create_test_server(1, vec![], hub).await;
        sleep(Duration::from_millis(200)).await;

        let ws_addr = s1.ws_addr.expect("WebSocket listener not initialized");
        let ws_url = format!("ws://{}", ws_addr);

        // 1. Connect WebSocket client
        let (ws_stream, _) = axon_server::connector::websocket::connect_async(&ws_url)
            .await
            .expect("WebSocket handshake failed");
        let (mut ws_sink, mut ws_source) = ws_stream.try_split().unwrap();

        // 2. Authenticate over WebSocket
        let mut codec = AxonFrameCodec::new(65536);
        let auth_json = serde_json::json!({
            "token": "admin-token-secret",
            "subject": "ws-admin-client"
        });
        let auth_frame = StandardFrame::new(
            StandardOpcode::Auth,
            1,
            Bytes::from(serde_json::to_vec(&auth_json).unwrap()),
        );
        let mut buf = bytes::BytesMut::new();
        Encoder::encode(&mut codec, AxonFrame::Standard(auth_frame), &mut buf).unwrap();
        ws_sink
            .send(webergency_stack_core::net::ws::WsMessage::Binary(
                buf.to_vec(),
            ))
            .await
            .unwrap();

        let resp_msg = ws_source.next().await.unwrap().unwrap();
        if let webergency_stack_core::net::ws::WsMessage::Binary(bin) = resp_msg {
            let mut b = bytes::BytesMut::from(&bin[..]);
            let frame = Decoder::decode(&mut codec, &mut b).unwrap().unwrap();
            if let AxonFrame::Standard(f) = frame {
                assert_eq!(f.opcode, StandardOpcode::AuthOk);
            } else {
                panic!("Expected standard AuthOk frame");
            }
        }

        // 3. Create single_consumer queue: tasks.delayed
        let create_json = serde_json::json!({
            "action": "create_queue",
            "name": "tasks.delayed",
            "queue_type": "single_consumer",
            "max_messages": 1000
        });
        let create_frame = StandardFrame::new(
            StandardOpcode::Admin,
            2,
            Bytes::from(serde_json::to_vec(&create_json).unwrap()),
        );
        let mut buf = bytes::BytesMut::new();
        Encoder::encode(&mut codec, AxonFrame::Standard(create_frame), &mut buf).unwrap();
        ws_sink
            .send(webergency_stack_core::net::ws::WsMessage::Binary(
                buf.to_vec(),
            ))
            .await
            .unwrap();
        let _ = ws_source.next().await.unwrap().unwrap();

        // 4. Publish delayed task (delay 300ms) with job_id "unique-job-101"
        let pub_json = serde_json::json!({
            "queue": "tasks.delayed",
            "payload": "invoice-job-101",
            "delay_ms": 300,
            "job_id": "unique-job-101"
        });
        let pub_frame = StandardFrame::new(
            StandardOpcode::Publish,
            3,
            Bytes::from(serde_json::to_vec(&pub_json).unwrap()),
        );
        let mut buf = bytes::BytesMut::new();
        Encoder::encode(&mut codec, AxonFrame::Standard(pub_frame), &mut buf).unwrap();
        ws_sink
            .send(webergency_stack_core::net::ws::WsMessage::Binary(
                buf.to_vec(),
            ))
            .await
            .unwrap();

        let pub_ack_msg = ws_source.next().await.unwrap().unwrap();
        let mut first_msg_id = 0;
        if let webergency_stack_core::net::ws::WsMessage::Binary(bin) = pub_ack_msg {
            let mut b = bytes::BytesMut::from(&bin[..]);
            let frame = Decoder::decode(&mut codec, &mut b).unwrap().unwrap();
            if let AxonFrame::Standard(f) = frame {
                assert_eq!(f.opcode, StandardOpcode::PubAck);
                let resp: serde_json::Value = serde_json::from_slice(&f.payload).unwrap();
                assert_eq!(resp["deduplicated"].as_bool(), Some(false));
                first_msg_id = resp["offset"].as_u64().unwrap();
            }
        }

        // 5. Test Deduplication: Publish duplicate task with identical job_id
        let pub_dup_json = serde_json::json!({
            "queue": "tasks.delayed",
            "payload": "invoice-job-101-duplicate",
            "delay_ms": 300,
            "job_id": "unique-job-101"
        });
        let pub_dup_frame = StandardFrame::new(
            StandardOpcode::Publish,
            4,
            Bytes::from(serde_json::to_vec(&pub_dup_json).unwrap()),
        );
        let mut buf = bytes::BytesMut::new();
        Encoder::encode(&mut codec, AxonFrame::Standard(pub_dup_frame), &mut buf).unwrap();
        ws_sink
            .send(webergency_stack_core::net::ws::WsMessage::Binary(
                buf.to_vec(),
            ))
            .await
            .unwrap();

        let pub_dup_ack_msg = ws_source.next().await.unwrap().unwrap();
        if let webergency_stack_core::net::ws::WsMessage::Binary(bin) = pub_dup_ack_msg {
            let mut b = bytes::BytesMut::from(&bin[..]);
            let frame = Decoder::decode(&mut codec, &mut b).unwrap().unwrap();
            if let AxonFrame::Standard(f) = frame {
                assert_eq!(f.opcode, StandardOpcode::PubAck);
                let resp: serde_json::Value = serde_json::from_slice(&f.payload).unwrap();
                assert_eq!(resp["deduplicated"].as_bool(), Some(true));
                assert_eq!(resp["offset"].as_u64().unwrap(), first_msg_id);
            }
        }

        // 6. Connect a TCP worker to subscribe
        let mut worker = connect_client(s1.lb_addr.unwrap()).await;
        let _ = send_auth(&mut worker, "admin-token-secret", 0, None, Some("worker-1")).await;

        let sub_json = serde_json::json!({
            "queue": "tasks.delayed",
            "pattern": ""
        });
        let sub_frame = StandardFrame::new(
            StandardOpcode::Subscribe,
            10,
            Bytes::from(serde_json::to_vec(&sub_json).unwrap()),
        );
        worker.send(AxonFrame::Standard(sub_frame)).await.unwrap();
        let sub_ack = worker.next().await.unwrap().unwrap();
        if let AxonFrame::Standard(f) = sub_ack {
            assert_eq!(f.opcode, StandardOpcode::SubAck);
        }

        // Verify task is NOT delivered early at 50ms
        sleep(Duration::from_millis(50)).await;
        let early_check = timeout(Duration::from_millis(50), worker.next()).await;
        assert!(
            early_check.is_err(),
            "Delayed task must not be delivered before delay expires!"
        );

        // Wait for the 300ms delay to elapse
        let delivered = timeout(Duration::from_millis(600), worker.next())
            .await
            .expect("Task must be delivered after delay expires")
            .unwrap()
            .unwrap();

        if let AxonFrame::Standard(f) = delivered {
            assert_eq!(f.opcode, StandardOpcode::Deliver);
            let q_len = u16::from_be_bytes([f.payload[0], f.payload[1]]) as usize;
            let m_start = 2 + q_len;
            let claimed_msg_id =
                u64::from_be_bytes(f.payload[m_start..m_start + 8].try_into().unwrap());
            assert_eq!(claimed_msg_id, first_msg_id);

            // 7. Test NACK with Backoff: Send NACK with backoff 200ms
            let nack_json = serde_json::json!({
                "queue": "tasks.delayed",
                "message_id": claimed_msg_id,
                "max_retries": 3,
                "backoff_ms": 200
            });
            let nack_frame = StandardFrame::new(
                StandardOpcode::Nack,
                11,
                Bytes::from(serde_json::to_vec(&nack_json).unwrap()),
            );
            worker.send(AxonFrame::Standard(nack_frame)).await.unwrap();
            let nack_ack = worker.next().await.unwrap().unwrap();
            if let AxonFrame::Standard(f) = nack_ack {
                assert_eq!(f.opcode, StandardOpcode::CmdAck);
            }

            // Verify task is NOT delivered during the 200ms backoff
            sleep(Duration::from_millis(50)).await;
            let early_nack_check = timeout(Duration::from_millis(50), worker.next()).await;
            assert!(
                early_nack_check.is_err(),
                "NACKed task must respect backoff delay!"
            );

            // Wait for backoff to elapse and claim again
            let redelivered = timeout(Duration::from_millis(500), worker.next())
                .await
                .expect("Task must be redelivered after backoff")
                .unwrap()
                .unwrap();

            if let AxonFrame::Standard(f_redeliv) = redelivered {
                assert_eq!(f_redeliv.opcode, StandardOpcode::Deliver);

                // 8. ACK and finish
                let ack_json = serde_json::json!({
                    "queue": "tasks.delayed",
                    "message_id": claimed_msg_id
                });
                let ack_frame = StandardFrame::new(
                    StandardOpcode::Ack,
                    12,
                    Bytes::from(serde_json::to_vec(&ack_json).unwrap()),
                );
                worker.send(AxonFrame::Standard(ack_frame)).await.unwrap();
            }
        }

        s1.shutdown().await;
    });
}

#[test]
fn test_ae8_mtls_authentication_and_enforcement() {
    Runtime::new().unwrap().block_on(async {
        use webergency_stack_core::net::tls::{TlsClientConfig, TlsConnector};
        use webergency_stack_core::security::crypto::ed25519::Ed25519Keypair;
        use webergency_stack_core::security::crypto::x509::{
            RootCertStore, X509Certificate, generate_ca_signed_ed25519_cert,
            generate_self_signed_ed25519_cert, keypair_to_pkcs8_pem, parse_pkcs8_ed25519_pem,
        };

        let test_dir = std::path::PathBuf::from("./target/test-mtls");
        let _ = std::fs::remove_dir_all(&test_dir);
        std::fs::create_dir_all(&test_dir).unwrap();

        // 1. Generate CA
        let ca_key = Ed25519Keypair::generate().unwrap();
        let (_ca_cert_der, ca_cert_pem) =
            generate_self_signed_ed25519_cert("Axon Test Root CA", &[], &ca_key);

        // 2. Generate Server Cert
        let server_key = Ed25519Keypair::generate().unwrap();
        let (_server_cert_der, server_cert_pem) = generate_ca_signed_ed25519_cert(
            "localhost",
            &["localhost", "127.0.0.1"],
            false,
            "Axon Test Root CA",
            &server_key,
            &ca_key,
        );

        // 3. Generate Client Cert
        let client_key = Ed25519Keypair::generate().unwrap();
        let (_client_cert_der, client_cert_pem) = generate_ca_signed_ed25519_cert(
            "client1",
            &["client1"],
            false,
            "Axon Test Root CA",
            &client_key,
            &ca_key,
        );

        let ca_path = test_dir.join("ca.crt");
        let server_cert_path = test_dir.join("server.crt");
        let server_key_path = test_dir.join("server.key");
        let client_cert_path = test_dir.join("client.crt");
        let client_key_path = test_dir.join("client.key");

        std::fs::write(&ca_path, &ca_cert_pem).unwrap();
        std::fs::write(&server_cert_path, &server_cert_pem).unwrap();
        std::fs::write(&server_key_path, keypair_to_pkcs8_pem(&server_key)).unwrap();
        std::fs::write(&client_cert_path, &client_cert_pem).unwrap();
        std::fs::write(&client_key_path, keypair_to_pkcs8_pem(&client_key)).unwrap();

        // Configure Axon Server with mTLS enabled and requiring client certificate
        let hub = MeshNetworkHub::new();
        let server = create_test_server_with_tls(
            42,
            vec![],
            hub,
            Some(TlsConfig {
                enabled: true,
                cert_path: server_cert_path.to_str().unwrap().to_string(),
                key_path: server_key_path.to_str().unwrap().to_string(),
                ca_cert_path: Some(ca_path.to_str().unwrap().to_string()),
                require_client_cert: true,
            }),
        )
        .await;

        // Initialize node 42
        let mut members = BTreeMap::new();
        members.insert(
            42,
            BasicNode {
                addr: "127.0.0.1:9242".into(),
            },
        );
        let _ = server.raft.initialize(members).await;
        sleep(Duration::from_millis(200)).await;

        let ht_addr = server.ht_addr().unwrap();

        // Test A: Connection without client certificate must fail TLS handshake
        {
            let mut root_store = RootCertStore::new();
            root_store
                .add_pem_bundle(&std::fs::read_to_string(&ca_path).unwrap())
                .unwrap();

            let no_client_cert_config = TlsClientConfig::with_root_store(root_store);

            let handshake_res = TlsConnector::new(no_client_cert_config)
                .connect(TcpStream::connect(ht_addr).await.unwrap(), "localhost")
                .await;
            match handshake_res {
                Ok(mut tls_stream) => {
                    let mut buf = [0u8; 128];
                    let read_res = tls_stream.read(&mut buf).await;
                    assert!(
                        read_res.is_err() || read_res.unwrap() == 0,
                        "Server must reject client without certificate"
                    );
                }
                Err(_) => {
                    // Handshake error as expected
                }
            }
        }

        // Test B: Connection with valid client certificate must succeed
        {
            let mut root_store = RootCertStore::new();
            root_store
                .add_pem_bundle(&std::fs::read_to_string(&ca_path).unwrap())
                .unwrap();

            let client_certs = X509Certificate::from_pem_bundle(
                &std::fs::read_to_string(&client_cert_path).unwrap(),
            )
            .unwrap();
            let client_cert_chain: Vec<Vec<u8>> =
                client_certs.into_iter().map(|c| c.raw_der).collect();
            let client_key =
                parse_pkcs8_ed25519_pem(&std::fs::read_to_string(&client_key_path).unwrap())
                    .unwrap();

            let client_config = TlsClientConfig::with_root_store(root_store)
                .with_client_cert(client_cert_chain, client_key);

            let tls_stream = TlsConnector::new(client_config)
                .connect(TcpStream::connect(ht_addr).await.unwrap(), "localhost")
                .await
                .expect("mTLS handshake must succeed!");

            let codec = AxonFrameCodec::new(1048576);
            let mut framed = Framed::new(tls_stream, codec);

            // Send Compact Ping and receive Compact Pong over mTLS connection
            framed
                .send(AxonFrame::Compact(CompactFrame::new_ping(false)))
                .await
                .unwrap();

            let resp = framed.next().await.unwrap().unwrap();
            if let AxonFrame::Compact(f) = resp {
                assert_eq!(f.opcode, CompactOpcode::Pong);
            } else {
                panic!("Expected CompactFrame Pong, got: {:?}", resp);
            }

            // Also test Standard Auth frame over mTLS
            let auth_payload = serde_json::json!({
                "token": "admin-token-secret"
            });
            let auth_frame = StandardFrame::new(
                StandardOpcode::Auth,
                1,
                Bytes::from(serde_json::to_vec(&auth_payload).unwrap()),
            );
            framed.send(AxonFrame::Standard(auth_frame)).await.unwrap();

            let auth_resp = framed.next().await.unwrap().unwrap();
            if let AxonFrame::Standard(f) = auth_resp {
                assert_eq!(f.opcode, StandardOpcode::AuthOk);
                assert_eq!(f.correlation_id, 1);
            } else {
                panic!("Expected StandardFrame AuthOk, got: {:?}", auth_resp);
            }
        }

        server.shutdown().await;
    });
}

async fn create_multitenant_test_server(node_id: u64, hub: MeshNetworkHub) -> AxonServer {
    use axon_server::config::TenantEntryConfig;
    let config = ServerConfig {
        node_id,
        data_dir: unique_test_data_dir(node_id),
        cluster: ClusterConfig {
            secret: "test-cluster-secret-32-bytes-long".into(),
            peers: vec![],
            listen_addr: format!("127.0.0.1:930{}", node_id),
            shards: 360,
        },
        connectors: ConnectorsConfig {
            high_throughput: Some(HighThroughputConfig {
                enabled: true,
                listen_addr: "127.0.0.1:0".into(),
                max_frame_size: 1048576,
                batch_enabled: true,
                pipelining_enabled: true,
                auth_timeout_ms: 5000,
                tls: None,
            }),
            low_bandwidth: None,
            websocket: None,
            mqtt: None,
            http: None,
            tls: None,
        },
        tenants: vec![
            TenantEntryConfig {
                name: "acme".into(),
                max_queues: Some(2),
                max_storage_bytes: Some(10 * 1024 * 1024),
                max_publish_rate_bytes_per_sec: Some(500_000),
                max_connections: Some(2),
                max_inflight_leases: Some(10),
            },
            TenantEntryConfig {
                name: "globex".into(),
                max_queues: Some(5),
                max_storage_bytes: Some(10 * 1024 * 1024),
                max_publish_rate_bytes_per_sec: Some(500_000),
                max_connections: Some(5),
                max_inflight_leases: Some(10),
            },
        ],
        auth: AuthConfig {
            providers: vec![AuthProviderConfig {
                provider_type: "api_token".into(),
                tokens: Some(vec![
                    TokenEntryConfig {
                        token: "admin-token-secret".into(),
                        role: "admin".into(),
                        subject: "admin-operator".into(),
                        tenant_id: Some("default".into()),
                        roles: Some(vec!["admin".into()]),
                    },
                    TokenEntryConfig {
                        token: "acme-admin-token".into(),
                        role: "tenant-admin".into(),
                        subject: "acme-admin".into(),
                        tenant_id: Some("acme".into()),
                        roles: Some(vec!["tenant-admin".into()]),
                    },
                    TokenEntryConfig {
                        token: "acme-worker-token".into(),
                        role: "worker".into(),
                        subject: "acme-worker".into(),
                        tenant_id: Some("acme".into()),
                        roles: Some(vec!["worker".into()]),
                    },
                    TokenEntryConfig {
                        token: "globex-worker-token".into(),
                        role: "worker".into(),
                        subject: "globex-worker".into(),
                        tenant_id: Some("globex".into()),
                        roles: Some(vec!["worker".into()]),
                    },
                ]),
                algorithm: None,
                secret: None,
                issuer: None,
            }],
        },
        acls: vec![
            AclConfig {
                tenant_id: Some("*".into()),
                role: "admin".into(),
                permissions: vec!["admin".into(), "publish".into(), "consume".into()],
                pattern: "*".into(),
            },
            AclConfig {
                tenant_id: Some("acme".into()),
                role: "tenant-admin".into(),
                permissions: vec![
                    "tenant-admin".into(),
                    "queue-create".into(),
                    "queue-delete".into(),
                    "publish".into(),
                    "consume".into(),
                ],
                pattern: "*".into(),
            },
            AclConfig {
                tenant_id: Some("acme".into()),
                role: "worker".into(),
                permissions: vec!["publish".into(), "consume".into(), "acknowledge".into()],
                pattern: "*".into(),
            },
            AclConfig {
                tenant_id: Some("globex".into()),
                role: "worker".into(),
                permissions: vec!["publish".into(), "consume".into(), "acknowledge".into()],
                pattern: "*".into(),
            },
        ],
        queues: vec![],
        auto_migrate: true,
    };

    AxonServer::start(config, Some(hub)).await.unwrap()
}

#[test]
fn test_ae9_multitenancy_rbac_and_quotas() {
    Runtime::new().unwrap().block_on(async {
        let hub = MeshNetworkHub::new();
        let server = create_multitenant_test_server(50, hub).await;

        let mut members = BTreeMap::new();
        members.insert(
            50,
            BasicNode {
                addr: "127.0.0.1:93050".into(),
            },
        );
        let _ = server.raft.initialize(members).await;
        sleep(Duration::from_millis(200)).await;

        let ht_addr = server.ht_addr().unwrap();

        // 1. Acme Admin creates queues and hits queue limit quota (max 2)
        {
            let stream = TcpStream::connect(ht_addr).await.unwrap();
            let mut framed = Framed::new(stream, AxonFrameCodec::new(1048576));

            // Auth as acme tenant admin
            let auth_payload = serde_json::json!({
                "token": "acme-admin-token"
            });
            framed
                .send(AxonFrame::Standard(StandardFrame::new(
                    StandardOpcode::Auth,
                    1,
                    Bytes::from(serde_json::to_vec(&auth_payload).unwrap()),
                )))
                .await
                .unwrap();
            let resp = framed.next().await.unwrap().unwrap();
            assert!(
                matches!(resp, AxonFrame::Standard(ref f) if f.opcode == StandardOpcode::AuthOk)
            );

            // Create 1st queue: "tasks"
            let create_q1 = serde_json::json!({
                "action": "create_queue",
                "name": "tasks",
                "queue_type": "single-consumer"
            });
            framed
                .send(AxonFrame::Standard(StandardFrame::new(
                    StandardOpcode::Admin,
                    2,
                    Bytes::from(serde_json::to_vec(&create_q1).unwrap()),
                )))
                .await
                .unwrap();
            let resp = framed.next().await.unwrap().unwrap();
            assert!(
                matches!(resp, AxonFrame::Standard(ref f) if f.opcode == StandardOpcode::AdminOk)
            );

            // Create 2nd queue: "events"
            let create_q2 = serde_json::json!({
                "action": "create_queue",
                "name": "events",
                "queue_type": "single-consumer"
            });
            framed
                .send(AxonFrame::Standard(StandardFrame::new(
                    StandardOpcode::Admin,
                    3,
                    Bytes::from(serde_json::to_vec(&create_q2).unwrap()),
                )))
                .await
                .unwrap();
            let resp = framed.next().await.unwrap().unwrap();
            assert!(
                matches!(resp, AxonFrame::Standard(ref f) if f.opcode == StandardOpcode::AdminOk)
            );

            // Create 3rd queue: "overflow" -> should exceed max_queues (2)
            let create_q3 = serde_json::json!({
                "action": "create_queue",
                "name": "overflow",
                "queue_type": "single-consumer"
            });
            framed
                .send(AxonFrame::Standard(StandardFrame::new(
                    StandardOpcode::Admin,
                    4,
                    Bytes::from(serde_json::to_vec(&create_q3).unwrap()),
                )))
                .await
                .unwrap();
            let resp = framed.next().await.unwrap().unwrap();
            if let AxonFrame::Standard(f) = resp {
                assert_eq!(f.opcode, StandardOpcode::Error);
                let err_msg = String::from_utf8_lossy(&f.payload);
                assert!(err_msg.contains("Quota error"));
            } else {
                panic!("Expected Error frame for queue quota overflow");
            }
        }

        // 2. Cross-tenant isolation: Acme worker publishes to "tasks", Globex worker cannot access it
        {
            // Acme worker publishes to "tasks"
            let stream = TcpStream::connect(ht_addr).await.unwrap();
            let mut framed = Framed::new(stream, AxonFrameCodec::new(1048576));

            let auth_payload = serde_json::json!({ "token": "acme-worker-token" });
            framed
                .send(AxonFrame::Standard(StandardFrame::new(
                    StandardOpcode::Auth,
                    10,
                    Bytes::from(serde_json::to_vec(&auth_payload).unwrap()),
                )))
                .await
                .unwrap();
            let _ = framed.next().await.unwrap().unwrap();

            // Publish to "tasks"
            let pub_payload = serde_json::json!({
                "queue": "tasks",
                "data": "acme secret payload"
            });
            framed
                .send(AxonFrame::Standard(StandardFrame::new(
                    StandardOpcode::Publish,
                    11,
                    Bytes::from(serde_json::to_vec(&pub_payload).unwrap()),
                )))
                .await
                .unwrap();
            let resp = framed.next().await.unwrap().unwrap();
            assert!(
                matches!(resp, AxonFrame::Standard(ref f) if f.opcode == StandardOpcode::PubAck)
            );

            // Globex worker attempts to publish directly to "acme/tasks"
            let globex_stream = TcpStream::connect(ht_addr).await.unwrap();
            let mut globex_framed = Framed::new(globex_stream, AxonFrameCodec::new(1048576));

            let globex_auth = serde_json::json!({ "token": "globex-worker-token" });
            globex_framed
                .send(AxonFrame::Standard(StandardFrame::new(
                    StandardOpcode::Auth,
                    20,
                    Bytes::from(serde_json::to_vec(&globex_auth).unwrap()),
                )))
                .await
                .unwrap();
            let _ = globex_framed.next().await.unwrap().unwrap();

            let illicit_pub = serde_json::json!({
                "queue": "acme/tasks",
                "data": "globex illicit message"
            });
            globex_framed
                .send(AxonFrame::Standard(StandardFrame::new(
                    StandardOpcode::Publish,
                    21,
                    Bytes::from(serde_json::to_vec(&illicit_pub).unwrap()),
                )))
                .await
                .unwrap();
            let resp = globex_framed.next().await.unwrap().unwrap();
            if let AxonFrame::Standard(f) = resp {
                assert_eq!(f.opcode, StandardOpcode::Error);
                let err_msg = String::from_utf8_lossy(&f.payload);
                assert!(err_msg.contains("Unauthorized"));
            } else {
                panic!("Expected Unauthorized Error for cross-tenant publish");
            }
        }

        // 3. Tenant Connection Limit Quota enforcement (Acme max_connections = 2)
        {
            // Conn 1
            let s1 = TcpStream::connect(ht_addr).await.unwrap();
            let mut f1 = Framed::new(s1, AxonFrameCodec::new(1048576));
            f1.send(AxonFrame::Standard(StandardFrame::new(
                StandardOpcode::Auth,
                1,
                Bytes::from(
                    serde_json::to_vec(&serde_json::json!({ "token": "acme-worker-token" }))
                        .unwrap(),
                ),
            )))
            .await
            .unwrap();
            let r1 = f1.next().await.unwrap().unwrap();
            assert!(matches!(r1, AxonFrame::Standard(ref f) if f.opcode == StandardOpcode::AuthOk));

            // Conn 2
            let s2 = TcpStream::connect(ht_addr).await.unwrap();
            let mut f2 = Framed::new(s2, AxonFrameCodec::new(1048576));
            f2.send(AxonFrame::Standard(StandardFrame::new(
                StandardOpcode::Auth,
                2,
                Bytes::from(
                    serde_json::to_vec(&serde_json::json!({ "token": "acme-worker-token" }))
                        .unwrap(),
                ),
            )))
            .await
            .unwrap();
            let r2 = f2.next().await.unwrap().unwrap();
            assert!(matches!(r2, AxonFrame::Standard(ref f) if f.opcode == StandardOpcode::AuthOk));

            // Conn 3 -> exceeds max_connections (2)
            let s3 = TcpStream::connect(ht_addr).await.unwrap();
            let mut f3 = Framed::new(s3, AxonFrameCodec::new(1048576));
            f3.send(AxonFrame::Standard(StandardFrame::new(
                StandardOpcode::Auth,
                3,
                Bytes::from(
                    serde_json::to_vec(&serde_json::json!({ "token": "acme-worker-token" }))
                        .unwrap(),
                ),
            )))
            .await
            .unwrap();
            let r3 = f3.next().await.unwrap().unwrap();
            if let AxonFrame::Standard(f) = r3 {
                assert_eq!(f.opcode, StandardOpcode::Error);
                let err_msg = String::from_utf8_lossy(&f.payload);
                assert!(err_msg.contains("Quota error"));
            } else {
                panic!("Expected Quota error on connection limit exceeded");
            }

            // Drop conn 1 and verify a new connection can now be accepted
            drop(f1);
            sleep(Duration::from_millis(50)).await;

            let s4 = TcpStream::connect(ht_addr).await.unwrap();
            let mut f4 = Framed::new(s4, AxonFrameCodec::new(1048576));
            f4.send(AxonFrame::Standard(StandardFrame::new(
                StandardOpcode::Auth,
                4,
                Bytes::from(
                    serde_json::to_vec(&serde_json::json!({ "token": "acme-worker-token" }))
                        .unwrap(),
                ),
            )))
            .await
            .unwrap();
            let r4 = f4.next().await.unwrap().unwrap();
            assert!(matches!(r4, AxonFrame::Standard(ref f) if f.opcode == StandardOpcode::AuthOk));
        }

        server.shutdown().await;
    });
}

#[test]
fn test_ae10_http_health_and_prometheus_metrics() {
    Runtime::new().unwrap().block_on(async {
        use axon_server::config::HttpMetricsConfig;

        let hub = MeshNetworkHub::new();
        let config = ServerConfig {
            node_id: 60,
            data_dir: unique_test_data_dir(60),
            cluster: ClusterConfig {
                secret: "test-cluster-secret-32-bytes-long".into(),
                peers: vec![],
                listen_addr: "127.0.0.1:93060".into(),
                shards: 360,
            },
            connectors: ConnectorsConfig {
                high_throughput: None,
                low_bandwidth: None,
                websocket: None,
                mqtt: None,
                http: Some(HttpMetricsConfig {
                    enabled: true,
                    listen_addr: "127.0.0.1:0".into(),
                    admin_token: None,
                    tls: None,
                }),
                tls: None,
            },
            tenants: vec![],
            auth: AuthConfig::default(),
            acls: vec![],
            queues: vec![QueueConfigEntry {
                name: "metrics.test.queue".into(),
                queue_type: "pubsub".into(),
                storage_tier: "memory".into(),
                max_messages: 1000,
                max_bytes: 1048576,
                overflow_policy: "drop-oldest".into(),
                lease_timeout_ms: None,
                max_retries: None,
                dlq: None,
                retention_hours: None,
                ack_mode: None,
            }],
            auto_migrate: true,
        };

        let server = AxonServer::start(config, Some(hub)).await.unwrap();
        let http_addr = server.http_addr().expect("HTTP server must be bound");

        async fn send_http_get(addr: std::net::SocketAddr, path: &str) -> String {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            let request = format!(
                "GET {} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
                path
            );
            stream.write_all(request.as_bytes()).await.unwrap();
            let mut response = String::new();
            read_to_string(&mut stream, &mut response).await.unwrap();
            response
        }

        // 1. GET /healthz
        let res_health = send_http_get(http_addr, "/healthz").await;
        assert!(res_health.starts_with("HTTP/1.1 200 OK"));
        assert!(res_health.contains("OK"));

        // 2. GET /livez
        let res_live = send_http_get(http_addr, "/livez").await;
        assert!(res_live.starts_with("HTTP/1.1 200 OK"));
        assert!(res_live.contains("OK"));

        // 3. GET /readyz (node 60 is standalone single-node, auto-elected leader)
        sleep(Duration::from_millis(100)).await;
        let res_ready = send_http_get(http_addr, "/readyz").await;
        assert!(res_ready.starts_with("HTTP/1.1 200 OK"));
        assert!(res_ready.contains("READY"));

        // 4. GET /metrics (Prometheus exposition format)
        let res_metrics = send_http_get(http_addr, "/metrics").await;
        assert!(res_metrics.starts_with("HTTP/1.1 200 OK"));
        assert!(res_metrics.contains("axon_uptime_seconds"));
        assert!(res_metrics.contains("axon_raft_node_id 60"));
        assert!(res_metrics.contains("axon_raft_is_leader 1"));
        assert!(res_metrics.contains("axon_queue_messages{queue=\"metrics.test.queue\"} 0"));

        // 5. GET /invalid -> 404
        let res_404 = send_http_get(http_addr, "/nonexistent").await;
        assert!(res_404.starts_with("HTTP/1.1 404 Not Found"));

        server.shutdown().await;
    });
}

#[test]
fn test_ae11_protocol_handshake_and_node_drain_for_rolling_updates() {
    Runtime::new().unwrap().block_on(async {
        use axon_protocol::{HandshakeRequest, HandshakeResponse, capabilities};
        use axon_server::config::{HighThroughputConfig, HttpMetricsConfig};
        use std::net::SocketAddr;

        let hub = MeshNetworkHub::new();
        let config = ServerConfig {
            node_id: 70,
            data_dir: unique_test_data_dir(70),
            cluster: ClusterConfig {
                secret: "test-cluster-secret-32-bytes-long".into(),
                peers: vec![],
                listen_addr: "127.0.0.1:93070".into(),
                shards: 360,
            },
            connectors: ConnectorsConfig {
                high_throughput: Some(HighThroughputConfig {
                    enabled: true,
                    listen_addr: "127.0.0.1:0".into(),
                    max_frame_size: 1048576,
                    batch_enabled: true,
                    pipelining_enabled: true,
                    auth_timeout_ms: 5000,
                    tls: None,
                }),
                low_bandwidth: None,
                websocket: None,
                mqtt: None,
                http: Some(HttpMetricsConfig {
                    enabled: true,
                    listen_addr: "127.0.0.1:0".into(),
                    admin_token: None,
                    tls: None,
                }),
                tls: None,
            },
            tenants: vec![],
            auth: AuthConfig {
                providers: vec![AuthProviderConfig {
                    provider_type: "api_token".into(),
                    tokens: Some(vec![TokenEntryConfig::new(
                        "admin-token-secret",
                        "admin",
                        "admin-operator",
                    )]),
                    algorithm: None,
                    secret: None,
                    issuer: None,
                }],
            },
            acls: vec![AclConfig::new(
                "admin",
                vec!["admin".into(), "publish".into(), "consume".into()],
                "*",
            )],
            queues: vec![],
            auto_migrate: true,
        };

        let server = AxonServer::start(config, Some(hub)).await.unwrap();
        let ht_addr = server.ht_addr().unwrap();
        let http_addr = server.http_addr().unwrap();

        // 1. Connect TCP client and perform Protocol Handshake
        let s = TcpStream::connect(ht_addr).await.unwrap();
        let mut framed = Framed::new(s, AxonFrameCodec::new(1048576));

        let handshake_req = HandshakeRequest {
            client_name: "@webergency/axon-client".to_string(),
            client_version: "0.2.0".to_string(),
            min_protocol_version: 1,
            max_protocol_version: 1,
            capabilities: capabilities::CAP_MICRO_BATCH | capabilities::CAP_BINARY_STREAM,
        };
        let req_payload = serde_json::to_vec(&handshake_req).unwrap();
        let req_frame = StandardFrame::new(StandardOpcode::Handshake, 1, Bytes::from(req_payload));
        framed.send(AxonFrame::Standard(req_frame)).await.unwrap();

        let resp = framed.next().await.unwrap().unwrap();
        match resp {
            AxonFrame::Standard(f) => {
                assert_eq!(f.opcode, StandardOpcode::HandshakeOk);
                assert_eq!(f.correlation_id, 1);
                let hs_resp: HandshakeResponse = serde_json::from_slice(&f.payload).unwrap();
                assert_eq!(hs_resp.selected_version, 1);
                assert_eq!(
                    hs_resp.capabilities & capabilities::CAP_MICRO_BATCH,
                    capabilities::CAP_MICRO_BATCH
                );
            }
            _ => panic!("Expected standard HandshakeOk frame"),
        }

        // 2. Verify server starts ready
        sleep(Duration::from_millis(100)).await;
        async fn send_http(addr: SocketAddr, req: &str) -> String {
            let mut s = TcpStream::connect(addr).await.unwrap();
            s.write_all(req.as_bytes()).await.unwrap();
            let mut buf = Vec::new();
            read_to_end(&mut s, &mut buf).await.unwrap();
            String::from_utf8_lossy(&buf).to_string()
        }

        let ready_res = send_http(
            http_addr,
            "GET /readyz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(ready_res.starts_with("HTTP/1.1 200 OK"));

        // 3. Trigger /admin/drain for rolling zero-downtime update
        let drain_res = send_http(
            http_addr,
            "POST /admin/drain HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(drain_res.starts_with("HTTP/1.1 200 OK"));
        assert!(drain_res.contains("DRAINING_STARTED"));

        // 4. Verify /readyz immediately signals 503 DRAINING so load balancers divert traffic
        let draining_ready = send_http(
            http_addr,
            "GET /readyz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(draining_ready.starts_with("HTTP/1.1 503 Service Unavailable"));
        assert!(draining_ready.contains("DRAINING"));

        // 5. Verify new Auth attempts on draining node are rejected with drain notice
        let s2 = TcpStream::connect(ht_addr).await.unwrap();
        let mut framed2 = Framed::new(s2, AxonFrameCodec::new(1048576));
        framed2
            .send(AxonFrame::Standard(StandardFrame::new(
                StandardOpcode::Auth,
                2,
                Bytes::from(serde_json::to_vec(&serde_json::json!({ "token": "test" })).unwrap()),
            )))
            .await
            .unwrap();

        let auth_resp = framed2.next().await.unwrap().unwrap();
        match auth_resp {
            AxonFrame::Standard(f) => {
                assert_eq!(f.opcode, StandardOpcode::Error);
                let msg = String::from_utf8_lossy(&f.payload);
                assert!(
                    msg.contains("draining for update"),
                    "Expected drain error message, got: {}",
                    msg
                );
            }
            _ => panic!("Expected error frame on draining node"),
        }

        server.shutdown().await;
    });
}

#[test]
fn test_ae12_dashboard_heatmap_dlq_replay_purge_and_cron() {
    Runtime::new().unwrap().block_on(async {
        use axon_server::config::{HighThroughputConfig, HttpMetricsConfig};
        use std::net::SocketAddr;

        let hub = MeshNetworkHub::new();
        let config = ServerConfig {
            node_id: 80,
            data_dir: unique_test_data_dir(80),
            cluster: ClusterConfig {
                secret: "test-cluster-secret-32-bytes-long".into(),
                peers: vec![],
                listen_addr: "127.0.0.1:93080".into(),
                shards: 360,
            },
            connectors: ConnectorsConfig {
                high_throughput: Some(HighThroughputConfig {
                    enabled: true,
                    listen_addr: "127.0.0.1:0".into(),
                    max_frame_size: 1048576,
                    batch_enabled: true,
                    pipelining_enabled: true,
                    auth_timeout_ms: 5000,
                    tls: None,
                }),
                low_bandwidth: None,
                websocket: None,
                mqtt: None,
                http: Some(HttpMetricsConfig {
                    enabled: true,
                    listen_addr: "127.0.0.1:0".into(),
                    admin_token: None,
                    tls: None,
                }),
                tls: None,
            },
            tenants: vec![],
            auth: AuthConfig {
                providers: vec![AuthProviderConfig {
                    provider_type: "api_token".into(),
                    tokens: Some(vec![TokenEntryConfig::new(
                        "admin-token-secret",
                        "admin",
                        "admin-operator",
                    )]),
                    algorithm: None,
                    secret: None,
                    issuer: None,
                }],
            },
            acls: vec![AclConfig::new(
                "admin",
                vec!["admin".into(), "publish".into(), "consume".into()],
                "*",
            )],
            queues: vec![],
            auto_migrate: true,
        };

        let server = AxonServer::start(config, Some(hub)).await.unwrap();
        let ht_addr = server.ht_addr().unwrap();
        let http_addr = server.http_addr().unwrap();

        async fn http_req(
            addr: SocketAddr,
            method: &str,
            path: &str,
            body: Option<&str>,
        ) -> String {
            let mut s = TcpStream::connect(addr).await.unwrap();
            let req = match body {
                Some(b) => format!(
                    "{} {} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    method,
                    path,
                    b.len(),
                    b
                ),
                None => format!(
                    "{} {} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
                    method, path
                ),
            };
            s.write_all(req.as_bytes()).await.unwrap();
            let mut buf = Vec::new();
            read_to_end(&mut s, &mut buf).await.unwrap();
            String::from_utf8_lossy(&buf).to_string()
        }

        // 1. Verify Embedded Dashboard HTML served at GET /dashboard
        let dash_res = http_req(http_addr, "GET", "/dashboard", None).await;
        assert!(dash_res.starts_with("HTTP/1.1 200 OK"));
        assert!(dash_res.contains("360-Shard Multi-Raft Cluster Heatmap"));
        assert!(dash_res.contains("12 Partitions"));
        assert!(dash_res.contains("⚡ AXON"));

        // 2. Verify REST API /api/cluster returns 360 shards and topology
        let cluster_json_res = http_req(http_addr, "GET", "/api/cluster", None).await;
        assert!(cluster_json_res.starts_with("HTTP/1.1 200 OK"));
        assert!(cluster_json_res.contains("\"total_shards\":360"));
        assert!(cluster_json_res.contains("\"node_id\":80"));

        // 3. Connect client and create Stream and WorkQueue with DLQ
        let mut framed = connect_client(ht_addr).await;
        let _ = send_auth(&mut framed, "admin-token-secret", 0, None, None).await;

        let create_stream = serde_json::to_vec(&serde_json::json!({
            "action": "create_queue",
            "name": "telemetry.stream",
            "queue_type": "multi_consumer",
            "partitions": 12,
        }))
        .unwrap();
        framed
            .send(AxonFrame::Standard(StandardFrame::new(
                StandardOpcode::Admin,
                1,
                Bytes::from(create_stream),
            )))
            .await
            .unwrap();
        let _ = framed.next().await.unwrap().unwrap();

        let create_wq = serde_json::to_vec(&serde_json::json!({
            "action": "create_queue",
            "name": "jobs.work",
            "queue_type": "single_consumer",
            "dlq": "jobs.dlq",
        }))
        .unwrap();
        framed
            .send(AxonFrame::Standard(StandardFrame::new(
                StandardOpcode::Admin,
                2,
                Bytes::from(create_wq),
            )))
            .await
            .unwrap();
        let _ = framed.next().await.unwrap().unwrap();

        // Verify /api/queues lists both queues
        let queues_json = http_req(http_addr, "GET", "/api/queues", None).await;
        assert!(queues_json.contains("telemetry.stream"));
        assert!(queues_json.contains("jobs.work"));

        // 4. Publish recurring BullMQ job with cron="@every 5s"
        let recurring_pub = serde_json::to_vec(&serde_json::json!({
            "queue": "jobs.work",
            "payload": { "job": "nightly-cleanup" },
            "job_id": "cron-job-101",
            "cron": "@every 5s",
        }))
        .unwrap();
        framed
            .send(AxonFrame::Standard(StandardFrame::new(
                StandardOpcode::Publish,
                3,
                Bytes::from(recurring_pub),
            )))
            .await
            .unwrap();
        let pub_ack = framed.next().await.unwrap().unwrap();
        assert!(matches!(pub_ack, AxonFrame::Standard(f) if f.opcode == StandardOpcode::PubAck));

        // 5. Test DLQ Replay and Purge via HTTP Admin Endpoints
        let dlq_pub = serde_json::to_vec(&serde_json::json!({
            "queue": "jobs.dlq",
            "payload": { "error": "dead-message-001" },
        }))
        .unwrap();
        framed
            .send(AxonFrame::Standard(StandardFrame::new(
                StandardOpcode::Publish,
                4,
                Bytes::from(dlq_pub),
            )))
            .await
            .unwrap();
        let _ = framed.next().await.unwrap().unwrap();

        // Replay DLQ from jobs.dlq into jobs.work
        let replay_body = serde_json::json!({
            "dlq_name": "jobs.dlq",
            "target_queue": "jobs.work",
            "limit": 10,
        })
        .to_string();
        let replay_res = http_req(http_addr, "POST", "/admin/dlq/replay", Some(&replay_body)).await;
        assert!(replay_res.starts_with("HTTP/1.1 200 OK"));
        assert!(replay_res.contains("Replayed 1 messages"));

        // Purge queue jobs.work
        let purge_body = serde_json::json!({
            "name": "jobs.work"
        })
        .to_string();
        let purge_res = http_req(http_addr, "POST", "/admin/dlq/purge", Some(&purge_body)).await;
        assert!(purge_res.starts_with("HTTP/1.1 200 OK"));
        assert!(purge_res.contains("Purged"));

        server.shutdown().await;
    });
}

#[test]
fn test_ae13_admin_endpoint_security_and_token_protection() {
    Runtime::new().unwrap().block_on(async {
        use std::net::SocketAddr;

        async fn send_raw_http(addr: SocketAddr, req: &str) -> String {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            stream.write_all(req.as_bytes()).await.unwrap();
            let mut response = String::new();
            read_to_string(&mut stream, &mut response).await.unwrap();
            response
        }

        // --- Part A: Server with admin_token configured ---
        let hub = MeshNetworkHub::new();
        let config = ServerConfig {
            node_id: 130,
            data_dir: unique_test_data_dir(130),
            cluster: ClusterConfig {
                secret: "test-cluster-secret-32-bytes-long".into(),
                peers: vec![],
                listen_addr: "127.0.0.1:93130".into(),
                shards: 360,
            },
            connectors: ConnectorsConfig {
                high_throughput: None,
                low_bandwidth: None,
                websocket: None,
                mqtt: None,
                http: Some(HttpMetricsConfig {
                    enabled: true,
                    listen_addr: "127.0.0.1:0".into(),
                    admin_token: Some("s3cr3t_t0k3n".into()),
                    tls: None,
                }),
                tls: None,
            },
            tenants: vec![],
            auth: AuthConfig::default(),
            acls: vec![],
            queues: vec![],
            auto_migrate: true,
        };

        let server = AxonServer::start(config, Some(hub)).await.unwrap();
        let http_addr = server.http_addr().unwrap();

        // 1. GET /admin/drain without token -> 401 Unauthorized
        let res = send_raw_http(
            http_addr,
            "GET /admin/drain HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(res.starts_with("HTTP/1.1 401 Unauthorized"));

        // 2. POST /admin/drain without token -> 401 Unauthorized
        let res = send_raw_http(
            http_addr,
            "POST /admin/drain HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(res.starts_with("HTTP/1.1 401 Unauthorized"));

        // 3. POST /admin/drain with invalid token -> 401 Unauthorized
        let res = send_raw_http(
            http_addr,
            "POST /admin/drain HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer wrong_token\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(res.starts_with("HTTP/1.1 401 Unauthorized"));

        // 4. GET /admin/drain with valid Bearer token -> 405 Method Not Allowed (POST required)
        let res = send_raw_http(
            http_addr,
            "GET /admin/drain HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer s3cr3t_t0k3n\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(res.starts_with("HTTP/1.1 405 Method Not Allowed"));
        assert!(res.contains("Allow: POST"));

        // 5. POST /admin/drain with valid X-Axon-Admin-Token header -> 200 OK & DRAINING_STARTED
        let res = send_raw_http(
            http_addr,
            "POST /admin/drain HTTP/1.1\r\nHost: localhost\r\nX-Axon-Admin-Token: s3cr3t_t0k3n\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(res.starts_with("HTTP/1.1 200 OK"));
        assert!(res.contains("DRAINING_STARTED"));

        server.shutdown().await;

        // --- Part B: Server without admin_token (local loopback allows admin POST) ---
        let hub2 = MeshNetworkHub::new();
        let config2 = ServerConfig {
            node_id: 131,
            data_dir: unique_test_data_dir(131),
            cluster: ClusterConfig {
                secret: "test-cluster-secret-32-bytes-long".into(),
                peers: vec![],
                listen_addr: "127.0.0.1:93131".into(),
                shards: 360,
            },
            connectors: ConnectorsConfig {
                high_throughput: None,
                low_bandwidth: None,
                websocket: None,
                mqtt: None,
                http: Some(HttpMetricsConfig {
                    enabled: true,
                    listen_addr: "127.0.0.1:0".into(),
                    admin_token: None,
                    tls: None,
                }),
                tls: None,
            },
            tenants: vec![],
            auth: AuthConfig::default(),
            acls: vec![],
            queues: vec![],
            auto_migrate: true,
        };

        let server2 = AxonServer::start(config2, Some(hub2)).await.unwrap();
        let http_addr2 = server2.http_addr().unwrap();

        // From loopback without token: GET is 405, POST is 200 OK
        let res_get = send_raw_http(
            http_addr2,
            "GET /admin/drain HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(res_get.starts_with("HTTP/1.1 405 Method Not Allowed"));

        let res_post = send_raw_http(
            http_addr2,
            "POST /admin/drain HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(res_post.starts_with("HTTP/1.1 200 OK"));
        assert!(res_post.contains("DRAINING_STARTED"));

        server2.shutdown().await;
    });
}

#[test]
fn test_ae14_in_process_auto_migration_on_startup() {
    Runtime::new().unwrap().block_on(async {
        let tmp = TempDir::new();
        let data_dir = tmp.path().to_path_buf();

        // 1. Create a legacy unversioned segment file (starts with WAL1 magic 0x57414C31 directly)
        let seg_path = data_dir.join("00000000000000000000.seg");
        let mut header = [0u8; 28];
        header[0..4].copy_from_slice(&0x5741_4C31u32.to_be_bytes()); // WAL1
        header[4..12].copy_from_slice(&0u64.to_be_bytes());
        header[12..20].copy_from_slice(&1700000000u64.to_be_bytes());
        let payload = b"legacy-persisted-payload";
        header[20..24].copy_from_slice(&(payload.len() as u32).to_be_bytes());

        let mut hasher = webergency_stack_core::codec::crc32::Hasher::new();
        hasher.update(&header[4..24]);
        hasher.update(payload);
        let crc = hasher.finalize();
        header[24..28].copy_from_slice(&crc.to_be_bytes());

        let mut file_bytes = Vec::new();
        file_bytes.extend_from_slice(&header);
        file_bytes.extend_from_slice(payload);
        std::fs::write(&seg_path, &file_bytes).unwrap();

        // Verify it starts with WAL1 before broker start
        let before_data = std::fs::read(&seg_path).unwrap();
        assert_eq!(&before_data[0..4], b"WAL1");

        // 2. Configure server with auto_migrate = true pointing to data_dir
        let hub = MeshNetworkHub::new();
        let config = ServerConfig {
            node_id: 140,
            data_dir: data_dir.to_str().unwrap().into(),
            cluster: ClusterConfig {
                secret: "test-cluster-secret-32-bytes-long".into(),
                peers: vec![],
                listen_addr: "127.0.0.1:93140".into(),
                shards: 360,
            },
            connectors: ConnectorsConfig {
                high_throughput: None,
                low_bandwidth: None,
                websocket: None,
                mqtt: None,
                http: Some(HttpMetricsConfig {
                    enabled: true,
                    listen_addr: "127.0.0.1:0".into(),
                    admin_token: None,
                    tls: None,
                }),
                tls: None,
            },
            tenants: vec![],
            auth: AuthConfig::default(),
            acls: vec![],
            queues: vec![],
            auto_migrate: true,
        };

        // 3. Start AxonServer: in-process migration should run automatically on boot
        let server = AxonServer::start(config, Some(hub)).await.unwrap();

        // 4. Verify segment file on disk was upgraded to SEG1 with format_version = 1
        let after_data = std::fs::read(&seg_path).unwrap();
        assert_eq!(&after_data[0..4], b"SEG1");
        assert_eq!(&after_data[4..6], &[0x00, 0x01]); // format_version = 1

        server.shutdown().await;
    });
}

#[test]
fn test_admin_rest_api_tenants_queues_roles() {
    Runtime::new().unwrap().block_on(async {
        let temp_dir = TempDir::new();
        let hub = MeshNetworkHub::new();
        let admin_token = "secret-admin-pass-12345";

        let config = ServerConfig {
            node_id: 150,
            data_dir: temp_dir.path().to_str().unwrap().into(),
            cluster: ClusterConfig {
                secret: "test-cluster-secret-32-bytes-long".into(),
                peers: vec![],
                listen_addr: "127.0.0.1:93150".into(),
                shards: 360,
            },
            connectors: ConnectorsConfig {
                high_throughput: None,
                low_bandwidth: None,
                websocket: None,
                mqtt: None,
                http: Some(HttpMetricsConfig {
                    enabled: true,
                    listen_addr: "127.0.0.1:0".into(),
                    admin_token: Some(admin_token.into()),
                    tls: None,
                }),
                tls: None,
            },
            tenants: vec![],
            auth: AuthConfig::default(),
            acls: vec![],
            queues: vec![],
            auto_migrate: false,
        };

        let server = AxonServer::start(config, Some(hub)).await.unwrap();
        let mut nodes = BTreeMap::new();
        nodes.insert(
            150,
            BasicNode {
                addr: "127.0.0.1:93150".into(),
            },
        );
        let _ = server.raft.initialize(nodes).await;
        sleep(Duration::from_millis(250)).await;

        let http_addr = server.http_addr().expect("HTTP server must be bound");

        async fn req(
            addr: std::net::SocketAddr,
            method: &str,
            path: &str,
            token: Option<&str>,
            body: Option<&str>,
        ) -> (u16, String) {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            let body_str = body.unwrap_or("");
            let mut text = format!(
                "{} {} HTTP/1.1\r\nHost: {}\r\nContent-Length: {}\r\nConnection: close\r\n",
                method,
                path,
                addr,
                body_str.len()
            );
            if let Some(tok) = token {
                text.push_str(&format!("Authorization: Bearer {}\r\n", tok));
            }
            if !body_str.is_empty() {
                text.push_str("Content-Type: application/json\r\n");
            }
            text.push_str("\r\n");
            text.push_str(body_str);

            stream.write_all(text.as_bytes()).await.unwrap();
            let mut buf = Vec::new();
            read_to_end(&mut stream, &mut buf).await.unwrap();
            let full = String::from_utf8_lossy(&buf).to_string();
            let status = full
                .lines()
                .next()
                .and_then(|l| l.split_whitespace().nth(1))
                .and_then(|s| s.parse::<u16>().ok())
                .unwrap_or(0);
            let b_start = full.find("\r\n\r\n").map(|i| i + 4).unwrap_or(full.len());
            (status, full[b_start..].to_string())
        }

        // 1. Verify unauthorized mutation without token returns 401
        let (status, _) = req(
            http_addr,
            "POST",
            "/admin/queues",
            None,
            Some(r#"{"name": "fail-queue"}"#),
        )
        .await;
        assert_eq!(status, 401);

        // 2. Create Queue via POST /admin/queues with admin_token
        let (status, resp) = req(
            http_addr,
            "POST",
            "/admin/queues",
            Some(admin_token),
            Some(r#"{"name": "orders-http", "queue_type": "work_queue"}"#),
        )
        .await;
        assert_eq!(status, 200, "Resp: {resp}");
        assert!(resp.contains("\"status\":\"ok\""));

        // 3. Verify queue is visible in GET /api/queues
        let (status, resp) = req(http_addr, "GET", "/api/queues", None, None).await;
        assert_eq!(status, 200);
        assert!(resp.contains("orders-http"));

        // 4. Set Tenant Quotas via POST /admin/tenants
        let (status, resp) = req(
            http_addr,
            "POST",
            "/admin/tenants",
            Some(admin_token),
            Some(r#"{"tenant_id": "tenant-corp", "max_connections": 77, "max_queues": 25}"#),
        )
        .await;
        assert_eq!(status, 200, "Resp: {resp}");
        assert!(resp.contains("\"status\":\"ok\""));

        // 5. Inspect Tenants via GET /api/tenants
        let (status, resp) = req(http_addr, "GET", "/api/tenants", None, None).await;
        assert_eq!(status, 200);
        assert!(resp.contains("tenant-corp"));

        // 6. Set ACL Role via POST /admin/roles
        let (status, resp) = req(
            http_addr,
            "POST",
            "/admin/roles",
            Some(admin_token),
            Some(
                r#"{"tenant_id": "tenant-corp", "role": "processor", "permissions": ["subscribe", "ack"], "pattern": "orders.*"}"#,
            ),
        )
        .await;
        assert_eq!(status, 200, "Resp: {resp}");
        assert!(resp.contains("\"status\":\"ok\""));

        // 7. Inspect ACLs via GET /api/roles
        let (status, resp) = req(http_addr, "GET", "/api/roles", None, None).await;
        assert_eq!(status, 200);
        assert!(resp.contains("processor"));
        assert!(resp.contains("orders.*"));

        // 8. Universal Action POST /admin/action
        let (status, resp) = req(
            http_addr,
            "POST",
            "/admin/action",
            Some(admin_token),
            Some(r#"{"action": "create_queue", "name": "events-stream", "queue_type": "stream", "partitions": 3}"#),
        )
        .await;
        assert_eq!(status, 200, "Resp: {resp}");
        assert!(resp.contains("\"status\":\"ok\""));

        // 9. Delete Queue via DELETE /admin/queues
        let (status, resp) = req(
            http_addr,
            "DELETE",
            "/admin/queues?name=orders-http",
            Some(admin_token),
            None,
        )
        .await;
        assert_eq!(status, 200, "Resp: {resp}");
        assert!(resp.contains("\"status\":\"ok\""));

        server.shutdown().await;
    });
}

#[test]
fn test_ae15_mqtt_v5_gateway_pubsub_topic_alias_and_retained() {
    Runtime::new().unwrap().block_on(async {
        use axon_server::config::MqttConfig;
        use webergency_stack_core::net::{
            MqttConnect, MqttPacket, MqttProperties, MqttPublish, MqttQoS, MqttSubscribe,
            MqttSubscription, MqttVersion,
        };

        let temp_dir = TempDir::new();
        let hub = MeshNetworkHub::new();

        let config = ServerConfig {
            node_id: 160,
            data_dir: temp_dir.path().to_str().unwrap().into(),
            cluster: ClusterConfig {
                secret: "test-cluster-secret-32-bytes-long".into(),
                peers: vec![],
                listen_addr: "127.0.0.1:93160".into(),
                shards: 360,
            },
            connectors: ConnectorsConfig {
                high_throughput: None,
                low_bandwidth: None,
                websocket: None,
                mqtt: Some(MqttConfig {
                    enabled: true,
                    listen_addr: "127.0.0.1:0".into(),
                    default_queue: "mqtt-telemetry".into(),
                    max_frame_size: 65536,
                    tls: None,
                }),
                http: None,
                tls: None,
            },
            tenants: vec![],
            auth: AuthConfig::default(),
            acls: vec![],
            queues: vec![],
            auto_migrate: true,
        };

        let server = AxonServer::start(config, Some(hub)).await.unwrap();
        let mqtt_addr = server.mqtt_addr().expect("MQTT listener must be bound");

        let mut stream = TcpStream::connect(mqtt_addr).await.unwrap();

        // 1. Send MQTT v5 CONNECT
        let connect = MqttPacket::Connect(MqttConnect {
            version: MqttVersion::V5,
            client_id: "esp32-gateway-1".into(),
            clean_start: false,
            keep_alive_secs: 30,
            username: None,
            password: None,
            properties: MqttProperties {
                session_expiry_interval: Some(60),
                ..Default::default()
            },
        });
        stream
            .write_all(&connect.encode(MqttVersion::V5))
            .await
            .unwrap();

        let mut buf = [0u8; 1024];
        let n = stream.read(&mut buf).await.unwrap();
        let (pkt, _, _) = MqttPacket::decode_frame(&buf[..n], MqttVersion::V5)
            .unwrap()
            .unwrap();
        match pkt {
            MqttPacket::ConnAck(ca) => {
                assert_eq!(ca.reason_code, 0);
                assert_eq!(ca.properties.topic_alias_maximum, Some(64));
            }
            other => panic!("Expected ConnAck, got {:?}", other),
        }

        // 2. SUBSCRIBE to "sensors/+/temp"
        let sub = MqttPacket::Subscribe(MqttSubscribe {
            packet_id: 10,
            properties: MqttProperties::default(),
            subscriptions: vec![MqttSubscription {
                topic_filter: "sensors/+/temp".into(),
                qos: MqttQoS::AtLeastOnce,
            }],
        });
        stream
            .write_all(&sub.encode(MqttVersion::V5))
            .await
            .unwrap();

        let n = stream.read(&mut buf).await.unwrap();
        let (suback, _, _) = MqttPacket::decode_frame(&buf[..n], MqttVersion::V5)
            .unwrap()
            .unwrap();
        assert!(matches!(suback, MqttPacket::SubAck(sa) if sa.packet_id == 10));

        // 3. PUBLISH with Topic Alias = 5 and QoS = 1
        let pub1 = MqttPacket::Publish(MqttPublish {
            dup: false,
            qos: MqttQoS::AtLeastOnce,
            retain: true,
            topic: "sensors/kitchen/temp".into(),
            packet_id: Some(21),
            properties: MqttProperties {
                topic_alias: Some(5),
                ..Default::default()
            },
            payload: b"23.4C".to_vec(),
        });
        stream
            .write_all(&pub1.encode(MqttVersion::V5))
            .await
            .unwrap();

        // Expect both PUBACK and the live subscribed PUBLISH delivery
        let mut got_puback = false;
        let mut got_delivery = false;
        let mut read_vec = Vec::new();
        while !got_puback || !got_delivery {
            let n = stream.read(&mut buf).await.unwrap();
            read_vec.extend_from_slice(&buf[..n]);
            while let Some((decoded, consumed, _)) =
                MqttPacket::decode_frame(&read_vec, MqttVersion::V5).unwrap()
            {
                read_vec.drain(..consumed);
                match decoded {
                    MqttPacket::PubAck(pa) if pa.packet_id == 21 => got_puback = true,
                    MqttPacket::Publish(p)
                        if p.topic == "sensors/kitchen/temp" && p.payload == b"23.4C" =>
                    {
                        got_delivery = true;
                    }
                    _ => {}
                }
            }
        }

        // 4. Subsequent PUBLISH with empty topic string and Topic Alias = 5!
        let pub2 = MqttPacket::Publish(MqttPublish {
            dup: false,
            qos: MqttQoS::AtMostOnce,
            retain: false,
            topic: String::new(),
            packet_id: None,
            properties: MqttProperties {
                topic_alias: Some(5),
                ..Default::default()
            },
            payload: b"24.1C".to_vec(),
        });
        stream
            .write_all(&pub2.encode(MqttVersion::V5))
            .await
            .unwrap();

        let n = stream.read(&mut buf).await.unwrap();
        let (deliv2, _, _) = MqttPacket::decode_frame(&buf[..n], MqttVersion::V5)
            .unwrap()
            .unwrap();
        match deliv2 {
            MqttPacket::Publish(p) => {
                assert_eq!(p.topic, "sensors/kitchen/temp");
                assert_eq!(p.payload, b"24.1C");
            }
            other => panic!("Expected alias-resolved Publish, got {:?}", other),
        }

        // 5. PINGREQ -> PINGRESP
        stream
            .write_all(&MqttPacket::PingReq.encode(MqttVersion::V5))
            .await
            .unwrap();
        let n = stream.read(&mut buf).await.unwrap();
        let (pingresp, _, _) = MqttPacket::decode_frame(&buf[..n], MqttVersion::V5)
            .unwrap()
            .unwrap();
        assert_eq!(pingresp, MqttPacket::PingResp);

        server.shutdown().await;
    });
}

#[test]
fn test_ae16_fine_grained_api_keys_users_and_super_roles() {
    Runtime::new().unwrap().block_on(async {
        let temp_dir = TempDir::new();
        let hub = MeshNetworkHub::new();
        let super_admin_token = "super-root-token-999";

        let config = ServerConfig {
            node_id: 160,
            data_dir: temp_dir.path().to_str().unwrap().into(),
            cluster: ClusterConfig {
                secret: "test-cluster-secret-32-bytes-long".into(),
                peers: vec![],
                listen_addr: "127.0.0.1:93160".into(),
                shards: 360,
            },
            connectors: ConnectorsConfig {
                high_throughput: None,
                low_bandwidth: None,
                websocket: None,
                mqtt: None,
                http: Some(HttpMetricsConfig {
                    enabled: true,
                    listen_addr: "127.0.0.1:0".into(),
                    admin_token: Some(super_admin_token.into()),
                    tls: None,
                }),
                tls: None,
            },
            tenants: vec![],
            auth: AuthConfig::default(),
            acls: vec![],
            queues: vec![],
            auto_migrate: false,
        };

        let server = AxonServer::start(config, Some(hub)).await.unwrap();
        let http_addr = server.http_addr().unwrap();
        sleep(Duration::from_millis(250)).await;

        async fn http_call(
            addr: std::net::SocketAddr,
            method: &str,
            path: &str,
            token: Option<&str>,
            body: Option<&str>,
        ) -> (u16, String) {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            let body_str = body.unwrap_or("");
            let auth_hdr = token
                .map(|t| format!("Authorization: Bearer {t}\r\n"))
                .unwrap_or_default();
            let raw = format!(
                "{method} {path} HTTP/1.1\r\nHost: localhost\r\n{auth_hdr}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body_str}",
                body_str.len()
            );
            stream.write_all(raw.as_bytes()).await.unwrap();
            let mut buf = Vec::new();
            read_to_end(&mut stream, &mut buf).await.unwrap();
            let full = String::from_utf8_lossy(&buf).to_string();
            let status = full
                .lines()
                .next()
                .and_then(|l| l.split_whitespace().nth(1))
                .and_then(|s| s.parse::<u16>().ok())
                .unwrap_or(0);
            let b_start = full.find("\r\n\r\n").map(|i| i + 4).unwrap_or(full.len());
            (status, full[b_start..].to_string())
        }

        async fn create_key(
            addr: std::net::SocketAddr,
            admin_tok: &str,
            name: &str,
            tenant: &str,
            role: &str,
        ) -> String {
            let body = serde_json::json!({
                "name": name,
                "tenant_id": tenant,
                "role": role,
            })
            .to_string();
            let (status, resp) =
                http_call(addr, "POST", "/api/apikeys", Some(admin_tok), Some(&body)).await;
            assert_eq!(status, 200, "Failed creating key {name}: {resp}");
            let v: serde_json::Value = serde_json::from_str(&resp).unwrap();
            v["api_key"].as_str().unwrap().to_string()
        }

        let key_metrics_a = create_key(
            http_addr,
            super_admin_token,
            "metrics-a",
            "tenant-a",
            "metrics_viewer",
        )
        .await;
        let key_creator_a = create_key(
            http_addr,
            super_admin_token,
            "creator-a",
            "tenant-a",
            "topic_creator",
        )
        .await;
        let key_deleter_a = create_key(
            http_addr,
            super_admin_token,
            "deleter-a",
            "tenant-a",
            "topic_deleter",
        )
        .await;
        let key_usermgr_a = create_key(
            http_addr,
            super_admin_token,
            "usermgr-a",
            "tenant-a",
            "user_manager",
        )
        .await;
        let key_admin_b = create_key(
            http_addr,
            super_admin_token,
            "admin-b",
            "tenant-b",
            "tenant_admin",
        )
        .await;
        let key_super_reader = create_key(
            http_addr,
            super_admin_token,
            "global-auditor",
            "*",
            "super_reader",
        )
        .await;

        // 1. Topic creator for tenant-a creates "orders" -> scoped to "tenant-a/orders"
        let (st, resp) = http_call(
            http_addr,
            "POST",
            "/api/queues",
            Some(&key_creator_a),
            Some(r#"{"name": "orders", "queue_type": "pubsub"}"#),
        )
        .await;
        assert_eq!(st, 200, "creator-a create queue failed: {resp}");

        // Topic creator CANNOT delete queues
        let (st, _) = http_call(
            http_addr,
            "DELETE",
            "/api/queues?name=orders",
            Some(&key_creator_a),
            None,
        )
        .await;
        assert_eq!(st, 403);

        // Topic creator for tenant-a CANNOT create a queue in tenant-b
        let (st, _) = http_call(
            http_addr,
            "POST",
            "/api/queues",
            Some(&key_creator_a),
            Some(r#"{"name": "tenant-b/illicit", "queue_type": "pubsub"}"#),
        )
        .await;
        assert_eq!(st, 403);

        // 2. Tenant-B admin creates "payments" -> scoped to "tenant-b/payments"
        let (st, _) = http_call(
            http_addr,
            "POST",
            "/api/queues",
            Some(&key_admin_b),
            Some(r#"{"name": "payments", "queue_type": "work_queue"}"#),
        )
        .await;
        assert_eq!(st, 200);

        // Tenant-B admin only sees tenant-b queues in GET /api/queues
        let (st, resp) =
            http_call(http_addr, "GET", "/api/queues", Some(&key_admin_b), None).await;
        assert_eq!(st, 200);
        assert!(resp.contains("tenant-b/payments"));
        assert!(!resp.contains("tenant-a/orders"));

        // 3. Metrics-only key for tenant-a CAN read /metrics (filtered to tenant-a), CANNOT read /api/queues or create queues
        let (st, resp) =
            http_call(http_addr, "GET", "/metrics", Some(&key_metrics_a), None).await;
        assert_eq!(st, 200);
        assert!(resp.contains("tenant-a/orders"));
        assert!(!resp.contains("tenant-b/payments"));

        let (st, _) = http_call(http_addr, "GET", "/api/queues", Some(&key_metrics_a), None).await;
        assert_eq!(st, 403);

        let (st, _) = http_call(
            http_addr,
            "POST",
            "/api/queues",
            Some(&key_metrics_a),
            Some(r#"{"name": "hack"}"#),
        )
        .await;
        assert_eq!(st, 403);

        // 4. Super-Reader CAN read all tenants' queues and metrics, CANNOT mutate queues or users
        let (st, resp) =
            http_call(http_addr, "GET", "/api/queues", Some(&key_super_reader), None).await;
        assert_eq!(st, 200);
        assert!(resp.contains("tenant-a/orders"));
        assert!(resp.contains("tenant-b/payments"));

        let (st, resp) =
            http_call(http_addr, "GET", "/metrics", Some(&key_super_reader), None).await;
        assert_eq!(st, 200);
        assert!(resp.contains("tenant-a/orders"));
        assert!(resp.contains("tenant-b/payments"));

        let (st, _) = http_call(
            http_addr,
            "POST",
            "/api/queues",
            Some(&key_super_reader),
            Some(r#"{"name": "audit-write"}"#),
        )
        .await;
        assert_eq!(st, 403);

        // 5. Tenant-A User Manager can create users & API keys for tenant-a, but CANNOT escalate to super_admin or manage tenant-b
        let (st, _) = http_call(
            http_addr,
            "POST",
            "/api/users",
            Some(&key_usermgr_a),
            Some(r#"{"name": "alice", "password": "secret-password", "tenant_id": "tenant-a", "role": "topic_creator"}"#),
        )
        .await;
        assert_eq!(st, 200);

        // Alice can authenticate using "alice:secret-password" as Bearer token and create a topic in tenant-a!
        let (st, _) = http_call(
            http_addr,
            "POST",
            "/api/queues",
            Some("alice:secret-password"),
            Some(r#"{"name": "alice-events", "queue_type": "pubsub"}"#),
        )
        .await;
        assert_eq!(st, 200);

        // User manager for tenant-a CANNOT create user in tenant-b
        let (st, _) = http_call(
            http_addr,
            "POST",
            "/api/users",
            Some(&key_usermgr_a),
            Some(r#"{"name": "bob", "password": "pwd", "tenant_id": "tenant-b", "role": "readonly"}"#),
        )
        .await;
        assert_eq!(st, 403);

        // User manager for tenant-a CANNOT create a super_admin or tenant_admin key
        let (st, _) = http_call(
            http_addr,
            "POST",
            "/api/apikeys",
            Some(&key_usermgr_a),
            Some(r#"{"name": "escalate", "tenant_id": "tenant-a", "role": "super_admin"}"#),
        )
        .await;
        assert_eq!(st, 403);

        let (st, _) = http_call(
            http_addr,
            "POST",
            "/api/apikeys",
            Some(&key_usermgr_a),
            Some(r#"{"name": "escalate-ta", "tenant_id": "tenant-a", "role": "tenant_admin"}"#),
        )
        .await;
        assert_eq!(st, 403);

        // 6. Topic deleter for tenant-a CAN delete "tenant-a/orders", CANNOT delete "tenant-b/payments"
        let (st, _) = http_call(
            http_addr,
            "DELETE",
            "/api/queues?name=tenant-b/payments",
            Some(&key_deleter_a),
            None,
        )
        .await;
        assert_eq!(st, 403);

        let (st, _) = http_call(
            http_addr,
            "DELETE",
            "/api/queues?name=orders",
            Some(&key_deleter_a),
            None,
        )
        .await;
        assert_eq!(st, 200);

        server.shutdown().await;
    });
}

#[test]
fn test_ae17_cold_restart_preserves_queues_messages_streams_and_rbac() {
    Runtime::new().unwrap().block_on(async {
        use std::net::SocketAddr;

        async fn http_call(
            addr: SocketAddr,
            method: &str,
            path: &str,
            bearer: Option<&str>,
            body: Option<&str>,
        ) -> (u16, String) {
            let mut s = TcpStream::connect(addr).await.unwrap();
            let auth_hdr = bearer
                .map(|t| format!("Authorization: Bearer {}\r\n", t))
                .unwrap_or_default();
            let body_str = body.unwrap_or("");
            let req = format!(
                "{} {} HTTP/1.1\r\nHost: localhost\r\n{}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                method,
                path,
                auth_hdr,
                body_str.len(),
                body_str
            );
            s.write_all(req.as_bytes()).await.unwrap();
            let mut resp = String::new();
            read_to_string(&mut s, &mut resp).await.unwrap();
            let status = resp
                .lines()
                .next()
                .and_then(|l| l.split_whitespace().nth(1))
                .and_then(|c| c.parse::<u16>().ok())
                .unwrap_or(0);
            let resp_body = resp.split("\r\n\r\n").nth(1).unwrap_or("").to_string();
            (status, resp_body)
        }

        let temp_dir = TempDir::new();
        let make_config = || ServerConfig {
            node_id: 170,
            data_dir: temp_dir.path().to_str().unwrap().into(),
            cluster: ClusterConfig {
                secret: "test-cluster-secret-32-bytes-long".into(),
                peers: vec![],
                listen_addr: "127.0.0.1:0".into(),
                shards: 360,
            },
            connectors: ConnectorsConfig {
                high_throughput: Some(HighThroughputConfig {
                    enabled: true,
                    listen_addr: "127.0.0.1:0".into(),
                    max_frame_size: 1048576,
                    batch_enabled: true,
                    pipelining_enabled: true,
                    auth_timeout_ms: 5000,
                    tls: None,
                }),
                low_bandwidth: None,
                websocket: None,
                mqtt: None,
                http: Some(HttpMetricsConfig {
                    enabled: true,
                    listen_addr: "127.0.0.1:0".into(),
                    admin_token: Some("master-admin-token".into()),
                    tls: None,
                }),
                tls: None,
            },
            tenants: vec![],
            auth: AuthConfig {
                providers: vec![AuthProviderConfig {
                    provider_type: "api_token".into(),
                    tokens: Some(vec![TokenEntryConfig::new(
                        "admin-token-secret",
                        "admin",
                        "admin-operator",
                    )]),
                    algorithm: None,
                    secret: None,
                    issuer: None,
                }],
            },
            acls: vec![AclConfig::new(
                "admin",
                vec!["admin".into(), "publish".into(), "consume".into()],
                "*",
            )],
            queues: vec![QueueConfigEntry {
                name: "static.stream".into(),
                queue_type: "multi_consumer".into(),
                storage_tier: "memory".into(),
                max_messages: 50000,
                max_bytes: 67108864,
                overflow_policy: "reject-publish".into(),
                lease_timeout_ms: None,
                max_retries: None,
                dlq: None,
                retention_hours: None,
                ack_mode: Some("quorum".into()),
            }],
            auto_migrate: true,
        };

        // --- Phase 1: Start Server #1, create queues, publish messages, create dynamic API key ---
        let server1 = AxonServer::start(make_config(), Some(MeshNetworkHub::new()))
            .await
            .unwrap();
        sleep(Duration::from_millis(80)).await;

        let ht_addr1 = server1.ht_addr().unwrap();
        let http_addr1 = server1.http_addr().unwrap();

        // 1a. Create dynamic API key for tenant-a via HTTP
        let (st, body) = http_call(
            http_addr1,
            "POST",
            "/api/apikeys",
            Some("master-admin-token"),
            Some(r#"{"name": "durable-key", "tenant_id": "tenant-a", "role": "tenant_admin"}"#),
        )
        .await;
        assert_eq!(st, 200);
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        let durable_api_key = v["api_key"].as_str().unwrap().to_string();

        // 1b. Create a dynamic work queue ("durable.jobs") and stream ("durable.events") via TCP
        let mut client1 = connect_client(ht_addr1).await;
        let _ = send_auth(&mut client1, "admin-token-secret", 0, None, None).await;

        for (cid, qname, qtype) in [
            (1u32, "durable.jobs", "single_consumer"),
            (2u32, "durable.events", "multi_consumer"),
        ] {
            let create_req = serde_json::to_vec(&serde_json::json!({
                "action": "create_queue",
                "name": qname,
                "queue_type": qtype,
            }))
            .unwrap();
            client1
                .send(AxonFrame::Standard(StandardFrame::new(
                    StandardOpcode::Admin,
                    cid,
                    Bytes::from(create_req),
                )))
                .await
                .unwrap();
            let resp = client1.next().await.unwrap().unwrap();
            assert!(matches!(resp, AxonFrame::Standard(f) if f.opcode == StandardOpcode::AdminOk));
        }

        // 1c. Publish messages to durable.jobs, durable.events, and static.stream
        for (cid, qname, msg) in [
            (3u32, "durable.jobs", b"work-job-payload-1" as &[u8]),
            (4u32, "durable.events", b"stream-event-payload-1" as &[u8]),
            (5u32, "static.stream", b"static-stream-payload-1" as &[u8]),
        ] {
            let pub_resp = send_publish(&mut client1, cid, qname, "", msg, false).await;
            assert!(
                matches!(pub_resp, AxonFrame::Standard(f) if f.opcode == StandardOpcode::PubAck)
            );
        }

        // Shut down Server #1
        drop(client1);
        server1.shutdown().await;

        // --- Phase 2: Cold-Restart Server #2 on the SAME data_dir ---
        let server2 = AxonServer::start(make_config(), Some(MeshNetworkHub::new()))
            .await
            .unwrap();
        sleep(Duration::from_millis(80)).await;

        let ht_addr2 = server2.ht_addr().unwrap();
        let http_addr2 = server2.http_addr().unwrap();

        // 2a. Verify dynamically created API key still works after cold restart
        let (st, body) = http_call(
            http_addr2,
            "GET",
            "/api/apikeys",
            Some(&durable_api_key),
            None,
        )
        .await;
        assert_eq!(
            st, 200,
            "Dynamic API key must survive cold restart: {}",
            body
        );
        assert!(body.contains("durable-key"));

        // 2b. Verify all queues and their message counts survived cold restart
        let (st, queues_body) = http_call(
            http_addr2,
            "GET",
            "/api/queues",
            Some("master-admin-token"),
            None,
        )
        .await;
        assert_eq!(st, 200);
        assert!(
            queues_body.contains("durable.jobs"),
            "durable.jobs missing: {}",
            queues_body
        );
        assert!(
            queues_body.contains("durable.events"),
            "durable.events missing: {}",
            queues_body
        );
        assert!(
            queues_body.contains("static.stream"),
            "static.stream missing: {}",
            queues_body
        );

        // 2c. Subscribe to "durable.jobs" on Server #2 and verify persisted message is delivered
        let mut client2 = connect_client(ht_addr2).await;
        let _ = send_auth(&mut client2, "admin-token-secret", 0, None, None).await;

        let sub_resp = send_subscribe(&mut client2, 10, "durable.jobs", "").await;
        assert!(matches!(sub_resp, AxonFrame::Standard(f) if f.opcode == StandardOpcode::SubAck));

        let lease_resp = client2.next().await.unwrap().unwrap();
        match lease_resp {
            AxonFrame::Standard(f) => {
                assert_eq!(f.opcode, StandardOpcode::Deliver);
                let body_str = String::from_utf8_lossy(&f.payload);
                assert!(
                    body_str.contains("work-job-payload-1"),
                    "Expected work-job-payload-1 after cold restart, got: {}",
                    body_str
                );
            }
            other => panic!("Expected Deliver frame, got: {:?}", other),
        }

        // 2d. Also test WAL-only crash recovery (delete snapshot.json so Server #3 must replay raft.log!)
        drop(client2);
        server2.shutdown().await;
        let _ = std::fs::remove_file(temp_dir.path().join("raft").join("snapshot.json"));
        let _ = std::fs::remove_file(temp_dir.path().join("raft").join("snapshot_meta.json"));

        let server3 = AxonServer::start(make_config(), Some(MeshNetworkHub::new()))
            .await
            .unwrap();
        sleep(Duration::from_millis(80)).await;
        let http_addr3 = server3.http_addr().unwrap();

        let (st, queues_body3) = http_call(
            http_addr3,
            "GET",
            "/api/queues",
            Some(&durable_api_key),
            None,
        )
        .await;
        assert_eq!(
            st, 200,
            "WAL-only recovery failed auth with dynamic API key: {}",
            queues_body3
        );

        let (st, all_queues3) = http_call(
            http_addr3,
            "GET",
            "/api/queues",
            Some("master-admin-token"),
            None,
        )
        .await;
        assert_eq!(st, 200);
        assert!(all_queues3.contains("durable.jobs"));
        assert!(all_queues3.contains("durable.events"));
        assert!(all_queues3.contains("static.stream"));

        server3.shutdown().await;
    });
}

#[test]
fn test_pid_file_lock_multi_node_isolation_and_duplicate_data_dir_rejection() {
    Runtime::new().unwrap().block_on(async {
        let dir1 = TempDir::new();
        let dir2 = TempDir::new();
        let hub = MeshNetworkHub::new();

        let make_cfg =
            |node_id: u64, data_dir: &std::path::Path, port: u16, peers: Vec<PeerConfig>| {
                ServerConfig {
                    node_id,
                    data_dir: data_dir.to_str().unwrap().to_string(),
                    cluster: ClusterConfig {
                        secret: "test-cluster-secret-32-bytes-long".into(),
                        peers,
                        listen_addr: format!("127.0.0.1:{port}"),
                        shards: 360,
                    },
                    connectors: ConnectorsConfig {
                        high_throughput: None,
                        low_bandwidth: None,
                        websocket: None,
                        mqtt: None,
                        http: None,
                        tls: None,
                    },
                    tenants: vec![],
                    auth: AuthConfig::default(),
                    acls: vec![],
                    queues: vec![],
                    auto_migrate: false,
                }
            };

        let s1 = AxonServer::start(
            make_cfg(
                901,
                dir1.path(),
                0,
                vec![PeerConfig {
                    node_id: 902,
                    addr: "127.0.0.1:94902".into(),
                }],
            ),
            Some(hub.clone()),
        )
        .await
        .expect("node 901 must start cleanly with its own data_dir PidFileLock");

        let s2 = AxonServer::start(
            make_cfg(
                902,
                dir2.path(),
                0,
                vec![PeerConfig {
                    node_id: 901,
                    addr: "127.0.0.1:94901".into(),
                }],
            ),
            Some(hub.clone()),
        )
        .await
        .expect("node 902 must start concurrently with its own data_dir PidFileLock");

        assert!(dir1.path().join("axon-server.pid").exists());
        assert!(dir2.path().join("axon-server.pid").exists());

        // Attempting to start a second server on dir1 while s1 is alive MUST fail fast!
        let dup_res =
            AxonServer::start(make_cfg(903, dir1.path(), 0, vec![]), Some(hub.clone())).await;
        match dup_res {
            Ok(_) => {
                panic!("Duplicate AxonServer on active data_dir must be rejected by PidFileLock")
            }
            Err(err) => {
                let msg = err.to_string();
                assert!(
                    msg.contains("PID file lock") || msg.contains("axon-server.pid"),
                    "Expected PID lock error, got: {msg}"
                );
            }
        }

        s1.shutdown().await;
        s2.shutdown().await;

        // After s1 shuts down and releases its PidFileLock, restarting on dir1 succeeds!
        let s1_restarted = AxonServer::start(make_cfg(901, dir1.path(), 0, vec![]), Some(hub))
            .await
            .expect("Restarting AxonServer after clean shutdown must re-acquire PidFileLock");
        s1_restarted.shutdown().await;
    });
}

#[test]
fn test_https_management_surface_and_control_plane_client_roundtrip() {
    Runtime::new().unwrap().block_on(async {
        use webergency_stack_core::codec::ConfigValue;
        use webergency_stack_core::net::http::ControlPlaneClient;
        use webergency_stack_core::net::tls::TlsClientConfig;
        use webergency_stack_core::rt::spawn_blocking;
        use webergency_stack_core::security::crypto::ed25519::Ed25519Keypair;
        use webergency_stack_core::security::crypto::x509::{
            RootCertStore, generate_ca_signed_ed25519_cert, generate_self_signed_ed25519_cert,
            keypair_to_pkcs8_pem,
        };

        let tmp = TempDir::new();
        let ca_key = Ed25519Keypair::generate().unwrap();
        let (_ca_der, ca_pem) =
            generate_self_signed_ed25519_cert("Axon HTTPS Test Root CA", &[], &ca_key);
        let srv_key = Ed25519Keypair::generate().unwrap();
        let (_srv_der, srv_pem) = generate_ca_signed_ed25519_cert(
            "localhost",
            &["localhost", "127.0.0.1"],
            false,
            "Axon HTTPS Test Root CA",
            &srv_key,
            &ca_key,
        );

        let cert_path = tmp.path().join("https-server.crt");
        let key_path = tmp.path().join("https-server.key");
        std::fs::write(&cert_path, &srv_pem).unwrap();
        std::fs::write(&key_path, keypair_to_pkcs8_pem(&srv_key)).unwrap();

        let admin_tok = "https-admin-secret-token";
        let config = ServerConfig {
            node_id: 910,
            data_dir: tmp.path().join("data").to_str().unwrap().into(),
            cluster: ClusterConfig {
                secret: "test-cluster-secret-32-bytes-long".into(),
                peers: vec![],
                listen_addr: "127.0.0.1:0".into(),
                shards: 360,
            },
            connectors: ConnectorsConfig {
                high_throughput: None,
                low_bandwidth: None,
                websocket: None,
                mqtt: None,
                http: Some(HttpMetricsConfig {
                    enabled: true,
                    listen_addr: "127.0.0.1:0".into(),
                    admin_token: Some(admin_tok.into()),
                    tls: Some(TlsConfig {
                        enabled: true,
                        cert_path: cert_path.to_str().unwrap().into(),
                        key_path: key_path.to_str().unwrap().into(),
                        ca_cert_path: None,
                        require_client_cert: false,
                    }),
                }),
                tls: None,
            },
            tenants: vec![],
            auth: AuthConfig::default(),
            acls: vec![],
            queues: vec![],
            auto_migrate: false,
        };

        let server = AxonServer::start(config, Some(MeshNetworkHub::new()))
            .await
            .expect("HTTPS AxonServer must start cleanly");
        sleep(Duration::from_millis(120)).await;

        let https_addr = server.http_addr().expect("HTTPS listener bound");
        let base_url = format!("https://localhost:{}", https_addr.port());

        let mut roots = RootCertStore::new();
        roots.add_pem_bundle(&ca_pem).unwrap();
        let tls_cfg = TlsClientConfig::with_root_store(roots);

        let cp = ControlPlaneClient::new(&base_url, Some(admin_tok))
            .with_tls_config(tls_cfg)
            .with_header("X-Axon-Admin-Token", admin_tok)
            .with_timeout(Duration::from_secs(5));

        spawn_blocking(move || {
            let ready = cp.get_text("/readyz").expect("GET /readyz over HTTPS");
            assert_eq!(ready.trim(), "READY");

            let create_req = webergency_stack_core::json!({
                "name": "https.orders",
                "queue_type": "work_queue"
            });
            let created: ConfigValue = cp
                .post_json("/api/queues", &create_req)
                .expect("POST /api/queues over HTTPS");
            assert_eq!(created["status"].as_str(), Some("ok"));

            let queues: ConfigValue = cp
                .get_json("/api/queues")
                .expect("GET /api/queues over HTTPS");
            let queues_str = webergency_stack_core::codec::json::to_string(&queues);
            assert!(queues_str.contains("https.orders"), "queues={queues_str}");

            let metrics = cp.get_text("/metrics").expect("GET /metrics over HTTPS");
            assert!(metrics.contains("axon_raft_node_id 910"));
            assert!(metrics.contains("https.orders"));

            // GET /admin/drain with valid auth -> 405 Method Not Allowed + Allow: POST
            let get_drain = cp
                .request_raw("GET", "/admin/drain", None)
                .expect("GET /admin/drain raw over HTTPS");
            assert_eq!(get_drain.status_code, 405);
            let has_allow_post = get_drain
                .headers
                .iter()
                .any(|(k, v)| k.eq_ignore_ascii_case("allow") && v.contains("POST"));
            assert!(
                has_allow_post,
                "Expected Allow: POST header on 405 response"
            );

            // POST /admin/drain -> 200 OK DRAINING_STARTED, followed by 503 DRAINING on /readyz
            let post_drain = cp
                .request_raw("POST", "/admin/drain", None)
                .expect("POST /admin/drain over HTTPS");
            assert_eq!(post_drain.status_code, 200);
            assert!(String::from_utf8_lossy(&post_drain.body).contains("DRAINING_STARTED"));

            let ready_after = cp
                .request_raw("GET", "/readyz", None)
                .expect("GET /readyz after drain");
            assert_eq!(ready_after.status_code, 503);
            assert_eq!(
                String::from_utf8_lossy(&ready_after.body).trim(),
                "DRAINING"
            );
        })
        .await
        .unwrap();

        server.shutdown().await;
    });
}

#[test]
fn test_unset_admin_token_connect_info_loopback_and_413_body_limit() {
    Runtime::new().unwrap().block_on(async {
        use axon_server::http_routes::{AxonHttpState, build_http_router};
        use std::net::SocketAddr;
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;
        use webergency_stack_core::net::http::web::headers::HeaderValue;
        use webergency_stack_core::net::http::web::request::{Method, Request, Uri};
        use webergency_stack_core::net::http::web::status::StatusCode;

        let tmp = TempDir::new();
        let config = ServerConfig {
            node_id: 920,
            data_dir: tmp.path().to_str().unwrap().into(),
            cluster: ClusterConfig {
                secret: "test-cluster-secret-32-bytes-long".into(),
                peers: vec![],
                listen_addr: "127.0.0.1:0".into(),
                shards: 360,
            },
            connectors: ConnectorsConfig {
                high_throughput: None,
                low_bandwidth: None,
                websocket: None,
                mqtt: None,
                http: Some(HttpMetricsConfig {
                    enabled: true,
                    listen_addr: "127.0.0.1:0".into(),
                    admin_token: None,
                    tls: None,
                }),
                tls: None,
            },
            tenants: vec![],
            auth: AuthConfig::default(),
            acls: vec![],
            queues: vec![],
            auto_migrate: false,
        };

        let server = AxonServer::start(config, Some(MeshNetworkHub::new()))
            .await
            .unwrap();
        sleep(Duration::from_millis(100)).await;

        let router = build_http_router(AxonHttpState {
            raft: server.raft.clone(),
            state_machine: server.state_machine.clone(),
            start_time: Instant::now(),
            is_draining: Arc::new(AtomicBool::new(false)),
            admin_token: None,
            auth_provider: None,
        });

        // 1. Simulated loopback ConnectInfo (127.0.0.1:5000) without token -> 200 OK
        let mut req_loopback = Request::new(Method::POST, Uri::new("/admin/queues"))
            .with_connect_info("127.0.0.1:5000".parse::<SocketAddr>().unwrap());
        req_loopback.body = br#"{"name":"local.only","queue_type":"pubsub"}"#.to_vec();
        let resp_ok = router.dispatch(req_loopback).await;
        assert_eq!(resp_ok.status, StatusCode::OK);

        // 2. Simulated non-loopback ConnectInfo (10.0.0.8:5000) without token -> 403 Forbidden
        let mut req_remote = Request::new(Method::POST, Uri::new("/admin/queues"))
            .with_connect_info("10.0.0.8:5000".parse::<SocketAddr>().unwrap());
        req_remote.body = br#"{"name":"remote.blocked","queue_type":"pubsub"}"#.to_vec();
        let resp_forbidden = router.dispatch(req_remote).await;
        assert_eq!(resp_forbidden.status, StatusCode::FORBIDDEN);

        // 3. Loopback peer carrying X-Forwarded-For proxy header -> 403 Forbidden
        let mut req_proxied = Request::new(Method::POST, Uri::new("/admin/queues"))
            .with_connect_info("127.0.0.1:5000".parse::<SocketAddr>().unwrap());
        req_proxied
            .headers_mut()
            .insert("X-Forwarded-For", HeaderValue::new("10.0.0.8"));
        req_proxied.body = br#"{"name":"proxied.blocked"}"#.to_vec();
        let resp_proxied = router.dispatch(req_proxied).await;
        assert_eq!(resp_proxied.status, StatusCode::FORBIDDEN);

        // 4. Oversized Content-Length (> 8 MiB WebServerConfig cap) rejected on live socket with 413!
        let http_addr = server.http_addr().unwrap();
        let mut stream = TcpStream::connect(http_addr).await.unwrap();
        let oversized_headers = "POST /admin/queues HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 20000000\r\nConnection: close\r\n\r\n";
        stream.write_all(oversized_headers.as_bytes()).await.unwrap();
        let mut raw_resp = String::new();
        read_to_string(&mut stream, &mut raw_resp).await.unwrap();
        assert!(
            raw_resp.starts_with("HTTP/1.1 413"),
            "Expected 413 Payload Too Large, got: {raw_resp}"
        );

        server.shutdown().await;
    });
}

#[test]
fn test_http_routes_reject_aegis_bearer_tokens() {
    Runtime::new().unwrap().block_on(async {
        use axon_engine::AuthProvider;
        use axon_server::http_routes::{AxonHttpState, build_http_router};
        use std::net::SocketAddr;
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;
        use webergency_stack_core::net::http::web::headers::HeaderValue;
        use webergency_stack_core::net::http::web::request::{Method, Request, Uri};
        use webergency_stack_core::net::http::web::status::StatusCode;
        use webergency_stack_core::security::Ed25519Keypair;
        use webergency_stack_core::security::auth::{AegisBlock, AegisToken, ClaimValue};

        let tmp = TempDir::new();
        let config = ServerConfig {
            node_id: 921,
            data_dir: tmp.path().to_str().unwrap().into(),
            cluster: ClusterConfig {
                secret: "test-cluster-secret-32-bytes-long".into(),
                peers: vec![],
                listen_addr: "127.0.0.1:0".into(),
                shards: 360,
            },
            connectors: ConnectorsConfig {
                high_throughput: None,
                low_bandwidth: None,
                websocket: None,
                mqtt: None,
                http: None,
                tls: None,
            },
            tenants: vec![],
            auth: AuthConfig::default(),
            acls: vec![],
            queues: vec![],
            auto_migrate: false,
        };

        let server = AxonServer::start(config, Some(MeshNetworkHub::new()))
            .await
            .unwrap();
        sleep(Duration::from_millis(80)).await;

        let root_kp = Ed25519Keypair::generate().unwrap();
        let mut auth_provider = AuthProvider::new();
        auth_provider
            .register_aegis_root_key_hex("root", &root_kp.public_key_hex())
            .unwrap();
        auth_provider.add_static_token(
            "tenant-op-tok",
            axon_engine::AuthIdentity::new_tenant("acme", "op", vec!["tenant_admin".into()]),
        );
        let aegis_tok = AegisToken::create_with_options(
            "aegis",
            "root",
            &root_kp,
            AegisBlock::builder()
                .id("http-denied")
                .claim("roles", ClaimValue::StringList(vec!["super_admin".into()]))
                .allow("*", "**", ["*"])
                .build()
                .unwrap(),
            true,
        )
        .unwrap()
        .to_string();

        let router = build_http_router(AxonHttpState {
            raft: server.raft.clone(),
            state_machine: server.state_machine.clone(),
            start_time: Instant::now(),
            is_draining: Arc::new(AtomicBool::new(false)),
            admin_token: Some(Arc::from("secret-admin")),
            auth_provider: Some(Arc::new(auth_provider)),
        });

        let mut req = Request::new(Method::GET, Uri::new("/api/cluster"))
            .with_connect_info("10.0.0.8:5000".parse::<SocketAddr>().unwrap());
        req.headers_mut().insert(
            "Authorization",
            HeaderValue::new(&format!("Bearer {aegis_tok}")),
        );
        let resp = router.dispatch(req).await;
        assert_eq!(resp.status, StatusCode::UNAUTHORIZED);
        let body = String::from_utf8_lossy(&resp.body.into_bytes().await.unwrap()).into_owned();
        assert!(
            body.contains("Aegis tokens are not supported on HTTP routes"),
            "unexpected 401 body: {body}"
        );

        // Path normalization must prevent //admin/drain from bypassing auth or SuperAdmin checks
        let unauth_drain = Request::new(Method::POST, Uri::new("//admin/drain"))
            .with_connect_info("10.0.0.8:5000".parse::<SocketAddr>().unwrap());
        let unauth_resp = router.dispatch(unauth_drain).await;
        assert_eq!(unauth_resp.status, StatusCode::UNAUTHORIZED);

        let mut non_super_drain = Request::new(Method::POST, Uri::new("//admin/drain"))
            .with_connect_info("10.0.0.8:5000".parse::<SocketAddr>().unwrap());
        non_super_drain
            .headers_mut()
            .insert("Authorization", HeaderValue::new("Bearer tenant-op-tok"));
        let non_super_resp = router.dispatch(non_super_drain).await;
        assert_eq!(non_super_resp.status, StatusCode::FORBIDDEN);

        let mut aegis_drain = Request::new(Method::POST, Uri::new("//admin/drain"))
            .with_connect_info("10.0.0.8:5000".parse::<SocketAddr>().unwrap());
        aegis_drain.headers_mut().insert(
            "Authorization",
            HeaderValue::new(&format!("Bearer {aegis_tok}")),
        );
        let aegis_drain_resp = router.dispatch(aegis_drain).await;
        assert_eq!(aegis_drain_resp.status, StatusCode::UNAUTHORIZED);

        server.shutdown().await;
    });
}

#[test]
fn test_e2e_binary_fetch_offset_batch_wire_compactness() {
    Runtime::new().unwrap().block_on(async {
        let server = create_test_server(1, vec![], MeshNetworkHub::new()).await;
        sleep(Duration::from_millis(120)).await;

        let mut client = connect_client(server.ht_addr().unwrap()).await;
        let _ = send_auth(&mut client, "admin-token-secret", 0, None, None).await;

        // 1. PublishBatch 100 x 1 KiB binary items to orders.stream
        let items: Vec<Vec<u8>> = (0..100u8).map(|i| vec![i.wrapping_mul(19); 1024]).collect();
        let batch_payload = axon_protocol::encode_publish_batch("orders.stream", "", &items);
        let batch_frame = StandardFrame::new(StandardOpcode::Publish, 10, batch_payload)
            .with_flags(axon_protocol::FrameFlags {
                batch: true,
                ack_quorum: true,
                ..Default::default()
            });
        client.send(AxonFrame::Standard(batch_frame)).await.unwrap();

        let pub_ack = client.next().await.unwrap().unwrap();
        match pub_ack {
            AxonFrame::Standard(f) => assert_eq!(f.opcode, StandardOpcode::PubAck),
            other => panic!("Expected PubAck, got: {:?}", other),
        }

        // 2. FetchOffset 100 x 1 KiB via binary request and assert exact compact binary FetchResp
        let fetch_req =
            axon_protocol::encode_fetch_offset_request("orders.stream", "bench-cg", 0, 100, 0);
        client
            .send(AxonFrame::Standard(StandardFrame::new(
                StandardOpcode::FetchOffset,
                11,
                fetch_req,
            )))
            .await
            .unwrap();

        let fetch_resp = client.next().await.unwrap().unwrap();
        match fetch_resp {
            AxonFrame::Standard(f) => {
                assert_eq!(f.opcode, StandardOpcode::FetchResp);
                // 4 B header + 100 * (22 B fixed record header + 1024 B raw payload) = 104,604 B (1.0215x)
                assert_eq!(
                    f.payload.len(),
                    axon_protocol::FETCH_BATCH_HEADER_LEN
                        + 100 * (axon_protocol::FETCH_RECORD_FIXED_LEN + 1024)
                );
                let records = axon_protocol::decode_fetch_batch(&f.payload).unwrap();
                assert_eq!(records.len(), 100);
                for (idx, rec) in records.iter().enumerate() {
                    assert_eq!(rec.offset, idx as u64);
                    assert_eq!(rec.key, None);
                    assert_eq!(rec.payload.as_ref(), items[idx].as_slice());
                }
            }
            other => panic!("Expected FetchResp, got: {:?}", other),
        }

        server.shutdown().await;
    });
}

#[test]
fn test_tier3_pipelined_256_fifo_ordering_ping_preemption_and_storage_tiers() {
    Runtime::new().unwrap().block_on(async {
        use axon_server::config::{HighThroughputConfig, MqttConfig};
        use webergency_stack_core::net::{
            MqttConnect, MqttPacket, MqttProperties, MqttPublish, MqttQoS, MqttVersion,
        };

        let temp_dir = TempDir::new();
        let make_config = || ServerConfig {
            node_id: 210,
            data_dir: temp_dir.path().to_str().unwrap().into(),
            cluster: ClusterConfig {
                secret: "test-cluster-secret-32-bytes-long".into(),
                peers: vec![],
                listen_addr: "127.0.0.1:93210".into(),
                shards: 360,
            },
            connectors: ConnectorsConfig {
                high_throughput: Some(HighThroughputConfig {
                    enabled: true,
                    listen_addr: "127.0.0.1:0".into(),
                    max_frame_size: 4 * 1024 * 1024,
                    batch_enabled: true,
                    pipelining_enabled: true,
                    auth_timeout_ms: 5000,
                    tls: None,
                }),
                low_bandwidth: None,
                websocket: None,
                mqtt: Some(MqttConfig {
                    enabled: true,
                    listen_addr: "127.0.0.1:0".into(),
                    default_queue: "mqtt-pipelined".into(),
                    max_frame_size: 65536,
                    tls: None,
                }),
                http: None,
                tls: None,
            },
            tenants: vec![],
            auth: AuthConfig {
                providers: vec![AuthProviderConfig {
                    provider_type: "api_token".into(),
                    tokens: Some(vec![TokenEntryConfig::new(
                        "admin-token-secret",
                        "admin",
                        "admin-operator",
                    )]),
                    algorithm: None,
                    secret: None,
                    issuer: None,
                }],
            },
            acls: vec![AclConfig::new(
                "admin",
                vec!["admin".into(), "publish".into(), "consume".into()],
                "*",
            )],
            queues: vec![],
            auto_migrate: true,
        };

        // Phase 1: Start Server #1 (4 persistent Multi-Raft groups on standalone)
        let server1 = AxonServer::start(make_config(), Some(MeshNetworkHub::new()))
            .await
            .unwrap();
        sleep(Duration::from_millis(200)).await;
        let ht_addr = server1.ht_addr().unwrap();
        let mqtt_addr = server1.mqtt_addr().unwrap();

        let mut client = connect_client(ht_addr).await;
        let _ = send_auth(&mut client, "admin-token-secret", 0, None, None).await;

        // 1. Create "durable.wal.stream" (storage_tier = "disk") and "fast.pagecache.stream" (storage_tier = "page_cache")
        for (idx, (qname, tier)) in [
            ("durable.wal.stream", "disk"),
            ("fast.pagecache.stream", "page_cache"),
        ]
        .into_iter()
        .enumerate()
        {
            let create_req = serde_json::to_vec(&serde_json::json!({
                "action": "create_queue",
                "name": qname,
                "queue_type": "multi_consumer",
                "partitions": 4,
                "storage_tier": tier,
            }))
            .unwrap();
            client
                .send(AxonFrame::Standard(StandardFrame::new(
                    StandardOpcode::Admin,
                    (idx + 1) as u32,
                    Bytes::from(create_req),
                )))
                .await
                .unwrap();
            let resp = client.next().await.unwrap().unwrap();
            assert!(matches!(resp, AxonFrame::Standard(f) if f.opcode == StandardOpcode::AdminOk));
        }

        // 2. Burst 256 pipelined Publish frames + 1 Compact Ping + 1 FetchOffset barrier without waiting
        for i in 0..256u32 {
            let payload_str = format!("durable-rec-{i:04}");
            let pub_bytes = Bytes::from(
                serde_json::to_vec(&serde_json::json!({
                    "queue": "durable.wal.stream",
                    "payload": payload_str,
                    "partition": (i % 4) as usize,
                }))
                .unwrap(),
            );
            client
                .send(AxonFrame::Standard(StandardFrame::new(
                    StandardOpcode::Publish,
                    100 + i,
                    pub_bytes,
                )))
                .await
                .unwrap();
        }
        client
            .send(AxonFrame::Compact(CompactFrame::new_ping(true)))
            .await
            .unwrap();
        let fetch_req =
            axon_protocol::encode_fetch_offset_request("durable.wal.stream", "cg-1", 0, 100, 0);
        client
            .send(AxonFrame::Standard(StandardFrame::new(
                StandardOpcode::FetchOffset,
                900,
                fetch_req,
            )))
            .await
            .unwrap();

        let mut pub_ack_corrs = Vec::with_capacity(256);
        let mut saw_pong = false;
        let mut fetched_records = None;
        for _ in 0..258 {
            let frame = client.next().await.unwrap().unwrap();
            match frame {
                AxonFrame::Compact(cf) if cf.opcode == CompactOpcode::Pong => {
                    saw_pong = true;
                }
                AxonFrame::Standard(sf) if sf.opcode == StandardOpcode::PubAck => {
                    pub_ack_corrs.push(sf.correlation_id);
                }
                AxonFrame::Standard(sf) if sf.opcode == StandardOpcode::FetchResp => {
                    assert_eq!(sf.correlation_id, 900);
                    // FetchResp must arrive ONLY after all 256 pipelined PubAcks have flushed!
                    assert_eq!(pub_ack_corrs.len(), 256);
                    let decoded = axon_protocol::decode_fetch_batch(&sf.payload).unwrap();
                    fetched_records = Some(decoded);
                }
                other => panic!("Unexpected frame in pipelined burst: {:?}", other),
            }
        }
        assert!(saw_pong, "Compact Ping must receive Pong");
        let expected_corrs: Vec<u32> = (100..356).collect();
        assert_eq!(
            pub_ack_corrs, expected_corrs,
            "256-deep pipelined PubAck responses must preserve strict FIFO correlation_id order"
        );
        let records = fetched_records.expect("FetchResp must be received");
        assert_eq!(
            records.len(),
            64,
            "Partition 0 must hold 64 of the 256 records"
        );
        for (slot_idx, rec) in records.iter().enumerate() {
            let expected_payload = format!("durable-rec-{:04}", slot_idx * 4);
            assert_eq!(rec.payload.as_ref(), expected_payload.as_bytes());
        }

        // 3. 4 concurrent pipelined clients publishing 64 records each (256 total) to page_cache stream
        let mut handles = Vec::new();
        for worker_idx in 0..4usize {
            let addr = ht_addr;
            handles.push(webergency_stack_core::rt::spawn(async move {
                let mut c = connect_client(addr).await;
                let _ = send_auth(&mut c, "admin-token-secret", 0, None, None).await;
                for j in 0..64u32 {
                    let msg = format!("pc-w{worker_idx}-{j:03}");
                    let pub_bytes = Bytes::from(
                        serde_json::to_vec(&serde_json::json!({
                            "queue": "fast.pagecache.stream",
                            "payload": msg,
                            "partition": worker_idx,
                        }))
                        .unwrap(),
                    );
                    c.send(AxonFrame::Standard(StandardFrame::new(
                        StandardOpcode::Publish,
                        1000 + j,
                        pub_bytes,
                    )))
                    .await
                    .unwrap();
                }
                for j in 0..64u32 {
                    let ack = c.next().await.unwrap().unwrap();
                    match ack {
                        AxonFrame::Standard(sf) => {
                            assert_eq!(sf.opcode, StandardOpcode::PubAck);
                            assert_eq!(sf.correlation_id, 1000 + j);
                        }
                        other => panic!("Expected PubAck, got {:?}", other),
                    }
                }
            }));
        }
        for h in handles {
            h.await.unwrap();
        }

        // 4. MQTT v5 QoS 1 pipelined burst (32 PUBLISH packets sent back-to-back -> strict FIFO PUBACKs 1..=32)
        {
            let mut mqtt_stream = TcpStream::connect(mqtt_addr).await.unwrap();
            let connect = MqttPacket::Connect(MqttConnect {
                version: MqttVersion::V5,
                client_id: "mqtt-pipe-pub".into(),
                clean_start: true,
                keep_alive_secs: 30,
                username: None,
                password: None,
                properties: MqttProperties::default(),
            });
            mqtt_stream
                .write_all(&connect.encode(MqttVersion::V5))
                .await
                .unwrap();
            let mut buf = [0u8; 4096];
            let n = mqtt_stream.read(&mut buf).await.unwrap();
            let (connack, _, _) = MqttPacket::decode_frame(&buf[..n], MqttVersion::V5)
                .unwrap()
                .unwrap();
            assert!(matches!(connack, MqttPacket::ConnAck(ca) if ca.reason_code == 0));

            let mut burst_wire = Vec::new();
            for pkt_id in 1..=32u16 {
                let p = MqttPacket::Publish(MqttPublish {
                    dup: false,
                    qos: MqttQoS::AtLeastOnce,
                    retain: false,
                    topic: "factory/line1/rpm".into(),
                    packet_id: Some(pkt_id),
                    properties: MqttProperties::default(),
                    payload: format!("rpm-{pkt_id}").into_bytes(),
                });
                burst_wire.extend_from_slice(&p.encode(MqttVersion::V5));
            }
            mqtt_stream.write_all(&burst_wire).await.unwrap();

            let mut ack_ids = Vec::with_capacity(32);
            let mut read_vec = Vec::new();
            while ack_ids.len() < 32 {
                let n = mqtt_stream.read(&mut buf).await.unwrap();
                assert!(n > 0, "Unexpected EOF waiting for pipelined MQTT PUBACKs");
                read_vec.extend_from_slice(&buf[..n]);
                while let Some((decoded, consumed, _)) =
                    MqttPacket::decode_frame(&read_vec, MqttVersion::V5).unwrap()
                {
                    read_vec.drain(..consumed);
                    match decoded {
                        MqttPacket::PubAck(pa) => ack_ids.push(pa.packet_id),
                        other => panic!("Expected MqttPacket::PubAck, got {:?}", other),
                    }
                }
            }
            let expected_ids: Vec<u16> = (1..=32).collect();
            assert_eq!(ack_ids, expected_ids);
        }

        // Verify zero in-memory StreamRecord retention on both WAL-backed streams
        {
            let router = server1.state_machine.router().read().await;
            for qname in ["durable.wal.stream", "fast.pagecache.stream"] {
                if let Some(axon_engine::QueueInstance::MultiConsumer { processor, .. }) =
                    router.get_queue(qname)
                {
                    assert_eq!(processor.len(), 256, "{qname} must hold 256 records");
                    assert_eq!(
                        processor.in_memory_record_count(),
                        0,
                        "{qname} must hold 0 B of Vec<StreamRecord> RAM"
                    );
                } else {
                    panic!("Expected MultiConsumer stream {qname}");
                }
            }
        }

        drop(client);
        server1.shutdown().await;

        // 5. Cold-restart Server #2 on the same data_dir and verify SegmentWalStore + 4-group Multi-Raft recovery
        let server2 = AxonServer::start(make_config(), Some(MeshNetworkHub::new()))
            .await
            .unwrap();
        sleep(Duration::from_millis(200)).await;
        let ht_addr2 = server2.ht_addr().unwrap();

        let mut client2 = connect_client(ht_addr2).await;
        let _ = send_auth(&mut client2, "admin-token-secret", 0, None, None).await;

        for (idx, qname) in ["durable.wal.stream", "fast.pagecache.stream"]
            .into_iter()
            .enumerate()
        {
            let mut total_recovered = 0usize;
            for part in 0..4usize {
                let req = axon_protocol::encode_fetch_offset_request(
                    qname,
                    "cg-verify",
                    0,
                    100,
                    part as u32,
                );
                client2
                    .send(AxonFrame::Standard(StandardFrame::new(
                        StandardOpcode::FetchOffset,
                        2000 + (idx * 10 + part) as u32,
                        req,
                    )))
                    .await
                    .unwrap();
                let resp = client2.next().await.unwrap().unwrap();
                match resp {
                    AxonFrame::Standard(sf) if sf.opcode == StandardOpcode::FetchResp => {
                        let recs = axon_protocol::decode_fetch_batch(&sf.payload).unwrap();
                        assert_eq!(
                            recs.len(),
                            64,
                            "{qname} partition {part} must recover 64 records"
                        );
                        if qname == "durable.wal.stream" {
                            for (slot_idx, rec) in recs.iter().enumerate() {
                                let expected_payload =
                                    format!("durable-rec-{:04}", part + slot_idx * 4);
                                assert_eq!(rec.payload.as_ref(), expected_payload.as_bytes());
                            }
                        } else {
                            for (slot_idx, rec) in recs.iter().enumerate() {
                                let expected_payload = format!("pc-w{part}-{slot_idx:03}");
                                assert_eq!(rec.payload.as_ref(), expected_payload.as_bytes());
                            }
                        }
                        total_recovered += recs.len();
                    }
                    other => panic!("Expected FetchResp after cold restart, got {:?}", other),
                }
            }
            assert_eq!(total_recovered, 256);
        }

        drop(client2);
        server2.shutdown().await;
    });
}

#[test]
fn test_tier4_competing_consumers_single_pass_push_pipelined_batch_ack_and_classic_ram() {
    Runtime::new().unwrap().block_on(async {
        let data_dir = TempDir::new();
        let config = ServerConfig {
            node_id: 1,
            data_dir: data_dir.path().to_string_lossy().into_owned(),
            cluster: ClusterConfig {
                secret: "tier4-workqueue-secret-32-bytes!!".into(),
                peers: Vec::new(),
                listen_addr: "127.0.0.1:0".into(),
                shards: 360,
            },
            connectors: ConnectorsConfig {
                high_throughput: Some(HighThroughputConfig {
                    enabled: true,
                    listen_addr: "127.0.0.1:0".into(),
                    max_frame_size: 4 * 1024 * 1024,
                    batch_enabled: true,
                    pipelining_enabled: true,
                    auth_timeout_ms: 5000,
                    tls: None,
                }),
                low_bandwidth: None,
                websocket: None,
                mqtt: None,
                http: None,
                tls: None,
            },
            tenants: Vec::new(),
            auth: AuthConfig {
                providers: vec![AuthProviderConfig {
                    provider_type: "api_token".into(),
                    tokens: Some(vec![TokenEntryConfig::new(
                        "admin-token-secret",
                        "admin",
                        "admin-operator",
                    )]),
                    algorithm: None,
                    secret: None,
                    issuer: None,
                }],
            },
            acls: vec![AclConfig::new(
                "admin",
                vec![
                    "admin".into(),
                    "publish".into(),
                    "consume".into(),
                    "acknowledge".into(),
                ],
                "*",
            )],
            queues: Vec::new(),
            auto_migrate: true,
        };

        let server = AxonServer::start(config, Some(MeshNetworkHub::new()))
            .await
            .unwrap();
        sleep(Duration::from_millis(150)).await;
        let ht_addr = server.ht_addr().unwrap();

        let sum_raft_logs = |srv: &AxonServer| -> u64 {
            srv.multi_raft()
                .groups_slice()
                .iter()
                .map(|r| r.metrics().borrow().last_log_index.unwrap_or(0))
                .sum()
        };

        let decode_work = |sf: &StandardFrame| -> (String, u64, Vec<u8>) {
            assert_eq!(sf.opcode, StandardOpcode::Deliver);
            let q_len = u16::from_be_bytes([sf.payload[0], sf.payload[1]]) as usize;
            let q = std::str::from_utf8(&sf.payload[2..2 + q_len])
                .unwrap()
                .to_string();
            let m_idx = 2 + q_len;
            let msg_id = u64::from_be_bytes(sf.payload[m_idx..m_idx + 8].try_into().unwrap());
            let body = sf.payload[m_idx + 8..].to_vec();
            (q, msg_id, body)
        };

        // Admin connection: create durable quorum queues + standalone classic RAM queue
        let mut admin = connect_client(ht_addr).await;
        let _ = send_auth(&mut admin, "admin-token-secret", 0, None, Some("admin-op")).await;

        for (corr, name, tier, dlq) in [
            (10, "jobs.quorum", Some("disk".into()), Some("jobs.quorum.dlq".into())),
            (11, "jobs.crash", Some("disk".into()), Some("jobs.crash.dlq".into())),
            (12, "jobs.classic.ram", Some("memory".into()), None),
        ] {
            let resp = send_admin(
                &mut admin,
                corr,
                AdminRequest::CreateQueue {
                    name: name.into(),
                    queue_type: "single_consumer".into(),
                    max_messages: 10_000,
                    max_bytes: 16 * 1024 * 1024,
                    overflow_policy: "reject-publish".into(),
                    dlq,
                    storage_tier: tier,
                    partitions: None,
                },
            )
            .await
            .unwrap();
            assert_eq!(resp["status"].as_str(), Some("ok"));
        }

        // =========================================================================
        // 1. Durable Quorum WorkQueue: 8 competing workers (prefetch=8), 160 jobs,
        //    pipelined single + FLAG_BATCH binary Acks, zero AcquireLease commits!
        // =========================================================================
        let mut workers = Vec::with_capacity(8);
        for w_idx in 0..8usize {
            let mut w = connect_client(ht_addr).await;
            let subj = format!("quorum-w-{w_idx}");
            let _ = send_auth(&mut w, "admin-token-secret", 0, None, Some(&subj)).await;
            let sub_frame = if w_idx < 4 {
                let body = serde_json::to_vec(&serde_json::json!({
                    "queue": "jobs.quorum",
                    "prefetch": 8,
                }))
                .unwrap();
                StandardFrame::new(StandardOpcode::Subscribe, 100 + w_idx as u32, Bytes::from(body))
            } else {
                // Binary subscribe with trailing u32 BE prefetch=8
                let q_bytes = b"jobs.quorum";
                let mut bin = Vec::with_capacity(2 + q_bytes.len() + 2 + 4);
                bin.extend_from_slice(&(q_bytes.len() as u16).to_be_bytes());
                bin.extend_from_slice(q_bytes);
                bin.extend_from_slice(&0u16.to_be_bytes());
                bin.extend_from_slice(&8u32.to_be_bytes());
                StandardFrame::new(StandardOpcode::Subscribe, 100 + w_idx as u32, Bytes::from(bin))
            };
            w.send(AxonFrame::Standard(sub_frame)).await.unwrap();
            match w.next().await.unwrap().unwrap() {
                AxonFrame::Standard(sf) => {
                    assert_eq!(sf.opcode, StandardOpcode::SubAck);
                    assert_eq!(sf.correlation_id, 100 + w_idx as u32);
                }
                other => panic!("Expected SubAck for worker {w_idx}, got {:?}", other),
            }
            workers.push(w);
        }

        let raft_before = sum_raft_logs(&server);

        // Pipelined publisher: feed 160 binary Publish frames in one burst
        let mut publisher = connect_client(ht_addr).await;
        let _ = send_auth(&mut publisher, "admin-token-secret", 0, None, Some("pub-q")).await;
        let q_name = b"jobs.quorum";
        for i in 0..160usize {
            let payload = format!("quorum-job-{i:03}");
            let mut bin = Vec::with_capacity(2 + q_name.len() + 2 + payload.len());
            bin.extend_from_slice(&(q_name.len() as u16).to_be_bytes());
            bin.extend_from_slice(q_name);
            bin.extend_from_slice(&0u16.to_be_bytes());
            bin.extend_from_slice(payload.as_bytes());
            publisher
                .feed(AxonFrame::Standard(StandardFrame::new(
                    StandardOpcode::Publish,
                    1000 + i as u32,
                    Bytes::from(bin),
                )))
                .await
                .unwrap();
        }
        publisher.flush().await.unwrap();
        for i in 0..160usize {
            match publisher.next().await.unwrap().unwrap() {
                AxonFrame::Standard(sf) => {
                    assert_eq!(sf.opcode, StandardOpcode::PubAck);
                    assert_eq!(sf.correlation_id, 1000 + i as u32);
                }
                other => panic!("Expected PubAck, got {:?}", other),
            }
        }

        // Spawn 8 concurrent worker tasks: workers 0..4 pipeline individual binary Acks;
        // workers 4..8 send FLAG_BATCH binary Acks!
        let remaining = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(160));
        let mut handles = Vec::with_capacity(8);
        for (w_idx, mut w) in workers.into_iter().enumerate() {
            let rem = remaining.clone();
            handles.push(spawn(async move {
                let mut seen = Vec::new();
                let mut corr_seq = 5000u32 + (w_idx as u32) * 1000;
                while rem.load(std::sync::atomic::Ordering::Acquire) > 0 {
                    let next_res = timeout(Duration::from_millis(60), w.next()).await;
                    let Ok(Some(Ok(frame))) = next_res else {
                        continue;
                    };
                    let AxonFrame::Standard(sf) = frame else {
                        continue;
                    };
                    if sf.opcode != StandardOpcode::Deliver {
                        continue;
                    }
                    let mut batch_ids = Vec::with_capacity(8);
                    let q_len = u16::from_be_bytes([sf.payload[0], sf.payload[1]]) as usize;
                    let m_idx = 2 + q_len;
                    let first_id =
                        u64::from_be_bytes(sf.payload[m_idx..m_idx + 8].try_into().unwrap());
                    let first_body =
                        String::from_utf8(sf.payload[m_idx + 8..].to_vec()).unwrap();
                    seen.push(first_body);
                    batch_ids.push(first_id);

                    for _ in 0..7 {
                        let Ok(Some(Ok(more))) =
                            timeout(Duration::from_millis(2), w.next()).await
                        else {
                            break;
                        };
                        if let AxonFrame::Standard(msf) = more
                            && msf.opcode == StandardOpcode::Deliver
                        {
                            let ql =
                                u16::from_be_bytes([msf.payload[0], msf.payload[1]]) as usize;
                            let mi = 2 + ql;
                            let mid = u64::from_be_bytes(
                                msf.payload[mi..mi + 8].try_into().unwrap(),
                            );
                            let body =
                                String::from_utf8(msf.payload[mi + 8..].to_vec()).unwrap();
                            seen.push(body);
                            batch_ids.push(mid);
                        }
                    }

                    let got = batch_ids.len();
                    let q_bytes = b"jobs.quorum";
                    if w_idx < 4 {
                        // Pipelined single binary Acks (coalesced by op_driver / apply)
                        for id in &batch_ids {
                            corr_seq += 1;
                            let mut abuf = Vec::with_capacity(2 + q_bytes.len() + 8);
                            abuf.extend_from_slice(&(q_bytes.len() as u16).to_be_bytes());
                            abuf.extend_from_slice(q_bytes);
                            abuf.extend_from_slice(&id.to_be_bytes());
                            w.feed(AxonFrame::Standard(StandardFrame::new(
                                StandardOpcode::Ack,
                                corr_seq,
                                Bytes::from(abuf),
                            )))
                            .await
                            .unwrap();
                        }
                        w.flush().await.unwrap();
                    } else {
                        // Single FLAG_BATCH binary Ack frame for all drained deliveries
                        corr_seq += 1;
                        let mut abuf =
                            Vec::with_capacity(2 + q_bytes.len() + 4 + batch_ids.len() * 8);
                        abuf.extend_from_slice(&(q_bytes.len() as u16).to_be_bytes());
                        abuf.extend_from_slice(q_bytes);
                        abuf.extend_from_slice(&(batch_ids.len() as u32).to_be_bytes());
                        for id in &batch_ids {
                            abuf.extend_from_slice(&id.to_be_bytes());
                        }
                        let flags = axon_protocol::FrameFlags {
                            batch: true,
                            ..Default::default()
                        };
                        w.send(AxonFrame::Standard(
                            StandardFrame::new(StandardOpcode::Ack, corr_seq, Bytes::from(abuf))
                                .with_flags(flags),
                        ))
                        .await
                        .unwrap();
                    }
                    rem.fetch_sub(got, std::sync::atomic::Ordering::AcqRel);
                }
                // Ensure final acks settle
                sleep(Duration::from_millis(40)).await;
                seen
            }));
        }

        let mut all_seen = std::collections::HashSet::new();
        let mut active_workers = 0usize;
        for h in handles {
            let worker_seen = h.await.unwrap();
            if !worker_seen.is_empty() {
                active_workers += 1;
            }
            for item in worker_seen {
                assert!(all_seen.insert(item), "Duplicate work delivery detected!");
            }
        }
        assert_eq!(all_seen.len(), 160, "All 160 unique jobs must be delivered");
        assert!(
            active_workers >= 4,
            "Expected competing round-robin distribution across multiple workers, got {active_workers}"
        );

        let raft_after = sum_raft_logs(&server);
        let raft_delta = raft_after.saturating_sub(raft_before);
        // Pre-Tier-4 required >= 480 Raft entries (160 Publish + >=160 AcquireLease + 160 Ack).
        // With zero AcquireLease commits + batch/coalesced AckWork, total Raft entries <= 260!
        assert!(
            raft_delta <= 260,
            "Expected <= 260 Raft entries for 160 durable jobs (0 AcquireLease + batch AckWork), got {raft_delta}"
        );

        {
            let router = server.state_machine.router().read().await;
            if let Some(axon_engine::QueueInstance::SingleConsumer { processor, .. }) =
                router.get_queue("jobs.quorum")
            {
                assert_eq!(processor.total_messages(), 0);
            } else {
                panic!("Missing jobs.quorum");
            }
        }

        // =========================================================================
        // 2. Crash Reassignment & Live Single-Pass DLQ Push (jobs.crash -> jobs.crash.dlq)
        // =========================================================================
        let mut dlq_worker = connect_client(ht_addr).await;
        let _ = send_auth(
            &mut dlq_worker,
            "admin-token-secret",
            0,
            None,
            Some("dlq-live-worker"),
        )
        .await;
        let _ = send_subscribe(&mut dlq_worker, 300, "jobs.crash.dlq", "").await;

        let mut crash_w1 = connect_client(ht_addr).await;
        let _ = send_auth(
            &mut crash_w1,
            "admin-token-secret",
            0,
            None,
            Some("crash-w1"),
        )
        .await;
        let sub_c1 = serde_json::to_vec(&serde_json::json!({
            "queue": "jobs.crash",
            "prefetch": 1,
        }))
        .unwrap();
        crash_w1
            .send(AxonFrame::Standard(StandardFrame::new(
                StandardOpcode::Subscribe,
                301,
                Bytes::from(sub_c1),
            )))
            .await
            .unwrap();
        let _ = crash_w1.next().await.unwrap().unwrap();

        // Publish 1 fragile job while only crash_w1 is subscribed so crash_w1 deterministically gets attempt #1
        let _ = send_publish(&mut admin, 302, "jobs.crash", "", b"fragile-job", false).await;
        let first_deliver = timeout(Duration::from_secs(2), crash_w1.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let AxonFrame::Standard(c1_sf) = first_deliver else {
            panic!("Expected Deliver on crash_w1");
        };
        let (q1, crash_msg_id, body1) = decode_work(&c1_sf);
        assert_eq!(q1, "jobs.crash");
        assert_eq!(body1, b"fragile-job");

        // Connect survivor_w2 BEFORE crash_w1 crashes so survivor_w2 is already sitting idle with credit!
        let mut survivor_w2 = connect_client(ht_addr).await;
        let _ = send_auth(
            &mut survivor_w2,
            "admin-token-secret",
            0,
            None,
            Some("survivor-w2"),
        )
        .await;
        let sub_c2 = serde_json::to_vec(&serde_json::json!({
            "queue": "jobs.crash",
            "prefetch": 1,
        }))
        .unwrap();
        survivor_w2
            .send(AxonFrame::Standard(StandardFrame::new(
                StandardOpcode::Subscribe,
                303,
                Bytes::from(sub_c2),
            )))
            .await
            .unwrap();
        let _ = survivor_w2.next().await.unwrap().unwrap();

        // Crash crash_w1 without ACKing and immediately expire leases
        drop(crash_w1);
        let future_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
            + 60_000;
        server
            .multi_raft()
            .write_or_forward(axon_mesh::types::MeshCommand::ExpireLease {
                queue: "jobs.crash".into(),
                now_ms: future_ms,
                max_retries: 2,
            })
            .await
            .unwrap();

        // survivor_w2 must receive the reassigned job via live push without polling or re-subscribing!
        let reassigned_frame = timeout(Duration::from_secs(2), survivor_w2.next())
            .await
            .expect("Timed out waiting for live reassigned Deliver on survivor_w2")
            .unwrap()
            .unwrap();
        let AxonFrame::Standard(s2_sf) = reassigned_frame else {
            panic!("Expected Deliver on survivor_w2");
        };
        let (q2, s2_msg_id, body2) = decode_work(&s2_sf);
        assert_eq!(q2, "jobs.crash");
        assert_eq!(s2_msg_id, crash_msg_id);
        assert_eq!(body2, b"fragile-job");

        // survivor_w2 NACKs attempt #2 (max_retries=2) -> single-pass DLQ push to dlq_worker!
        let nack_body = serde_json::to_vec(&serde_json::json!({
            "queue": "jobs.crash",
            "message_id": s2_msg_id,
            "max_retries": 2,
        }))
        .unwrap();
        survivor_w2
            .send(AxonFrame::Standard(StandardFrame::new(
                StandardOpcode::Nack,
                304,
                Bytes::from(nack_body),
            )))
            .await
            .unwrap();
        let _ = survivor_w2.next().await.unwrap().unwrap();

        let dlq_deliver = timeout(Duration::from_secs(2), dlq_worker.next())
            .await
            .expect("Timed out waiting for live single-pass DLQ Deliver on dlq_worker")
            .unwrap()
            .unwrap();
        let AxonFrame::Standard(dlq_sf) = dlq_deliver else {
            panic!("Expected Deliver on dlq_worker");
        };
        let (dlq_q, dlq_msg_id, dlq_body) = decode_work(&dlq_sf);
        assert_eq!(dlq_q, "jobs.crash.dlq");
        assert_eq!(dlq_body, b"fragile-job");

        let dlq_ack = serde_json::to_vec(&serde_json::json!({
            "queue": "jobs.crash.dlq",
            "message_id": dlq_msg_id,
        }))
        .unwrap();
        dlq_worker
            .send(AxonFrame::Standard(StandardFrame::new(
                StandardOpcode::Ack,
                305,
                Bytes::from(dlq_ack),
            )))
            .await
            .unwrap();
        let _ = dlq_worker.next().await.unwrap().unwrap();

        // =========================================================================
        // 3. Standalone Classic RAM WorkQueue (storage_tier="memory"):
        //    200 jobs published & acked across 4 workers with ZERO Raft commits!
        // =========================================================================
        let mut ram_workers = Vec::with_capacity(4);
        let mut ram_pub = connect_client(ht_addr).await;
        let _ = send_auth(&mut ram_pub, "admin-token-secret", 0, None, Some("ram-pub")).await;
        for idx in 0..4usize {
            let mut rw = connect_client(ht_addr).await;
            let subj = format!("ram-w-{idx}");
            let _ = send_auth(&mut rw, "admin-token-secret", 0, None, Some(&subj)).await;
            ram_workers.push(rw);
        }

        // Snapshot Raft log index AFTER Auth (RegisterSession) so we measure pure WorkQueue Subscribe + Publish + Ack!
        let ram_raft_before = sum_raft_logs(&server);

        for (idx, rw) in ram_workers.iter_mut().enumerate() {
            let sub_body = serde_json::to_vec(&serde_json::json!({
                "queue": "jobs.classic.ram",
                "prefetch": 16,
            }))
            .unwrap();
            rw.send(AxonFrame::Standard(StandardFrame::new(
                StandardOpcode::Subscribe,
                400 + idx as u32,
                Bytes::from(sub_body),
            )))
            .await
            .unwrap();
            match rw.next().await.unwrap().unwrap() {
                AxonFrame::Standard(sf) => assert_eq!(sf.opcode, StandardOpcode::SubAck),
                other => panic!("Expected SubAck on RAM queue, got {:?}", other),
            }
        }

        // Publish 100 jobs via FLAG_BATCH + 100 jobs via pipelined single Publish
        let batch_items: Vec<String> = (0..100).map(|i| format!("ram-job-{i:03}")).collect();
        let batch_json = serde_json::to_vec(&serde_json::json!({
            "queue": "jobs.classic.ram",
            "items": batch_items,
        }))
        .unwrap();
        let bflags = axon_protocol::FrameFlags {
            batch: true,
            ..Default::default()
        };
        ram_pub
            .send(AxonFrame::Standard(
                StandardFrame::new(StandardOpcode::Publish, 600, Bytes::from(batch_json))
                    .with_flags(bflags),
            ))
            .await
            .unwrap();
        match ram_pub.next().await.unwrap().unwrap() {
            AxonFrame::Standard(sf) => assert_eq!(sf.opcode, StandardOpcode::PubAck),
            other => panic!("Expected batch PubAck on RAM queue, got {:?}", other),
        }

        let ram_q = b"jobs.classic.ram";
        for i in 100..200usize {
            let payload = format!("ram-job-{i:03}");
            let mut bin = Vec::with_capacity(2 + ram_q.len() + 2 + payload.len());
            bin.extend_from_slice(&(ram_q.len() as u16).to_be_bytes());
            bin.extend_from_slice(ram_q);
            bin.extend_from_slice(&0u16.to_be_bytes());
            bin.extend_from_slice(payload.as_bytes());
            ram_pub
                .feed(AxonFrame::Standard(StandardFrame::new(
                    StandardOpcode::Publish,
                    700 + i as u32,
                    Bytes::from(bin),
                )))
                .await
                .unwrap();
        }
        ram_pub.flush().await.unwrap();
        for _ in 100..200usize {
            match ram_pub.next().await.unwrap().unwrap() {
                AxonFrame::Standard(sf) => assert_eq!(sf.opcode, StandardOpcode::PubAck),
                other => panic!("Expected single PubAck on RAM queue, got {:?}", other),
            }
        }

        let ram_rem = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(200));
        let mut ram_handles = Vec::with_capacity(4);
        for (idx, mut rw) in ram_workers.into_iter().enumerate() {
            let rem = ram_rem.clone();
            ram_handles.push(spawn(async move {
                let mut got_items = Vec::new();
                let mut cseq = 9000u32 + (idx as u32) * 500;
                while rem.load(std::sync::atomic::Ordering::Acquire) > 0 {
                    let Ok(Some(Ok(AxonFrame::Standard(sf)))) =
                        timeout(Duration::from_millis(50), rw.next()).await
                    else {
                        continue;
                    };
                    if sf.opcode != StandardOpcode::Deliver {
                        continue;
                    }
                    let mut ids = Vec::new();
                    let ql = u16::from_be_bytes([sf.payload[0], sf.payload[1]]) as usize;
                    let mi = 2 + ql;
                    ids.push(u64::from_be_bytes(
                        sf.payload[mi..mi + 8].try_into().unwrap(),
                    ));
                    got_items.push(String::from_utf8(sf.payload[mi + 8..].to_vec()).unwrap());

                    for _ in 0..15 {
                        let Ok(Some(Ok(AxonFrame::Standard(msf)))) =
                            timeout(Duration::from_millis(2), rw.next()).await
                        else {
                            break;
                        };
                        if msf.opcode == StandardOpcode::Deliver {
                            let mql =
                                u16::from_be_bytes([msf.payload[0], msf.payload[1]]) as usize;
                            let mmi = 2 + mql;
                            ids.push(u64::from_be_bytes(
                                msf.payload[mmi..mmi + 8].try_into().unwrap(),
                            ));
                            got_items.push(
                                String::from_utf8(msf.payload[mmi + 8..].to_vec()).unwrap(),
                            );
                        }
                    }

                    let count = ids.len();
                    cseq += 1;
                    let q_bytes = b"jobs.classic.ram";
                    let mut abuf = Vec::with_capacity(2 + q_bytes.len() + 4 + count * 8);
                    abuf.extend_from_slice(&(q_bytes.len() as u16).to_be_bytes());
                    abuf.extend_from_slice(q_bytes);
                    abuf.extend_from_slice(&(count as u32).to_be_bytes());
                    for id in &ids {
                        abuf.extend_from_slice(&id.to_be_bytes());
                    }
                    let flags = axon_protocol::FrameFlags {
                        batch: true,
                        ..Default::default()
                    };
                    rw.send(AxonFrame::Standard(
                        StandardFrame::new(StandardOpcode::Ack, cseq, Bytes::from(abuf))
                            .with_flags(flags),
                    ))
                    .await
                    .unwrap();
                    rem.fetch_sub(count, std::sync::atomic::Ordering::AcqRel);
                }
                sleep(Duration::from_millis(20)).await;
                got_items
            }));
        }

        let mut ram_seen = std::collections::HashSet::new();
        for h in ram_handles {
            for item in h.await.unwrap() {
                assert!(ram_seen.insert(item), "Duplicate RAM WorkQueue delivery!");
            }
        }
        assert_eq!(ram_seen.len(), 200);

        let ram_raft_after = sum_raft_logs(&server);
        assert_eq!(
            ram_raft_after, ram_raft_before,
            "Standalone StorageTier::Memory WorkQueue Subscribe + PublishBatch + Publish + Ack must incur 0 Raft commits!"
        );

        drop(dlq_worker);
        drop(survivor_w2);
        drop(publisher);
        drop(ram_pub);
        drop(admin);
        server.shutdown().await;
    });
}

#[test]
fn test_aegis_server_auth_binding_topic_queue_separation_and_admin_containment() {
    Runtime::new().unwrap().block_on(async {
        use webergency_stack_core::security::Ed25519Keypair;
        use webergency_stack_core::security::auth::{AegisBlock, AegisToken, ClaimValue};

        let root_kp = Ed25519Keypair::generate().unwrap();
        let tmp = TempDir::new();
        let config = ServerConfig {
            node_id: 931,
            data_dir: tmp.path().to_str().unwrap().into(),
            cluster: ClusterConfig {
                secret: "test-cluster-secret-32-bytes-long".into(),
                peers: vec![],
                listen_addr: "127.0.0.1:0".into(),
                shards: 360,
            },
            connectors: ConnectorsConfig {
                high_throughput: Some(HighThroughputConfig {
                    enabled: true,
                    listen_addr: "127.0.0.1:0".into(),
                    max_frame_size: 1048576,
                    batch_enabled: true,
                    pipelining_enabled: true,
                    auth_timeout_ms: 5000,
                    tls: None,
                }),
                low_bandwidth: None,
                websocket: None,
                mqtt: None,
                http: None,
                tls: None,
            },
            tenants: vec![],
            auth: AuthConfig {
                providers: vec![
                    AuthProviderConfig {
                        provider_type: "api_token".into(),
                        tokens: Some(vec![TokenEntryConfig {
                            token: "admin-token-secret".into(),
                            role: "admin".into(),
                            subject: "root-admin".into(),
                            tenant_id: Some("*".into()),
                            roles: Some(vec!["admin".into(), "SuperAdmin".into()]),
                        }]),
                        algorithm: None,
                        secret: None,
                        issuer: None,
                    },
                    AuthProviderConfig {
                        provider_type: "aegis".into(),
                        tokens: None,
                        algorithm: None,
                        secret: Some(root_kp.public_key_hex()),
                        issuer: Some("root".into()),
                    },
                ],
            },
            acls: vec![],
            queues: vec![],
            auto_migrate: false,
        };

        let server = AxonServer::start(config, Some(MeshNetworkHub::new()))
            .await
            .unwrap();
        sleep(Duration::from_millis(120)).await;
        let ht_addr = server.ht_addr().unwrap();

        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;

        let make_tok = |id: &str,
                        sub: &str,
                        tenant: &str,
                        roles: Vec<&str>,
                        resource: &str,
                        actions: &[&str]| {
            let mut b = AegisBlock::builder()
                .id(id)
                .claim("sub", ClaimValue::String(sub.into()))
                .claim("tenant", ClaimValue::String(tenant.into()))
                .exp_ms(now_ms + 60_000);
            if !roles.is_empty() {
                b = b.claim(
                    "roles",
                    ClaimValue::StringList(roles.into_iter().map(String::from).collect()),
                );
            }
            b = b.allow("axon", resource, actions.iter().copied());
            AegisToken::create_with_options("aegis", "root", &root_kp, b.build().unwrap(), true)
                .unwrap()
                .encode()
                .unwrap()
        };

        let mgr_tok = make_tok(
            "blk-um",
            "mgr_acme",
            "acme",
            vec!["super_admin"],
            "**",
            &["user:manage"],
        );
        let ta_tok = make_tok(
            "blk-ta",
            "ta_acme",
            "acme",
            vec!["admin"],
            "**",
            &["*"],
        );
        let topic_only_tok = make_tok(
            "blk-top",
            "top_acme",
            "acme",
            vec![],
            "topic:**",
            &["publish", "subscribe"],
        );
        let queue_only_tok = make_tok(
            "blk-que",
            "que_acme",
            "acme",
            vec![],
            "queue:**",
            &["publish", "subscribe"],
        );

        // Seed queues as cluster SuperAdmin
        let mut admin = connect_client(ht_addr).await;
        let _ = send_auth(&mut admin, "admin-token-secret", 0, None, Some("root-admin")).await;
        for (qname, qtype) in [
            ("acme/wq.jobs", "single_consumer"),
            ("acme/stream.events", "multi_consumer"),
            ("acme/pubsub.events", "pubsub"),
            ("default/jobs", "pubsub"),
            ("other/jobs", "pubsub"),
        ] {
            send_admin(
                &mut admin,
                10,
                AdminRequest::CreateQueue {
                    name: qname.into(),
                    queue_type: qtype.into(),
                    max_messages: 1000,
                    max_bytes: 1_048_576,
                    overflow_policy: "reject-publish".into(),
                    dlq: None,
                    storage_tier: Some("memory".into()),
                    partitions: None,
                },
            )
            .await
            .unwrap();
        }

        // 1. Auth rejects Block 0 tenant and subject mismatches
        for (bad_body, expected_frag) in [
            (
                serde_json::json!({ "token": &mgr_tok, "tenant_id": "other", "subject": "mgr_acme" }),
                "tenant mismatch",
            ),
            (
                serde_json::json!({ "token": &mgr_tok, "tenant_id": "acme", "subject": "wrong" }),
                "subject mismatch",
            ),
        ] {
            let mut c = connect_client(ht_addr).await;
            let frame = StandardFrame::new(
                StandardOpcode::Auth,
                1,
                Bytes::from(serde_json::to_vec(&bad_body).unwrap()),
            );
            c.send(AxonFrame::Standard(frame)).await.unwrap();
            match c.next().await.unwrap().unwrap() {
                AxonFrame::Standard(f) => {
                    assert_eq!(f.opcode, StandardOpcode::Error);
                    let msg = String::from_utf8_lossy(&f.payload);
                    assert!(msg.contains(expected_frag), "got: {msg}");
                }
                _ => panic!("expected Error frame"),
            }
        }

        // 2. user:manage + Block 0 roles=["super_admin"] cannot escalate or run cluster ops
        let mut mgr_client = connect_client(ht_addr).await;
        let auth_ok = send_auth(&mut mgr_client, &mgr_tok, 0, None, Some("mgr_acme")).await;
        assert_eq!(auth_ok["status"].as_str(), Some("ok"));

        for blocked_role in ["super_admin", "tenant_admin"] {
            let res = send_admin(
                &mut mgr_client,
                20,
                AdminRequest::CreateApiKey {
                    name: format!("key-{blocked_role}"),
                    environment: Some("live".into()),
                    tenant_id: "acme".into(),
                    role: blocked_role.into(),
                    permissions: vec![],
                },
            )
            .await;
            assert!(res.is_err(), "expected {blocked_role} key creation denial");
        }
        let quota_denial = send_admin(
            &mut mgr_client,
            21,
            AdminRequest::SetTenantQuotas {
                tenant_id: "acme".into(),
                quotas: axon_engine::quotas::TenantQuotas {
                    max_queues: 10,
                    max_storage_bytes: 1_048_576,
                    max_publish_rate_bytes_per_sec: 1_048_576,
                    max_connections: 10,
                    max_inflight_leases: 10,
                },
            },
        )
        .await;
        assert!(quota_denial.is_err(), "expected SetTenantQuotas denial");

        let ok_key = send_admin(
            &mut mgr_client,
            22,
            AdminRequest::CreateApiKey {
                name: "worker-key".into(),
                environment: Some("live".into()),
                tenant_id: "acme".into(),
                role: "worker".into(),
                permissions: vec!["Publish".into()],
            },
        )
        .await;
        assert!(ok_key.is_ok(), "worker key creation should succeed: {:?}", ok_key);

        // 3. Tenant-bound Aegis with roles=["admin"] and ["*"] stays scoped & cannot touch default/other/cluster ops
        let mut ta_client = connect_client(ht_addr).await;
        let _ = send_auth(&mut ta_client, &ta_tok, 0, None, Some("ta_acme")).await;
        let created = send_admin(
            &mut ta_client,
            30,
            AdminRequest::CreateQueue {
                name: "scoped_q".into(),
                queue_type: "pubsub".into(),
                max_messages: 100,
                max_bytes: 65_536,
                overflow_policy: "reject-publish".into(),
                dlq: None,
                storage_tier: Some("memory".into()),
                partitions: None,
            },
        )
        .await;
        assert!(created.is_ok(), "scoped CreateQueue should succeed: {:?}", created);
        // Proves it created acme/scoped_q (admin deletes the explicitly scoped name)
        let deleted_by_admin = send_admin(
            &mut admin,
            31,
            AdminRequest::DeleteQueue {
                name: "acme/scoped_q".into(),
            },
        )
        .await;
        assert!(deleted_by_admin.is_ok(), "expected acme/scoped_q to exist");

        for foreign_q in ["default/jobs", "other/jobs"] {
            let del_res = send_admin(
                &mut ta_client,
                32,
                AdminRequest::DeleteQueue {
                    name: foreign_q.into(),
                },
            )
            .await;
            assert!(del_res.is_err(), "expected denial deleting {foreign_q}");
        }
        let ta_quota_denial = send_admin(
            &mut ta_client,
            33,
            AdminRequest::SetTenantQuotas {
                tenant_id: "acme".into(),
                quotas: axon_engine::quotas::TenantQuotas {
                    max_queues: 10,
                    max_storage_bytes: 1_048_576,
                    max_publish_rate_bytes_per_sec: 1_048_576,
                    max_connections: 10,
                    max_inflight_leases: 10,
                },
            },
        )
        .await;
        assert!(
            ta_quota_denial.is_err(),
            "tenant-bound Aegis token must be denied cluster SetTenantQuotas"
        );

        // 4. Strict topic:/queue: separation across WorkQueue, Stream, and PubSub
        let mut topic_client = connect_client(ht_addr).await;
        let _ = send_auth(&mut topic_client, &topic_only_tok, 0, None, Some("top_acme")).await;
        for non_pubsub in ["wq.jobs", "stream.events"] {
            match send_publish(&mut topic_client, 40, non_pubsub, "fake", b"x", false).await {
                AxonFrame::Standard(f) => assert_eq!(
                    f.opcode,
                    StandardOpcode::Error,
                    "topic-only token must fail publish to {non_pubsub}"
                ),
                other => panic!("unexpected frame: {:?}", other),
            }
            match send_subscribe(&mut topic_client, 41, non_pubsub, "fake").await {
                AxonFrame::Standard(f) => assert_eq!(
                    f.opcode,
                    StandardOpcode::Error,
                    "topic-only token must fail subscribe to {non_pubsub}"
                ),
                other => panic!("unexpected frame: {:?}", other),
            }
        }
        match send_publish(&mut topic_client, 42, "pubsub.events", "news", b"ok", false).await {
            AxonFrame::Standard(f) => assert_eq!(f.opcode, StandardOpcode::PubAck),
            other => panic!("expected PubAck on pubsub, got {:?}", other),
        }

        let mut queue_client = connect_client(ht_addr).await;
        let _ = send_auth(&mut queue_client, &queue_only_tok, 0, None, Some("que_acme")).await;
        match send_publish(&mut queue_client, 50, "pubsub.events", "news", b"no", false).await {
            AxonFrame::Standard(f) => assert_eq!(f.opcode, StandardOpcode::Error),
            other => panic!("expected Error on pubsub publish, got {:?}", other),
        }
        match send_subscribe(&mut queue_client, 51, "pubsub.events", "#").await {
            AxonFrame::Standard(f) => assert_eq!(f.opcode, StandardOpcode::Error),
            other => panic!("expected Error on pubsub subscribe, got {:?}", other),
        }
        match send_publish(&mut queue_client, 52, "wq.jobs", "", b"job1", false).await {
            AxonFrame::Standard(f) => assert_eq!(f.opcode, StandardOpcode::PubAck),
            other => panic!("expected PubAck on workqueue, got {:?}", other),
        }

        drop(queue_client);
        drop(topic_client);
        drop(ta_client);
        drop(mgr_client);
        drop(admin);
        server.shutdown().await;
    });
}
