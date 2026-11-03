use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use openraft::BasicNode;
use tokio::net::TcpStream;
use tokio::time::sleep;
use tokio_util::codec::Framed;

use axon_mesh::network::MeshNetworkHub;
use axon_protocol::{
    AxonFrame, AxonFrameCodec, CompactFrame, CompactOpcode, StandardFrame, StandardOpcode,
};
use axon_server::AxonServer;
use axon_server::admin::AdminRequest;
use axon_server::config::{
    AclConfig, AuthConfig, AuthProviderConfig, ClusterConfig, ConnectorsConfig,
    HighThroughputConfig, LowBandwidthConfig, PeerConfig, QueueConfigEntry, ServerConfig,
    TlsConfig, TokenEntryConfig, WebSocketConfig,
};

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
        data_dir: format!("./target/test-data/node-{}", node_id),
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

    // Wait for leader election
    sleep(Duration::from_millis(300)).await;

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

#[tokio::test]
async fn test_ae1_reconnect_within_grace_period_drains_missed_across_nodes() {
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

    assert_eq!(resume_resp["status"], "ok");
    assert_eq!(resume_resp["missed_count"], 3);

    // Verify all 3 buffered alert messages drain in order
    for i in 1..=3 {
        let frame = tokio::time::timeout(Duration::from_secs(2), client3.next())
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
}

#[tokio::test]
async fn test_ae2_expired_reconnect_grace_period_cleans_up_session() {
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
}

#[tokio::test]
async fn test_ae3_single_consumer_lease_expiry_and_dead_letter_transition() {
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
    assert_eq!(resp["status"], "ok");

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
}

#[tokio::test]
async fn test_ae4_high_throughput_burst_does_not_starve_low_bandwidth_ping() {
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

    tokio::spawn(async move {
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
}

#[tokio::test]
async fn test_ae5_quorum_durability_survives_single_node_crash() {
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

    // Wait for remaining nodes (2 & 3) to continue serving
    sleep(Duration::from_millis(300)).await;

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
        let records: Vec<serde_json::Value> = serde_json::from_slice(&f.payload).unwrap();
        assert!(!records.is_empty(), "Expected at least 1 record");
        let payload_bytes = records[0]["payload"].as_array().unwrap();
        let payload_vec: Vec<u8> = payload_bytes
            .iter()
            .filter_map(|v| v.as_u64().map(|b| b as u8))
            .collect();
        assert_eq!(&payload_vec[..], b"Order-M99-payload");
    } else {
        panic!("Expected FetchResp");
    }

    s2.shutdown().await;
    s3.shutdown().await;
}

#[tokio::test]
async fn test_ae6_acl_blocks_unauthorized_queue_publish() {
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
    } else {
        panic!("Expected FetchResp on authorized session");
    }

    s1.shutdown().await;
}

#[tokio::test]
async fn test_ae7_delayed_tasks_deduplication_and_websocket_gateway() {
    let hub = MeshNetworkHub::new();
    let s1 = create_test_server(1, vec![], hub).await;
    sleep(Duration::from_millis(200)).await;

    let ws_addr = s1.ws_addr.expect("WebSocket listener not initialized");
    let ws_url = format!("ws://{}", ws_addr);

    // 1. Connect WebSocket client
    let (ws_stream, _) = tokio_tungstenite::connect_async(&ws_url)
        .await
        .expect("WebSocket handshake failed");
    let (mut ws_sink, mut ws_source) = ws_stream.split();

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
    tokio_util::codec::Encoder::encode(&mut codec, AxonFrame::Standard(auth_frame), &mut buf)
        .unwrap();
    ws_sink
        .send(tokio_tungstenite::tungstenite::Message::Binary(
            buf.freeze(),
        ))
        .await
        .unwrap();

    let resp_msg = ws_source.next().await.unwrap().unwrap();
    if let tokio_tungstenite::tungstenite::Message::Binary(bin) = resp_msg {
        let mut b = bytes::BytesMut::from(&bin[..]);
        let frame = tokio_util::codec::Decoder::decode(&mut codec, &mut b)
            .unwrap()
            .unwrap();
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
    tokio_util::codec::Encoder::encode(&mut codec, AxonFrame::Standard(create_frame), &mut buf)
        .unwrap();
    ws_sink
        .send(tokio_tungstenite::tungstenite::Message::Binary(
            buf.freeze(),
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
    tokio_util::codec::Encoder::encode(&mut codec, AxonFrame::Standard(pub_frame), &mut buf)
        .unwrap();
    ws_sink
        .send(tokio_tungstenite::tungstenite::Message::Binary(
            buf.freeze(),
        ))
        .await
        .unwrap();

    let pub_ack_msg = ws_source.next().await.unwrap().unwrap();
    let mut first_msg_id = 0;
    if let tokio_tungstenite::tungstenite::Message::Binary(bin) = pub_ack_msg {
        let mut b = bytes::BytesMut::from(&bin[..]);
        let frame = tokio_util::codec::Decoder::decode(&mut codec, &mut b)
            .unwrap()
            .unwrap();
        if let AxonFrame::Standard(f) = frame {
            assert_eq!(f.opcode, StandardOpcode::PubAck);
            let resp: serde_json::Value = serde_json::from_slice(&f.payload).unwrap();
            assert_eq!(resp["deduplicated"], false);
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
    tokio_util::codec::Encoder::encode(&mut codec, AxonFrame::Standard(pub_dup_frame), &mut buf)
        .unwrap();
    ws_sink
        .send(tokio_tungstenite::tungstenite::Message::Binary(
            buf.freeze(),
        ))
        .await
        .unwrap();

    let pub_dup_ack_msg = ws_source.next().await.unwrap().unwrap();
    if let tokio_tungstenite::tungstenite::Message::Binary(bin) = pub_dup_ack_msg {
        let mut b = bytes::BytesMut::from(&bin[..]);
        let frame = tokio_util::codec::Decoder::decode(&mut codec, &mut b)
            .unwrap()
            .unwrap();
        if let AxonFrame::Standard(f) = frame {
            assert_eq!(f.opcode, StandardOpcode::PubAck);
            let resp: serde_json::Value = serde_json::from_slice(&f.payload).unwrap();
            assert_eq!(resp["deduplicated"], true);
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
    let early_check = tokio::time::timeout(Duration::from_millis(50), worker.next()).await;
    assert!(
        early_check.is_err(),
        "Delayed task must not be delivered before delay expires!"
    );

    // Wait for the 300ms delay to elapse
    let delivered = tokio::time::timeout(Duration::from_millis(600), worker.next())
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
        let early_nack_check = tokio::time::timeout(Duration::from_millis(50), worker.next()).await;
        assert!(
            early_nack_check.is_err(),
            "NACKed task must respect backoff delay!"
        );

        // Wait for backoff to elapse and claim again
        let redelivered = tokio::time::timeout(Duration::from_millis(500), worker.next())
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
}

#[tokio::test]
async fn test_ae8_mtls_authentication_and_enforcement() {
    use rcgen::{
        BasicConstraints, CertificateParams, DistinguishedName, DnType, IsCa, KeyPair,
        KeyUsagePurpose,
    };
    use std::sync::Arc;
    use tokio_rustls::TlsConnector;
    use tokio_rustls::rustls::pki_types::ServerName;
    use tokio_rustls::rustls::{ClientConfig, RootCertStore};

    let test_dir = std::path::PathBuf::from("./target/test-mtls");
    let _ = std::fs::remove_dir_all(&test_dir);
    std::fs::create_dir_all(&test_dir).unwrap();

    // 1. Generate CA
    let ca_key = KeyPair::generate().unwrap();
    let mut ca_params = CertificateParams::default();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let mut ca_dn = DistinguishedName::new();
    ca_dn.push(DnType::CommonName, "Axon Test Root CA");
    ca_params.distinguished_name = ca_dn;
    ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();

    // 2. Generate Server Cert
    let server_key = KeyPair::generate().unwrap();
    let mut server_params =
        CertificateParams::new(vec!["localhost".to_string(), "127.0.0.1".to_string()]).unwrap();
    let mut server_dn = DistinguishedName::new();
    server_dn.push(DnType::CommonName, "localhost");
    server_params.distinguished_name = server_dn;
    let server_cert = server_params
        .signed_by(&server_key, &ca_cert, &ca_key)
        .unwrap();

    // 3. Generate Client Cert
    let client_key = KeyPair::generate().unwrap();
    let mut client_params = CertificateParams::new(vec!["client1".to_string()]).unwrap();
    let mut client_dn = DistinguishedName::new();
    client_dn.push(DnType::CommonName, "client1");
    client_params.distinguished_name = client_dn;
    let client_cert = client_params
        .signed_by(&client_key, &ca_cert, &ca_key)
        .unwrap();

    let ca_path = test_dir.join("ca.crt");
    let server_cert_path = test_dir.join("server.crt");
    let server_key_path = test_dir.join("server.key");
    let client_cert_path = test_dir.join("client.crt");
    let client_key_path = test_dir.join("client.key");

    std::fs::write(&ca_path, ca_cert.pem()).unwrap();
    std::fs::write(&server_cert_path, server_cert.pem()).unwrap();
    std::fs::write(&server_key_path, server_key.serialize_pem()).unwrap();
    std::fs::write(&client_cert_path, client_cert.pem()).unwrap();
    std::fs::write(&client_key_path, client_key.serialize_pem()).unwrap();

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
        let mut root_store = RootCertStore::empty();
        for c in rustls_pemfile::certs(&mut std::io::BufReader::new(
            std::fs::File::open(&ca_path).unwrap(),
        )) {
            root_store.add(c.unwrap()).unwrap();
        }

        let no_client_cert_config = ClientConfig::builder()
            .with_root_certificates(root_store.clone())
            .with_no_client_auth();

        let connector = TlsConnector::from(Arc::new(no_client_cert_config));
        let tcp_stream = TcpStream::connect(ht_addr).await.unwrap();
        let domain = ServerName::try_from("localhost").unwrap().to_owned();

        let handshake_res = connector.connect(domain, tcp_stream).await;
        match handshake_res {
            Ok(mut tls_stream) => {
                use tokio::io::AsyncReadExt;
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
        let mut root_store = RootCertStore::empty();
        for c in rustls_pemfile::certs(&mut std::io::BufReader::new(
            std::fs::File::open(&ca_path).unwrap(),
        )) {
            root_store.add(c.unwrap()).unwrap();
        }

        let client_certs = rustls_pemfile::certs(&mut std::io::BufReader::new(
            std::fs::File::open(&client_cert_path).unwrap(),
        ))
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
        let client_key = rustls_pemfile::private_key(&mut std::io::BufReader::new(
            std::fs::File::open(&client_key_path).unwrap(),
        ))
        .unwrap()
        .unwrap();

        let client_config = ClientConfig::builder()
            .with_root_certificates(root_store)
            .with_client_auth_cert(client_certs, client_key)
            .unwrap();

        let connector = TlsConnector::from(Arc::new(client_config));
        let tcp_stream = TcpStream::connect(ht_addr).await.unwrap();
        let domain = ServerName::try_from("localhost").unwrap().to_owned();

        let tls_stream = connector
            .connect(domain, tcp_stream)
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
}

async fn create_multitenant_test_server(node_id: u64, hub: MeshNetworkHub) -> AxonServer {
    use axon_server::config::TenantEntryConfig;
    let config = ServerConfig {
        node_id,
        data_dir: format!("./target/test-data/node-{}", node_id),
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
    };

    AxonServer::start(config, Some(hub)).await.unwrap()
}

#[tokio::test]
async fn test_ae9_multitenancy_rbac_and_quotas() {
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
        assert!(matches!(resp, AxonFrame::Standard(ref f) if f.opcode == StandardOpcode::AuthOk));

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
        assert!(matches!(resp, AxonFrame::Standard(ref f) if f.opcode == StandardOpcode::AdminOk));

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
        assert!(matches!(resp, AxonFrame::Standard(ref f) if f.opcode == StandardOpcode::AdminOk));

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
        assert!(matches!(resp, AxonFrame::Standard(ref f) if f.opcode == StandardOpcode::PubAck));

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
                serde_json::to_vec(&serde_json::json!({ "token": "acme-worker-token" })).unwrap(),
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
                serde_json::to_vec(&serde_json::json!({ "token": "acme-worker-token" })).unwrap(),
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
                serde_json::to_vec(&serde_json::json!({ "token": "acme-worker-token" })).unwrap(),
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
                serde_json::to_vec(&serde_json::json!({ "token": "acme-worker-token" })).unwrap(),
            ),
        )))
        .await
        .unwrap();
        let r4 = f4.next().await.unwrap().unwrap();
        assert!(matches!(r4, AxonFrame::Standard(ref f) if f.opcode == StandardOpcode::AuthOk));
    }

    server.shutdown().await;
}

#[tokio::test]
async fn test_ae10_http_health_and_prometheus_metrics() {
    use axon_server::config::HttpMetricsConfig;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let hub = MeshNetworkHub::new();
    let config = ServerConfig {
        node_id: 60,
        data_dir: "./target/test-data/node-60".into(),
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
            http: Some(HttpMetricsConfig {
                enabled: true,
                listen_addr: "127.0.0.1:0".into(),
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
        stream.read_to_string(&mut response).await.unwrap();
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
}

#[tokio::test]
async fn test_ae11_protocol_handshake_and_node_drain_for_rolling_updates() {
    use axon_protocol::{HandshakeRequest, HandshakeResponse, capabilities};
    use axon_server::config::{HighThroughputConfig, HttpMetricsConfig};
    use std::net::SocketAddr;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let hub = MeshNetworkHub::new();
    let config = ServerConfig {
        node_id: 70,
        data_dir: "./target/test-data/node-70".into(),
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
            http: Some(HttpMetricsConfig {
                enabled: true,
                listen_addr: "127.0.0.1:0".into(),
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
        s.read_to_end(&mut buf).await.unwrap();
        String::from_utf8_lossy(&buf).to_string()
    }

    let ready_res = send_http(http_addr, "GET /readyz HTTP/1.1\r\n\r\n").await;
    assert!(ready_res.starts_with("HTTP/1.1 200 OK"));

    // 3. Trigger /admin/drain for rolling zero-downtime update
    let drain_res = send_http(http_addr, "POST /admin/drain HTTP/1.1\r\n\r\n").await;
    assert!(drain_res.starts_with("HTTP/1.1 200 OK"));
    assert!(drain_res.contains("DRAINING_STARTED"));

    // 4. Verify /readyz immediately signals 503 DRAINING so load balancers divert traffic
    let draining_ready = send_http(http_addr, "GET /readyz HTTP/1.1\r\n\r\n").await;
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
}

#[tokio::test]
async fn test_ae12_dashboard_heatmap_dlq_replay_purge_and_cron() {
    use axon_server::config::{HighThroughputConfig, HttpMetricsConfig};
    use std::net::SocketAddr;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let hub = MeshNetworkHub::new();
    let config = ServerConfig {
        node_id: 80,
        data_dir: "./target/test-data/node-80".into(),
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
            http: Some(HttpMetricsConfig {
                enabled: true,
                listen_addr: "127.0.0.1:0".into(),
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
    };

    let server = AxonServer::start(config, Some(hub)).await.unwrap();
    let ht_addr = server.ht_addr().unwrap();
    let http_addr = server.http_addr().unwrap();

    async fn http_req(addr: SocketAddr, method: &str, path: &str, body: Option<&str>) -> String {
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
        s.read_to_end(&mut buf).await.unwrap();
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
}
