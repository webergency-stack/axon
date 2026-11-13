use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::Duration;

use axon_edge::AxonEdge;
use axon_edge::config::{EdgeConfig, EdgeTlsConfig, UpstreamAuth};
use axon_edge::mqtt::MqttCodec;
use axon_edge::mux::WebSocketCodec;
use axon_edge::state::decode_deliver_header;
use axon_protocol::bytes::{Bytes, BytesMut};
use axon_protocol::codec::{
    AsyncStream, AxonFrameCodec, DEFAULT_MAX_FRAME_SIZE, Decoder, Encoder, Framed,
};
use axon_protocol::frame::{AxonFrame, StandardFrame};
use axon_protocol::json;
use axon_protocol::opcodes::StandardOpcode;
use axon_server::AxonServer;
use axon_server::config::{
    AclConfig, AuthConfig, AuthProviderConfig, ClusterConfig, ConnectorsConfig,
    HighThroughputConfig, QueueConfigEntry, ServerConfig, TokenEntryConfig,
};
use webergency_stack_core::net::tls::{TlsClientConfig, TlsConnector};
use webergency_stack_core::net::ws::{WsMessage, build_upgrade_request};
use webergency_stack_core::net::{
    MqttConnect, MqttPacket, MqttProperties, MqttPublish, MqttQoS, MqttSubscribe, MqttSubscription,
    MqttVersion, TcpStream,
};
use webergency_stack_core::rt::{sleep, timeout};
use webergency_stack_core::security::crypto::ed25519::Ed25519Keypair;
use webergency_stack_core::security::crypto::x509::{
    RootCertStore, generate_ca_signed_ed25519_cert, generate_self_signed_ed25519_cert,
    keypair_to_pkcs8_pem,
};

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn make_temp_dir(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "axon_edge_test_{}_{}",
        name,
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn make_server_config(data_dir: &str, ht_addr: String) -> ServerConfig {
    ServerConfig {
        node_id: 1,
        data_dir: data_dir.to_string(),
        auto_migrate: true,
        cluster: ClusterConfig {
            listen_addr: "127.0.0.1:0".into(),
            peers: Vec::new(),
            secret: "edge-test-secret-32-bytes-long!".into(),
            shards: 360,
        },
        connectors: ConnectorsConfig {
            high_throughput: Some(HighThroughputConfig {
                enabled: true,
                listen_addr: ht_addr,
                max_frame_size: 16 * 1024 * 1024,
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
                    "edge-admin-token",
                    "admin",
                    "edge-bridge",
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
        queues: vec![
            QueueConfigEntry {
                name: "events".into(),
                queue_type: "pubsub".into(),
                storage_tier: "memory".into(),
                max_messages: 10_000,
                max_bytes: 67_108_864,
                overflow_policy: "drop-oldest".into(),
                lease_timeout_ms: None,
                max_retries: None,
                dlq: None,
                retention_hours: None,
                ack_mode: Some("quorum".into()),
            },
            QueueConfigEntry {
                name: "mqtt".into(),
                queue_type: "pubsub".into(),
                storage_tier: "memory".into(),
                max_messages: 10_000,
                max_bytes: 67_108_864,
                overflow_policy: "drop-oldest".into(),
                lease_timeout_ms: None,
                max_retries: None,
                dlq: None,
                retention_hours: None,
                ack_mode: Some("quorum".into()),
            },
        ],
    }
}

async fn auth_axon_stream<S: AsyncStream>(
    mut framed: Framed<S, AxonFrameCodec>,
    token: &str,
) -> Framed<S, AxonFrameCodec> {
    let hs = json::to_vec(&json::json!({ "version": 1 })).unwrap();
    framed
        .send(AxonFrame::Standard(StandardFrame::new(
            StandardOpcode::Handshake,
            1,
            Bytes::from(hs),
        )))
        .await
        .unwrap();
    match framed.next().await {
        Some(Ok(AxonFrame::Standard(f))) if f.opcode == StandardOpcode::HandshakeOk => {}
        other => panic!("expected HandshakeOk, got {:?}", other),
    }

    let auth = json::to_vec(&json::json!({ "token": token })).unwrap();
    framed
        .send(AxonFrame::Standard(StandardFrame::new(
            StandardOpcode::Auth,
            2,
            Bytes::from(auth),
        )))
        .await
        .unwrap();
    match framed.next().await {
        Some(Ok(AxonFrame::Standard(f))) if f.opcode == StandardOpcode::AuthOk => {}
        other => panic!("expected AuthOk, got {:?}", other),
    }

    framed
}

async fn connect_and_auth(addr: SocketAddr, token: &str) -> Framed<TcpStream, AxonFrameCodec> {
    let stream = TcpStream::connect(addr).await.unwrap();
    let framed = Framed::new(stream, AxonFrameCodec::new(DEFAULT_MAX_FRAME_SIZE));
    auth_axon_stream(framed, token).await
}

async fn subscribe<S: AsyncStream>(
    framed: &mut Framed<S, AxonFrameCodec>,
    queue: &str,
    pattern: &str,
) {
    let sub = json::to_vec(&json::json!({ "queue": queue, "pattern": pattern })).unwrap();
    framed
        .send(AxonFrame::Standard(StandardFrame::new(
            StandardOpcode::Subscribe,
            3,
            Bytes::from(sub),
        )))
        .await
        .unwrap();
    match framed.next().await {
        Some(Ok(AxonFrame::Standard(f))) if f.opcode == StandardOpcode::SubAck => {}
        other => panic!("expected SubAck, got {:?}", other),
    }
}

async fn publish<S: AsyncStream>(
    framed: &mut Framed<S, AxonFrameCodec>,
    queue: &str,
    topic: &str,
    data: &str,
) {
    let pub_payload = json::to_vec(&json::json!({
        "queue": queue,
        "topic": topic,
        "payload": data,
    }))
    .unwrap();
    framed
        .send(AxonFrame::Standard(StandardFrame::new(
            StandardOpcode::Publish,
            4,
            Bytes::from(pub_payload),
        )))
        .await
        .unwrap();
    match framed.next().await {
        Some(Ok(AxonFrame::Standard(f))) if f.opcode == StandardOpcode::PubAck => {}
        other => panic!("expected PubAck, got {:?}", other),
    }
}

async fn recv_deliver<S: AsyncStream>(
    framed: &mut Framed<S, AxonFrameCodec>,
) -> (String, String, String) {
    match timeout(Duration::from_secs(5), framed.next()).await {
        Ok(Some(Ok(AxonFrame::Standard(f)))) if f.opcode == StandardOpcode::Deliver => {
            let (q, t) = decode_deliver_header(&f.payload).expect("valid deliver header");
            let header_len = 4 + q.len() + t.len();
            let body = String::from_utf8_lossy(&f.payload[header_len..]).to_string();
            (q.to_string(), t.to_string(), body)
        }
        other => panic!("expected Deliver frame, got {:?}", other),
    }
}

#[test]
fn test_edge_mesh_multicast_and_offline_buffer() {
    let rt = webergency_stack_core::rt::Builder::new_multi_thread()
        .build()
        .unwrap();

    rt.block_on(async {
        let dir = make_temp_dir("multicast");
        let server_port = free_port();
        let server_addr = format!("127.0.0.1:{}", server_port);

        // 1. Start edge-offline BEFORE axon-server is up to verify offline buffering
        let edge_1_cfg = EdgeConfig {
            edge_id: "edge-1".into(),
            listen_addr: "127.0.0.1:0".into(),
            upstream_addr: server_addr.clone(),
            upstream_auth: UpstreamAuth::Token("edge-admin-token".into()),
            reconnect_interval_ms: 100,
            allow_anonymous: true,
            ..Default::default()
        };
        let edge1 = AxonEdge::start(edge_1_cfg).await.unwrap();
        assert!(!edge1.router.is_uplink_connected());

        let mut dev_a = connect_and_auth(edge1.listen_addr, "").await;
        publish(&mut dev_a, "events", "challenge/1", "buffered-before-mesh").await;
        assert_eq!(edge1.router.offline_queue_len(), 1);

        // 2. Now start core axon-server + edge-2
        let server = AxonServer::start(
            make_server_config(dir.to_str().unwrap(), server_addr.clone()),
            None,
        )
        .await
        .unwrap();
        let mut members = BTreeMap::new();
        members.insert(
            1,
            webergency_stack_core::consensus::BasicNode {
                addr: server.cluster_addr.unwrap().to_string(),
            },
        );
        let _ = server.raft.initialize(members).await;
        sleep(Duration::from_millis(200)).await;
        let core_ht_addr = server.ht_addr.unwrap();

        // Wait for edge-1 uplink to connect and drain offline buffer
        for _ in 0..50 {
            if edge1.router.is_uplink_connected() && edge1.router.offline_queue_len() == 0 {
                break;
            }
            sleep(Duration::from_millis(50)).await;
        }
        assert!(edge1.router.is_uplink_connected());
        assert_eq!(edge1.router.offline_queue_len(), 0);

        let edge2 = AxonEdge::start(EdgeConfig {
            edge_id: "edge-2".into(),
            listen_addr: "127.0.0.1:0".into(),
            upstream_addr: core_ht_addr.to_string(),
            upstream_auth: UpstreamAuth::Token("edge-admin-token".into()),
            reconnect_interval_ms: 100,
            ..Default::default()
        })
        .await
        .unwrap();

        for _ in 0..50 {
            if edge2.router.is_uplink_connected() {
                break;
            }
            sleep(Duration::from_millis(50)).await;
        }
        assert!(edge2.router.is_uplink_connected());

        // 3. Connect two devices to edge-2 subscribing to challenge/#
        let mut dev_b = connect_and_auth(edge2.listen_addr, "").await;
        let mut dev_c = connect_and_auth(edge2.listen_addr, "").await;
        subscribe(&mut dev_b, "events", "challenge/#").await;
        subscribe(&mut dev_c, "events", "challenge/#").await;

        sleep(Duration::from_millis(100)).await;

        // 4. Device A on edge-1 publishes -> mesh -> edge-2 multicasts to B & C
        publish(&mut dev_a, "events", "challenge/42", "hello-from-edge-1").await;

        let (qb, tb, body_b) = recv_deliver(&mut dev_b).await;
        let (qc, tc, body_c) = recv_deliver(&mut dev_c).await;

        assert_eq!(
            (qb.as_str(), tb.as_str(), body_b.as_str()),
            ("events", "challenge/42", "hello-from-edge-1")
        );
        assert_eq!(
            (qc.as_str(), tc.as_str(), body_c.as_str()),
            ("events", "challenge/42", "hello-from-edge-1")
        );

        edge1.shutdown().await;
        edge2.shutdown().await;
        server.shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);
    });
}

#[test]
fn test_single_port_tls_multiplexing_binary_ws_mqtt_and_healthz() {
    let rt = webergency_stack_core::rt::Builder::new_multi_thread()
        .build()
        .unwrap();

    rt.block_on(async {
        let dir = make_temp_dir("tls_mux");

        // 1. Generate CA + Server Ed25519 TLS cert for axon-edge (:443 style)
        let ca_key = Ed25519Keypair::generate().unwrap();
        let (_ca_der, ca_pem) = generate_self_signed_ed25519_cert("Edge Test CA", &[], &ca_key);
        let edge_key = Ed25519Keypair::generate().unwrap();
        let (_edge_der, edge_cert_pem) = generate_ca_signed_ed25519_cert(
            "localhost",
            &["localhost", "127.0.0.1"],
            false,
            "Edge Test CA",
            &edge_key,
            &ca_key,
        );

        let cert_path = dir.join("edge.crt");
        let key_path = dir.join("edge.key");
        std::fs::write(&cert_path, &edge_cert_pem).unwrap();
        std::fs::write(&key_path, keypair_to_pkcs8_pem(&edge_key)).unwrap();

        let mut root_store = RootCertStore::new();
        root_store.add_pem_bundle(&ca_pem).unwrap();
        let tls_connector = TlsConnector::new(TlsClientConfig::with_root_store(root_store));

        // 2. Start core AxonServer
        let server = AxonServer::start(
            make_server_config(dir.to_str().unwrap(), "127.0.0.1:0".into()),
            None,
        )
        .await
        .unwrap();
        let mut members = BTreeMap::new();
        members.insert(
            1,
            webergency_stack_core::consensus::BasicNode {
                addr: server.cluster_addr.unwrap().to_string(),
            },
        );
        let _ = server.raft.initialize(members).await;
        sleep(Duration::from_millis(200)).await;

        // 3. Start single-port TLS-enabled AxonEdge
        let mut edge_cfg = EdgeConfig {
            edge_id: "edge-tls-443".into(),
            listen_addr: "127.0.0.1:0".into(),
            upstream_addr: server.ht_addr.unwrap().to_string(),
            upstream_auth: UpstreamAuth::Token("edge-admin-token".into()),
            reconnect_interval_ms: 100,
            mqtt_default_queue: "events".into(),
            allow_anonymous: false,
            tls: Some(EdgeTlsConfig {
                cert_path: cert_path.to_str().unwrap().into(),
                key_path: key_path.to_str().unwrap().into(),
                ca_cert_path: None,
                require_client_cert: false,
            }),
            ..Default::default()
        };
        edge_cfg
            .static_tokens
            .insert("device-secret-123".into(), "phone".into());

        let edge = AxonEdge::start(edge_cfg).await.unwrap();
        for _ in 0..50 {
            if edge.router.is_uplink_connected() {
                break;
            }
            sleep(Duration::from_millis(50)).await;
        }
        assert!(edge.router.is_uplink_connected());
        let mux_addr = edge.listen_addr;

        // --- Protocol A: HTTPS /healthz on mux_addr ---
        {
            let tcp = TcpStream::connect(mux_addr).await.unwrap();
            let mut tls = tls_connector.connect(tcp, "localhost").await.unwrap();
            tls.write_all(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\n\r\n")
                .await
                .unwrap();
            tls.flush().await.unwrap();
            let mut buf = [0u8; 1024];
            let n = tls.read(&mut buf).await.unwrap();
            let resp = String::from_utf8_lossy(&buf[..n]);
            assert!(resp.starts_with("HTTP/1.1 200 OK"), "got: {}", resp);
            assert!(resp.contains("\"uplink_connected\":true"), "got: {}", resp);
        }

        // --- Protocol B: Axon 0xA801 Binary over TLS on mux_addr (subscribes to iot/#) ---
        let mut bin_client = {
            let tcp = TcpStream::connect(mux_addr).await.unwrap();
            let tls = tls_connector.connect(tcp, "localhost").await.unwrap();
            let framed = Framed::new(tls, AxonFrameCodec::new(DEFAULT_MAX_FRAME_SIZE));
            let mut authed = auth_axon_stream(framed, "device-secret-123").await;
            subscribe(&mut authed, "events", "iot/#").await;
            authed
        };

        // --- Protocol C: Axon over WebSocket (WSS) on mux_addr (subscribes to iot/#) ---
        let mut ws_client = {
            let tcp = TcpStream::connect(mux_addr).await.unwrap();
            let mut tls = tls_connector.connect(tcp, "localhost").await.unwrap();
            let req = build_upgrade_request("localhost", "/", "dGhlIHNhbXBsZSBub25jZQ==");
            tls.write_all(req.as_bytes()).await.unwrap();
            tls.flush().await.unwrap();
            let mut resp_buf = [0u8; 1024];
            let n = tls.read(&mut resp_buf).await.unwrap();
            assert!(String::from_utf8_lossy(&resp_buf[..n]).starts_with("HTTP/1.1 101"));

            let mut ws = Framed::new(tls, WebSocketCodec::client());
            let mut codec = AxonFrameCodec::new(DEFAULT_MAX_FRAME_SIZE);
            let mut buf = BytesMut::new();

            // Handshake over WS
            let hs = StandardFrame::new(
                StandardOpcode::Handshake,
                1,
                Bytes::from_static(b"{\"version\":1}"),
            );
            codec.encode(AxonFrame::Standard(hs), &mut buf).unwrap();
            ws.send(WsMessage::Binary(buf.to_vec())).await.unwrap();
            let _ = ws.next().await.unwrap().unwrap();

            // Auth over WS
            buf.clear();
            let auth = StandardFrame::new(
                StandardOpcode::Auth,
                2,
                Bytes::from_static(b"{\"token\":\"device-secret-123\"}"),
            );
            codec.encode(AxonFrame::Standard(auth), &mut buf).unwrap();
            ws.send(WsMessage::Binary(buf.to_vec())).await.unwrap();
            let _ = ws.next().await.unwrap().unwrap();

            // Subscribe over WS
            buf.clear();
            let sub = StandardFrame::new(
                StandardOpcode::Subscribe,
                3,
                Bytes::from_static(b"{\"queue\":\"events\",\"pattern\":\"iot/#\"}"),
            );
            codec.encode(AxonFrame::Standard(sub), &mut buf).unwrap();
            ws.send(WsMessage::Binary(buf.to_vec())).await.unwrap();
            let _ = ws.next().await.unwrap().unwrap();

            ws
        };

        // --- Protocol D: Native MQTT v5 over TLS (MQTTS) on mux_addr (subscribes to iot/#) ---
        let mut mqtt_client = {
            let tcp = TcpStream::connect(mux_addr).await.unwrap();
            let tls = tls_connector.connect(tcp, "localhost").await.unwrap();
            let mut mqtt = Framed::new(tls, MqttCodec::new(DEFAULT_MAX_FRAME_SIZE));
            mqtt.send((
                MqttPacket::Connect(MqttConnect {
                    version: MqttVersion::V5,
                    clean_start: true,
                    keep_alive_secs: 60,
                    properties: MqttProperties::default(),
                    client_id: "iot-esp32-1".into(),
                    username: Some("esp32".into()),
                    password: Some(b"device-secret-123".to_vec()),
                }),
                MqttVersion::V5,
            ))
            .await
            .unwrap();
            match mqtt.next().await {
                Some(Ok((MqttPacket::ConnAck(ack), _))) => assert_eq!(ack.reason_code, 0x00),
                other => panic!("expected MQTT ConnAck, got {:?}", other),
            }

            mqtt.send((
                MqttPacket::Subscribe(MqttSubscribe {
                    packet_id: 10,
                    properties: MqttProperties::default(),
                    subscriptions: vec![MqttSubscription {
                        topic_filter: "iot/#".into(),
                        qos: MqttQoS::AtLeastOnce,
                    }],
                }),
                MqttVersion::V5,
            ))
            .await
            .unwrap();
            match mqtt.next().await {
                Some(Ok((MqttPacket::SubAck(ack), _))) => assert_eq!(ack.packet_id, 10),
                other => panic!("expected MQTT SubAck, got {:?}", other),
            }
            mqtt
        };

        sleep(Duration::from_millis(100)).await;

        // --- Protocol E: MQTT over WebSocket (WSS + Sec-WebSocket-Protocol: mqtt) publishes! ---
        {
            let tcp = TcpStream::connect(mux_addr).await.unwrap();
            let mut tls = tls_connector.connect(tcp, "localhost").await.unwrap();
            let req = concat!(
                "GET /mqtt HTTP/1.1\r\n",
                "Host: localhost\r\n",
                "Upgrade: websocket\r\n",
                "Connection: Upgrade\r\n",
                "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n",
                "Sec-WebSocket-Version: 13\r\n",
                "Sec-WebSocket-Protocol: mqtt\r\n\r\n"
            );
            tls.write_all(req.as_bytes()).await.unwrap();
            tls.flush().await.unwrap();
            let mut resp_buf = [0u8; 1024];
            let n = tls.read(&mut resp_buf).await.unwrap();
            let resp_str = String::from_utf8_lossy(&resp_buf[..n]);
            assert!(resp_str.contains("Sec-WebSocket-Protocol: mqtt"));

            let mut ws = Framed::new(tls, WebSocketCodec::client());
            let conn_bytes = MqttPacket::Connect(MqttConnect {
                version: MqttVersion::V5,
                clean_start: true,
                keep_alive_secs: 60,
                properties: MqttProperties::default(),
                client_id: "iot-ws-pub".into(),
                username: None,
                password: Some(b"device-secret-123".to_vec()),
            })
            .encode(MqttVersion::V5);
            ws.send(WsMessage::Binary(conn_bytes)).await.unwrap();
            let _connack = ws.next().await.unwrap().unwrap();

            let pub_bytes = MqttPacket::Publish(MqttPublish {
                dup: false,
                qos: MqttQoS::AtLeastOnce,
                retain: false,
                topic: "iot/sensor-7".into(),
                packet_id: Some(77),
                properties: MqttProperties::default(),
                payload: b"temp=23.5".to_vec(),
            })
            .encode(MqttVersion::V5);
            ws.send(WsMessage::Binary(pub_bytes)).await.unwrap();
            let _puback = ws.next().await.unwrap().unwrap();
        }

        // Verify ALL 3 subscribers (0xA801 TLS, WSS, and Native MQTTS) receive the multicast!
        let (q1, t1, b1) = recv_deliver(&mut bin_client).await;
        assert_eq!(
            (q1.as_str(), t1.as_str(), b1.as_str()),
            ("events", "iot/sensor-7", "temp=23.5")
        );

        let ws_msg = timeout(Duration::from_secs(5), ws_client.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        match ws_msg {
            WsMessage::Binary(bin) => {
                let mut dec = AxonFrameCodec::new(DEFAULT_MAX_FRAME_SIZE);
                let mut b = BytesMut::from(&bin[..]);
                let Some(AxonFrame::Standard(sf)) = dec.decode(&mut b).unwrap() else {
                    panic!("expected StandardFrame inside WS Binary");
                };
                assert_eq!(sf.opcode, StandardOpcode::Deliver);
                let (q2, t2) = decode_deliver_header(&sf.payload).unwrap();
                let body2 = String::from_utf8_lossy(&sf.payload[4 + q2.len() + t2.len()..]);
                assert_eq!(
                    (q2, t2, body2.as_ref()),
                    ("events", "iot/sensor-7", "temp=23.5")
                );
            }
            other => panic!("expected WsMessage::Binary, got {:?}", other),
        }

        let mqtt_msg = timeout(Duration::from_secs(5), mqtt_client.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        match mqtt_msg {
            (MqttPacket::Publish(p), _) => {
                assert_eq!(p.topic, "iot/sensor-7");
                assert_eq!(p.payload, b"temp=23.5");
            }
            other => panic!("expected MqttPacket::Publish, got {:?}", other),
        }

        edge.shutdown().await;
        server.shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);
    });
}
