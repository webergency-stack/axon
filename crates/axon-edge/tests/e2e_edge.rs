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

#[test]
fn test_aegis_attenuated_phone_e2e_across_axon_and_mqtt() {
    use std::collections::BTreeMap;
    use std::time::{SystemTime, UNIX_EPOCH};
    use webergency_stack_core::net::{MqttPacket, MqttSubAck};
    use webergency_stack_core::security::Ed25519Keypair;
    use webergency_stack_core::security::auth::{AegisBlock, AegisToken, ClaimValue};
    use webergency_stack_core::security::crypto::base64::{decode_url_safe, encode_url_safe};

    let rt = webergency_stack_core::rt::Builder::new_multi_thread()
        .build()
        .unwrap();

    rt.block_on(async {
        let dir = make_temp_dir("aegis_phone_e2e");
        let root_kp = Ed25519Keypair::generate().unwrap();

        let ht_port = free_port();
        let ht_addr = format!("127.0.0.1:{}", ht_port);
        let mut server_cfg = make_server_config(&dir.to_string_lossy(), ht_addr.clone());
        server_cfg.auth.providers.push(AuthProviderConfig {
            provider_type: "aegis".into(),
            tokens: None,
            algorithm: None,
            secret: Some(root_kp.public_key_hex()),
            issuer: Some("root".into()),
        });

        let server = AxonServer::start(server_cfg, None).await.unwrap();
        let mut members = BTreeMap::new();
        members.insert(
            1u64,
            webergency_stack_core::consensus::BasicNode {
                addr: server
                    .cluster_addr
                    .map(|a| a.to_string())
                    .unwrap_or_default(),
            },
        );
        let _ = server.raft.initialize(members).await;
        sleep(Duration::from_millis(150)).await;

        let edge_cfg = EdgeConfig {
            edge_id: "edge-aegis".into(),
            listen_addr: "127.0.0.1:0".into(),
            upstream_addr: ht_addr.clone(),
            upstream_auth: UpstreamAuth::Token("edge-admin-token".into()),
            reconnect_interval_ms: 50,
            mqtt_default_queue: "events".into(),
            allow_anonymous: false,
            ..Default::default()
        };
        edge_cfg
            .register_aegis_root_key_hex("root", &root_kp.public_key_hex())
            .unwrap();

        let edge = AxonEdge::start(edge_cfg).await.unwrap();
        for _ in 0..40 {
            if edge.router.is_uplink_connected() {
                break;
            }
            sleep(Duration::from_millis(50)).await;
        }
        assert!(edge.router.is_uplink_connected());

        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;

        // 1. Root mints an open-narrowable bearer token bound to subject "u_42"
        let root_tok = AegisToken::create(
            "root",
            &root_kp,
            AegisBlock::builder()
                .id("blk-root")
                .claim("sub", ClaimValue::String("u_42".into()))
                .claim("roles", ClaimValue::StringList(vec!["super_admin".into()]))
                .allow("axon", "topic:**", ["publish", "subscribe"])
                .build()
                .unwrap(),
        )
        .unwrap();

        // Corrupt tail_seed on open bearer token -> must be rejected by edge & MQTT
        let raw_open = root_tok.to_string();
        let mut open_wire = decode_url_safe(raw_open.split_once('_').unwrap().1).unwrap();
        let wire_len = open_wire.len();
        open_wire[wire_len - 1] ^= 0xff;
        let tampered_open = format!("aegis_{}", encode_url_safe(&open_wire));

        // 2. Narrow & seal (0x02) for phone user u_42
        let attenuated = root_tok
            .narrow_with_seal(
                AegisBlock::builder()
                    .id("blk-phone-u42")
                    .exp_ms(now_ms + 60_000)
                    .allow("axon", "topic:challenge/**", ["publish", "subscribe"])
                    .allow("axon", "topic:user/${sub}", ["publish", "subscribe"])
                    .build()
                    .unwrap(),
                true,
            )
            .unwrap();
        assert!(
            attenuated
                .narrow(AegisBlock::builder().build().unwrap())
                .is_err()
        );
        let phone_token = attenuated.encode().unwrap();

        // 3. Reject tampered tail_seed token at Auth (0xA801) and MQTT CONNECT
        {
            let stream = TcpStream::connect(edge.listen_addr).await.unwrap();
            let mut framed = Framed::new(stream, AxonFrameCodec::new(DEFAULT_MAX_FRAME_SIZE));
            framed
                .send(AxonFrame::Standard(StandardFrame::new(
                    StandardOpcode::Handshake,
                    1,
                    Bytes::from_static(br#"{"version":1}"#),
                )))
                .await
                .unwrap();
            let _ = framed.next().await.unwrap().unwrap();
            let auth_payload = json::to_vec(&json::json!({ "token": tampered_open })).unwrap();
            framed
                .send(AxonFrame::Standard(StandardFrame::new(
                    StandardOpcode::Auth,
                    2,
                    Bytes::from(auth_payload),
                )))
                .await
                .unwrap();
            match framed.next().await {
                Some(Ok(AxonFrame::Standard(f))) => assert_eq!(f.opcode, StandardOpcode::Error),
                other => panic!(
                    "expected Error rejecting tampered Aegis token, got {:?}",
                    other
                ),
            }
        }
        {
            let stream = TcpStream::connect(edge.listen_addr).await.unwrap();
            let mut mqtt = Framed::new(stream, MqttCodec::new(DEFAULT_MAX_FRAME_SIZE));
            mqtt.send((
                MqttPacket::Connect(MqttConnect {
                    version: MqttVersion::V5,
                    clean_start: true,
                    keep_alive_secs: 30,
                    properties: MqttProperties::default(),
                    client_id: "phone-tampered".into(),
                    username: Some("u_42".into()),
                    password: Some(tampered_open.as_bytes().to_vec()),
                }),
                MqttVersion::V5,
            ))
            .await
            .unwrap();
            match mqtt.next().await {
                Some(Ok((MqttPacket::ConnAck(ack), _))) => assert_ne!(ack.reason_code, 0x00),
                other => panic!(
                    "expected non-zero MQTT ConnAck for tampered token, got {:?}",
                    other
                ),
            }
        }

        // 4. Phone A connects over 0xA801 with attenuated phone_token & subscribes to allowed topics
        let mut phone_a = connect_and_auth(edge.listen_addr, &phone_token).await;
        subscribe(&mut phone_a, "events", "challenge/#").await;
        subscribe(&mut phone_a, "events", "user/u_42").await;

        // 5. Phone B connects over MQTT with phone_token; challenge/# allowed, user/u_99 denied (0x87)
        let mut phone_b = {
            let stream = TcpStream::connect(edge.listen_addr).await.unwrap();
            let mut mqtt = Framed::new(stream, MqttCodec::new(DEFAULT_MAX_FRAME_SIZE));
            mqtt.send((
                MqttPacket::Connect(MqttConnect {
                    version: MqttVersion::V5,
                    clean_start: true,
                    keep_alive_secs: 30,
                    properties: MqttProperties::default(),
                    client_id: "phone-b-mqtt".into(),
                    username: Some("u_42".into()),
                    password: Some(phone_token.as_bytes().to_vec()),
                }),
                MqttVersion::V5,
            ))
            .await
            .unwrap();
            match mqtt.next().await {
                Some(Ok((MqttPacket::ConnAck(ack), _))) => assert_eq!(ack.reason_code, 0x00),
                other => panic!("expected MQTT ConnAck 0x00, got {:?}", other),
            }

            mqtt.send((
                MqttPacket::Subscribe(MqttSubscribe {
                    packet_id: 11,
                    properties: MqttProperties::default(),
                    subscriptions: vec![
                        MqttSubscription {
                            topic_filter: "challenge/room_7".into(),
                            qos: MqttQoS::AtLeastOnce,
                        },
                        MqttSubscription {
                            topic_filter: "user/u_99".into(),
                            qos: MqttQoS::AtLeastOnce,
                        },
                    ],
                }),
                MqttVersion::V5,
            ))
            .await
            .unwrap();
            match mqtt.next().await {
                Some(Ok((MqttPacket::SubAck(MqttSubAck { return_codes, .. }), _))) => {
                    assert_eq!(return_codes, vec![1, 0x87]);
                }
                other => panic!("expected MQTT SubAck, got {:?}", other),
            }
            mqtt
        };

        sleep(Duration::from_millis(80)).await;

        // 6. Publish allowed topics across edge & verify delivery to Phone A (0xA801) and Phone B (MQTT)
        let mut phone_pub = connect_and_auth(edge.listen_addr, &phone_token).await;
        publish(&mut phone_pub, "events", "challenge/room_7", "move:e4").await;
        publish(&mut phone_pub, "events", "user/u_42", "inbox:ping").await;

        let d1 = recv_deliver(&mut phone_a).await;
        let d2 = recv_deliver(&mut phone_a).await;
        let got = vec![d1, d2];
        assert!(
            got.iter()
                .any(|(q, t, b)| q == "events" && t == "challenge/room_7" && b == "move:e4")
        );
        assert!(
            got.iter()
                .any(|(q, t, b)| q == "events" && t == "user/u_42" && b == "inbox:ping")
        );

        match timeout(Duration::from_secs(5), phone_b.next()).await {
            Ok(Some(Ok((MqttPacket::Publish(p), _)))) => {
                assert_eq!(p.topic, "challenge/room_7");
                assert_eq!(p.payload, b"move:e4");
            }
            other => panic!("expected MQTT Deliver on challenge/room_7, got {:?}", other),
        }

        // 7. Unauthorized publish / wildcard escalation over 0xA801 on axon-edge must return Error
        for bad_topic in ["user/u_99", "user/#"] {
            let sub =
                json::to_vec(&json::json!({ "queue": "events", "pattern": bad_topic })).unwrap();
            phone_a
                .send(AxonFrame::Standard(StandardFrame::new(
                    StandardOpcode::Subscribe,
                    50,
                    Bytes::from(sub),
                )))
                .await
                .unwrap();
            match phone_a.next().await {
                Some(Ok(AxonFrame::Standard(f))) => assert_eq!(f.opcode, StandardOpcode::Error),
                other => panic!(
                    "expected Error for subscribe '{}', got {:?}",
                    bad_topic, other
                ),
            }
        }
        {
            let pub_bad = json::to_vec(&json::json!({
                "queue": "events",
                "topic": "user/u_99",
                "payload": "forged",
            }))
            .unwrap();
            phone_a
                .send(AxonFrame::Standard(StandardFrame::new(
                    StandardOpcode::Publish,
                    51,
                    Bytes::from(pub_bad),
                )))
                .await
                .unwrap();
            match phone_a.next().await {
                Some(Ok(AxonFrame::Standard(f))) => assert_eq!(f.opcode, StandardOpcode::Error),
                other => panic!("expected Error for publish 'user/u_99', got {:?}", other),
            }
        }

        // 8. Direct axon-server Aegis auth, ACL, and admin enforcement check
        {
            let mut direct = connect_and_auth(ht_addr.parse().unwrap(), &phone_token).await;
            subscribe(&mut direct, "events", "user/u_42").await;
            let bad_sub =
                json::to_vec(&json::json!({ "queue": "events", "pattern": "user/u_99" })).unwrap();
            direct
                .send(AxonFrame::Standard(StandardFrame::new(
                    StandardOpcode::Subscribe,
                    60,
                    Bytes::from(bad_sub),
                )))
                .await
                .unwrap();
            match direct.next().await {
                Some(Ok(AxonFrame::Standard(f))) => assert_eq!(f.opcode, StandardOpcode::Error),
                other => panic!("expected axon-server Error for user/u_99, got {:?}", other),
            }

            // Even with roles=["super_admin"], inline topic-only rules must deny admin operations
            let admin_req = json::to_vec(&json::json!({ "action": "cluster_status" })).unwrap();
            direct
                .send(AxonFrame::Standard(StandardFrame::new(
                    StandardOpcode::Admin,
                    61,
                    Bytes::from(admin_req),
                )))
                .await
                .unwrap();
            match direct.next().await {
                Some(Ok(AxonFrame::Standard(f))) => {
                    assert_eq!(f.opcode, StandardOpcode::Error);
                    let msg = std::str::from_utf8(&f.payload).unwrap_or("");
                    assert!(
                        msg.contains("Unauthorized"),
                        "expected Unauthorized error, got {msg}"
                    );
                }
                other => panic!(
                    "expected axon-server Error denying admin for topic Aegis token, got {:?}",
                    other
                ),
            }
        }

        // 9. Open bearer narrow + seal (0x03) workflow
        {
            let bearer_root = AegisToken::create(
                "root",
                &root_kp,
                AegisBlock::builder()
                    .id("blk-bearer-root")
                    .claim("sub", ClaimValue::String("u_77".into()))
                    .allow("axon", "topic:**", ["publish", "subscribe"])
                    .build()
                    .unwrap(),
            )
            .unwrap();

            let narrowed = bearer_root
                .narrow(
                    AegisBlock::builder()
                        .id("blk-bearer-sealed")
                        .exp_ms(now_ms + 60_000)
                        .allow("axon", "topic:user/${sub}", ["publish", "subscribe"])
                        .build()
                        .unwrap(),
                )
                .unwrap();
            let sealed_bearer = narrowed.seal().unwrap();
            assert!(sealed_bearer.is_sealed());
            let mut authed = connect_and_auth(edge.listen_addr, &sealed_bearer.to_string()).await;
            subscribe(&mut authed, "events", "user/u_77").await;
        }

        edge.shutdown().await;
        server.shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);
    });
}

#[test]
fn test_edge_unified_workqueue_stream_proxy_and_failover() {
    use axon_edge::state::encode_publish_payload;
    use std::collections::BTreeMap;
    use std::time::{SystemTime, UNIX_EPOCH};
    use webergency_stack_core::security::Ed25519Keypair;
    use webergency_stack_core::security::auth::{AegisBlock, AegisToken, ClaimValue};

    let rt = webergency_stack_core::rt::Builder::new_multi_thread()
        .build()
        .unwrap();

    rt.block_on(async {
        let dir = make_temp_dir("edge_work_stream_failover");
        let root_kp = Ed25519Keypair::generate().unwrap();
        let dead_port = free_port();
        let ht_port = free_port();
        let ht_addr = format!("127.0.0.1:{}", ht_port);

        let mut server_cfg = make_server_config(&dir.to_string_lossy(), ht_addr.clone());
        server_cfg.queues.push(QueueConfigEntry {
            name: "jobs.resize".into(),
            queue_type: "single_consumer".into(),
            storage_tier: "memory".into(),
            max_messages: 10_000,
            max_bytes: 67_108_864,
            overflow_policy: "reject-publish".into(),
            lease_timeout_ms: Some(10_000),
            max_retries: Some(3),
            dlq: None,
            retention_hours: None,
            ack_mode: Some("quorum".into()),
        });
        server_cfg.queues.push(QueueConfigEntry {
            name: "audit.events".into(),
            queue_type: "multi_consumer".into(),
            storage_tier: "memory".into(),
            max_messages: 10_000,
            max_bytes: 67_108_864,
            overflow_policy: "reject-publish".into(),
            lease_timeout_ms: None,
            max_retries: None,
            dlq: None,
            retention_hours: None,
            ack_mode: Some("quorum".into()),
        });

        let server = AxonServer::start(server_cfg, None).await.unwrap();
        let mut members = BTreeMap::new();
        members.insert(
            1u64,
            webergency_stack_core::consensus::BasicNode {
                addr: server
                    .cluster_addr
                    .map(|a| a.to_string())
                    .unwrap_or_default(),
            },
        );
        let _ = server.raft.initialize(members).await;
        sleep(Duration::from_millis(250)).await;

        let toml_cfg = format!(
            r#"
edge_id = "edge-toml-failover"
listen_addr = "127.0.0.1:0"
upstream_addrs = ["127.0.0.1:{dead_port}", "{ht_addr}"]
upstream_token = "edge-admin-token"
reconnect_interval_ms = 50
allow_anonymous = false

[auth.aegis_root_keys]
root = "{root_pk}"
"#,
            dead_port = dead_port,
            ht_addr = ht_addr,
            root_pk = root_kp.public_key_hex(),
        );
        let edge_cfg = EdgeConfig::from_toml_str(&toml_cfg).unwrap();
        let edge = AxonEdge::start(edge_cfg).await.unwrap();

        for _ in 0..60 {
            if edge.router.is_uplink_connected() {
                break;
            }
            sleep(Duration::from_millis(50)).await;
        }
        assert!(
            edge.router.is_uplink_connected(),
            "edge should fail over from dead port to live server"
        );

        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;

        let tok = AegisToken::create_with_options(
            "aegis",
            "root",
            &root_kp,
            AegisBlock::builder()
                .id("blk-unified-client")
                .claim("sub", ClaimValue::String("svc_worker".into()))
                .exp_ms(now_ms + 60_000)
                .allow(
                    "axon",
                    "queue:jobs.resize",
                    ["publish", "subscribe", "ack", "state:read"],
                )
                .allow(
                    "axon",
                    "queue:audit.events",
                    ["publish", "subscribe", "ack", "state:read"],
                )
                .allow("axon", "topic:events/**", ["publish", "subscribe"])
                .build()
                .unwrap(),
            true,
        )
        .unwrap()
        .encode()
        .unwrap();

        // Connect ONE client to axon-edge and run both WorkQueue & Stream operations
        let mut client = connect_and_auth(edge.listen_addr, &tok).await;

        // A) WorkQueue: Publish -> Subscribe -> Deliver -> JobProgress -> Ack
        let wq_pub = json::to_vec(&json::json!({
            "queue": "jobs.resize",
            "payload": "img_001",
        }))
        .unwrap();
        client
            .send(AxonFrame::Standard(
                StandardFrame::new(StandardOpcode::Publish, 101, Bytes::from(wq_pub)).with_flags(
                    axon_protocol::frame::FrameFlags {
                        ack_quorum: true,
                        ..Default::default()
                    },
                ),
            ))
            .await
            .unwrap();
        match timeout(Duration::from_secs(5), client.next()).await {
            Ok(Some(Ok(AxonFrame::Standard(f)))) => assert_eq!(f.opcode, StandardOpcode::PubAck),
            other => panic!("expected WorkQueue PubAck, got {:?}", other),
        }

        let wq_sub = axon_edge::state::encode_subscribe_payload("jobs.resize", "");
        client
            .send(AxonFrame::Standard(StandardFrame::new(
                StandardOpcode::Subscribe,
                102,
                wq_sub,
            )))
            .await
            .unwrap();

        let mut got_suback = false;
        let mut delivered_msg_id: Option<u64> = None;
        for _ in 0..4 {
            match timeout(Duration::from_secs(5), client.next()).await {
                Ok(Some(Ok(AxonFrame::Standard(f)))) if f.opcode == StandardOpcode::SubAck => {
                    got_suback = true;
                }
                Ok(Some(Ok(AxonFrame::Standard(f)))) if f.opcode == StandardOpcode::Deliver => {
                    let q_len = u16::from_be_bytes([f.payload[0], f.payload[1]]) as usize;
                    let q_name = std::str::from_utf8(&f.payload[2..2 + q_len]).unwrap();
                    assert_eq!(q_name, "jobs.resize");
                    let m_off = 2 + q_len;
                    let msg_id =
                        u64::from_be_bytes(f.payload[m_off..m_off + 8].try_into().unwrap());
                    let body = std::str::from_utf8(&f.payload[m_off + 8..]).unwrap();
                    assert!(
                        body.contains("img_001"),
                        "unexpected work payload: {}",
                        body
                    );
                    delivered_msg_id = Some(msg_id);
                }
                other => panic!("unexpected frame during WorkQueue consume: {:?}", other),
            }
            if got_suback && delivered_msg_id.is_some() {
                break;
            }
        }
        assert!(got_suback, "missing WorkQueue SubAck");
        let msg_id = delivered_msg_id.expect("missing WorkQueue Deliver");

        let prog_payload = json::to_vec(&json::json!({
            "queue": "jobs.resize",
            "message_id": msg_id,
            "progress": 50,
        }))
        .unwrap();
        client
            .send(AxonFrame::Standard(StandardFrame::new(
                StandardOpcode::JobProgress,
                103,
                Bytes::from(prog_payload),
            )))
            .await
            .unwrap();
        match timeout(Duration::from_secs(5), client.next()).await {
            Ok(Some(Ok(AxonFrame::Standard(f)))) => assert_eq!(f.opcode, StandardOpcode::CmdAck),
            other => panic!("expected CmdAck for JobProgress, got {:?}", other),
        }

        let mut ack_buf = BytesMut::with_capacity(2 + "jobs.resize".len() + 8);
        ack_buf.put_u16("jobs.resize".len() as u16);
        ack_buf.put_slice(b"jobs.resize");
        ack_buf.put_u64(msg_id);
        client
            .send(AxonFrame::Standard(StandardFrame::new(
                StandardOpcode::Ack,
                104,
                ack_buf.freeze(),
            )))
            .await
            .unwrap();
        match timeout(Duration::from_secs(5), client.next()).await {
            Ok(Some(Ok(AxonFrame::Standard(f)))) => assert_eq!(f.opcode, StandardOpcode::CmdAck),
            other => panic!("expected CmdAck for Ack, got {:?}", other),
        }

        // B) Stream: Publish -> FetchOffset -> CommitOffset
        let stream_pub = encode_publish_payload("audit.events", "", b"evt_login");
        client
            .send(AxonFrame::Standard(
                StandardFrame::new(StandardOpcode::Publish, 201, stream_pub).with_flags(
                    axon_protocol::frame::FrameFlags {
                        ack_quorum: true,
                        ..Default::default()
                    },
                ),
            ))
            .await
            .unwrap();
        match timeout(Duration::from_secs(5), client.next()).await {
            Ok(Some(Ok(AxonFrame::Standard(f)))) => assert_eq!(f.opcode, StandardOpcode::PubAck),
            other => panic!("expected Stream PubAck, got {:?}", other),
        }

        let mut fetch_buf = BytesMut::new();
        fetch_buf.put_u16("audit.events".len() as u16);
        fetch_buf.put_slice(b"audit.events");
        fetch_buf.put_u16("grp1".len() as u16);
        fetch_buf.put_slice(b"grp1");
        fetch_buf.put_u64(0);
        fetch_buf.put_u32(10);
        fetch_buf.put_u32(0);
        client
            .send(AxonFrame::Standard(StandardFrame::new(
                StandardOpcode::FetchOffset,
                202,
                fetch_buf.freeze(),
            )))
            .await
            .unwrap();
        match timeout(Duration::from_secs(5), client.next()).await {
            Ok(Some(Ok(AxonFrame::Standard(f)))) => {
                assert_eq!(f.opcode, StandardOpcode::FetchResp);
                assert!(
                    f.payload
                        .windows(b"evt_login".len())
                        .any(|w| w == b"evt_login"),
                    "FetchResp did not contain evt_login"
                );
            }
            other => panic!("expected FetchResp, got {:?}", other),
        }

        let mut commit_buf = BytesMut::new();
        commit_buf.put_u16("audit.events".len() as u16);
        commit_buf.put_slice(b"audit.events");
        commit_buf.put_u16("grp1".len() as u16);
        commit_buf.put_slice(b"grp1");
        commit_buf.put_u64(1);
        commit_buf.put_u32(0);
        client
            .send(AxonFrame::Standard(StandardFrame::new(
                StandardOpcode::CommitOffset,
                203,
                commit_buf.freeze(),
            )))
            .await
            .unwrap();
        match timeout(Duration::from_secs(5), client.next()).await {
            Ok(Some(Ok(AxonFrame::Standard(f)))) => assert_eq!(f.opcode, StandardOpcode::CmdAck),
            other => panic!("expected CmdAck for CommitOffset, got {:?}", other),
        }

        edge.shutdown().await;
        server.shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);
    });
}

#[test]
fn test_edge_aegis_tenant_binding_scoping_and_live_revocation() {
    let rt = webergency_stack_core::rt::Builder::new_multi_thread()
        .build()
        .unwrap();

    rt.block_on(async {
        use std::time::{SystemTime, UNIX_EPOCH};
        use webergency_stack_core::security::auth::{AegisBlock, AegisToken, ClaimValue};

        let dir = make_temp_dir("edge-aegis-rev");
        let root_kp = Ed25519Keypair::generate().unwrap();

        let ht_port = free_port();
        let ht_addr = format!("127.0.0.1:{}", ht_port);
        let mut server_cfg = make_server_config(&dir.to_string_lossy(), ht_addr.clone());
        server_cfg.auth.providers.push(AuthProviderConfig {
            provider_type: "aegis".into(),
            tokens: None,
            algorithm: None,
            secret: Some(root_kp.public_key_hex()),
            issuer: Some("root".into()),
        });
        let mut acme_events = server_cfg.queues[0].clone();
        acme_events.name = "acme/events".into();
        server_cfg.queues.push(acme_events);
        let server = AxonServer::start(server_cfg, None).await.unwrap();

        let edge_cfg = EdgeConfig {
            edge_id: "edge-tenant-guard".into(),
            listen_addr: "127.0.0.1:0".into(),
            upstream_addr: ht_addr,
            upstream_auth: UpstreamAuth::Token("edge-admin-token".into()),
            reconnect_interval_ms: 50,
            allow_anonymous: false,
            ..Default::default()
        };
        edge_cfg
            .register_aegis_root_key_hex("root", &root_kp.public_key_hex())
            .unwrap();
        let edge = AxonEdge::start(edge_cfg).await.unwrap();

        for _ in 0..50 {
            if edge.router.is_uplink_connected() {
                break;
            }
            sleep(Duration::from_millis(50)).await;
        }
        assert!(edge.router.is_uplink_connected());

        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;

        let sub_tok = AegisToken::create_with_options(
            "aegis",
            "root",
            &root_kp,
            AegisBlock::builder()
                .id("blk-acme-live")
                .claim("sub", ClaimValue::String("w_acme".into()))
                .claim("tenant", ClaimValue::String("acme".into()))
                .exp_ms(now_ms + 60_000)
                .allow("axon", "topic:acme/events/**", ["publish", "subscribe"])
                .build()
                .unwrap(),
            true,
        )
        .unwrap()
        .encode()
        .unwrap();

        let pub_tok = AegisToken::create_with_options(
            "aegis",
            "root",
            &root_kp,
            AegisBlock::builder()
                .id("blk-acme-pub")
                .claim("sub", ClaimValue::String("w_acme_pub".into()))
                .claim("tenant", ClaimValue::String("acme".into()))
                .exp_ms(now_ms + 60_000)
                .allow("axon", "topic:acme/events/**", ["publish", "subscribe"])
                .build()
                .unwrap(),
            true,
        )
        .unwrap()
        .encode()
        .unwrap();

        // A. Auth rejects Block 0 tenant/subject mismatches
        {
            let stream = TcpStream::connect(edge.listen_addr).await.unwrap();
            let mut bad_tenant = Framed::new(stream, AxonFrameCodec::default());
            let auth_payload = json::to_vec(&json::json!({
                "token": &sub_tok,
                "tenant_id": "other",
                "subject": "w_acme",
            }))
            .unwrap();
            bad_tenant
                .send(AxonFrame::Standard(StandardFrame::new(
                    StandardOpcode::Auth,
                    1,
                    Bytes::from(auth_payload),
                )))
                .await
                .unwrap();
            match timeout(Duration::from_secs(3), bad_tenant.next()).await {
                Ok(Some(Ok(AxonFrame::Standard(f)))) => {
                    assert_eq!(f.opcode, StandardOpcode::Error);
                    let msg = std::str::from_utf8(&f.payload).unwrap_or("");
                    assert!(msg.contains("tenant mismatch"), "got: {}", msg);
                }
                other => panic!("expected tenant mismatch Error, got {:?}", other),
            }
        }
        {
            let stream = TcpStream::connect(edge.listen_addr).await.unwrap();
            let mut bad_sub = Framed::new(stream, AxonFrameCodec::default());
            let auth_payload = json::to_vec(&json::json!({
                "token": &sub_tok,
                "tenant_id": "acme",
                "subject": "forged",
            }))
            .unwrap();
            bad_sub
                .send(AxonFrame::Standard(StandardFrame::new(
                    StandardOpcode::Auth,
                    2,
                    Bytes::from(auth_payload),
                )))
                .await
                .unwrap();
            match timeout(Duration::from_secs(3), bad_sub.next()).await {
                Ok(Some(Ok(AxonFrame::Standard(f)))) => {
                    assert_eq!(f.opcode, StandardOpcode::Error);
                    let msg = std::str::from_utf8(&f.payload).unwrap_or("");
                    assert!(msg.contains("subject mismatch"), "got: {}", msg);
                }
                other => panic!("expected subject mismatch Error, got {:?}", other),
            }
        }

        // B. Unprefixed targets scope to acme/*; default/* and other/* are rejected
        let mut sub_client = connect_and_auth(edge.listen_addr, &sub_tok).await;
        let mut pub_client = connect_and_auth(edge.listen_addr, &pub_tok).await;

        subscribe(&mut sub_client, "events", "alerts/#").await;
        publish(&mut pub_client, "events", "alerts/1", "hello-acme").await;
        let (delivered_q, delivered_topic, delivered_body) = recv_deliver(&mut sub_client).await;
        assert_eq!(delivered_q, "acme/events");
        assert_eq!(delivered_topic, "alerts/1");
        assert_eq!(delivered_body, "hello-acme");

        for cross_q in ["default/events", "other/events"] {
            let sub_bad =
                json::to_vec(&json::json!({ "queue": cross_q, "pattern": "alerts/#" })).unwrap();
            sub_client
                .send(AxonFrame::Standard(StandardFrame::new(
                    StandardOpcode::Subscribe,
                    10,
                    Bytes::from(sub_bad),
                )))
                .await
                .unwrap();
            match timeout(Duration::from_secs(3), sub_client.next()).await {
                Ok(Some(Ok(AxonFrame::Standard(f)))) => assert_eq!(f.opcode, StandardOpcode::Error),
                other => panic!(
                    "expected Error on cross-tenant edge subscribe '{}', got {:?}",
                    cross_q, other
                ),
            }

            let pub_bad = json::to_vec(&json::json!({
                "queue": cross_q,
                "topic": "alerts/1",
                "payload": "blocked",
            }))
            .unwrap();
            pub_client
                .send(AxonFrame::Standard(StandardFrame::new(
                    StandardOpcode::Publish,
                    11,
                    Bytes::from(pub_bad),
                )))
                .await
                .unwrap();
            match timeout(Duration::from_secs(3), pub_client.next()).await {
                Ok(Some(Ok(AxonFrame::Standard(f)))) => assert_eq!(f.opcode, StandardOpcode::Error),
                other => panic!(
                    "expected Error on cross-tenant edge publish '{}', got {:?}",
                    cross_q, other
                ),
            }
        }

        // C. Revoking active subscriber's Aegis token immediately halts Deliver pushes & disconnects
        edge.config
            .aegis_verifier
            .revoke_token("root.blk-acme-live", Some(now_ms + 60_000));
        publish(&mut pub_client, "events", "alerts/2", "after-revoke").await;

        match timeout(Duration::from_secs(2), sub_client.next()).await {
            Ok(Some(Ok(AxonFrame::Standard(f)))) if f.opcode == StandardOpcode::Deliver => {
                panic!("revoked subscriber must never receive post-revocation Deliver");
            }
            Ok(Some(Ok(other))) => {
                panic!("unexpected frame after subscriber revocation: {:?}", other);
            }
            Ok(None) | Ok(Some(Err(_))) => {}
            Err(_) => panic!("timed out waiting for revoked subscriber disconnect"),
        }

        edge.shutdown().await;
        server.shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);
    });
}
