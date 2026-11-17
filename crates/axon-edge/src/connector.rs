use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axon_protocol::bytes::{Bytes, BytesMut};
use axon_protocol::codec::{
    AsyncStream, AsyncWriteStream, AxonFrameCodec, Decoder, Encoder, Framed,
};
use axon_protocol::frame::{AxonFrame, CompactFrame, FrameFlags, StandardFrame};
use axon_protocol::json;
use axon_protocol::log;
use axon_protocol::opcodes::{CompactOpcode, StandardOpcode};
use axon_protocol::sync::CancellationToken;
use webergency_stack_core::net::TcpListener;
use webergency_stack_core::net::tls::TlsAcceptor;
use webergency_stack_core::net::ws::WsMessage;
use webergency_stack_core::rt::{mpsc, select, spawn, timeout};
use webergency_stack_core::security::auth::VerifiedAegisToken;

use crate::config::EdgeConfig;
use crate::mqtt::handle_mqtt_client;
use crate::mux::{PrefixedStream, SniffedConnection, WebSocketCodec, sniff_and_upgrade};
use crate::state::{EdgeRouter, decode_queue_prefix};

fn current_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[derive(Clone)]
pub(crate) enum ClientAuthState {
    Unauthenticated,
    Anonymous,
    StaticToken(String),
    Aegis(Box<VerifiedAegisToken>),
}

impl ClientAuthState {
    pub(crate) fn initial(config: &EdgeConfig) -> Self {
        if config.allow_anonymous {
            Self::Anonymous
        } else {
            Self::Unauthenticated
        }
    }

    pub(crate) fn is_authenticated(&self) -> bool {
        !matches!(self, Self::Unauthenticated)
    }

    pub(crate) fn is_authorized(
        &self,
        verifier: &webergency_stack_core::security::auth::AegisVerifier,
        action: &str,
        queue: &str,
        topic_or_pattern: Option<&str>,
    ) -> bool {
        match self {
            Self::Unauthenticated => false,
            Self::Anonymous | Self::StaticToken(_) => true,
            Self::Aegis(tok) => {
                if !verifier.is_verified_token_active(tok, current_unix_ms()) {
                    return false;
                }
                let candidates: Vec<String> =
                    if let Some(t) = topic_or_pattern.filter(|s| !s.is_empty()) {
                        let raw_t = t.strip_prefix("topic:").unwrap_or(t);
                        let raw_q = queue.strip_prefix("queue:").unwrap_or(queue);
                        let Some(norm_t) = axon_engine::normalize_mqtt_filter_to_aegis(raw_t) else {
                            return false;
                        };
                        let Some(norm_q) = axon_engine::normalize_mqtt_filter_to_aegis(raw_q) else {
                            return false;
                        };
                        vec![
                            format!("topic:{}/{}", norm_q, norm_t),
                            format!("topic:{}", norm_t),
                            format!("queue:{}", norm_q),
                        ]
                    } else {
                        let raw_q = queue.strip_prefix("queue:").unwrap_or(queue);
                        let Some(norm_q) = axon_engine::normalize_mqtt_filter_to_aegis(raw_q) else {
                            return false;
                        };
                        vec![format!("queue:{}", norm_q), format!("topic:{}", norm_q)]
                    };
                let refs: Vec<(&str, &str)> = candidates.iter().map(|c| ("axon", c.as_str())).collect();
                tok.can_any(&refs, action, None)
            }
        }
    }
}

pub(crate) fn authenticate_token_candidate(
    token: &str,
    config: &EdgeConfig,
) -> Result<ClientAuthState, String> {
    if !token.is_empty() && !token.starts_with("sk_") && config.aegis_verifier.matches_prefix(token)
    {
        return match config.aegis_verifier.verify(token) {
            Ok(verified) => Ok(ClientAuthState::Aegis(Box::new(verified))),
            Err(e) => Err(format!("Aegis verification failed: {}", e)),
        };
    }

    if let Some(subj) = config.static_tokens.get(token) {
        return Ok(ClientAuthState::StaticToken(subj.clone()));
    }

    if !token.is_empty() {
        return Err("Unauthorized: invalid token".to_string());
    }

    if config.allow_anonymous {
        return Ok(ClientAuthState::Anonymous);
    }

    Err("Unauthorized".to_string())
}

pub async fn run_multiplexed_listener(
    listener: TcpListener,
    tls_acceptor: Option<TlsAcceptor>,
    config: Arc<EdgeConfig>,
    router: Arc<EdgeRouter>,
    cancel: CancellationToken,
) {
    loop {
        select! {
            _ = cancel.cancelled() => break,
            res = listener.accept() => {
                match res {
                    Ok((stream, _addr)) => {
                        let _ = stream.set_nodelay(true);
                        let cfg = Arc::clone(&config);
                        let rtr = Arc::clone(&router);
                        let tok = cancel.clone();
                        let tls = tls_acceptor.clone();
                        spawn(async move {
                            if let Some(acceptor) = tls {
                                let hs_timeout = Duration::from_millis(cfg.sniff_timeout_ms);
                                if let Ok(Ok(tls_stream)) = timeout(hs_timeout, acceptor.accept(stream)).await {
                                    dispatch_stream(tls_stream, cfg, rtr, tok).await;
                                }
                            } else {
                                dispatch_stream(stream, cfg, rtr, tok).await;
                            }
                        });
                    }
                    Err(e) => {
                        log::warn!("axon-edge accept error: {}", e);
                    }
                }
            }
        }
    }
}

async fn dispatch_stream<S: AsyncStream>(
    stream: S,
    config: Arc<EdgeConfig>,
    router: Arc<EdgeRouter>,
    cancel: CancellationToken,
) {
    let sniff_timeout = Duration::from_millis(config.sniff_timeout_ms);
    let Ok(sniffed) = sniff_and_upgrade(stream, sniff_timeout).await else {
        return;
    };

    match sniffed {
        SniffedConnection::AxonBinary(prefixed) => {
            handle_axon_binary(prefixed, config, router, cancel).await;
        }
        SniffedConnection::AxonWebSocket(ws_framed) => {
            handle_axon_websocket(ws_framed, config, router, cancel).await;
        }
        SniffedConnection::Mqtt(prefixed) => {
            handle_mqtt_client(prefixed, config, router, cancel).await;
        }
        SniffedConnection::MqttOverWs(ws_bytes) => {
            handle_mqtt_client(ws_bytes, config, router, cancel).await;
        }
        SniffedConnection::HttpProbe {
            stream,
            request_head,
        } => {
            handle_http_probe(stream, &request_head, &config, &router).await;
        }
    }
}

async fn handle_axon_binary<S: AsyncStream>(
    stream: PrefixedStream<S>,
    config: Arc<EdgeConfig>,
    router: Arc<EdgeRouter>,
    cancel: CancellationToken,
) {
    let client_id = router.alloc_client_id();
    let framed = Framed::new(stream, AxonFrameCodec::new(config.max_frame_size));
    let Ok((mut writer, mut reader)) = framed.try_split() else {
        return;
    };

    let (tx, mut rx) = mpsc::channel::<AxonFrame>(1024);
    let writer_cancel = cancel.clone();
    let writer_handle = spawn(async move {
        loop {
            select! {
                _ = writer_cancel.cancelled() => break,
                msg = rx.recv() => {
                    let Some(frame) = msg else {
                        break;
                    };
                    if writer.send(frame).await.is_err() {
                        break;
                    }
                }
            }
        }
    });

    let mut auth_state = ClientAuthState::initial(&config);

    loop {
        select! {
            _ = cancel.cancelled() => break,
            incoming = reader.next() => {
                let Some(Ok(frame)) = incoming else {
                    break;
                };
                if !process_axon_frame(
                    frame,
                    client_id,
                    &mut auth_state,
                    &config,
                    &router,
                    &tx,
                ) {
                    break;
                }
            }
        }
    }

    router.unregister_client(client_id);
    drop(tx);
    let _ = writer_handle.await;
}

async fn handle_axon_websocket<S: AsyncStream>(
    ws_framed: Framed<PrefixedStream<S>, WebSocketCodec>,
    config: Arc<EdgeConfig>,
    router: Arc<EdgeRouter>,
    cancel: CancellationToken,
) {
    let client_id = router.alloc_client_id();
    let Ok((mut ws_sink, mut ws_source)) = ws_framed.try_split() else {
        return;
    };

    let (tx, mut rx) = mpsc::channel::<AxonFrame>(1024);
    let (pong_tx, mut pong_rx) = mpsc::channel::<Vec<u8>>(16);
    let max_frame_size = config.max_frame_size;
    let writer_cancel = cancel.clone();

    let writer_handle = spawn(async move {
        enum WsOut {
            Cancel,
            Frame(Option<AxonFrame>),
            Pong(Option<Vec<u8>>),
        }
        let mut encode_codec = AxonFrameCodec::new(max_frame_size);
        let mut encode_buf = BytesMut::with_capacity(4096);

        loop {
            let item = select! {
                _ = writer_cancel.cancelled() => WsOut::Cancel,
                f = rx.recv() => WsOut::Frame(f),
                p = pong_rx.recv() => WsOut::Pong(p),
            };
            match item {
                WsOut::Cancel => break,
                WsOut::Frame(Some(frame)) => {
                    encode_buf.clear();
                    if encode_codec.encode(frame, &mut encode_buf).is_ok()
                        && ws_sink
                            .send(WsMessage::Binary(encode_buf.to_vec()))
                            .await
                            .is_err()
                    {
                        break;
                    }
                }
                WsOut::Pong(Some(payload)) => {
                    if ws_sink.send(WsMessage::Pong(payload)).await.is_err() {
                        break;
                    }
                }
                WsOut::Frame(None) | WsOut::Pong(None) => break,
            }
        }
    });

    let mut auth_state = ClientAuthState::initial(&config);
    let mut decode_codec = AxonFrameCodec::new(config.max_frame_size);
    let mut read_buf = BytesMut::new();

    loop {
        select! {
            _ = cancel.cancelled() => break,
            inbound = ws_source.next() => {
                match inbound {
                    Some(Ok(WsMessage::Binary(bin))) => {
                        read_buf.extend_from_slice(&bin);
                        let mut keep_going = true;
                        loop {
                            match decode_codec.decode(&mut read_buf) {
                                Ok(Some(frame)) => {
                                    if !process_axon_frame(
                                        frame,
                                        client_id,
                                        &mut auth_state,
                                        &config,
                                        &router,
                                        &tx,
                                    ) {
                                        keep_going = false;
                                        break;
                                    }
                                }
                                Ok(None) => break,
                                Err(_) => {
                                    keep_going = false;
                                    break;
                                }
                            }
                        }
                        if !keep_going {
                            break;
                        }
                    }
                    Some(Ok(WsMessage::Ping(payload))) => {
                        let _ = pong_tx.try_send(payload);
                    }
                    Some(Ok(WsMessage::Close(_))) | Some(Err(_)) | None => break,
                    _ => {}
                }
            }
        }
    }

    router.unregister_client(client_id);
    drop(tx);
    drop(pong_tx);
    let _ = writer_handle.await;
}

fn send_error(tx: &mpsc::Sender<AxonFrame>, corr: u32, msg: &str) {
    let _ = tx.try_send(AxonFrame::Standard(StandardFrame::new(
        StandardOpcode::Error,
        corr,
        Bytes::from(msg.to_string()),
    )));
}

fn process_axon_frame(
    frame: AxonFrame,
    client_id: u64,
    auth_state: &mut ClientAuthState,
    config: &EdgeConfig,
    router: &EdgeRouter,
    tx: &mpsc::Sender<AxonFrame>,
) -> bool {
    match frame {
        AxonFrame::Compact(cf) => {
            if cf.opcode == CompactOpcode::Ping {
                let _ = tx.try_send(AxonFrame::Compact(CompactFrame::new_pong(false)));
            }
            true
        }
        AxonFrame::Standard(sf) => {
            let corr = sf.correlation_id;
            match sf.opcode {
                StandardOpcode::Handshake => {
                    let payload = json::to_vec(&json::json!({
                        "version": 1,
                        "role": "edge",
                        "edge_id": config.edge_id,
                    }))
                    .unwrap_or_default();
                    let _ = tx.try_send(AxonFrame::Standard(StandardFrame::new(
                        StandardOpcode::HandshakeOk,
                        corr,
                        Bytes::from(payload),
                    )));
                    true
                }
                StandardOpcode::Auth => {
                    let tok = extract_auth_token(&sf.payload);
                    match authenticate_token_candidate(&tok, config) {
                        Ok(state) => {
                            let (subject, exp_ms) = match &state {
                                ClientAuthState::Aegis(v) => (
                                    Some(
                                        v.block0_claims()
                                            .get("sub")
                                            .and_then(|c| c.as_str())
                                            .unwrap_or("aegis")
                                            .to_string(),
                                    ),
                                    v.expires_at_ms(),
                                ),
                                ClientAuthState::StaticToken(s) => (Some(s.clone()), None),
                                _ => (None, None),
                            };
                            *auth_state = state;
                            let payload = json::to_vec(&json::json!({
                                "status": "ok",
                                "edge_id": config.edge_id,
                                "subject": subject,
                                "expires_at_ms": exp_ms,
                            }))
                            .unwrap_or_default();
                            let _ = tx.try_send(AxonFrame::Standard(StandardFrame::new(
                                StandardOpcode::AuthOk,
                                corr,
                                Bytes::from(payload),
                            )));
                            true
                        }
                        Err(msg) => {
                            send_error(tx, corr, &msg);
                            false
                        }
                    }
                }
                StandardOpcode::Subscribe => {
                    if !auth_state.is_authenticated() {
                        send_error(tx, corr, "Unauthenticated");
                        return true;
                    }
                    let Some((queue, pattern)) = parse_subscribe_payload(&sf.payload) else {
                        send_error(tx, corr, "Invalid SUBSCRIBE payload");
                        return true;
                    };
                    let pat_opt = (!pattern.is_empty()).then_some(pattern.as_str());
                    if !auth_state.is_authorized(&config.aegis_verifier, "subscribe", &queue, pat_opt)
                    {
                        send_error(tx, corr, "Unauthorized: subscribe denied by Aegis policy");
                        return true;
                    }
                    if pattern.is_empty() {
                        router.register_work_consumer(client_id, queue, tx.clone());
                        if router.is_uplink_connected()
                            && router.proxy_request(
                                StandardOpcode::Subscribe,
                                sf.flags,
                                sf.payload,
                                tx.clone(),
                                corr,
                            )
                        {
                            return true;
                        }
                        let _ = tx.try_send(AxonFrame::Standard(StandardFrame::new(
                            StandardOpcode::SubAck,
                            corr,
                            Bytes::from_static(br#"{"status":"subscribed"}"#),
                        )));
                    } else {
                        router.register_subscription(client_id, queue, pattern, tx.clone());
                        let _ = tx.try_send(AxonFrame::Standard(StandardFrame::new(
                            StandardOpcode::SubAck,
                            corr,
                            Bytes::from_static(br#"{"status":"subscribed"}"#),
                        )));
                    }
                    true
                }
                StandardOpcode::Publish => {
                    if !auth_state.is_authenticated() {
                        send_error(tx, corr, "Unauthenticated");
                        return true;
                    }
                    let Some((queue, topic)) = parse_publish_target(&sf.payload) else {
                        send_error(tx, corr, "Invalid PUBLISH payload");
                        return true;
                    };
                    let topic_opt = (!topic.is_empty()).then_some(topic.as_str());
                    if !auth_state.is_authorized(
                        &config.aegis_verifier,
                        "publish",
                        &queue,
                        topic_opt,
                    ) {
                        send_error(tx, corr, "Unauthorized: publish denied by Aegis policy");
                        return true;
                    }

                    let wants_upstream_ack =
                        sf.flags.ack_quorum || sf.flags.batch || sf.payload.starts_with(b"{");
                    if wants_upstream_ack
                        && router.is_uplink_connected()
                        && router.proxy_request(
                            StandardOpcode::Publish,
                            sf.flags,
                            sf.payload.clone(),
                            tx.clone(),
                            corr,
                        )
                    {
                        return true;
                    }

                    router.forward_publish(sf.flags, sf.payload);
                    let ack = StandardFrame::new(
                        StandardOpcode::PubAck,
                        corr,
                        Bytes::from_static(br#"{"offset":0,"queued":true}"#),
                    )
                    .with_flags(FrameFlags {
                        ack_local: true,
                        ..Default::default()
                    });
                    let _ = tx.try_send(AxonFrame::Standard(ack));
                    true
                }
                StandardOpcode::Ack
                | StandardOpcode::Nack
                | StandardOpcode::JobProgress
                | StandardOpcode::CommitOffset => {
                    if !auth_state.is_authenticated() {
                        send_error(tx, corr, "Unauthenticated");
                        return true;
                    }
                    let Some(queue) = parse_queue_target(&sf.payload) else {
                        send_error(tx, corr, "Invalid stateful request payload");
                        return true;
                    };
                    let allowed =
                        auth_state.is_authorized(&config.aegis_verifier, "ack", &queue, None)
                            || auth_state.is_authorized(
                                &config.aegis_verifier,
                                "subscribe",
                                &queue,
                                None,
                            );
                    if !allowed {
                        send_error(tx, corr, "Unauthorized: acknowledge denied by Aegis policy");
                        return true;
                    }
                    if !router.proxy_request(sf.opcode, sf.flags, sf.payload, tx.clone(), corr) {
                        send_error(tx, corr, "Upstream unavailable");
                    }
                    true
                }
                StandardOpcode::FetchOffset => {
                    if !auth_state.is_authenticated() {
                        send_error(tx, corr, "Unauthenticated");
                        return true;
                    }
                    let Some(queue) = parse_queue_target(&sf.payload) else {
                        send_error(tx, corr, "Invalid FETCH_OFFSET payload");
                        return true;
                    };
                    let allowed = auth_state.is_authorized(
                        &config.aegis_verifier,
                        "subscribe",
                        &queue,
                        None,
                    ) || auth_state.is_authorized(
                        &config.aegis_verifier,
                        "read",
                        &queue,
                        None,
                    );
                    if !allowed {
                        send_error(
                            tx,
                            corr,
                            "Unauthorized: read/subscribe denied by Aegis policy",
                        );
                        return true;
                    }
                    if !router.proxy_request(sf.opcode, sf.flags, sf.payload, tx.clone(), corr) {
                        send_error(tx, corr, "Upstream unavailable");
                    }
                    true
                }
                StandardOpcode::Disconnect => false,
                _ => {
                    send_error(tx, corr, "Unsupported opcode on axon-edge");
                    true
                }
            }
        }
    }
}

async fn handle_http_probe<S: AsyncWriteStream>(
    mut stream: S,
    request_head: &str,
    config: &EdgeConfig,
    router: &EdgeRouter,
) {
    let first_line = request_head.lines().next().unwrap_or_default();
    let path = first_line.split_whitespace().nth(1).unwrap_or("/");

    let (status, body) = match path {
        "/healthz" | "/readyz" => {
            let connected = router.is_uplink_connected();
            let code = if path == "/readyz" && !connected {
                "503 Service Unavailable"
            } else {
                "200 OK"
            };
            let json_body = json::to_string(&json::json!({
                "status": if connected { "ok" } else { "degraded" },
                "edge_id": config.edge_id,
                "uplink_connected": connected,
                "subscribers": router.subscriber_count(),
                "offline_queue_len": router.offline_queue_len(),
            }))
            .unwrap_or_else(|_| "{}".to_string());
            (code, json_body)
        }
        _ => ("404 Not Found", "{\"error\":\"not found\"}".to_string()),
    };

    let resp = format!(
        "HTTP/1.1 {}\r\n\
         Content-Type: application/json\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\r\n{}",
        status,
        body.len(),
        body
    );
    let _ = stream.write_all(resp.as_bytes()).await;
    let _ = stream.flush().await;
}

fn extract_auth_token(payload: &[u8]) -> String {
    if payload.starts_with(b"{")
        && let Ok(val) = json::from_slice::<json::Value>(payload)
        && let Some(token) = val["token"].as_str()
    {
        return token.trim().to_string();
    }
    String::from_utf8_lossy(payload).trim().to_string()
}

fn parse_subscribe_payload(payload: &[u8]) -> Option<(String, String)> {
    if payload.starts_with(b"{")
        && let Ok(val) = json::from_slice::<json::Value>(payload)
        && let Some(queue) = val["queue"].as_str()
    {
        let pattern = val["pattern"].as_str().unwrap_or_default().to_string();
        return Some((queue.to_string(), pattern));
    }

    if payload.len() >= 4 {
        let q_len = u16::from_be_bytes([payload[0], payload[1]]) as usize;
        if payload.len() >= 2 + q_len + 2 {
            let queue = std::str::from_utf8(&payload[2..2 + q_len]).ok()?;
            let p_start = 2 + q_len;
            let p_len = u16::from_be_bytes([payload[p_start], payload[p_start + 1]]) as usize;
            let end_pat = p_start + 2 + p_len;
            if payload.len() >= end_pat {
                let pattern = std::str::from_utf8(&payload[p_start + 2..end_pat]).ok()?;
                return Some((queue.to_string(), pattern.to_string()));
            }
        }
    }

    None
}

fn parse_publish_target(payload: &[u8]) -> Option<(String, String)> {
    if payload.starts_with(b"{")
        && let Ok(val) = json::from_slice::<json::Value>(payload)
        && let Some(queue) = val["queue"].as_str()
    {
        let topic = val["topic"].as_str().unwrap_or_default().to_string();
        return Some((queue.to_string(), topic));
    }

    if payload.len() >= 4 {
        let q_len = u16::from_be_bytes([payload[0], payload[1]]) as usize;
        if payload.len() >= 2 + q_len + 2 {
            let queue = std::str::from_utf8(&payload[2..2 + q_len]).ok()?;
            let t_start = 2 + q_len;
            let t_len = u16::from_be_bytes([payload[t_start], payload[t_start + 1]]) as usize;
            if payload.len() >= t_start + 2 + t_len {
                let topic = std::str::from_utf8(&payload[t_start + 2..t_start + 2 + t_len]).ok()?;
                return Some((queue.to_string(), topic.to_string()));
            }
        }
    }

    None
}

fn parse_queue_target(payload: &[u8]) -> Option<String> {
    if payload.starts_with(b"{")
        && let Ok(val) = json::from_slice::<json::Value>(payload)
        && let Some(queue) = val["queue"].as_str()
    {
        return Some(queue.to_string());
    }
    decode_queue_prefix(payload).map(str::to_string)
}
