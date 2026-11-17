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

pub(crate) fn is_edge_aegis_active(
    active_aegis: &std::sync::RwLock<Option<VerifiedAegisToken>>,
    verifier: &webergency_stack_core::security::auth::AegisVerifier,
) -> bool {
    active_aegis
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
        .is_none_or(|tok| verifier.is_verified_token_active(tok, current_unix_ms()))
}

#[derive(Clone)]
pub(crate) struct EdgeAegisIdentity {
    pub(crate) token: VerifiedAegisToken,
    pub(crate) tenant_id: String,
    pub(crate) subject: String,
}

#[derive(Clone)]
pub(crate) enum ClientAuthState {
    Unauthenticated,
    Anonymous,
    StaticToken(String),
    Aegis(Box<EdgeAegisIdentity>),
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

    pub(crate) fn active_aegis(&self) -> Option<&VerifiedAegisToken> {
        match self {
            Self::Aegis(id) => Some(&id.token),
            _ => None,
        }
    }

    pub(crate) fn scoped_queue(&self, raw_queue: &str) -> String {
        if let Self::Aegis(id) = self
            && id.tenant_id != "*"
            && id.tenant_id != "default"
            && !raw_queue.contains('/')
        {
            format!("{}/{}", id.tenant_id, raw_queue)
        } else {
            raw_queue.to_string()
        }
    }

    pub(crate) fn is_authorized(
        &self,
        verifier: &webergency_stack_core::security::auth::AegisVerifier,
        action: &str,
        queue: &str,
        topic_or_pattern: Option<&str>,
    ) -> bool {
        self.is_authorized_any_action(verifier, &[action], queue, topic_or_pattern)
    }

    pub(crate) fn is_authorized_any_action(
        &self,
        verifier: &webergency_stack_core::security::auth::AegisVerifier,
        actions: &[&str],
        queue: &str,
        topic_or_pattern: Option<&str>,
    ) -> bool {
        match self {
            Self::Unauthenticated => false,
            Self::Anonymous | Self::StaticToken(_) => true,
            Self::Aegis(id) => {
                if axon_engine::is_cross_tenant_aegis_queue(&id.tenant_id, queue) {
                    return false;
                }
                if !verifier.is_verified_token_active(&id.token, current_unix_ms()) {
                    return false;
                }
                let Some(candidates) =
                    axon_engine::build_aegis_resource_candidates(queue, topic_or_pattern)
                else {
                    return false;
                };
                let mut refs: [(&str, &str); 3] = [("axon", ""); 3];
                let count = candidates.len().min(3);
                for i in 0..count {
                    refs[i] = ("axon", candidates[i].as_str());
                }
                let target_slice = &refs[..count];
                actions
                    .iter()
                    .any(|&action| id.token.can_any(target_slice, action, None))
            }
        }
    }
}

pub(crate) fn authenticate_token_candidate(
    token: &str,
    config: &EdgeConfig,
) -> Result<ClientAuthState, String> {
    if !token.starts_with("sk_") && config.aegis_verifier.matches_prefix(token) {
        return match config.aegis_verifier.verify(token) {
            Ok(verified) => {
                let id = axon_engine::identity_from_aegis(verified);
                let token = id
                    .aegis
                    .ok_or_else(|| "Aegis verification failed: missing token".to_string())?;
                Ok(ClientAuthState::Aegis(Box::new(EdgeAegisIdentity {
                    token,
                    tenant_id: id.tenant_id,
                    subject: id.subject,
                })))
            }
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
    let conn_cancel = CancellationToken::new();
    let active_aegis: Arc<std::sync::RwLock<Option<VerifiedAegisToken>>> =
        Arc::new(std::sync::RwLock::new(None));
    let writer_cancel = conn_cancel.clone();
    let writer_global_cancel = cancel.clone();
    let writer_aegis = active_aegis.clone();
    let writer_verifier = config.aegis_verifier.clone();
    let writer_handle = spawn(async move {
        loop {
            select! {
                _ = writer_global_cancel.cancelled() => break,
                msg = rx.recv() => {
                    let Some(frame) = msg else {
                        break;
                    };
                    if let AxonFrame::Standard(ref sf) = frame
                        && sf.opcode == StandardOpcode::Deliver
                        && !is_edge_aegis_active(&writer_aegis, &writer_verifier)
                    {
                        writer_cancel.cancel();
                        break;
                    }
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
            _ = conn_cancel.cancelled() => break,
            incoming = reader.next() => {
                let Some(Ok(frame)) = incoming else {
                    break;
                };
                if !process_axon_frame(
                    frame,
                    client_id,
                    &mut auth_state,
                    &active_aegis,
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
    let conn_cancel = CancellationToken::new();
    let active_aegis: Arc<std::sync::RwLock<Option<VerifiedAegisToken>>> =
        Arc::new(std::sync::RwLock::new(None));
    let writer_cancel = conn_cancel.clone();
    let writer_global_cancel = cancel.clone();
    let writer_aegis = active_aegis.clone();
    let writer_verifier = config.aegis_verifier.clone();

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
                _ = writer_global_cancel.cancelled() => WsOut::Cancel,
                f = rx.recv() => WsOut::Frame(f),
                p = pong_rx.recv() => WsOut::Pong(p),
            };
            match item {
                WsOut::Cancel => break,
                WsOut::Frame(Some(frame)) => {
                    if let AxonFrame::Standard(ref sf) = frame
                        && sf.opcode == StandardOpcode::Deliver
                        && !is_edge_aegis_active(&writer_aegis, &writer_verifier)
                    {
                        writer_cancel.cancel();
                        break;
                    }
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
            _ = conn_cancel.cancelled() => break,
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
                                        &active_aegis,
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
    active_aegis: &std::sync::RwLock<Option<VerifiedAegisToken>>,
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
                    let (tok, client_tenant, client_subject) =
                        extract_auth_credentials(&sf.payload);
                    match authenticate_token_candidate(&tok, config) {
                        Ok(state) => {
                            if let ClientAuthState::Aegis(ref id) = state {
                                if let Some(ref req_t) = client_tenant
                                    && req_t != &id.tenant_id
                                {
                                    send_error(
                                        tx,
                                        corr,
                                        "Authentication failed: Aegis token tenant mismatch",
                                    );
                                    return false;
                                }
                                if let Some(ref req_sub) = client_subject
                                    && req_sub != &id.subject
                                {
                                    send_error(
                                        tx,
                                        corr,
                                        "Authentication failed: Aegis token subject mismatch",
                                    );
                                    return false;
                                }
                            }
                            let (subject, tenant_id, exp_ms) = match &state {
                                ClientAuthState::Aegis(id) => (
                                    Some(id.subject.clone()),
                                    Some(id.tenant_id.clone()),
                                    id.token.expires_at_ms(),
                                ),
                                ClientAuthState::StaticToken(s) => (Some(s.clone()), None, None),
                                _ => (None, None, None),
                            };
                            *auth_state = state;
                            *active_aegis.write().unwrap_or_else(|e| e.into_inner()) =
                                auth_state.active_aegis().cloned();
                            let payload = json::to_vec(&json::json!({
                                "status": "ok",
                                "edge_id": config.edge_id,
                                "subject": subject,
                                "tenant_id": tenant_id,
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
                    let scoped_q = auth_state.scoped_queue(&queue);
                    let payload = rewrite_payload_queue(&sf.payload, &queue, &scoped_q);
                    let pat_opt = (!pattern.is_empty()).then_some(pattern.as_str());
                    if !auth_state.is_authorized(
                        &config.aegis_verifier,
                        "subscribe",
                        &scoped_q,
                        pat_opt,
                    ) {
                        send_error(tx, corr, "Unauthorized: subscribe denied by Aegis policy");
                        return true;
                    }
                    if pattern.is_empty() {
                        router.register_work_consumer(client_id, scoped_q, tx.clone());
                        if router.is_uplink_connected()
                            && router.proxy_request(
                                StandardOpcode::Subscribe,
                                sf.flags,
                                payload,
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
                        router.register_subscription(client_id, scoped_q, pattern, tx.clone());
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
                    let scoped_q = auth_state.scoped_queue(&queue);
                    let payload = rewrite_payload_queue(&sf.payload, &queue, &scoped_q);
                    let topic_opt = (!topic.is_empty()).then_some(topic.as_str());
                    if !auth_state.is_authorized(
                        &config.aegis_verifier,
                        "publish",
                        &scoped_q,
                        topic_opt,
                    ) {
                        send_error(tx, corr, "Unauthorized: publish denied by Aegis policy");
                        return true;
                    }

                    let wants_upstream_ack =
                        sf.flags.ack_quorum || sf.flags.batch || payload.starts_with(b"{");
                    if wants_upstream_ack
                        && router.is_uplink_connected()
                        && router.proxy_request(
                            StandardOpcode::Publish,
                            sf.flags,
                            payload.clone(),
                            tx.clone(),
                            corr,
                        )
                    {
                        return true;
                    }

                    router.forward_publish(sf.flags, payload);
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
                    let scoped_q = auth_state.scoped_queue(&queue);
                    let payload = rewrite_payload_queue(&sf.payload, &queue, &scoped_q);
                    let allowed = auth_state.is_authorized_any_action(
                        &config.aegis_verifier,
                        &["ack", "subscribe"],
                        &scoped_q,
                        None,
                    );
                    if !allowed {
                        send_error(tx, corr, "Unauthorized: acknowledge denied by Aegis policy");
                        return true;
                    }
                    if !router.proxy_request(sf.opcode, sf.flags, payload, tx.clone(), corr) {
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
                    let scoped_q = auth_state.scoped_queue(&queue);
                    let payload = rewrite_payload_queue(&sf.payload, &queue, &scoped_q);
                    let allowed = auth_state.is_authorized_any_action(
                        &config.aegis_verifier,
                        &["subscribe", "state:read"],
                        &scoped_q,
                        None,
                    );
                    if !allowed {
                        send_error(
                            tx,
                            corr,
                            "Unauthorized: state:read/subscribe denied by Aegis policy",
                        );
                        return true;
                    }
                    if !router.proxy_request(sf.opcode, sf.flags, payload, tx.clone(), corr) {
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

fn extract_auth_credentials(payload: &[u8]) -> (String, Option<String>, Option<String>) {
    if payload.starts_with(b"{")
        && let Ok(val) = json::from_slice::<json::Value>(payload)
        && let Some(token) = val["token"].as_str()
    {
        let tenant = val["tenant"]
            .as_str()
            .or_else(|| val["tenant_id"].as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let subject = val["subject"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        return (token.trim().to_string(), tenant, subject);
    }
    (
        String::from_utf8_lossy(payload).trim().to_string(),
        None,
        None,
    )
}

fn rewrite_payload_queue(payload: &Bytes, raw_queue: &str, scoped_queue: &str) -> Bytes {
    if raw_queue == scoped_queue {
        return payload.clone();
    }
    if payload.starts_with(b"{")
        && let Ok(json::Value::Object(mut map)) = json::from_slice::<json::Value>(payload)
    {
        map.insert(
            "queue".to_string(),
            json::Value::String(scoped_queue.to_string()),
        );
        if let Ok(encoded) = json::to_vec(&json::Value::Object(map)) {
            return Bytes::from(encoded);
        }
    }
    if payload.len() >= 2 {
        let q_len = u16::from_be_bytes([payload[0], payload[1]]) as usize;
        if payload.len() >= 2 + q_len
            && &payload[2..2 + q_len] == raw_queue.as_bytes()
            && let Ok(new_len) = u16::try_from(scoped_queue.len())
        {
            let rest = &payload[2 + q_len..];
            let mut out = BytesMut::with_capacity(2 + scoped_queue.len() + rest.len());
            out.extend_from_slice(&new_len.to_be_bytes());
            out.extend_from_slice(scoped_queue.as_bytes());
            out.extend_from_slice(rest);
            return out.freeze();
        }
    }
    payload.clone()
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
        let is_work_or_stream = !val["job_id"].is_null()
            || !val["priority"].is_null()
            || !val["deliver_at_ms"].is_null()
            || !val["repeat_every_ms"].is_null()
            || !val["partition"].is_null();
        let topic = if is_work_or_stream {
            String::new()
        } else {
            val["topic"].as_str().unwrap_or_default().to_string()
        };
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
