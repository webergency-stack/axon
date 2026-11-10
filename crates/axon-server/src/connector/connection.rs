use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axon_protocol::bytes::{Bytes, BytesMut};
use axon_protocol::codec::{AsyncStream, Decoder, Encoder, Framed};
use axon_protocol::{json, log};
use webergency_stack_core::consensus::Raft;
use webergency_stack_core::net::TcpStream;
use webergency_stack_core::rt::{broadcast, mpsc, select, sleep, spawn};

use axon_engine::processor::pubsub::matches_topic;
use axon_engine::{AuthProvider, Permission};
use axon_mesh::network::MeshNetworkHub;
use axon_mesh::state_machine::AxonStateMachine;
use axon_mesh::types::{MeshCommand, MeshResponse, MeshTypeConfig};
use axon_mesh::write_or_forward;
use axon_protocol::{
    AxonFrame, AxonFrameCodec, CompactFrame, FrameFlags, StandardFrame, StandardOpcode,
};

use crate::admin::{AdminRequest, handle_admin_request};

#[derive(Debug, Clone)]
pub enum BrokerEvent {
    PubSubMessage {
        queue: String,
        topic: String,
        payload: Bytes,
        retain: bool,
    },
    WorkQueueAvailable {
        queue: String,
    },
}

#[derive(Clone)]
pub struct ConnectionContext {
    pub raft: Raft<MeshTypeConfig>,
    pub network_hub: Arc<MeshNetworkHub>,
    pub state_machine: AxonStateMachine,
    pub auth_provider: Arc<AuthProvider>,
    pub event_tx: broadcast::Sender<BrokerEvent>,
    pub default_grace_period_ms: u64,
    pub max_grace_period_ms: u64,
    pub default_lease_timeout_ms: u64,
    pub default_max_retries: u32,
    pub is_draining: Arc<std::sync::atomic::AtomicBool>,
}

pub struct ConnectionHandler {
    ctx: ConnectionContext,
    session_id: Option<String>,
    authenticated_role: Option<String>,
    authenticated_tenant: String,
    authenticated_roles: Vec<String>,
    epoch: u64,
    grace_ms: u64,
    subscriptions: HashSet<(String, String)>,
    work_queue_subs: HashSet<String>,
    last_ping_time: Instant,
}

impl ConnectionHandler {
    pub fn new(ctx: ConnectionContext) -> Self {
        Self {
            ctx,
            session_id: None,
            authenticated_role: None,
            authenticated_tenant: "default".to_string(),
            authenticated_roles: Vec::new(),
            epoch: 0,
            grace_ms: 0,
            subscriptions: HashSet::new(),
            work_queue_subs: HashSet::new(),
            last_ping_time: Instant::now(),
        }
    }

    fn scoped_queue(&self, raw_queue: &str) -> String {
        if self.authenticated_tenant == "*"
            || self
                .authenticated_roles
                .iter()
                .any(|r| r == "admin" || r == "SuperAdmin")
        {
            raw_queue.to_string()
        } else if let Some((_tenant, _)) = raw_queue.split_once('/') {
            raw_queue.to_string()
        } else if self.authenticated_tenant == "default" {
            raw_queue.to_string()
        } else {
            format!("{}/{}", self.authenticated_tenant, raw_queue)
        }
    }

    pub async fn run(
        self,
        stream: TcpStream,
        max_frame_size: usize,
        tcp_nodelay: bool,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if tcp_nodelay {
            let _ = stream.set_nodelay(true);
        }
        self.run_stream(stream, max_frame_size).await
    }

    pub async fn run_stream<S>(
        mut self,
        stream: S,
        max_frame_size: usize,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
    where
        S: AsyncStream,
    {
        let codec = AxonFrameCodec::new(max_frame_size);
        let framed = Framed::new(stream, codec);
        let (mut frame_sink, mut frame_stream) = framed.split();

        // Priority outbound channels: control preempts data
        let (control_tx, mut control_rx) = mpsc::channel::<AxonFrame>(64);
        let (data_tx, mut data_rx) = mpsc::channel::<AxonFrame>(1024);

        let mut event_rx = self.ctx.event_tx.subscribe();

        // Biased writer task with batch coalescing (feed + flush)
        let _writer_handle = spawn(async move {
            enum OutboundItem {
                Control(Option<AxonFrame>),
                Data(Option<AxonFrame>),
            }
            loop {
                let item = select! {
                    c = control_rx.recv() => OutboundItem::Control(c),
                    d = data_rx.recv() => OutboundItem::Data(d),
                };
                match item {
                    OutboundItem::Control(c) => {
                        let Some(frame) = c else { break };
                        if let Err(e) = frame_sink.feed(frame).await {
                            log::debug!("Connection writer control feed error: {}", e);
                            break;
                        }
                        for _ in 0..127 {
                            match control_rx.try_recv() {
                                Some(next) => {
                                    if frame_sink.feed(next).await.is_err() {
                                        break;
                                    }
                                }
                                None => break,
                            }
                        }
                        if let Err(e) = frame_sink.flush::<AxonFrame>().await {
                            log::debug!("Connection writer control flush error: {}", e);
                            break;
                        }
                    }
                    OutboundItem::Data(d) => {
                        let Some(frame) = d else { break };
                        if let Err(e) = frame_sink.feed(frame).await {
                            log::debug!("Connection writer data feed error: {}", e);
                            break;
                        }
                        for _ in 0..127 {
                            if let Some(ctrl) = control_rx.try_recv() {
                                let _ = frame_sink.feed(ctrl).await;
                                break;
                            }
                            match data_rx.try_recv() {
                                Some(next) => {
                                    if frame_sink.feed(next).await.is_err() {
                                        break;
                                    }
                                }
                                None => break,
                            }
                        }
                        if let Err(e) = frame_sink.flush::<AxonFrame>().await {
                            log::debug!("Connection writer data flush error: {}", e);
                            break;
                        }
                    }
                }
            }
        });

        // Main reader loop
        loop {
            select! {
                // Inbound network frames
                inbound = frame_stream.next() => {
                    match inbound {
                        Some(Ok(frame)) => {
                            let should_continue = self.handle_inbound_frame(frame, &control_tx, &data_tx).await;
                            if !should_continue {
                                sleep(Duration::from_millis(50)).await;
                                break;
                            }
                        }
                        Some(Err(err)) => {
                            log::debug!("Connection decode error: {}", err);
                            break;
                        }
                        None => {
                            // Socket closed by client
                            break;
                        }
                    }
                },

                // Inbound broker broadcast events (PubSub deliveries & work queue wakeups)
                ev_res = event_rx.recv() => {
                    if let Ok(event) = ev_res {
                        self.handle_broker_event(event, &data_tx).await;
                    }
                }
            }
        }

        // On connection drop: if session was active and has grace period, mark disconnected
        if let Some(ref s_id) = self.session_id
            && self.grace_ms > 0
        {
            let now_ms = current_time_ms();
            let cmd = MeshCommand::DisconnectSession {
                session_id: s_id.clone(),
                now_ms,
            };
            let _ = write_or_forward(&self.ctx.raft, &self.ctx.network_hub, cmd).await;
        }

        drop(control_tx);
        drop(data_tx);

        if self.session_id.is_some() {
            self.ctx
                .state_machine
                .quotas()
                .write()
                .await
                .record_connection_closed(&self.authenticated_tenant);
        }

        Ok(())
    }

    pub async fn run_websocket<S>(
        mut self,
        stream: S,
        max_frame_size: usize,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
    where
        S: AsyncStream,
    {
        let ws_stream = crate::connector::websocket::accept_async(stream).await?;
        let (mut ws_sink, mut ws_source) = ws_stream.split();

        let (control_tx, mut control_rx) = mpsc::channel::<AxonFrame>(64);
        let (data_tx, mut data_rx) = mpsc::channel::<AxonFrame>(1024);
        let mut event_rx = self.ctx.event_tx.subscribe();

        // Biased writer task
        let _writer_handle = spawn(async move {
            loop {
                select! {
                    c = control_rx.recv() => {
                        let Some(frame) = c else { break; };
                        let mut buf = BytesMut::new();
                        let mut codec = AxonFrameCodec::new(max_frame_size);
                        if codec.encode(frame, &mut buf).is_ok() {
                            let msg = webergency_stack_core::net::ws::WsMessage::Binary(buf.to_vec());
                            if ws_sink.send(msg).await.is_err() {
                                break;
                            }
                        }
                    },
                    d = data_rx.recv() => {
                        let Some(frame) = d else { break; };
                        let mut buf = BytesMut::new();
                        let mut codec = AxonFrameCodec::new(max_frame_size);
                        if codec.encode(frame, &mut buf).is_ok() {
                            let msg = webergency_stack_core::net::ws::WsMessage::Binary(buf.to_vec());
                            if ws_sink.send(msg).await.is_err() {
                                break;
                            }
                        }
                    }
                }
            }
        });

        let mut codec = AxonFrameCodec::new(max_frame_size);
        let mut read_buf = BytesMut::new();

        loop {
            select! {
                inbound = ws_source.next() => {
                    match inbound {
                        Some(Ok(webergency_stack_core::net::ws::WsMessage::Binary(bin))) => {
                            read_buf.extend_from_slice(&bin);
                            while let Ok(Some(frame)) = codec.decode(&mut read_buf) {
                                let should_continue = self.handle_inbound_frame(frame, &control_tx, &data_tx).await;
                                if !should_continue {
                                    sleep(Duration::from_millis(50)).await;
                                    break;
                                }
                            }
                        }
                        Some(Ok(webergency_stack_core::net::ws::WsMessage::Ping(_))) => {
                            let _ = control_tx
                                .send(AxonFrame::Compact(CompactFrame::new_pong(false)))
                                .await;
                        }
                        Some(Ok(webergency_stack_core::net::ws::WsMessage::Close(_))) | None => {
                            break;
                        }
                        _ => {}
                    }
                },
                ev_res = event_rx.recv() => {
                    if let Ok(event) = ev_res {
                        self.handle_broker_event(event, &data_tx).await;
                    }
                }
            }
        }

        if let Some(ref s_id) = self.session_id
            && self.grace_ms > 0
        {
            let now_ms = current_time_ms();
            let cmd = MeshCommand::DisconnectSession {
                session_id: s_id.clone(),
                now_ms,
            };
            let _ = write_or_forward(&self.ctx.raft, &self.ctx.network_hub, cmd).await;
        }

        drop(control_tx);
        drop(data_tx);

        if self.session_id.is_some() {
            self.ctx
                .state_machine
                .quotas()
                .write()
                .await
                .record_connection_closed(&self.authenticated_tenant);
        }

        Ok(())
    }

    async fn handle_inbound_frame(
        &mut self,
        frame: AxonFrame,
        control_tx: &mpsc::Sender<AxonFrame>,
        data_tx: &mpsc::Sender<AxonFrame>,
    ) -> bool {
        match frame {
            AxonFrame::Compact(compact) => match compact.opcode {
                axon_protocol::CompactOpcode::Ping => {
                    self.last_ping_time = Instant::now();
                    // Prioritized instant PONG response
                    let pong = AxonFrame::Compact(CompactFrame::new_pong(compact.urgent_flush));
                    let _ = control_tx.send(pong).await;
                    true
                }
                axon_protocol::CompactOpcode::Pong => {
                    self.last_ping_time = Instant::now();
                    true
                }
            },
            AxonFrame::Standard(std_frame) => {
                self.handle_standard_frame(std_frame, control_tx, data_tx)
                    .await
            }
        }
    }

    async fn handle_standard_frame(
        &mut self,
        frame: StandardFrame,
        control_tx: &mpsc::Sender<AxonFrame>,
        data_tx: &mpsc::Sender<AxonFrame>,
    ) -> bool {
        let correlation_id = frame.correlation_id;

        match frame.opcode {
            StandardOpcode::Handshake => {
                self.handle_handshake(correlation_id, &frame.payload, control_tx)
                    .await;
                true
            }

            StandardOpcode::Auth => {
                self.handle_auth(correlation_id, &frame.payload, control_tx, data_tx)
                    .await
            }

            StandardOpcode::Disconnect => {
                if let Some(ref s_id) = self.session_id {
                    let now_ms = current_time_ms();
                    let cmd = MeshCommand::DisconnectSession {
                        session_id: s_id.clone(),
                        now_ms,
                    };
                    let _ = write_or_forward(&self.ctx.raft, &self.ctx.network_hub, cmd).await;
                }
                false
            }

            StandardOpcode::Publish => {
                self.handle_publish(correlation_id, frame.flags, &frame.payload, control_tx)
                    .await;
                true
            }

            StandardOpcode::Subscribe => {
                self.handle_subscribe(correlation_id, &frame.payload, control_tx, data_tx)
                    .await;
                true
            }

            StandardOpcode::Ack => {
                self.handle_ack(correlation_id, &frame.payload, control_tx)
                    .await;
                true
            }

            StandardOpcode::Nack => {
                self.handle_nack(correlation_id, &frame.payload, control_tx)
                    .await;
                true
            }

            StandardOpcode::JobProgress => {
                self.handle_job_progress(correlation_id, &frame.payload, control_tx)
                    .await;
                true
            }

            StandardOpcode::FetchOffset => {
                self.handle_fetch_offset(correlation_id, &frame.payload, control_tx, data_tx)
                    .await;
                true
            }

            StandardOpcode::CommitOffset => {
                self.handle_commit_offset(correlation_id, &frame.payload, control_tx)
                    .await;
                true
            }

            StandardOpcode::Admin => {
                self.handle_admin(correlation_id, &frame.payload, control_tx)
                    .await;
                true
            }

            _ => {
                let err_frame = StandardFrame::new(
                    StandardOpcode::Error,
                    correlation_id,
                    Bytes::from("Unsupported frame opcode"),
                );
                let _ = control_tx.send(AxonFrame::Standard(err_frame)).await;
                true
            }
        }
    }

    async fn handle_handshake(
        &self,
        correlation_id: u32,
        payload: &[u8],
        control_tx: &mpsc::Sender<AxonFrame>,
    ) {
        use axon_protocol::{
            HandshakeRequest, HandshakeResponse, MAX_PROTOCOL_VERSION, MIN_PROTOCOL_VERSION,
            capabilities,
        };

        let is_draining = self
            .ctx
            .is_draining
            .load(std::sync::atomic::Ordering::Relaxed);
        let req: Result<HandshakeRequest, _> = json::from_slice(payload);
        let resp = match req {
            Ok(req) => {
                if req.max_protocol_version < MIN_PROTOCOL_VERSION
                    || req.min_protocol_version > MAX_PROTOCOL_VERSION
                {
                    let err_frame = StandardFrame::new(
                        StandardOpcode::Error,
                        correlation_id,
                        Bytes::from(format!(
                            "Incompatible protocol version: supported range is {}-{}",
                            MIN_PROTOCOL_VERSION, MAX_PROTOCOL_VERSION
                        )),
                    );
                    let _ = control_tx.send(AxonFrame::Standard(err_frame)).await;
                    return;
                }

                let selected_version = req.max_protocol_version.min(MAX_PROTOCOL_VERSION);
                let negotiated_caps = req.capabilities & capabilities::DEFAULT_SERVER_CAPABILITIES;
                let mut warnings = Vec::new();
                if is_draining {
                    warnings.push("Server is in drain mode for upgrade".to_string());
                }

                HandshakeResponse {
                    server_name: "AxonBroker".to_string(),
                    server_version: env!("CARGO_PKG_VERSION").to_string(),
                    selected_version,
                    capabilities: negotiated_caps,
                    deprecation_warnings: warnings,
                }
            }
            Err(_) => HandshakeResponse {
                server_name: "AxonBroker".to_string(),
                server_version: env!("CARGO_PKG_VERSION").to_string(),
                selected_version: MAX_PROTOCOL_VERSION,
                capabilities: capabilities::DEFAULT_SERVER_CAPABILITIES,
                deprecation_warnings: Vec::new(),
            },
        };

        if let Ok(resp_bytes) = json::to_vec(&resp) {
            let resp_frame = StandardFrame {
                opcode: StandardOpcode::HandshakeOk,
                flags: FrameFlags::default(),
                correlation_id,
                payload: Bytes::from(resp_bytes),
            };
            let _ = control_tx.send(AxonFrame::Standard(resp_frame)).await;
        }
    }

    async fn handle_auth(
        &mut self,
        correlation_id: u32,
        payload: &[u8],
        control_tx: &mpsc::Sender<AxonFrame>,
        data_tx: &mpsc::Sender<AxonFrame>,
    ) -> bool {
        if self
            .ctx
            .is_draining
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            let err_frame = StandardFrame::new(
                StandardOpcode::Error,
                correlation_id,
                Bytes::from(
                    "Node is draining for update; please reconnect to another cluster node",
                ),
            );
            let _ = control_tx.send(AxonFrame::Standard(err_frame)).await;
            return false;
        }

        let (token, grace_ms, resume_token, client_subject, client_tenant) =
            parse_auth_payload(payload, self.ctx.default_grace_period_ms);

        let auth_res = if token.contains('.') {
            self.ctx.auth_provider.authenticate_jwt(&token)
        } else {
            self.ctx.auth_provider.authenticate_token(&token)
        };

        let identity = match auth_res {
            Ok(id) => id,
            Err(e) => {
                let dyn_id = self
                    .ctx
                    .state_machine
                    .acls()
                    .read()
                    .await
                    .authenticate_dynamic(&token, client_subject.as_deref());
                match dyn_id {
                    Some(id) => id,
                    None => {
                        let err_frame = StandardFrame::new(
                            StandardOpcode::Error,
                            correlation_id,
                            Bytes::from(format!("Authentication failed: {}", e)),
                        );
                        let _ = control_tx.send(AxonFrame::Standard(err_frame)).await;
                        return true;
                    }
                }
            }
        };

        // Enforce tenant binding: if identity is bound to a specific non-default tenant,
        // reject attempts to impersonate another tenant via client_tenant.
        if identity.tenant_id != "*"
            && identity.tenant_id != "default"
            && let Some(ref req_t) = client_tenant
            && req_t != &identity.tenant_id
        {
            let err_frame = StandardFrame::new(
                StandardOpcode::Error,
                correlation_id,
                Bytes::from("Authentication failed: identity is bound to another tenant"),
            );
            let _ = control_tx.send(AxonFrame::Standard(err_frame)).await;
            return true;
        }

        let effective_tenant = if identity.tenant_id != "*" && identity.tenant_id != "default" {
            identity.tenant_id.clone()
        } else {
            client_tenant.unwrap_or_else(|| identity.tenant_id.clone())
        };

        // Check connection quota limit
        if let Err(e) = self
            .ctx
            .state_machine
            .quotas()
            .read()
            .await
            .check_connection_limit(&effective_tenant)
        {
            let err_frame = StandardFrame::new(
                StandardOpcode::Error,
                correlation_id,
                Bytes::from(format!("Quota error: {}", e)),
            );
            let _ = control_tx.send(AxonFrame::Standard(err_frame)).await;
            return false;
        }

        self.ctx
            .state_machine
            .quotas()
            .write()
            .await
            .record_connection_opened(&effective_tenant);
        self.authenticated_tenant = effective_tenant;
        self.authenticated_roles = identity.get_roles();
        self.authenticated_role = Some(identity.role.clone());
        let session_id = client_subject.unwrap_or(identity.subject);
        self.session_id = Some(session_id.clone());
        self.grace_ms = grace_ms;

        let now_ms = current_time_ms();

        // If resume token provided, attempt resume
        if let Some(r_token) = resume_token {
            let cmd = MeshCommand::ResumeSession {
                session_id: session_id.clone(),
                resume_token: r_token,
                now_ms,
            };

            match write_or_forward(&self.ctx.raft, &self.ctx.network_hub, cmd).await {
                Ok(MeshResponse::SessionResumed {
                    missed_count,
                    missed_messages,
                    overflow,
                    epoch,
                }) => {
                    self.epoch = epoch;

                    let mut flags = FrameFlags::default();
                    if overflow {
                        flags.missed_overflow = true;
                    }

                    let resp_payload = json::to_vec(&json::json!({
                        "status": "ok",
                        "session_id": session_id,
                        "epoch": epoch,
                        "missed_count": missed_count,
                    }))
                    .unwrap_or_default();

                    let auth_ok = StandardFrame::new(
                        StandardOpcode::AuthOk,
                        correlation_id,
                        Bytes::from(resp_payload),
                    )
                    .with_flags(flags);
                    let _ = control_tx.send(AxonFrame::Standard(auth_ok)).await;

                    // Deliver missed messages in order
                    for msg in missed_messages {
                        let deliver_frame =
                            StandardFrame::new(StandardOpcode::Deliver, 0, Bytes::from(msg));
                        let _ = data_tx.send(AxonFrame::Standard(deliver_frame)).await;
                    }

                    return true;
                }
                Ok(MeshResponse::Error(err)) => {
                    let err_frame = StandardFrame::new(
                        StandardOpcode::Error,
                        correlation_id,
                        Bytes::from(format!("Resume failed: {}", err)),
                    );
                    let _ = control_tx.send(AxonFrame::Standard(err_frame)).await;
                    return true;
                }
                Err(err) => {
                    let err_frame = StandardFrame::new(
                        StandardOpcode::Error,
                        correlation_id,
                        Bytes::from(format!("Raft resume error: {}", err)),
                    );
                    let _ = control_tx.send(AxonFrame::Standard(err_frame)).await;
                    return true;
                }
                _ => {}
            }
        }

        // Fresh session registration
        let cmd = MeshCommand::RegisterSession {
            session_id: session_id.clone(),
            requested_grace_ms: grace_ms,
            max_grace_ms: self.ctx.max_grace_period_ms,
        };

        match write_or_forward(&self.ctx.raft, &self.ctx.network_hub, cmd).await {
            Ok(MeshResponse::SessionRegistered {
                resume_token,
                epoch,
            }) => {
                self.epoch = epoch;

                let resp_payload = json::to_vec(&json::json!({
                    "status": "ok",
                    "session_id": session_id,
                    "resume_token": resume_token,
                    "epoch": epoch,
                }))
                .unwrap_or_default();

                let auth_ok = StandardFrame::new(
                    StandardOpcode::AuthOk,
                    correlation_id,
                    Bytes::from(resp_payload),
                );
                let _ = control_tx.send(AxonFrame::Standard(auth_ok)).await;
            }
            Ok(MeshResponse::Error(err)) => {
                let err_frame = StandardFrame::new(
                    StandardOpcode::Error,
                    correlation_id,
                    Bytes::from(format!("Register session failed: {}", err)),
                );
                let _ = control_tx.send(AxonFrame::Standard(err_frame)).await;
            }
            Err(err) => {
                let err_frame = StandardFrame::new(
                    StandardOpcode::Error,
                    correlation_id,
                    Bytes::from(format!("Raft register error: {}", err)),
                );
                let _ = control_tx.send(AxonFrame::Standard(err_frame)).await;
            }
            _ => {}
        }

        true
    }

    async fn handle_publish(
        &mut self,
        correlation_id: u32,
        flags: FrameFlags,
        payload: &[u8],
        control_tx: &mpsc::Sender<AxonFrame>,
    ) {
        if self.session_id.is_none() {
            let err = StandardFrame::new(
                StandardOpcode::Error,
                correlation_id,
                Bytes::from("Unauthenticated: please send AUTH frame first"),
            );
            let _ = control_tx.send(AxonFrame::Standard(err)).await;
            return;
        }

        let now_ms = current_time_ms();

        if flags.batch {
            let (raw_queue, topic, items) = match parse_publish_batch_payload(payload) {
                Some(res) => res,
                None => {
                    let err = StandardFrame::new(
                        StandardOpcode::Error,
                        correlation_id,
                        Bytes::from("Invalid BATCH PUBLISH payload framing"),
                    );
                    let _ = control_tx.send(AxonFrame::Standard(err)).await;
                    return;
                }
            };
            let queue = self.scoped_queue(&raw_queue);
            let total_bytes: usize = items.iter().map(|it| it.len()).sum();

            // Quotas
            {
                let mut qm = self.ctx.state_machine.quotas().write().await;
                if let Err(e) = qm.check_publish_rate(&self.authenticated_tenant, total_bytes) {
                    let err = StandardFrame::new(
                        StandardOpcode::Error,
                        correlation_id,
                        Bytes::from(format!("Quota error: {}", e)),
                    );
                    let _ = control_tx.send(AxonFrame::Standard(err)).await;
                    return;
                }
                if let Err(e) = qm.check_storage_quota(&self.authenticated_tenant, total_bytes) {
                    let err = StandardFrame::new(
                        StandardOpcode::Error,
                        correlation_id,
                        Bytes::from(format!("Quota error: {}", e)),
                    );
                    let _ = control_tx.send(AxonFrame::Standard(err)).await;
                    return;
                }
                qm.record_storage_delta(&self.authenticated_tenant, total_bytes as i64);
            }

            // ACL check
            if self.authenticated_role.is_some() {
                let acls = self.ctx.state_machine.acls().read().await;
                let check_target = if topic.is_empty() {
                    queue.clone()
                } else {
                    format!("{}/{}", queue, topic)
                };
                let authorized = acls.is_authorized_tenant(
                    &self.authenticated_tenant,
                    &self.authenticated_roles,
                    Permission::Publish,
                    &check_target,
                ) || acls.is_authorized_tenant(
                    &self.authenticated_tenant,
                    &self.authenticated_roles,
                    Permission::Publish,
                    &queue,
                ) || (!topic.is_empty()
                    && acls.is_authorized_tenant(
                        &self.authenticated_tenant,
                        &self.authenticated_roles,
                        Permission::Publish,
                        &topic,
                    ));
                if !authorized {
                    let err = StandardFrame::new(
                        StandardOpcode::Error,
                        correlation_id,
                        Bytes::from("Unauthorized: publish permission denied by ACL"),
                    );
                    let _ = control_tx.send(AxonFrame::Standard(err)).await;
                    return;
                }
            }

            let cmd = MeshCommand::PublishBatch {
                queue: queue.clone(),
                topic: topic.clone(),
                payloads: items.clone(),
                retain: flags.retain,
                deliver_at_ms: None,
                now_ms,
            };

            let write_res = write_or_forward(&self.ctx.raft, &self.ctx.network_hub, cmd).await;

            match write_res {
                Ok(MeshResponse::BatchPublished { count }) => {
                    for it in items {
                        let _ = self.ctx.event_tx.send(BrokerEvent::PubSubMessage {
                            queue: queue.clone(),
                            topic: topic.clone(),
                            payload: Bytes::from(it),
                            retain: flags.retain,
                        });
                    }
                    let _ = self.ctx.event_tx.send(BrokerEvent::WorkQueueAvailable {
                        queue: queue.clone(),
                    });

                    let ack_payload = json::to_vec(&json::json!({
                        "status": "ok",
                        "batch": true,
                        "count": count,
                    }))
                    .unwrap_or_default();

                    let resp_flags = FrameFlags {
                        batch: true,
                        ..Default::default()
                    };
                    let pub_ack = StandardFrame::new(
                        StandardOpcode::PubAck,
                        correlation_id,
                        Bytes::from(ack_payload),
                    )
                    .with_flags(resp_flags);
                    let _ = control_tx.send(AxonFrame::Standard(pub_ack)).await;
                }
                Ok(MeshResponse::Error(err)) => {
                    let err_frame =
                        StandardFrame::new(StandardOpcode::Error, correlation_id, Bytes::from(err));
                    let _ = control_tx.send(AxonFrame::Standard(err_frame)).await;
                }
                Err(err) => {
                    let err_frame = StandardFrame::new(
                        StandardOpcode::Error,
                        correlation_id,
                        Bytes::from(format!("Raft publish error: {}", err)),
                    );
                    let _ = control_tx.send(AxonFrame::Standard(err_frame)).await;
                }
                _ => {}
            }
            return;
        }

        let (raw_queue, topic, data, deliver_at_ms, job_id, priority, partition, repeat_every_ms) =
            match parse_publish_payload(payload, now_ms) {
                Some(res) => res,
                None => {
                    let err = StandardFrame::new(
                        StandardOpcode::Error,
                        correlation_id,
                        Bytes::from("Invalid PUBLISH payload framing"),
                    );
                    let _ = control_tx.send(AxonFrame::Standard(err)).await;
                    return;
                }
            };

        let queue = self.scoped_queue(&raw_queue);

        // Check tenant rate limit and storage quotas
        {
            let mut qm = self.ctx.state_machine.quotas().write().await;
            if let Err(e) = qm.check_publish_rate(&self.authenticated_tenant, data.len()) {
                let err = StandardFrame::new(
                    StandardOpcode::Error,
                    correlation_id,
                    Bytes::from(format!("Quota error: {}", e)),
                );
                let _ = control_tx.send(AxonFrame::Standard(err)).await;
                return;
            }
            if let Err(e) = qm.check_storage_quota(&self.authenticated_tenant, data.len()) {
                let err = StandardFrame::new(
                    StandardOpcode::Error,
                    correlation_id,
                    Bytes::from(format!("Quota error: {}", e)),
                );
                let _ = control_tx.send(AxonFrame::Standard(err)).await;
                return;
            }
            qm.record_storage_delta(&self.authenticated_tenant, data.len() as i64);
        }

        // ACL check
        if self.authenticated_role.is_some() {
            let acls = self.ctx.state_machine.acls().read().await;
            let check_target = if topic.is_empty() {
                queue.clone()
            } else {
                format!("{}/{}", queue, topic)
            };
            let authorized = acls.is_authorized_tenant(
                &self.authenticated_tenant,
                &self.authenticated_roles,
                Permission::Publish,
                &check_target,
            ) || acls.is_authorized_tenant(
                &self.authenticated_tenant,
                &self.authenticated_roles,
                Permission::Publish,
                &queue,
            ) || (!topic.is_empty()
                && acls.is_authorized_tenant(
                    &self.authenticated_tenant,
                    &self.authenticated_roles,
                    Permission::Publish,
                    &topic,
                ));
            if !authorized {
                let err = StandardFrame::new(
                    StandardOpcode::Error,
                    correlation_id,
                    Bytes::from("Unauthorized: publish permission denied by ACL"),
                );
                let _ = control_tx.send(AxonFrame::Standard(err)).await;
                return;
            }
        }

        let cmd = MeshCommand::Publish {
            queue: queue.clone(),
            topic: topic.clone(),
            payload: data.clone(),
            retain: flags.retain,
            deliver_at_ms,
            job_id,
            priority,
            partition,
            repeat_every_ms,
            now_ms,
        };

        let write_res = write_or_forward(&self.ctx.raft, &self.ctx.network_hub, cmd).await;

        match write_res {
            Ok(MeshResponse::Published {
                offset,
                deduplicated,
                partition,
            }) => {
                let is_delayed = deliver_at_ms.is_some_and(|t| t > now_ms);
                if is_delayed {
                    let target_time = deliver_at_ms.unwrap();
                    let delay_dur = Duration::from_millis(target_time.saturating_sub(now_ms));
                    let event_tx = self.ctx.event_tx.clone();
                    let q_name = queue.clone();
                    spawn(async move {
                        sleep(delay_dur).await;
                        let _ = event_tx.send(BrokerEvent::WorkQueueAvailable { queue: q_name });
                    });
                } else {
                    let _ = self.ctx.event_tx.send(BrokerEvent::PubSubMessage {
                        queue: queue.clone(),
                        topic: topic.clone(),
                        payload: Bytes::from(data),
                        retain: flags.retain,
                    });
                    let _ = self.ctx.event_tx.send(BrokerEvent::WorkQueueAvailable {
                        queue: queue.clone(),
                    });
                }

                let ack_payload = json::to_vec(&json::json!({
                    "status": "ok",
                    "offset": offset,
                    "partition": partition,
                    "deduplicated": deduplicated,
                }))
                .unwrap_or_default();

                let pub_ack = StandardFrame::new(
                    StandardOpcode::PubAck,
                    correlation_id,
                    Bytes::from(ack_payload),
                );
                let _ = control_tx.send(AxonFrame::Standard(pub_ack)).await;
            }
            Ok(MeshResponse::Ok) => {
                let is_work_queue = {
                    let router = self.ctx.state_machine.router().read().await;
                    matches!(
                        router.get_queue(&queue),
                        Some(axon_engine::QueueInstance::SingleConsumer { .. })
                    )
                };

                if is_work_queue {
                    let _ = self.ctx.event_tx.send(BrokerEvent::WorkQueueAvailable {
                        queue: queue.clone(),
                    });
                } else {
                    let _ = self.ctx.event_tx.send(BrokerEvent::PubSubMessage {
                        queue: queue.clone(),
                        topic: topic.clone(),
                        payload: Bytes::from(data),
                        retain: flags.retain,
                    });
                }

                let ack_payload = json::to_vec(&json::json!({
                    "status": "ok",
                }))
                .unwrap_or_default();

                let pub_ack = StandardFrame::new(
                    StandardOpcode::PubAck,
                    correlation_id,
                    Bytes::from(ack_payload),
                );
                let _ = control_tx.send(AxonFrame::Standard(pub_ack)).await;
            }
            Ok(MeshResponse::Error(err)) => {
                let err_frame = StandardFrame::new(
                    StandardOpcode::Error,
                    correlation_id,
                    Bytes::from(format!("Publish rejected: {}", err)),
                );
                let _ = control_tx.send(AxonFrame::Standard(err_frame)).await;
            }
            Err(err) => {
                let err_frame = StandardFrame::new(
                    StandardOpcode::Error,
                    correlation_id,
                    Bytes::from(format!("Publish Raft error: {}", err)),
                );
                let _ = control_tx.send(AxonFrame::Standard(err_frame)).await;
            }
            _ => {}
        }
    }

    async fn handle_subscribe(
        &mut self,
        correlation_id: u32,
        payload: &[u8],
        control_tx: &mpsc::Sender<AxonFrame>,
        data_tx: &mpsc::Sender<AxonFrame>,
    ) {
        if self.session_id.is_none() {
            let err = StandardFrame::new(
                StandardOpcode::Error,
                correlation_id,
                Bytes::from("Unauthenticated"),
            );
            let _ = control_tx.send(AxonFrame::Standard(err)).await;
            return;
        }

        let (raw_queue, pattern) = match parse_subscribe_payload(payload) {
            Some(res) => res,
            None => {
                let err = StandardFrame::new(
                    StandardOpcode::Error,
                    correlation_id,
                    Bytes::from("Invalid SUBSCRIBE payload framing"),
                );
                let _ = control_tx.send(AxonFrame::Standard(err)).await;
                return;
            }
        };

        let queue = self.scoped_queue(&raw_queue);

        // ACL check
        if self.authenticated_role.is_some() {
            let acls = self.ctx.state_machine.acls().read().await;
            let check_target = if pattern.is_empty() {
                queue.clone()
            } else {
                format!("{}/{}", queue, pattern)
            };
            let authorized = acls.is_authorized_tenant(
                &self.authenticated_tenant,
                &self.authenticated_roles,
                Permission::Consume,
                &check_target,
            ) || acls.is_authorized_tenant(
                &self.authenticated_tenant,
                &self.authenticated_roles,
                Permission::Consume,
                &queue,
            ) || (!pattern.is_empty()
                && acls.is_authorized_tenant(
                    &self.authenticated_tenant,
                    &self.authenticated_roles,
                    Permission::Consume,
                    &pattern,
                ));
            if !authorized {
                let err = StandardFrame::new(
                    StandardOpcode::Error,
                    correlation_id,
                    Bytes::from("Unauthorized: consume permission denied by ACL"),
                );
                let _ = control_tx.send(AxonFrame::Standard(err)).await;
                return;
            }
        }

        // Register in session registry and local subscription set
        if let Some(ref s_id) = self.session_id {
            let full_sub = format!("{}:{}", queue, pattern);
            let cmd = MeshCommand::Subscribe {
                queue: queue.clone(),
                session_id: s_id.clone(),
                pattern: full_sub.clone(),
            };
            let _ = write_or_forward(&self.ctx.raft, &self.ctx.network_hub, cmd).await;
        }

        let is_work_queue = {
            let router = self.ctx.state_machine.router().read().await;
            matches!(
                router.get_queue(&queue),
                Some(axon_engine::QueueInstance::SingleConsumer { .. })
            )
        };

        if is_work_queue {
            self.work_queue_subs.insert(queue.clone());
        } else {
            self.subscriptions.insert((queue.clone(), pattern.clone()));
        }

        let sub_ack = StandardFrame::new(
            StandardOpcode::SubAck,
            correlation_id,
            Bytes::from(
                json::to_vec(&json::json!({ "status": "ok" })).unwrap_or_default(),
            ),
        );
        let _ = control_tx.send(AxonFrame::Standard(sub_ack)).await;

        // Check if queue is pubsub and has a retained message matching pattern
        {
            let mut router = self.ctx.state_machine.router().write().await;
            if let Some(axon_engine::QueueInstance::PubSub { processor, .. }) =
                router.get_queue_mut(&queue)
            {
                let session_name = self.session_id.clone().unwrap_or_default();
                let retained_list = processor.subscribe(&session_name, &pattern);
                for (top, val) in retained_list {
                    let deliver_payload = encode_pubsub_deliver(&queue, &top, &val);
                    let deliver_frame =
                        StandardFrame::new(StandardOpcode::Deliver, 0, deliver_payload).with_flags(
                            FrameFlags {
                                retain: true,
                                ..Default::default()
                            },
                        );
                    let _ = data_tx.send(AxonFrame::Standard(deliver_frame)).await;
                }
            }
        }

        // If queue is single consumer work queue, attempt immediate lease
        if is_work_queue {
            self.try_acquire_work_queue_lease(&queue, data_tx).await;
        }
    }

    async fn handle_ack(
        &mut self,
        correlation_id: u32,
        payload: &[u8],
        control_tx: &mpsc::Sender<AxonFrame>,
    ) {
        let (raw_queue, message_id) = match parse_ack_payload(payload) {
            Some(res) => res,
            None => {
                let err = StandardFrame::new(
                    StandardOpcode::Error,
                    correlation_id,
                    Bytes::from("Invalid ACK payload framing"),
                );
                let _ = control_tx.send(AxonFrame::Standard(err)).await;
                return;
            }
        };

        let queue = self.scoped_queue(&raw_queue);

        if self.authenticated_role.is_some() {
            let acls = self.ctx.state_machine.acls().read().await;
            if !acls.is_authorized_tenant(
                &self.authenticated_tenant,
                &self.authenticated_roles,
                Permission::Acknowledge,
                &queue,
            ) && !acls.is_authorized_tenant(
                &self.authenticated_tenant,
                &self.authenticated_roles,
                Permission::Acknowledge,
                &raw_queue,
            ) && !acls.is_authorized_tenant(
                &self.authenticated_tenant,
                &self.authenticated_roles,
                Permission::Consume,
                &queue,
            ) {
                let err = StandardFrame::new(
                    StandardOpcode::Error,
                    correlation_id,
                    Bytes::from("Unauthorized: acknowledge permission denied by ACL"),
                );
                let _ = control_tx.send(AxonFrame::Standard(err)).await;
                return;
            }
        }

        let consumer_id = self
            .session_id
            .clone()
            .unwrap_or_else(|| "anon".to_string());
        let cmd = MeshCommand::Ack {
            queue: queue.clone(),
            message_id,
            consumer_id,
        };

        let _ = write_or_forward(&self.ctx.raft, &self.ctx.network_hub, cmd).await;

        self.ctx
            .state_machine
            .quotas()
            .write()
            .await
            .record_storage_delta(&self.authenticated_tenant, -512);

        let _ = self
            .ctx
            .event_tx
            .send(BrokerEvent::WorkQueueAvailable { queue });

        let cmd_ack = StandardFrame::new(
            StandardOpcode::CmdAck,
            correlation_id,
            Bytes::from(
                json::to_vec(&json::json!({ "status": "ok" })).unwrap_or_default(),
            ),
        );
        let _ = control_tx.send(AxonFrame::Standard(cmd_ack)).await;
    }

    async fn handle_nack(
        &mut self,
        correlation_id: u32,
        payload: &[u8],
        control_tx: &mpsc::Sender<AxonFrame>,
    ) {
        let (raw_queue, message_id, max_retries, backoff_ms) =
            match parse_nack_payload(payload, self.ctx.default_max_retries) {
                Some(res) => res,
                None => {
                    let err = StandardFrame::new(
                        StandardOpcode::Error,
                        correlation_id,
                        Bytes::from("Invalid NACK payload framing"),
                    );
                    let _ = control_tx.send(AxonFrame::Standard(err)).await;
                    return;
                }
            };

        let queue = self.scoped_queue(&raw_queue);

        if self.authenticated_role.is_some() {
            let acls = self.ctx.state_machine.acls().read().await;
            if !acls.is_authorized_tenant(
                &self.authenticated_tenant,
                &self.authenticated_roles,
                Permission::Acknowledge,
                &queue,
            ) && !acls.is_authorized_tenant(
                &self.authenticated_tenant,
                &self.authenticated_roles,
                Permission::Acknowledge,
                &raw_queue,
            ) && !acls.is_authorized_tenant(
                &self.authenticated_tenant,
                &self.authenticated_roles,
                Permission::Consume,
                &queue,
            ) {
                let err = StandardFrame::new(
                    StandardOpcode::Error,
                    correlation_id,
                    Bytes::from("Unauthorized: nack permission denied by ACL"),
                );
                let _ = control_tx.send(AxonFrame::Standard(err)).await;
                return;
            }
        }

        let consumer_id = self
            .session_id
            .clone()
            .unwrap_or_else(|| "anon".to_string());
        let now_ms = current_time_ms();
        let cmd = MeshCommand::Nack {
            queue: queue.clone(),
            message_id,
            consumer_id,
            max_retries,
            backoff_delay_ms: backoff_ms,
            now_ms,
        };

        let _ = write_or_forward(&self.ctx.raft, &self.ctx.network_hub, cmd).await;

        if let Some(delay) = backoff_ms
            && delay > 0
        {
            let delay_dur = Duration::from_millis(delay);
            let event_tx = self.ctx.event_tx.clone();
            let q_name = queue.clone();
            spawn(async move {
                sleep(delay_dur).await;
                let _ = event_tx.send(BrokerEvent::WorkQueueAvailable { queue: q_name });
            });
        } else {
            let _ = self
                .ctx
                .event_tx
                .send(BrokerEvent::WorkQueueAvailable { queue });
        }

        let cmd_ack = StandardFrame::new(
            StandardOpcode::CmdAck,
            correlation_id,
            Bytes::from(
                json::to_vec(&json::json!({ "status": "ok" })).unwrap_or_default(),
            ),
        );
        let _ = control_tx.send(AxonFrame::Standard(cmd_ack)).await;
    }

    async fn handle_job_progress(
        &mut self,
        correlation_id: u32,
        payload: &[u8],
        control_tx: &mpsc::Sender<AxonFrame>,
    ) {
        let (raw_queue, message_id, progress, data) = match parse_job_progress_payload(payload) {
            Some(res) => res,
            None => {
                let err = StandardFrame::new(
                    StandardOpcode::Error,
                    correlation_id,
                    Bytes::from("Invalid JOB_PROGRESS payload framing"),
                );
                let _ = control_tx.send(AxonFrame::Standard(err)).await;
                return;
            }
        };

        let queue = self.scoped_queue(&raw_queue);

        let consumer_id = self
            .session_id
            .clone()
            .unwrap_or_else(|| "anon".to_string());

        let cmd = MeshCommand::JobProgress {
            queue,
            message_id,
            consumer_id,
            progress,
            data,
        };

        let _ = write_or_forward(&self.ctx.raft, &self.ctx.network_hub, cmd).await;

        let cmd_ack = StandardFrame::new(
            StandardOpcode::CmdAck,
            correlation_id,
            Bytes::from(
                json::to_vec(&json::json!({ "status": "ok" })).unwrap_or_default(),
            ),
        );
        let _ = control_tx.send(AxonFrame::Standard(cmd_ack)).await;
    }

    async fn handle_fetch_offset(
        &mut self,
        correlation_id: u32,
        payload: &[u8],
        control_tx: &mpsc::Sender<AxonFrame>,
        data_tx: &mpsc::Sender<AxonFrame>,
    ) {
        let (raw_queue, group_id, offset, max_count, partition) =
            match parse_fetch_offset_payload(payload) {
                Some(res) => res,
                None => {
                    let err = StandardFrame::new(
                        StandardOpcode::Error,
                        correlation_id,
                        Bytes::from("Invalid FETCH_OFFSET payload framing"),
                    );
                    let _ = control_tx.send(AxonFrame::Standard(err)).await;
                    return;
                }
            };

        let queue = self.scoped_queue(&raw_queue);

        if self.authenticated_role.is_some() {
            let acls = self.ctx.state_machine.acls().read().await;
            if !acls.is_authorized_tenant(
                &self.authenticated_tenant,
                &self.authenticated_roles,
                Permission::Consume,
                &queue,
            ) && !acls.is_authorized_tenant(
                &self.authenticated_tenant,
                &self.authenticated_roles,
                Permission::Consume,
                &raw_queue,
            ) {
                let err = StandardFrame::new(
                    StandardOpcode::Error,
                    correlation_id,
                    Bytes::from("Unauthorized: fetch offset permission denied by ACL"),
                );
                let _ = control_tx.send(AxonFrame::Standard(err)).await;
                return;
            }
        }

        let router = self.ctx.state_machine.router().read().await;
        if let Some(axon_engine::QueueInstance::MultiConsumer { processor, .. }) =
            router.get_queue(&queue)
        {
            let records = processor
                .fetch_partition_offset(partition, &group_id, offset, max_count)
                .unwrap_or_default();
            let resp_payload = json::to_vec(&records).unwrap_or_default();
            let fetch_resp = StandardFrame::new(
                StandardOpcode::FetchResp,
                correlation_id,
                Bytes::from(resp_payload),
            );
            let _ = data_tx.send(AxonFrame::Standard(fetch_resp)).await;
        } else {
            let err = StandardFrame::new(
                StandardOpcode::Error,
                correlation_id,
                Bytes::from("Queue is not a MultiConsumer stream"),
            );
            let _ = control_tx.send(AxonFrame::Standard(err)).await;
        }
    }

    async fn handle_commit_offset(
        &mut self,
        correlation_id: u32,
        payload: &[u8],
        control_tx: &mpsc::Sender<AxonFrame>,
    ) {
        let (raw_queue, group_id, offset, partition) = match parse_commit_offset_payload(payload) {
            Some(res) => res,
            None => {
                let err = StandardFrame::new(
                    StandardOpcode::Error,
                    correlation_id,
                    Bytes::from("Invalid COMMIT_OFFSET payload framing"),
                );
                let _ = control_tx.send(AxonFrame::Standard(err)).await;
                return;
            }
        };

        let queue = self.scoped_queue(&raw_queue);

        if self.authenticated_role.is_some() {
            let acls = self.ctx.state_machine.acls().read().await;
            if !acls.is_authorized_tenant(
                &self.authenticated_tenant,
                &self.authenticated_roles,
                Permission::Acknowledge,
                &queue,
            ) && !acls.is_authorized_tenant(
                &self.authenticated_tenant,
                &self.authenticated_roles,
                Permission::Consume,
                &queue,
            ) {
                let err = StandardFrame::new(
                    StandardOpcode::Error,
                    correlation_id,
                    Bytes::from("Unauthorized: commit offset permission denied by ACL"),
                );
                let _ = control_tx.send(AxonFrame::Standard(err)).await;
                return;
            }
        }

        let cmd = MeshCommand::CommitOffset {
            queue,
            group_id,
            offset,
            partition,
        };
        let _ = write_or_forward(&self.ctx.raft, &self.ctx.network_hub, cmd).await;

        let cmd_ack = StandardFrame::new(
            StandardOpcode::CmdAck,
            correlation_id,
            Bytes::from(
                json::to_vec(&json::json!({ "status": "ok" })).unwrap_or_default(),
            ),
        );
        let _ = control_tx.send(AxonFrame::Standard(cmd_ack)).await;
    }

    async fn handle_admin(
        &mut self,
        correlation_id: u32,
        payload: &[u8],
        control_tx: &mpsc::Sender<AxonFrame>,
    ) {
        if self.session_id.is_none() {
            let err = StandardFrame::new(
                StandardOpcode::Error,
                correlation_id,
                Bytes::from("Unauthenticated"),
            );
            let _ = control_tx.send(AxonFrame::Standard(err)).await;
            return;
        }

        let admin_req: AdminRequest = match json::from_slice(payload) {
            Ok(req) => req,
            Err(e) => {
                let err = StandardFrame::new(
                    StandardOpcode::Error,
                    correlation_id,
                    Bytes::from(format!("Invalid ADMIN JSON payload: {}", e)),
                );
                let _ = control_tx.send(AxonFrame::Standard(err)).await;
                return;
            }
        };

        let is_super_admin = {
            let acls = self.ctx.state_machine.acls().read().await;
            acls.is_authorized_tenant(
                &self.authenticated_tenant,
                &self.authenticated_roles,
                Permission::Admin,
                "*",
            ) || self
                .authenticated_roles
                .iter()
                .any(|r| r == "admin" || r == "SuperAdmin")
                || self.authenticated_role.as_deref() == Some("admin")
        };

        let admin_req = match admin_req {
            AdminRequest::CreateQueue {
                name,
                queue_type,
                max_messages,
                max_bytes,
                overflow_policy,
                dlq,
                storage_tier,
                partitions,
            } => {
                let scoped_name = self.scoped_queue(&name);
                if !is_super_admin {
                    let acls = self.ctx.state_machine.acls().read().await;
                    if !acls.is_authorized_tenant(
                        &self.authenticated_tenant,
                        &self.authenticated_roles,
                        Permission::QueueCreate,
                        &scoped_name,
                    ) && !acls.is_authorized_tenant(
                        &self.authenticated_tenant,
                        &self.authenticated_roles,
                        Permission::TenantAdmin,
                        "*",
                    ) {
                        let err = StandardFrame::new(
                            StandardOpcode::Error,
                            correlation_id,
                            Bytes::from("Unauthorized: queue create permission denied"),
                        );
                        let _ = control_tx.send(AxonFrame::Standard(err)).await;
                        return;
                    }

                    let router = self.ctx.state_machine.router().read().await;
                    let current_count = router
                        .queue_names()
                        .filter(|q| q.starts_with(&format!("{}/", self.authenticated_tenant)))
                        .count();
                    let qm = self.ctx.state_machine.quotas().read().await;
                    if let Err(e) = qm.check_queue_limit(&self.authenticated_tenant, current_count)
                    {
                        let err = StandardFrame::new(
                            StandardOpcode::Error,
                            correlation_id,
                            Bytes::from(format!("Quota error: {}", e)),
                        );
                        let _ = control_tx.send(AxonFrame::Standard(err)).await;
                        return;
                    }
                }
                AdminRequest::CreateQueue {
                    name: scoped_name,
                    queue_type,
                    max_messages,
                    max_bytes,
                    overflow_policy,
                    dlq,
                    storage_tier,
                    partitions,
                }
            }
            AdminRequest::DeleteQueue { name } => {
                let scoped_name = self.scoped_queue(&name);
                if !is_super_admin {
                    let acls = self.ctx.state_machine.acls().read().await;
                    if !acls.is_authorized_tenant(
                        &self.authenticated_tenant,
                        &self.authenticated_roles,
                        Permission::QueueDelete,
                        &scoped_name,
                    ) && !acls.is_authorized_tenant(
                        &self.authenticated_tenant,
                        &self.authenticated_roles,
                        Permission::TenantAdmin,
                        "*",
                    ) {
                        let err = StandardFrame::new(
                            StandardOpcode::Error,
                            correlation_id,
                            Bytes::from("Unauthorized: queue delete permission denied"),
                        );
                        let _ = control_tx.send(AxonFrame::Standard(err)).await;
                        return;
                    }
                }
                AdminRequest::DeleteQueue { name: scoped_name }
            }
            AdminRequest::PurgeQueue { name } => {
                let scoped_name = self.scoped_queue(&name);
                if !is_super_admin {
                    let acls = self.ctx.state_machine.acls().read().await;
                    if !acls.is_authorized_tenant(
                        &self.authenticated_tenant,
                        &self.authenticated_roles,
                        Permission::QueuePurge,
                        &scoped_name,
                    ) && !acls.is_authorized_tenant(
                        &self.authenticated_tenant,
                        &self.authenticated_roles,
                        Permission::QueueDelete,
                        &scoped_name,
                    ) && !acls.is_authorized_tenant(
                        &self.authenticated_tenant,
                        &self.authenticated_roles,
                        Permission::TenantAdmin,
                        "*",
                    ) {
                        let err = StandardFrame::new(
                            StandardOpcode::Error,
                            correlation_id,
                            Bytes::from("Unauthorized: queue purge permission denied"),
                        );
                        let _ = control_tx.send(AxonFrame::Standard(err)).await;
                        return;
                    }
                }
                AdminRequest::PurgeQueue { name: scoped_name }
            }
            AdminRequest::ReplayDlq {
                dlq_name,
                target_queue,
                limit,
            } => {
                let scoped_dlq = self.scoped_queue(&dlq_name);
                let scoped_target = self.scoped_queue(&target_queue);
                if !is_super_admin {
                    let acls = self.ctx.state_machine.acls().read().await;
                    if !acls.is_authorized_tenant(
                        &self.authenticated_tenant,
                        &self.authenticated_roles,
                        Permission::DlqReplay,
                        &scoped_dlq,
                    ) && !acls.is_authorized_tenant(
                        &self.authenticated_tenant,
                        &self.authenticated_roles,
                        Permission::TenantAdmin,
                        "*",
                    ) {
                        let err = StandardFrame::new(
                            StandardOpcode::Error,
                            correlation_id,
                            Bytes::from("Unauthorized: dlq replay permission denied"),
                        );
                        let _ = control_tx.send(AxonFrame::Standard(err)).await;
                        return;
                    }
                }
                AdminRequest::ReplayDlq {
                    dlq_name: scoped_dlq,
                    target_queue: scoped_target,
                    limit,
                }
            }
            AdminRequest::SetAcl {
                tenant_id,
                role,
                permissions,
                pattern,
            } => {
                if !is_super_admin {
                    let acls = self.ctx.state_machine.acls().read().await;
                    if !acls.can_manage_identity(
                        &self.authenticated_tenant,
                        &self.authenticated_roles,
                        &tenant_id,
                        &role,
                        &permissions,
                    ) {
                        let err = StandardFrame::new(
                            StandardOpcode::Error,
                            correlation_id,
                            Bytes::from(
                                "Unauthorized: insufficient permissions to manage ACL for tenant/role",
                            ),
                        );
                        let _ = control_tx.send(AxonFrame::Standard(err)).await;
                        return;
                    }
                }
                AdminRequest::SetAcl {
                    tenant_id,
                    role,
                    permissions,
                    pattern,
                }
            }
            AdminRequest::DeleteTenantAcl { tenant_id } => {
                if !is_super_admin {
                    if tenant_id != self.authenticated_tenant {
                        let err = StandardFrame::new(
                            StandardOpcode::Error,
                            correlation_id,
                            Bytes::from("Unauthorized: cannot delete ACL for another tenant"),
                        );
                        let _ = control_tx.send(AxonFrame::Standard(err)).await;
                        return;
                    }
                    let acls = self.ctx.state_machine.acls().read().await;
                    if !acls.is_authorized_tenant(
                        &self.authenticated_tenant,
                        &self.authenticated_roles,
                        Permission::TenantAdmin,
                        "*",
                    ) && !acls.is_authorized_tenant(
                        &self.authenticated_tenant,
                        &self.authenticated_roles,
                        Permission::UserManage,
                        "*",
                    ) {
                        let err = StandardFrame::new(
                            StandardOpcode::Error,
                            correlation_id,
                            Bytes::from("Unauthorized: tenant admin permission required"),
                        );
                        let _ = control_tx.send(AxonFrame::Standard(err)).await;
                        return;
                    }
                }
                AdminRequest::DeleteTenantAcl { tenant_id }
            }
            AdminRequest::CreateApiKey {
                name,
                tenant_id,
                role,
                permissions,
            } => {
                let effective_target_tenant =
                    if !is_super_admin && tenant_id == "*" && self.authenticated_tenant != "*" {
                        self.authenticated_tenant.clone()
                    } else {
                        tenant_id
                    };
                if !is_super_admin {
                    let acls = self.ctx.state_machine.acls().read().await;
                    if !acls.can_manage_identity(
                        &self.authenticated_tenant,
                        &self.authenticated_roles,
                        &effective_target_tenant,
                        &role,
                        &permissions,
                    ) {
                        let err = StandardFrame::new(
                            StandardOpcode::Error,
                            correlation_id,
                            Bytes::from(
                                "Unauthorized: insufficient permissions to create API key for target tenant/role",
                            ),
                        );
                        let _ = control_tx.send(AxonFrame::Standard(err)).await;
                        return;
                    }
                }
                AdminRequest::CreateApiKey {
                    name,
                    tenant_id: effective_target_tenant,
                    role,
                    permissions,
                }
            }
            AdminRequest::RevokeApiKey {
                id_or_name,
                tenant_id,
            } => {
                let effective_tenant_filter = if is_super_admin {
                    tenant_id
                } else {
                    if let Some(ref req_t) = tenant_id
                        && req_t != &self.authenticated_tenant
                    {
                        let err = StandardFrame::new(
                            StandardOpcode::Error,
                            correlation_id,
                            Bytes::from("Unauthorized: cannot revoke API key for another tenant"),
                        );
                        let _ = control_tx.send(AxonFrame::Standard(err)).await;
                        return;
                    }
                    let acls = self.ctx.state_machine.acls().read().await;
                    if !acls.is_authorized_tenant(
                        &self.authenticated_tenant,
                        &self.authenticated_roles,
                        Permission::UserManage,
                        "*",
                    ) && !acls.is_authorized_tenant(
                        &self.authenticated_tenant,
                        &self.authenticated_roles,
                        Permission::TenantAdmin,
                        "*",
                    ) {
                        let err = StandardFrame::new(
                            StandardOpcode::Error,
                            correlation_id,
                            Bytes::from("Unauthorized: user:manage permission required"),
                        );
                        let _ = control_tx.send(AxonFrame::Standard(err)).await;
                        return;
                    }
                    Some(self.authenticated_tenant.clone())
                };
                AdminRequest::RevokeApiKey {
                    id_or_name,
                    tenant_id: effective_tenant_filter,
                }
            }
            AdminRequest::CreateUser {
                name,
                password,
                tenant_id,
                role,
                permissions,
            } => {
                let effective_target_tenant =
                    if !is_super_admin && tenant_id == "*" && self.authenticated_tenant != "*" {
                        self.authenticated_tenant.clone()
                    } else {
                        tenant_id
                    };
                if !is_super_admin {
                    let acls = self.ctx.state_machine.acls().read().await;
                    if !acls.can_manage_identity(
                        &self.authenticated_tenant,
                        &self.authenticated_roles,
                        &effective_target_tenant,
                        &role,
                        &permissions,
                    ) {
                        let err = StandardFrame::new(
                            StandardOpcode::Error,
                            correlation_id,
                            Bytes::from(
                                "Unauthorized: insufficient permissions to create user for target tenant/role",
                            ),
                        );
                        let _ = control_tx.send(AxonFrame::Standard(err)).await;
                        return;
                    }
                }
                AdminRequest::CreateUser {
                    name,
                    password,
                    tenant_id: effective_target_tenant,
                    role,
                    permissions,
                }
            }
            AdminRequest::RemoveUser { name, tenant_id } => {
                let effective_tenant_filter = if is_super_admin {
                    tenant_id
                } else {
                    if let Some(ref req_t) = tenant_id
                        && req_t != &self.authenticated_tenant
                    {
                        let err = StandardFrame::new(
                            StandardOpcode::Error,
                            correlation_id,
                            Bytes::from("Unauthorized: cannot remove user from another tenant"),
                        );
                        let _ = control_tx.send(AxonFrame::Standard(err)).await;
                        return;
                    }
                    let acls = self.ctx.state_machine.acls().read().await;
                    if !acls.is_authorized_tenant(
                        &self.authenticated_tenant,
                        &self.authenticated_roles,
                        Permission::UserManage,
                        "*",
                    ) && !acls.is_authorized_tenant(
                        &self.authenticated_tenant,
                        &self.authenticated_roles,
                        Permission::TenantAdmin,
                        "*",
                    ) {
                        let err = StandardFrame::new(
                            StandardOpcode::Error,
                            correlation_id,
                            Bytes::from("Unauthorized: user:manage permission required"),
                        );
                        let _ = control_tx.send(AxonFrame::Standard(err)).await;
                        return;
                    }
                    Some(self.authenticated_tenant.clone())
                };
                AdminRequest::RemoveUser {
                    name,
                    tenant_id: effective_tenant_filter,
                }
            }
            AdminRequest::ClusterStatus => {
                if !is_super_admin {
                    let acls = self.ctx.state_machine.acls().read().await;
                    if !acls.is_authorized_tenant(
                        &self.authenticated_tenant,
                        &self.authenticated_roles,
                        Permission::TenantAdmin,
                        "*",
                    ) && !acls.is_authorized_tenant(
                        &self.authenticated_tenant,
                        &self.authenticated_roles,
                        Permission::StateRead,
                        "*",
                    ) {
                        let err = StandardFrame::new(
                            StandardOpcode::Error,
                            correlation_id,
                            Bytes::from("Unauthorized: state read permission required"),
                        );
                        let _ = control_tx.send(AxonFrame::Standard(err)).await;
                        return;
                    }
                }
                AdminRequest::ClusterStatus
            }
            _ => {
                if !is_super_admin {
                    let err = StandardFrame::new(
                        StandardOpcode::Error,
                        correlation_id,
                        Bytes::from("Unauthorized: admin permission required"),
                    );
                    let _ = control_tx.send(AxonFrame::Standard(err)).await;
                    return;
                }
                admin_req
            }
        };

        match handle_admin_request(&self.ctx.raft, admin_req).await {
            Ok(resp) => {
                let resp_bytes = json::to_vec(&resp).unwrap_or_default();
                let admin_ok = StandardFrame::new(
                    StandardOpcode::AdminOk,
                    correlation_id,
                    Bytes::from(resp_bytes),
                );
                let _ = control_tx.send(AxonFrame::Standard(admin_ok)).await;
            }
            Err(err_msg) => {
                let err = StandardFrame::new(
                    StandardOpcode::Error,
                    correlation_id,
                    Bytes::from(format!("Admin error: {}", err_msg)),
                );
                let _ = control_tx.send(AxonFrame::Standard(err)).await;
            }
        }
    }

    async fn handle_broker_event(&mut self, event: BrokerEvent, data_tx: &mpsc::Sender<AxonFrame>) {
        match event {
            BrokerEvent::PubSubMessage {
                queue,
                topic,
                payload,
                retain,
            } => {
                let mut matched = false;
                for (sub_q, sub_pat) in &self.subscriptions {
                    if sub_q == &queue && matches_topic(sub_pat, &topic) {
                        matched = true;
                        break;
                    }
                }

                if matched {
                    let deliver_payload = encode_pubsub_deliver(&queue, &topic, &payload);
                    let mut flags = FrameFlags::default();
                    if retain {
                        flags.retain = true;
                    }
                    let deliver_frame =
                        StandardFrame::new(StandardOpcode::Deliver, 0, deliver_payload)
                            .with_flags(flags);
                    let _ = data_tx.send(AxonFrame::Standard(deliver_frame)).await;
                }
            }

            BrokerEvent::WorkQueueAvailable { queue } => {
                if self.work_queue_subs.contains(&queue) {
                    self.try_acquire_work_queue_lease(&queue, data_tx).await;
                }
            }
        }
    }

    async fn try_acquire_work_queue_lease(
        &mut self,
        queue: &str,
        data_tx: &mpsc::Sender<AxonFrame>,
    ) {
        let consumer_id = match self.session_id {
            Some(ref s) => s.clone(),
            None => return,
        };

        let now_ms = current_time_ms();
        let cmd = MeshCommand::AcquireLease {
            queue: queue.to_string(),
            consumer_id,
            now_ms,
            lease_timeout_ms: self.ctx.default_lease_timeout_ms,
        };

        let lease_res = write_or_forward(&self.ctx.raft, &self.ctx.network_hub, cmd).await;
        if let Ok(MeshResponse::LeaseAcquired {
            message_id,
            payload,
            attempts: _,
            ..
        }) = lease_res
        {
            let deliver_payload = encode_work_deliver(queue, message_id, &payload);
            let deliver_frame = StandardFrame::new(StandardOpcode::Deliver, 0, deliver_payload);
            let _ = data_tx.send(AxonFrame::Standard(deliver_frame)).await;
        } else {
            log::debug!("try_acquire_work_queue_lease result: {:?}", lease_res);
        }
    }
}

fn current_time_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_millis() as u64
}

// Payload Parsers & Encoders

fn parse_auth_payload(
    payload: &[u8],
    default_grace_ms: u64,
) -> (String, u64, Option<String>, Option<String>, Option<String>) {
    if payload.starts_with(b"{")
        && let Ok(val) = json::from_slice::<json::Value>(payload)
        && let Some(token) = val["token"].as_str()
    {
        let grace_ms = val["grace_ms"].as_u64().unwrap_or(default_grace_ms);
        let resume_token = val["resume_token"].as_str().map(|s| s.to_string());
        let subject = val["subject"].as_str().map(|s| s.to_string());
        let tenant = val["tenant"]
            .as_str()
            .or_else(|| val["tenant_id"].as_str())
            .map(|s| s.to_string());
        return (token.to_string(), grace_ms, resume_token, subject, tenant);
    }

    // Binary / plain string fallback
    let s = String::from_utf8_lossy(payload).trim().to_string();
    (s, default_grace_ms, None, None, None)
}

pub fn parse_cron_to_every_ms(cron: &str) -> Option<u64> {
    let c = cron.trim();
    if c.is_empty() {
        return None;
    }
    match c {
        "@minutely" => return Some(60_000),
        "@hourly" => return Some(3_600_000),
        "@daily" | "@midnight" => return Some(86_400_000),
        "@weekly" => return Some(604_800_000),
        _ => {}
    }
    if let Some(rest) = c.strip_prefix("@every ") {
        let rest = rest.trim();
        if let Some(ms) = rest.strip_suffix("ms") {
            return ms.parse::<u64>().ok();
        } else if let Some(s) = rest.strip_suffix("s") {
            return s.parse::<u64>().ok().map(|v| v * 1_000);
        } else if let Some(m) = rest.strip_suffix("m") {
            return m.parse::<u64>().ok().map(|v| v * 60_000);
        } else if let Some(h) = rest.strip_suffix("h") {
            return h.parse::<u64>().ok().map(|v| v * 3_600_000);
        } else if let Some(d) = rest.strip_suffix("d") {
            return d.parse::<u64>().ok().map(|v| v * 86_400_000);
        }
    }
    let parts: Vec<&str> = c.split_whitespace().collect();
    if parts.len() == 5 {
        let min = parts[0];
        let hour = parts[1];
        if min == "*" && hour == "*" {
            return Some(60_000);
        }
        if let Some(step) = min.strip_prefix("*/")
            && let Ok(n) = step.parse::<u64>()
        {
            return Some(n * 60_000);
        }
        if hour.starts_with("*/")
            && (min == "0" || min == "*")
            && let Ok(n) = hour[2..].parse::<u64>()
        {
            return Some(n * 3_600_000);
        }
        if min == "0" && hour == "*" {
            return Some(3_600_000);
        }
        if min == "0" && hour == "0" {
            return Some(86_400_000);
        }
    } else if parts.len() == 6 {
        let sec = parts[0];
        if sec == "*" {
            return Some(1_000);
        }
        if let Some(step) = sec.strip_prefix("*/")
            && let Ok(n) = step.parse::<u64>()
        {
            return Some(n * 1_000);
        }
        let min = parts[1];
        if let Some(step) = min.strip_prefix("*/")
            && let Ok(n) = step.parse::<u64>()
        {
            return Some(n * 60_000);
        }
    }
    None
}

type ParsedPublish = (
    String,
    String,
    Vec<u8>,
    Option<u64>,
    Option<String>,
    Option<u8>,
    Option<usize>,
    Option<u64>,
);

fn parse_publish_payload(payload: &[u8], now_ms: u64) -> Option<ParsedPublish> {
    if payload.starts_with(b"{")
        && let Ok(val) = json::from_slice::<json::Value>(payload)
        && let Some(queue) = val["queue"].as_str()
        && let Some(p_val) = val.get("payload").or_else(|| val.get("data"))
    {
        let data = match p_val {
            json::Value::String(s) => s.as_bytes().to_vec(),
            json::Value::Array(arr) => arr
                .iter()
                .filter_map(|v| v.as_u64().map(|b| b as u8))
                .collect(),
            other => other.to_string().into_bytes(),
        };
        let deliver_at_ms = val["deliver_at_ms"]
            .as_u64()
            .or_else(|| val["delay_ms"].as_u64().map(|d| now_ms + d));
        let topic = val["topic"]
            .as_str()
            .or_else(|| val["key"].as_str())
            .unwrap_or_default()
            .to_string();
        let repeat_every_ms = val["repeat_every_ms"]
            .as_u64()
            .or_else(|| val["cron"].as_str().and_then(parse_cron_to_every_ms));
        let job_id = val["job_id"].as_str().map(|s| s.to_string());
        let priority = val["priority"].as_u64().map(|n| n as u8);
        let partition = val["partition"].as_u64().map(|n| n as usize);
        return Some((
            queue.to_string(),
            topic,
            data,
            deliver_at_ms,
            job_id,
            priority,
            partition,
            repeat_every_ms,
        ));
    }

    // Binary format: [queue_len: u16 BE][queue][topic_len: u16 BE][topic][payload...]
    if payload.len() >= 4 {
        let q_len = u16::from_be_bytes([payload[0], payload[1]]) as usize;
        if payload.len() >= 2 + q_len + 2 {
            let queue = std::str::from_utf8(&payload[2..2 + q_len]).ok()?;
            let t_start = 2 + q_len;
            let t_len = u16::from_be_bytes([payload[t_start], payload[t_start + 1]]) as usize;
            if payload.len() >= t_start + 2 + t_len {
                let topic = std::str::from_utf8(&payload[t_start + 2..t_start + 2 + t_len]).ok()?;
                let data = payload[t_start + 2 + t_len..].to_vec();
                return Some((
                    queue.to_string(),
                    topic.to_string(),
                    data,
                    None,
                    None,
                    None,
                    None,
                    None,
                ));
            }
        }
    }

    None
}

fn parse_publish_batch_payload(payload: &[u8]) -> Option<(String, String, Vec<Vec<u8>>)> {
    if payload.starts_with(b"{")
        && let Ok(val) = json::from_slice::<json::Value>(payload)
        && let Some(queue) = val["queue"].as_str()
        && let Some(items_arr) = val["items"].as_array()
    {
        let items = items_arr
            .iter()
            .map(|v| match v {
                json::Value::String(s) => s.as_bytes().to_vec(),
                json::Value::Array(arr) => arr
                    .iter()
                    .filter_map(|b| b.as_u64().map(|byte| byte as u8))
                    .collect(),
                other => other.to_string().into_bytes(),
            })
            .collect();
        let topic = val["topic"].as_str().unwrap_or_default().to_string();
        return Some((queue.to_string(), topic, items));
    }

    // Binary format: [queue_len: u16 BE][queue][topic_len: u16 BE][topic][count: u32 BE] + count * [len: u32 BE][payload]
    if payload.len() >= 8 {
        let q_len = u16::from_be_bytes([payload[0], payload[1]]) as usize;
        let mut idx = 2 + q_len;
        if payload.len() >= idx + 6 {
            let queue = std::str::from_utf8(&payload[2..idx]).ok()?;
            let t_len = u16::from_be_bytes([payload[idx], payload[idx + 1]]) as usize;
            idx += 2;
            if payload.len() >= idx + t_len + 4 {
                let topic = std::str::from_utf8(&payload[idx..idx + t_len]).ok()?;
                idx += t_len;
                let count = u32::from_be_bytes(payload[idx..idx + 4].try_into().ok()?) as usize;
                idx += 4;
                let mut items = Vec::with_capacity(count.min(100_000));
                for _ in 0..count {
                    if idx + 4 > payload.len() {
                        return None;
                    }
                    let item_len =
                        u32::from_be_bytes(payload[idx..idx + 4].try_into().ok()?) as usize;
                    idx += 4;
                    if idx + item_len > payload.len() {
                        return None;
                    }
                    items.push(payload[idx..idx + item_len].to_vec());
                    idx += item_len;
                }
                return Some((queue.to_string(), topic.to_string(), items));
            }
        }
    }

    None
}

fn parse_subscribe_payload(payload: &[u8]) -> Option<(String, String)> {
    if payload.starts_with(b"{")
        && let Ok(val) = json::from_slice::<json::Value>(payload)
        && let Some(queue) = val["queue"].as_str()
    {
        let pattern = val["pattern"].as_str().unwrap_or_default().to_string();
        return Some((queue.to_string(), pattern));
    }

    // Binary format: [queue_len: u16 BE][queue][pattern_len: u16 BE][pattern]
    if payload.len() >= 4 {
        let q_len = u16::from_be_bytes([payload[0], payload[1]]) as usize;
        if payload.len() >= 2 + q_len + 2 {
            let queue = std::str::from_utf8(&payload[2..2 + q_len]).ok()?;
            let p_start = 2 + q_len;
            let p_len = u16::from_be_bytes([payload[p_start], payload[p_start + 1]]) as usize;
            if payload.len() >= p_start + 2 + p_len {
                let pattern =
                    std::str::from_utf8(&payload[p_start + 2..p_start + 2 + p_len]).ok()?;
                return Some((queue.to_string(), pattern.to_string()));
            }
        }
    }

    // String split
    let s = std::str::from_utf8(payload).ok()?;
    let parts: Vec<&str> = s.split_whitespace().collect();
    if parts.is_empty() {
        return None;
    }
    let q = parts[0].to_string();
    let pat = if parts.len() > 1 {
        parts[1].to_string()
    } else {
        String::new()
    };
    Some((q, pat))
}

fn parse_ack_payload(payload: &[u8]) -> Option<(String, u64)> {
    if payload.starts_with(b"{")
        && let Ok(val) = json::from_slice::<json::Value>(payload)
        && let Some(queue) = val["queue"].as_str()
        && let Some(message_id) = val["message_id"].as_u64()
    {
        return Some((queue.to_string(), message_id));
    }

    // Binary format: [queue_len: u16 BE][queue][message_id: u64 BE]
    if payload.len() >= 10 {
        let q_len = u16::from_be_bytes([payload[0], payload[1]]) as usize;
        if payload.len() >= 2 + q_len + 8 {
            let queue = std::str::from_utf8(&payload[2..2 + q_len]).ok()?;
            let m_start = 2 + q_len;
            let msg_id = u64::from_be_bytes(payload[m_start..m_start + 8].try_into().ok()?);
            return Some((queue.to_string(), msg_id));
        }
    }

    None
}

fn parse_nack_payload(
    payload: &[u8],
    default_max_retries: u32,
) -> Option<(String, u64, u32, Option<u64>)> {
    if payload.starts_with(b"{")
        && let Ok(val) = json::from_slice::<json::Value>(payload)
        && let Some(queue) = val["queue"].as_str()
        && let Some(message_id) = val["message_id"].as_u64()
    {
        let max_retries = val["max_retries"]
            .as_u64()
            .map(|n| n as u32)
            .unwrap_or(default_max_retries);
        let backoff_ms = val["backoff_ms"].as_u64();
        return Some((queue.to_string(), message_id, max_retries, backoff_ms));
    }

    if payload.len() >= 10 {
        let q_len = u16::from_be_bytes([payload[0], payload[1]]) as usize;
        if payload.len() >= 2 + q_len + 8 {
            let queue = std::str::from_utf8(&payload[2..2 + q_len]).ok()?;
            let m_start = 2 + q_len;
            let msg_id = u64::from_be_bytes(payload[m_start..m_start + 8].try_into().ok()?);
            let retries = if payload.len() >= m_start + 8 + 4 {
                u32::from_be_bytes(payload[m_start + 8..m_start + 12].try_into().ok()?)
            } else {
                default_max_retries
            };
            return Some((queue.to_string(), msg_id, retries, None));
        }
    }

    None
}

fn parse_job_progress_payload(payload: &[u8]) -> Option<(String, u64, u8, Option<Vec<u8>>)> {
    if payload.starts_with(b"{")
        && let Ok(val) = json::from_slice::<json::Value>(payload)
        && let Some(queue) = val["queue"].as_str()
        && let Some(message_id) = val["message_id"].as_u64()
        && let Some(progress) = val["progress"].as_u64()
    {
        let data_bytes = val.get("data").and_then(|v| {
            if v.is_null() {
                None
            } else if let Some(s) = v.as_str() {
                Some(s.as_bytes().to_vec())
            } else {
                Some(v.to_string().into_bytes())
            }
        });
        return Some((queue.to_string(), message_id, progress as u8, data_bytes));
    }

    None
}

fn default_fetch_count() -> usize {
    100
}

fn parse_fetch_offset_payload(payload: &[u8]) -> Option<(String, String, u64, usize, usize)> {
    if payload.starts_with(b"{")
        && let Ok(val) = json::from_slice::<json::Value>(payload)
        && let Some(queue) = val["queue"].as_str()
        && let Some(group_id) = val["group_id"].as_str()
        && let Some(offset) = val["offset"].as_u64()
    {
        let max_count = val["max_count"]
            .as_u64()
            .map(|n| n as usize)
            .unwrap_or_else(default_fetch_count);
        let partition = val["partition"].as_u64().map(|n| n as usize).unwrap_or(0);
        return Some((
            queue.to_string(),
            group_id.to_string(),
            offset,
            max_count,
            partition,
        ));
    }

    // Binary format: [queue_len: u16 BE][queue][group_len: u16 BE][group][offset: u64 BE][max_count: u32 BE][optional partition: u32 BE]
    if payload.len() >= 16 {
        let q_len = u16::from_be_bytes([payload[0], payload[1]]) as usize;
        let mut idx = 2 + q_len;
        if payload.len() >= idx + 2 {
            let queue = std::str::from_utf8(&payload[2..idx]).ok()?;
            let g_len = u16::from_be_bytes([payload[idx], payload[idx + 1]]) as usize;
            idx += 2;
            if payload.len() >= idx + g_len + 8 + 4 {
                let group_id = std::str::from_utf8(&payload[idx..idx + g_len]).ok()?;
                idx += g_len;
                let offset = u64::from_be_bytes(payload[idx..idx + 8].try_into().ok()?);
                idx += 8;
                let max_count = u32::from_be_bytes(payload[idx..idx + 4].try_into().ok()?) as usize;
                idx += 4;
                let partition = if payload.len() >= idx + 4 {
                    u32::from_be_bytes(payload[idx..idx + 4].try_into().ok()?) as usize
                } else {
                    0
                };
                return Some((
                    queue.to_string(),
                    group_id.to_string(),
                    offset,
                    max_count,
                    partition,
                ));
            }
        }
    }

    None
}

fn parse_commit_offset_payload(payload: &[u8]) -> Option<(String, String, u64, usize)> {
    if payload.starts_with(b"{")
        && let Ok(val) = json::from_slice::<json::Value>(payload)
        && let Some(queue) = val["queue"].as_str()
        && let Some(group_id) = val["group_id"].as_str()
        && let Some(offset) = val["offset"].as_u64()
    {
        let partition = val["partition"].as_u64().map(|n| n as usize).unwrap_or(0);
        return Some((queue.to_string(), group_id.to_string(), offset, partition));
    }

    // Binary format: [queue_len: u16 BE][queue][group_len: u16 BE][group][offset: u64 BE][optional partition: u32 BE]
    if payload.len() >= 12 {
        let q_len = u16::from_be_bytes([payload[0], payload[1]]) as usize;
        let mut idx = 2 + q_len;
        if payload.len() >= idx + 2 {
            let queue = std::str::from_utf8(&payload[2..idx]).ok()?;
            let g_len = u16::from_be_bytes([payload[idx], payload[idx + 1]]) as usize;
            idx += 2;
            if payload.len() >= idx + g_len + 8 {
                let group_id = std::str::from_utf8(&payload[idx..idx + g_len]).ok()?;
                idx += g_len;
                let offset = u64::from_be_bytes(payload[idx..idx + 8].try_into().ok()?);
                idx += 8;
                let partition = if payload.len() >= idx + 4 {
                    u32::from_be_bytes(payload[idx..idx + 4].try_into().ok()?) as usize
                } else {
                    0
                };
                return Some((queue.to_string(), group_id.to_string(), offset, partition));
            }
        }
    }

    None
}

fn encode_pubsub_deliver(queue: &str, topic: &str, payload: &[u8]) -> Bytes {
    let q_bytes = queue.as_bytes();
    let t_bytes = topic.as_bytes();
    let mut buf = BytesMut::with_capacity(4 + q_bytes.len() + t_bytes.len() + payload.len());
    buf.put_u16(q_bytes.len() as u16);
    buf.put_slice(q_bytes);
    buf.put_u16(t_bytes.len() as u16);
    buf.put_slice(t_bytes);
    buf.put_slice(payload);
    buf.freeze()
}

fn encode_work_deliver(queue: &str, message_id: u64, payload: &[u8]) -> Bytes {
    let q_bytes = queue.as_bytes();
    let mut buf = BytesMut::with_capacity(2 + q_bytes.len() + 8 + payload.len());
    buf.put_u16(q_bytes.len() as u16);
    buf.put_slice(q_bytes);
    buf.put_u64(message_id);
    buf.put_slice(payload);
    buf.freeze()
}
