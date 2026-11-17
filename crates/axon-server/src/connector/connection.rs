use std::collections::{HashSet, VecDeque};
use std::fmt::Write as _;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axon_protocol::bytes::{Bytes, BytesMut};
use axon_protocol::codec::{AsyncStream, Decoder, Encoder, Framed};
use axon_protocol::{json, log};
use webergency_stack_core::consensus::Raft;
use webergency_stack_core::net::TcpStream;
use webergency_stack_core::rt::{mpsc, oneshot, select, sleep, spawn};

use axon_engine::processor::pubsub::matches_topic;
use axon_engine::{AuthProvider, Permission, StorageTier};
use axon_mesh::dispatch::ServerPush;
use axon_mesh::multi_raft::MultiRaftNode;
use axon_mesh::network::MeshNetworkHub;
use axon_mesh::state_machine::AxonStateMachine;
use axon_mesh::types::{MeshCommand, MeshResponse, MeshTypeConfig};
use axon_protocol::{
    AxonFrame, AxonFrameCodec, CompactFrame, FrameFlags, StandardFrame, StandardOpcode,
};

use crate::admin::{AdminRequest, handle_admin_request};

pub const MAX_CONNECTION_IN_FLIGHT: usize = 256;
pub const DEFAULT_WORK_PREFETCH: u32 = 64;
pub const MAX_WORK_PREFETCH: u32 = 4096;

struct PendingWorkSub {
    correlation_id: u32,
    queue: String,
    initial_assigned: Vec<AxonFrame>,
    buffered_live: Vec<AxonFrame>,
}

struct WorkSubGates {
    has_pending: std::sync::atomic::AtomicBool,
    entries: Mutex<VecDeque<PendingWorkSub>>,
}

impl WorkSubGates {
    fn new() -> Self {
        Self {
            has_pending: std::sync::atomic::AtomicBool::new(false),
            entries: Mutex::new(VecDeque::new()),
        }
    }

    fn begin_subscribe(&self, correlation_id: u32, queue: &str) {
        let mut guard = self.entries.lock().unwrap_or_else(|p| p.into_inner());
        guard.push_back(PendingWorkSub {
            correlation_id,
            queue: queue.to_string(),
            initial_assigned: Vec::new(),
            buffered_live: Vec::new(),
        });
        self.has_pending
            .store(true, std::sync::atomic::Ordering::Release);
    }

    fn finish_subscribe(&self, correlation_id: u32, initial_assigned: Vec<AxonFrame>) {
        let mut guard = self.entries.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(entry) = guard
            .iter_mut()
            .find(|e| e.correlation_id == correlation_id)
        {
            entry.initial_assigned = initial_assigned;
        }
    }

    fn abort_subscribe(&self, correlation_id: u32) {
        let mut guard = self.entries.lock().unwrap_or_else(|p| p.into_inner());
        guard.retain(|e| e.correlation_id != correlation_id);
        self.has_pending
            .store(!guard.is_empty(), std::sync::atomic::Ordering::Release);
    }

    #[inline]
    fn try_buffer_live_push(
        &self,
        push: ServerPush,
        subs: &std::sync::RwLock<Vec<(String, String)>>,
    ) -> Option<AxonFrame> {
        if !self.has_pending.load(std::sync::atomic::Ordering::Acquire) {
            return server_push_to_frame(push, subs);
        }
        if let ServerPush::WorkQueueDeliver {
            ref queue,
            message_id,
            ref payload,
            ..
        } = push
        {
            let mut guard = self.entries.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(entry) = guard.iter_mut().rev().find(|e| e.queue == queue.as_ref()) {
                let deliver_payload = encode_work_deliver(queue, message_id, payload);
                entry
                    .buffered_live
                    .push(AxonFrame::Standard(StandardFrame::new(
                        StandardOpcode::Deliver,
                        0,
                        deliver_payload,
                    )));
                return None;
            }
        }
        server_push_to_frame(push, subs)
    }

    #[inline]
    fn take_on_control_frame(&self, frame: &AxonFrame) -> Option<(Vec<AxonFrame>, Vec<AxonFrame>)> {
        if !self.has_pending.load(std::sync::atomic::Ordering::Acquire) {
            return None;
        }
        let AxonFrame::Standard(sf) = frame else {
            return None;
        };
        if sf.opcode != StandardOpcode::SubAck {
            return None;
        }
        let mut guard = self.entries.lock().unwrap_or_else(|p| p.into_inner());
        let idx = guard
            .iter()
            .position(|e| e.correlation_id == sf.correlation_id)?;
        let removed = guard.remove(idx)?;
        self.has_pending
            .store(!guard.is_empty(), std::sync::atomic::Ordering::Release);
        Some((removed.initial_assigned, removed.buffered_live))
    }
}

enum PipelineSlot {
    Ready(AxonFrame),
    InFlight(oneshot::Receiver<AxonFrame>),
    Barrier(oneshot::Sender<()>),
}

#[derive(Clone)]
pub struct ConnectionContext {
    pub node_id: u64,
    pub raft: Raft<MeshTypeConfig>,
    pub multi_raft: Arc<MultiRaftNode>,
    pub network_hub: Arc<MeshNetworkHub>,
    pub state_machine: AxonStateMachine,
    pub auth_provider: Arc<AuthProvider>,
    pub peers: Arc<Vec<String>>,
    pub cluster_secret: Arc<str>,
    pub default_grace_period_ms: u64,
    pub max_grace_period_ms: u64,
    pub default_lease_timeout_ms: u64,
    pub default_max_retries: u32,
    pub pipelining_enabled: bool,
    pub conn_seq: Arc<std::sync::atomic::AtomicU64>,
    pub is_draining: Arc<std::sync::atomic::AtomicBool>,
}

enum StagedRaftOp {
    Publish {
        correlation_id: u32,
        deliver_at_ms: Option<u64>,
        now_ms: u64,
        queue: String,
        cmd: MeshCommand,
        tx: oneshot::Sender<AxonFrame>,
    },
    PublishBatch {
        correlation_id: u32,
        cmd: MeshCommand,
        tx: oneshot::Sender<AxonFrame>,
    },
    AckWork {
        correlation_id: u32,
        queue: String,
        message_ids: Vec<u64>,
        consumer_id: String,
        now_ms: u64,
        tx: oneshot::Sender<AxonFrame>,
    },
}

enum PendingRaftReply {
    Publish {
        correlation_id: u32,
        deliver_at_ms: Option<u64>,
        now_ms: u64,
        queue: String,
        tx: oneshot::Sender<AxonFrame>,
    },
    PublishBatch {
        correlation_id: u32,
        tx: oneshot::Sender<AxonFrame>,
    },
    AckBatch(Vec<(u32, oneshot::Sender<AxonFrame>)>),
}

#[inline]
fn complete_pending_raft_reply(
    reply: PendingRaftReply,
    write_res: Result<MeshResponse, String>,
    multi_raft: &Arc<MultiRaftNode>,
) {
    match reply {
        PendingRaftReply::Publish {
            correlation_id,
            deliver_at_ms,
            now_ms,
            queue,
            tx,
        } => {
            if let Some(resp) = build_publish_response_frame(
                correlation_id,
                deliver_at_ms,
                now_ms,
                queue,
                multi_raft,
                write_res,
            ) {
                let _ = tx.send(resp);
            }
        }
        PendingRaftReply::PublishBatch { correlation_id, tx } => {
            if let Some(resp) = build_publish_batch_response_frame(correlation_id, write_res) {
                let _ = tx.send(resp);
            }
        }
        PendingRaftReply::AckBatch(waiters) => {
            let _ = write_res;
            for (correlation_id, tx) in waiters {
                let cmd_ack = StandardFrame::new(
                    StandardOpcode::CmdAck,
                    correlation_id,
                    Bytes::from_static(br#"{"status":"ok"}"#),
                );
                let _ = tx.send(AxonFrame::Standard(cmd_ack));
            }
        }
    }
}

pub struct ConnectionHandler {
    ctx: ConnectionContext,
    conn_id: u64,
    shard_hint: usize,
    conn_closed: Arc<std::sync::atomic::AtomicBool>,
    in_flight_pending: Arc<std::sync::atomic::AtomicUsize>,
    staged_raft_ops: Vec<StagedRaftOp>,
    raft_op_tx: Option<mpsc::Sender<Vec<StagedRaftOp>>>,
    push_tx: mpsc::Sender<ServerPush>,
    push_rx: Option<mpsc::Receiver<ServerPush>>,
    session_registered: bool,
    shared_subs: Arc<std::sync::RwLock<Vec<(String, String)>>>,
    work_sub_gates: Arc<WorkSubGates>,
    subscribed_work_queues: Vec<(String, bool)>,
    known_non_pubsub_queues: HashSet<String>,
    session_id: Option<String>,
    authenticated_role: Option<String>,
    authenticated_tenant: String,
    authenticated_roles: Vec<String>,
    authenticated_aegis: Option<webergency_stack_core::security::auth::VerifiedAegisToken>,
    active_aegis:
        Arc<std::sync::RwLock<Option<webergency_stack_core::security::auth::VerifiedAegisToken>>>,
    conn_cancel: axon_protocol::sync::CancellationToken,
    epoch: u64,
    grace_ms: u64,
    last_ping_time: Instant,
}

fn is_writer_aegis_active(
    active_aegis: &std::sync::RwLock<
        Option<webergency_stack_core::security::auth::VerifiedAegisToken>,
    >,
    verifier: &webergency_stack_core::security::auth::AegisVerifier,
) -> bool {
    active_aegis
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
        .is_none_or(|tok| verifier.is_verified_token_active(tok, current_time_ms()))
}

impl ConnectionHandler {
    pub fn new(ctx: ConnectionContext) -> Self {
        let conn_id = ctx.state_machine.dispatcher().alloc_conn_id();
        let shard_hint = ctx
            .conn_seq
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed) as usize;
        let (push_tx, push_rx) = mpsc::channel::<ServerPush>(8192);
        Self {
            ctx,
            conn_id,
            shard_hint,
            conn_closed: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            in_flight_pending: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            staged_raft_ops: Vec::new(),
            raft_op_tx: None,
            push_tx,
            push_rx: Some(push_rx),
            session_registered: false,
            shared_subs: Arc::new(std::sync::RwLock::new(Vec::new())),
            work_sub_gates: Arc::new(WorkSubGates::new()),
            subscribed_work_queues: Vec::new(),
            known_non_pubsub_queues: HashSet::new(),
            session_id: None,
            authenticated_role: None,
            authenticated_tenant: "default".to_string(),
            authenticated_roles: Vec::new(),
            authenticated_aegis: None,
            active_aegis: Arc::new(std::sync::RwLock::new(None)),
            conn_cancel: axon_protocol::sync::CancellationToken::new(),
            epoch: 0,
            grace_ms: 0,
            last_ping_time: Instant::now(),
        }
    }

    async fn is_non_pubsub_queue(&mut self, queue: &str) -> bool {
        if self.known_non_pubsub_queues.contains(queue) {
            return true;
        }
        let is_non_pubsub = {
            let router = self.ctx.state_machine.router().read().await;
            matches!(
                router.get_queue(queue),
                Some(
                    axon_engine::QueueInstance::SingleConsumer { .. }
                        | axon_engine::QueueInstance::MultiConsumer { .. }
                )
            )
        };
        if is_non_pubsub {
            self.known_non_pubsub_queues.insert(queue.to_string());
        }
        is_non_pubsub
    }

    #[inline]
    fn is_standalone_cluster(&self) -> bool {
        self.ctx.peers.is_empty() && self.ctx.network_hub.state_machine_count() <= 1
    }

    fn check_acl(
        &self,
        acls: &axon_engine::AclEngine,
        perm: Permission,
        raw_queue: &str,
        scoped_queue: &str,
        topic_or_pattern: Option<&str>,
    ) -> bool {
        self.check_acl_any(acls, &[perm], raw_queue, scoped_queue, topic_or_pattern)
    }

    fn check_acl_any(
        &self,
        acls: &axon_engine::AclEngine,
        perms: &[Permission],
        raw_queue: &str,
        scoped_queue: &str,
        topic_or_pattern: Option<&str>,
    ) -> bool {
        let now_ms = current_time_ms();
        if acls.authorize_any_with_aegis(
            &self.authenticated_tenant,
            &self.authenticated_roles,
            self.authenticated_aegis.as_ref(),
            perms,
            scoped_queue,
            topic_or_pattern,
            now_ms,
        ) {
            return true;
        }
        if self.authenticated_aegis.is_none() && raw_queue != scoped_queue {
            return acls.authorize_any_with_aegis(
                &self.authenticated_tenant,
                &self.authenticated_roles,
                None,
                perms,
                raw_queue,
                topic_or_pattern,
                now_ms,
            );
        }
        false
    }

    fn authorize_admin_any(
        &self,
        acls: &axon_engine::AclEngine,
        checks: &[(Permission, &str)],
        now_ms: u64,
    ) -> bool {
        checks.iter().any(|&(perm, target)| {
            acls.authorize_with_aegis(
                &self.authenticated_tenant,
                &self.authenticated_roles,
                self.authenticated_aegis.as_ref(),
                perm,
                target,
                None,
                now_ms,
            )
        })
    }

    async fn resolve_user_manage_tenant_filter(
        &self,
        is_super_admin: bool,
        tenant_id: Option<String>,
        now_ms: u64,
        cross_tenant_err: &'static str,
    ) -> Result<Option<String>, &'static str> {
        if is_super_admin {
            return Ok(tenant_id);
        }
        let wildcard_aegis = self.authenticated_tenant == "*" && self.authenticated_aegis.is_some();
        if !wildcard_aegis
            && let Some(ref req_t) = tenant_id
            && req_t != &self.authenticated_tenant
        {
            return Err(cross_tenant_err);
        }
        let acls = self.ctx.state_machine.acls().read().await;
        if !self.authorize_admin_any(
            &acls,
            &[
                (Permission::UserManage, "*"),
                (Permission::TenantAdmin, "*"),
            ],
            now_ms,
        ) {
            return Err("Unauthorized: user:manage permission required");
        }
        if wildcard_aegis {
            Ok(tenant_id)
        } else {
            Ok(Some(self.authenticated_tenant.clone()))
        }
    }

    fn ensure_session_dispatched(&mut self) {
        if !self.session_registered
            && let Some(ref s_id) = self.session_id
        {
            self.ctx.state_machine.dispatcher().register_session(
                s_id,
                self.conn_id,
                self.push_tx.clone(),
            );
            self.session_registered = true;
        }
    }

    fn track_work_queue_subscription(&mut self, queue: &str, is_standalone_mem: bool) {
        if let Some(existing) = self
            .subscribed_work_queues
            .iter_mut()
            .find(|(q, _)| q == queue)
        {
            existing.1 = is_standalone_mem;
        } else {
            self.subscribed_work_queues
                .push((queue.to_string(), is_standalone_mem));
        }
    }

    async fn unregister_work_queues_on_close(&mut self) {
        let subs = std::mem::take(&mut self.subscribed_work_queues);
        if subs.is_empty() {
            return;
        }
        let Some(ref s_id) = self.session_id else {
            return;
        };
        let s_id = s_id.clone();

        // Always unregister standalone RAM queues immediately (0 Raft).
        // If grace_ms > 0, DisconnectSession will follow and unregister all Raft-backed queues in 1 op.
        let mut raft_queues = Vec::new();
        {
            let router = self.ctx.state_machine.router().read().await;
            for (q, is_mem) in subs {
                if is_mem {
                    let _ = router.unregister_work_consumer_concurrent(&q, &s_id);
                } else if self.grace_ms == 0 {
                    raft_queues.push(q);
                }
            }
        }
        for q in raft_queues {
            let cmd = MeshCommand::UnregisterWorkConsumer {
                queue: q,
                consumer_id: s_id.clone(),
            };
            let _ = self
                .ctx
                .multi_raft
                .write_or_forward_with_hint(cmd, Some(self.shard_hint))
                .await;
        }
    }

    #[inline]
    fn flush_staged_raft_ops(&mut self) {
        if self.staged_raft_ops.is_empty() {
            return;
        }
        let batch = std::mem::replace(
            &mut self.staged_raft_ops,
            Vec::with_capacity(MAX_CONNECTION_IN_FLIGHT),
        );
        if let Some(ref op_tx) = self.raft_op_tx {
            let _ = op_tx.try_send(batch);
        }
    }

    #[inline]
    fn stage_raft_op(&mut self, op: StagedRaftOp) {
        self.staged_raft_ops.push(op);
        if self.staged_raft_ops.len() >= MAX_CONNECTION_IN_FLIGHT {
            self.flush_staged_raft_ops();
        }
    }

    async fn drain_pipeline(&mut self, pipe_tx: Option<&mpsc::Sender<PipelineSlot>>) {
        self.flush_staged_raft_ops();
        if self
            .in_flight_pending
            .load(std::sync::atomic::Ordering::Acquire)
            == 0
        {
            return;
        }
        if let Some(ptx) = pipe_tx {
            let (btx, brx) = oneshot::channel();
            if ptx.send(PipelineSlot::Barrier(btx)).await.is_ok() {
                let _ = brx.await;
            }
        }
    }

    async fn send_reply(
        &mut self,
        frame: AxonFrame,
        control_tx: &mpsc::Sender<AxonFrame>,
        pipe_tx: Option<&mpsc::Sender<PipelineSlot>>,
    ) {
        if let Some(ptx) = pipe_tx
            && (!self.staged_raft_ops.is_empty()
                || self
                    .in_flight_pending
                    .load(std::sync::atomic::Ordering::Acquire)
                    > 0)
        {
            self.in_flight_pending
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            if ptx.send(PipelineSlot::Ready(frame)).await.is_err() {
                self.in_flight_pending
                    .fetch_sub(1, std::sync::atomic::Ordering::Release);
            }
        } else {
            let _ = control_tx.send(frame).await;
        }
    }

    fn cleanup_dispatcher(&mut self) {
        self.conn_closed
            .store(true, std::sync::atomic::Ordering::Release);
        if self.session_registered {
            if let Some(ref s_id) = self.session_id {
                self.ctx
                    .state_machine
                    .dispatcher()
                    .unregister_session(s_id, self.conn_id);
            }
            self.session_registered = false;
        }
        self.shared_subs
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }

    fn scoped_queue(&self, raw_queue: &str) -> String {
        if self.authenticated_tenant == "*"
            || (self.authenticated_aegis.is_none()
                && self
                    .authenticated_roles
                    .iter()
                    .any(|r| r == "admin" || r == "SuperAdmin"))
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
        let (mut frame_sink, mut frame_stream) = framed.try_split()?;

        // Priority outbound channels: control preempts data and server push
        let (control_tx, mut control_rx) = mpsc::channel::<AxonFrame>(1024);
        let (data_tx, mut data_rx) = mpsc::channel::<AxonFrame>(1024);
        let mut push_rx = self
            .push_rx
            .take()
            .unwrap_or_else(|| mpsc::channel::<ServerPush>(1).1);
        let writer_subs = self.shared_subs.clone();
        let writer_gates = self.work_sub_gates.clone();
        let writer_aegis = self.active_aegis.clone();
        let writer_verifier = self.ctx.auth_provider.aegis_verifier().clone();
        let writer_closed = self.conn_closed.clone();
        let writer_cancel = self.conn_cancel.clone();

        let (pipe_tx_opt, pipe_handle_opt, raft_op_driver_opt) = if self.ctx.pipelining_enabled {
            let (ptx, mut prx) = mpsc::channel::<PipelineSlot>(MAX_CONNECTION_IN_FLIGHT * 2);
            let p_ctrl_tx = control_tx.clone();
            let pending_counter = self.in_flight_pending.clone();
            let handle = spawn(async move {
                while let Some(slot) = prx.recv().await {
                    match slot {
                        PipelineSlot::Ready(frame) => {
                            let send_err = p_ctrl_tx.send(frame).await.is_err();
                            pending_counter.fetch_sub(1, std::sync::atomic::Ordering::Release);
                            if send_err {
                                break;
                            }
                        }
                        PipelineSlot::InFlight(rx) => {
                            let res = rx.await;
                            let mut send_err = false;
                            if let Ok(frame) = res {
                                send_err = p_ctrl_tx.send(frame).await.is_err();
                            }
                            pending_counter.fetch_sub(1, std::sync::atomic::Ordering::Release);
                            if send_err {
                                break;
                            }
                        }
                        PipelineSlot::Barrier(done) => {
                            let _ = done.send(());
                        }
                    }
                }
            });

            let (otx, mut orx) = mpsc::channel::<Vec<StagedRaftOp>>(MAX_CONNECTION_IN_FLIGHT * 8);
            let multi_raft = self.ctx.multi_raft.clone();
            let shard_hint = self.shard_hint;
            let op_driver = spawn(async move {
                while let Some(mut ops) = orx.recv().await {
                    while ops.len() < MAX_CONNECTION_IN_FLIGHT * 2
                        && let Some(more) = orx.try_recv()
                    {
                        ops.extend(more);
                    }
                    let mut cmds = Vec::with_capacity(ops.len());
                    let mut replies = Vec::with_capacity(ops.len());
                    let mut iter = ops.into_iter().peekable();
                    while let Some(op) = iter.next() {
                        match op {
                            StagedRaftOp::Publish {
                                correlation_id,
                                deliver_at_ms,
                                now_ms,
                                queue,
                                cmd,
                                tx,
                            } => {
                                cmds.push(cmd);
                                replies.push(PendingRaftReply::Publish {
                                    correlation_id,
                                    deliver_at_ms,
                                    now_ms,
                                    queue,
                                    tx,
                                });
                            }
                            StagedRaftOp::PublishBatch {
                                correlation_id,
                                cmd,
                                tx,
                            } => {
                                cmds.push(cmd);
                                replies.push(PendingRaftReply::PublishBatch { correlation_id, tx });
                            }
                            StagedRaftOp::AckWork {
                                correlation_id,
                                queue,
                                mut message_ids,
                                consumer_id,
                                mut now_ms,
                                tx,
                            } => {
                                let mut waiters = vec![(correlation_id, tx)];
                                while let Some(StagedRaftOp::AckWork {
                                    queue: next_q,
                                    consumer_id: next_cid,
                                    ..
                                }) = iter.peek()
                                {
                                    if next_q != &queue || next_cid != &consumer_id {
                                        break;
                                    }
                                    let Some(StagedRaftOp::AckWork {
                                        correlation_id: next_corr,
                                        message_ids: next_ids,
                                        now_ms: next_now,
                                        tx: next_tx,
                                        ..
                                    }) = iter.next()
                                    else {
                                        break;
                                    };
                                    message_ids.extend(next_ids);
                                    if next_now > now_ms {
                                        now_ms = next_now;
                                    }
                                    waiters.push((next_corr, next_tx));
                                }
                                cmds.push(MeshCommand::AckWork {
                                    queue,
                                    message_ids,
                                    consumer_id,
                                    now_ms,
                                });
                                replies.push(PendingRaftReply::AckBatch(waiters));
                            }
                        }
                    }
                    let batch_res = multi_raft
                        .write_batch_or_forward_with_hint(cmds, Some(shard_hint))
                        .await;
                    match batch_res {
                        Ok(resps) => {
                            for (reply, resp) in replies.into_iter().zip(resps) {
                                complete_pending_raft_reply(reply, Ok(resp), &multi_raft);
                            }
                        }
                        Err(err) => {
                            for reply in replies {
                                complete_pending_raft_reply(reply, Err(err.clone()), &multi_raft);
                            }
                        }
                    }
                }
            });
            self.raft_op_tx = Some(otx);
            (Some(ptx), Some(handle), Some(op_driver))
        } else {
            (None, None, None)
        };

        // Coalescing writer task (control preempts data & push; batches up to 256 control frames per flush)
        let writer_handle = spawn(async move {
            enum OutboundItem {
                Control(Option<AxonFrame>),
                Data(Option<AxonFrame>),
                Push(Option<ServerPush>),
            }
            'writer: loop {
                let item = select! {
                    c = control_rx.recv() => OutboundItem::Control(c),
                    d = data_rx.recv() => OutboundItem::Data(d),
                    p = push_rx.recv() => OutboundItem::Push(p),
                };
                match item {
                    OutboundItem::Control(Some(frame)) => {
                        let gated = writer_gates.take_on_control_frame(&frame);
                        if let Err(e) = frame_sink.feed(frame).await {
                            log::debug!("Connection writer control feed error: {}", e);
                            break;
                        }
                        if let Some((initial, live)) = gated {
                            let mut feed_err = false;
                            for df in initial.into_iter().chain(live) {
                                if frame_sink.feed(df).await.is_err() {
                                    feed_err = true;
                                    break;
                                }
                            }
                            if feed_err {
                                break;
                            }
                        }
                        for _ in 0..(MAX_CONNECTION_IN_FLIGHT - 1) {
                            match control_rx.try_recv() {
                                Some(next) => {
                                    let next_gated = writer_gates.take_on_control_frame(&next);
                                    if frame_sink.feed(next).await.is_err() {
                                        break;
                                    }
                                    if let Some((initial, live)) = next_gated {
                                        let mut feed_err = false;
                                        for df in initial.into_iter().chain(live) {
                                            if frame_sink.feed(df).await.is_err() {
                                                feed_err = true;
                                                break;
                                            }
                                        }
                                        if feed_err {
                                            break;
                                        }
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
                    OutboundItem::Data(Some(frame)) => {
                        if let Err(e) = frame_sink.feed(frame).await {
                            log::debug!("Connection writer data feed error: {}", e);
                            break;
                        }
                        for _ in 0..63 {
                            if let Some(ctrl) = control_rx.try_recv() {
                                let ctrl_gated = writer_gates.take_on_control_frame(&ctrl);
                                let _ = frame_sink.feed(ctrl).await;
                                if let Some((initial, live)) = ctrl_gated {
                                    for df in initial.into_iter().chain(live) {
                                        if frame_sink.feed(df).await.is_err() {
                                            break;
                                        }
                                    }
                                }
                                break;
                            }
                            if let Some(next) = data_rx.try_recv() {
                                if frame_sink.feed(next).await.is_err() {
                                    break 'writer;
                                }
                            } else if let Some(push) = push_rx.try_recv() {
                                if !is_writer_aegis_active(&writer_aegis, &writer_verifier) {
                                    writer_closed.store(true, std::sync::atomic::Ordering::Release);
                                    writer_cancel.cancel();
                                    break 'writer;
                                }
                                if let Some(pf) =
                                    writer_gates.try_buffer_live_push(push, &writer_subs)
                                    && frame_sink.feed(pf).await.is_err()
                                {
                                    break 'writer;
                                }
                            } else {
                                break;
                            }
                        }
                        if let Err(e) = frame_sink.flush::<AxonFrame>().await {
                            log::debug!("Connection writer data flush error: {}", e);
                            break 'writer;
                        }
                    }
                    OutboundItem::Push(Some(push)) => {
                        if !is_writer_aegis_active(&writer_aegis, &writer_verifier) {
                            writer_closed.store(true, std::sync::atomic::Ordering::Release);
                            writer_cancel.cancel();
                            break 'writer;
                        }
                        let mut fed = false;
                        if let Some(pf) = writer_gates.try_buffer_live_push(push, &writer_subs) {
                            if let Err(e) = frame_sink.feed(pf).await {
                                log::debug!("Connection writer push feed error: {}", e);
                                break 'writer;
                            }
                            fed = true;
                        }
                        for _ in 0..63 {
                            if let Some(ctrl) = control_rx.try_recv() {
                                let ctrl_gated = writer_gates.take_on_control_frame(&ctrl);
                                let _ = frame_sink.feed(ctrl).await;
                                fed = true;
                                if let Some((initial, live)) = ctrl_gated {
                                    for df in initial.into_iter().chain(live) {
                                        if frame_sink.feed(df).await.is_err() {
                                            break;
                                        }
                                        fed = true;
                                    }
                                }
                                break;
                            }
                            if let Some(next_push) = push_rx.try_recv() {
                                if !is_writer_aegis_active(&writer_aegis, &writer_verifier) {
                                    writer_closed.store(true, std::sync::atomic::Ordering::Release);
                                    writer_cancel.cancel();
                                    break 'writer;
                                }
                                if let Some(pf) =
                                    writer_gates.try_buffer_live_push(next_push, &writer_subs)
                                {
                                    if frame_sink.feed(pf).await.is_err() {
                                        break 'writer;
                                    }
                                    fed = true;
                                }
                            } else if let Some(next_data) = data_rx.try_recv() {
                                if frame_sink.feed(next_data).await.is_err() {
                                    break 'writer;
                                }
                                fed = true;
                            } else {
                                break;
                            }
                        }
                        if fed && let Err(e) = frame_sink.flush::<AxonFrame>().await {
                            log::debug!("Connection writer push flush error: {}", e);
                            break 'writer;
                        }
                    }
                    OutboundItem::Control(None)
                    | OutboundItem::Data(None)
                    | OutboundItem::Push(None) => {
                        let mut pending = false;
                        while let Some(f) = control_rx.try_recv() {
                            let gated = writer_gates.take_on_control_frame(&f);
                            if frame_sink.feed(f).await.is_err() {
                                break;
                            }
                            pending = true;
                            if let Some((initial, live)) = gated {
                                for df in initial.into_iter().chain(live) {
                                    if frame_sink.feed(df).await.is_err() {
                                        break;
                                    }
                                    pending = true;
                                }
                            }
                        }
                        while let Some(f) = data_rx.try_recv() {
                            if frame_sink.feed(f).await.is_err() {
                                break;
                            }
                            pending = true;
                        }
                        while let Some(p) = push_rx.try_recv() {
                            if !is_writer_aegis_active(&writer_aegis, &writer_verifier) {
                                writer_closed.store(true, std::sync::atomic::Ordering::Release);
                                writer_cancel.cancel();
                                break;
                            }
                            if let Some(pf) = writer_gates.try_buffer_live_push(p, &writer_subs) {
                                if frame_sink.feed(pf).await.is_err() {
                                    break;
                                }
                                pending = true;
                            }
                        }
                        if pending {
                            let _ = frame_sink.flush::<AxonFrame>().await;
                        }
                        break 'writer;
                    }
                }
            }
        });

        // Pure inbound socket reader loop: drains all ready frames in the 64 KiB read buffer
        // before flushing staged Raft writes so Frame #1 never triggers a premature 1-entry fsync.
        while let Some(inbound) = select! {
            _ = self.conn_cancel.cancelled() => None,
            res = frame_stream.next() => res,
        } {
            match inbound {
                Ok(frame) => {
                    let mut should_continue = self
                        .handle_inbound_frame(frame, &control_tx, &data_tx, pipe_tx_opt.as_ref())
                        .await;
                    if should_continue && pipe_tx_opt.is_some() {
                        for _ in 0..(MAX_CONNECTION_IN_FLIGHT - 1) {
                            match frame_stream.try_next() {
                                Ok(Some(next_frame)) => {
                                    should_continue = self
                                        .handle_inbound_frame(
                                            next_frame,
                                            &control_tx,
                                            &data_tx,
                                            pipe_tx_opt.as_ref(),
                                        )
                                        .await;
                                    if !should_continue {
                                        break;
                                    }
                                }
                                Ok(None) => break,
                                Err(err) => {
                                    log::debug!("Connection decode error: {}", err);
                                    should_continue = false;
                                    break;
                                }
                            }
                        }
                    }
                    self.flush_staged_raft_ops();
                    if !should_continue {
                        sleep(Duration::from_millis(50)).await;
                        break;
                    }
                }
                Err(err) => {
                    log::debug!("Connection decode error: {}", err);
                    break;
                }
            }
        }
        self.cleanup_dispatcher();
        self.flush_staged_raft_ops();
        drop(self.raft_op_tx.take());
        if let Some(op_driver) = raft_op_driver_opt {
            let _ = op_driver.await;
        }

        drop(pipe_tx_opt);
        if let Some(pipe_handle) = pipe_handle_opt {
            let _ = pipe_handle.await;
        }

        self.unregister_work_queues_on_close().await;

        // On connection drop: if session was active and has grace period, mark disconnected
        if let Some(ref s_id) = self.session_id
            && self.grace_ms > 0
        {
            let now_ms = current_time_ms();
            let cmd = MeshCommand::DisconnectSession {
                session_id: s_id.clone(),
                now_ms,
            };
            let _ = self
                .ctx
                .multi_raft
                .write_or_forward_with_hint(cmd, Some(self.shard_hint))
                .await;
        }

        drop(control_tx);
        drop(data_tx);
        let _ = writer_handle.await;

        if self.session_id.is_some() {
            self.ctx
                .state_machine
                .quotas()
                .read()
                .await
                .record_connection_closed(&self.authenticated_tenant);
        }

        Ok(())
    }

    pub async fn run_websocket<S>(
        self,
        stream: S,
        max_frame_size: usize,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
    where
        S: AsyncStream,
    {
        let ws_stream = crate::connector::websocket::accept_async(stream).await?;
        self.run_ws_framed(ws_stream, max_frame_size).await
    }

    pub async fn run_ws_framed<S>(
        mut self,
        ws_stream: Framed<S, crate::connector::websocket::WebSocketCodec>,
        max_frame_size: usize,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
    where
        S: AsyncStream,
    {
        use webergency_stack_core::net::ws::WsMessage;

        let (mut ws_sink, mut ws_source) = ws_stream.try_split()?;

        let (control_tx, mut control_rx) = mpsc::channel::<AxonFrame>(64);
        let (data_tx, mut data_rx) = mpsc::channel::<AxonFrame>(1024);
        let mut push_rx = self
            .push_rx
            .take()
            .unwrap_or_else(|| mpsc::channel::<ServerPush>(1).1);
        let writer_subs = self.shared_subs.clone();
        let writer_gates = self.work_sub_gates.clone();
        let writer_aegis = self.active_aegis.clone();
        let writer_verifier = self.ctx.auth_provider.aegis_verifier().clone();
        let writer_closed = self.conn_closed.clone();
        let writer_cancel = self.conn_cancel.clone();

        // Coalescing WebSocket writer task
        let writer_handle = spawn(async move {
            enum OutboundWs {
                Control(Option<AxonFrame>),
                Data(Option<AxonFrame>),
                Push(Option<ServerPush>),
            }
            let mut encode_codec = AxonFrameCodec::new(max_frame_size);
            let mut encode_buf = BytesMut::with_capacity(4096);

            let encode_ws = |frame: AxonFrame,
                             codec: &mut AxonFrameCodec,
                             buf: &mut BytesMut|
             -> Option<WsMessage> {
                buf.clear();
                codec
                    .encode(frame, buf)
                    .ok()
                    .map(|()| WsMessage::Binary(buf.to_vec()))
            };

            'writer: loop {
                let item = select! {
                    c = control_rx.recv() => OutboundWs::Control(c),
                    d = data_rx.recv() => OutboundWs::Data(d),
                    p = push_rx.recv() => OutboundWs::Push(p),
                };
                match item {
                    OutboundWs::Control(Some(frame)) => {
                        let gated = writer_gates.take_on_control_frame(&frame);
                        if let Some(msg) = encode_ws(frame, &mut encode_codec, &mut encode_buf)
                            && ws_sink.feed(msg).await.is_err()
                        {
                            break;
                        }
                        if let Some((initial, live)) = gated {
                            let mut feed_err = false;
                            for df in initial.into_iter().chain(live) {
                                if let Some(msg) = encode_ws(df, &mut encode_codec, &mut encode_buf)
                                    && ws_sink.feed(msg).await.is_err()
                                {
                                    feed_err = true;
                                    break;
                                }
                            }
                            if feed_err {
                                break;
                            }
                        }
                        for _ in 0..63 {
                            let Some(next) = control_rx.try_recv() else {
                                break;
                            };
                            let next_gated = writer_gates.take_on_control_frame(&next);
                            if let Some(msg) = encode_ws(next, &mut encode_codec, &mut encode_buf)
                                && ws_sink.feed(msg).await.is_err()
                            {
                                break;
                            }
                            if let Some((initial, live)) = next_gated {
                                let mut feed_err = false;
                                for df in initial.into_iter().chain(live) {
                                    if let Some(msg) =
                                        encode_ws(df, &mut encode_codec, &mut encode_buf)
                                        && ws_sink.feed(msg).await.is_err()
                                    {
                                        feed_err = true;
                                        break;
                                    }
                                }
                                if feed_err {
                                    break;
                                }
                            }
                        }
                        if ws_sink.flush::<WsMessage>().await.is_err() {
                            break;
                        }
                    }
                    OutboundWs::Data(Some(frame)) => {
                        if let Some(msg) = encode_ws(frame, &mut encode_codec, &mut encode_buf)
                            && ws_sink.feed(msg).await.is_err()
                        {
                            break;
                        }
                        for _ in 0..63 {
                            if let Some(ctrl) = control_rx.try_recv() {
                                let ctrl_gated = writer_gates.take_on_control_frame(&ctrl);
                                if let Some(msg) =
                                    encode_ws(ctrl, &mut encode_codec, &mut encode_buf)
                                {
                                    let _ = ws_sink.feed(msg).await;
                                }
                                if let Some((initial, live)) = ctrl_gated {
                                    for df in initial.into_iter().chain(live) {
                                        if let Some(msg) =
                                            encode_ws(df, &mut encode_codec, &mut encode_buf)
                                            && ws_sink.feed(msg).await.is_err()
                                        {
                                            break;
                                        }
                                    }
                                }
                                break;
                            }
                            if let Some(next) = data_rx.try_recv() {
                                if let Some(msg) =
                                    encode_ws(next, &mut encode_codec, &mut encode_buf)
                                    && ws_sink.feed(msg).await.is_err()
                                {
                                    break;
                                }
                            } else if let Some(push) = push_rx.try_recv() {
                                if !is_writer_aegis_active(&writer_aegis, &writer_verifier) {
                                    writer_closed.store(true, std::sync::atomic::Ordering::Release);
                                    writer_cancel.cancel();
                                    break 'writer;
                                }
                                if let Some(pf) =
                                    writer_gates.try_buffer_live_push(push, &writer_subs)
                                    && let Some(msg) =
                                        encode_ws(pf, &mut encode_codec, &mut encode_buf)
                                    && ws_sink.feed(msg).await.is_err()
                                {
                                    break 'writer;
                                }
                            } else {
                                break;
                            }
                        }
                        if ws_sink.flush::<WsMessage>().await.is_err() {
                            break 'writer;
                        }
                    }
                    OutboundWs::Push(Some(push)) => {
                        if !is_writer_aegis_active(&writer_aegis, &writer_verifier) {
                            writer_closed.store(true, std::sync::atomic::Ordering::Release);
                            writer_cancel.cancel();
                            break 'writer;
                        }
                        let mut fed = false;
                        if let Some(pf) = writer_gates.try_buffer_live_push(push, &writer_subs)
                            && let Some(msg) = encode_ws(pf, &mut encode_codec, &mut encode_buf)
                        {
                            if ws_sink.feed(msg).await.is_err() {
                                break 'writer;
                            }
                            fed = true;
                        }
                        for _ in 0..63 {
                            if let Some(ctrl) = control_rx.try_recv() {
                                let ctrl_gated = writer_gates.take_on_control_frame(&ctrl);
                                if let Some(msg) =
                                    encode_ws(ctrl, &mut encode_codec, &mut encode_buf)
                                {
                                    let _ = ws_sink.feed(msg).await;
                                    fed = true;
                                }
                                if let Some((initial, live)) = ctrl_gated {
                                    for df in initial.into_iter().chain(live) {
                                        if let Some(msg) =
                                            encode_ws(df, &mut encode_codec, &mut encode_buf)
                                            && ws_sink.feed(msg).await.is_err()
                                        {
                                            break;
                                        }
                                        fed = true;
                                    }
                                }
                                break;
                            }
                            if let Some(next_push) = push_rx.try_recv() {
                                if !is_writer_aegis_active(&writer_aegis, &writer_verifier) {
                                    writer_closed.store(true, std::sync::atomic::Ordering::Release);
                                    writer_cancel.cancel();
                                    break 'writer;
                                }
                                if let Some(pf) =
                                    writer_gates.try_buffer_live_push(next_push, &writer_subs)
                                    && let Some(msg) =
                                        encode_ws(pf, &mut encode_codec, &mut encode_buf)
                                {
                                    if ws_sink.feed(msg).await.is_err() {
                                        break 'writer;
                                    }
                                    fed = true;
                                }
                            } else if let Some(next_data) = data_rx.try_recv() {
                                if let Some(msg) =
                                    encode_ws(next_data, &mut encode_codec, &mut encode_buf)
                                {
                                    if ws_sink.feed(msg).await.is_err() {
                                        break 'writer;
                                    }
                                    fed = true;
                                }
                            } else {
                                break;
                            }
                        }
                        if fed && ws_sink.flush::<WsMessage>().await.is_err() {
                            break 'writer;
                        }
                    }
                    OutboundWs::Control(None) | OutboundWs::Data(None) | OutboundWs::Push(None) => {
                        let mut pending = false;
                        while let Some(f) = control_rx.try_recv() {
                            let gated = writer_gates.take_on_control_frame(&f);
                            if let Some(msg) = encode_ws(f, &mut encode_codec, &mut encode_buf) {
                                if ws_sink.feed(msg).await.is_err() {
                                    break;
                                }
                                pending = true;
                            }
                            if let Some((initial, live)) = gated {
                                for df in initial.into_iter().chain(live) {
                                    if let Some(msg) =
                                        encode_ws(df, &mut encode_codec, &mut encode_buf)
                                    {
                                        if ws_sink.feed(msg).await.is_err() {
                                            break;
                                        }
                                        pending = true;
                                    }
                                }
                            }
                        }
                        while let Some(f) = data_rx.try_recv() {
                            if let Some(msg) = encode_ws(f, &mut encode_codec, &mut encode_buf) {
                                if ws_sink.feed(msg).await.is_err() {
                                    break;
                                }
                                pending = true;
                            }
                        }
                        while let Some(p) = push_rx.try_recv() {
                            if let Some(pf) = writer_gates.try_buffer_live_push(p, &writer_subs)
                                && let Some(msg) = encode_ws(pf, &mut encode_codec, &mut encode_buf)
                            {
                                if ws_sink.feed(msg).await.is_err() {
                                    break;
                                }
                                pending = true;
                            }
                        }
                        if pending {
                            let _ = ws_sink.flush::<WsMessage>().await;
                        }
                        break;
                    }
                }
            }
        });

        let mut codec = AxonFrameCodec::new(max_frame_size);
        let mut read_buf = BytesMut::new();
        let mut close_ws = false;

        // Pure WebSocket inbound reader loop
        while let Some(inbound) = select! {
            _ = self.conn_cancel.cancelled() => None,
            res = ws_source.next() => res,
        } {
            match inbound {
                Ok(WsMessage::Binary(bin)) => {
                    read_buf.extend_from_slice(&bin);
                    while let Ok(Some(frame)) = codec.decode(&mut read_buf) {
                        let should_continue = self
                            .handle_inbound_frame(frame, &control_tx, &data_tx, None)
                            .await;
                        if !should_continue {
                            sleep(Duration::from_millis(50)).await;
                            close_ws = true;
                            break;
                        }
                    }
                    if close_ws {
                        break;
                    }
                }
                Ok(WsMessage::Ping(_)) => {
                    let _ = control_tx
                        .send(AxonFrame::Compact(CompactFrame::new_pong(false)))
                        .await;
                }
                Ok(WsMessage::Close(_)) | Err(_) => {
                    break;
                }
                _ => {}
            }
        }

        self.cleanup_dispatcher();
        self.unregister_work_queues_on_close().await;

        if let Some(ref s_id) = self.session_id
            && self.grace_ms > 0
        {
            let now_ms = current_time_ms();
            let cmd = MeshCommand::DisconnectSession {
                session_id: s_id.clone(),
                now_ms,
            };
            let _ = self
                .ctx
                .multi_raft
                .write_or_forward_with_hint(cmd, Some(self.shard_hint))
                .await;
        }

        drop(control_tx);
        drop(data_tx);
        let _ = writer_handle.await;

        if self.session_id.is_some() {
            self.ctx
                .state_machine
                .quotas()
                .read()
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
        pipe_tx: Option<&mpsc::Sender<PipelineSlot>>,
    ) -> bool {
        match frame {
            AxonFrame::Compact(compact) => match compact.opcode {
                axon_protocol::CompactOpcode::Ping => {
                    self.last_ping_time = Instant::now();
                    // Prioritized instant PONG response (bypasses pipeline, preempts data)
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
                self.handle_standard_frame(std_frame, control_tx, data_tx, pipe_tx)
                    .await
            }
        }
    }

    async fn handle_standard_frame(
        &mut self,
        frame: StandardFrame,
        control_tx: &mpsc::Sender<AxonFrame>,
        data_tx: &mpsc::Sender<AxonFrame>,
        pipe_tx: Option<&mpsc::Sender<PipelineSlot>>,
    ) -> bool {
        let correlation_id = frame.correlation_id;

        match frame.opcode {
            StandardOpcode::Handshake => {
                self.drain_pipeline(pipe_tx).await;
                self.handle_handshake(correlation_id, &frame.payload, control_tx)
                    .await;
                true
            }

            StandardOpcode::Auth => {
                self.drain_pipeline(pipe_tx).await;
                self.handle_auth(correlation_id, &frame.payload, control_tx, data_tx)
                    .await
            }

            StandardOpcode::Disconnect => {
                self.drain_pipeline(pipe_tx).await;
                self.cleanup_dispatcher();
                self.subscribed_work_queues.clear();
                if let Some(ref s_id) = self.session_id {
                    let now_ms = current_time_ms();
                    let cmd = MeshCommand::DisconnectSession {
                        session_id: s_id.clone(),
                        now_ms,
                    };
                    let _ = self
                        .ctx
                        .multi_raft
                        .write_or_forward_with_hint(cmd, Some(self.shard_hint))
                        .await;
                }
                self.grace_ms = 0;
                false
            }

            StandardOpcode::Publish => {
                self.handle_publish(
                    correlation_id,
                    frame.flags,
                    &frame.payload,
                    control_tx,
                    pipe_tx,
                )
                .await;
                true
            }

            StandardOpcode::Subscribe => {
                self.drain_pipeline(pipe_tx).await;
                self.handle_subscribe(correlation_id, &frame.payload, control_tx, data_tx)
                    .await;
                true
            }

            StandardOpcode::Ack => {
                self.handle_ack(
                    correlation_id,
                    frame.flags,
                    &frame.payload,
                    control_tx,
                    pipe_tx,
                )
                .await;
                true
            }

            StandardOpcode::Nack => {
                self.drain_pipeline(pipe_tx).await;
                self.handle_nack(correlation_id, &frame.payload, control_tx)
                    .await;
                true
            }

            StandardOpcode::JobProgress => {
                self.drain_pipeline(pipe_tx).await;
                self.handle_job_progress(correlation_id, &frame.payload, control_tx)
                    .await;
                true
            }

            StandardOpcode::FetchOffset => {
                self.drain_pipeline(pipe_tx).await;
                self.handle_fetch_offset(correlation_id, &frame.payload, control_tx, data_tx)
                    .await;
                true
            }

            StandardOpcode::CommitOffset => {
                self.drain_pipeline(pipe_tx).await;
                self.handle_commit_offset(correlation_id, &frame.payload, control_tx)
                    .await;
                true
            }

            StandardOpcode::Admin => {
                self.drain_pipeline(pipe_tx).await;
                self.handle_admin(correlation_id, &frame.payload, control_tx)
                    .await;
                true
            }

            _ => {
                self.drain_pipeline(pipe_tx).await;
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

        let parsed_auth = parse_auth_payload(payload, self.ctx.default_grace_period_ms);
        let grace_ms = parsed_auth.grace_ms;
        let resume_token = parsed_auth.resume_token;
        let client_subject = parsed_auth.subject;
        let client_tenant = parsed_auth.tenant;

        let identity = match parsed_auth.credentials {
            ParsedAuthCredentials::Invalid(msg) => {
                let err_frame = StandardFrame::new(
                    StandardOpcode::Error,
                    correlation_id,
                    Bytes::from(format!("Authentication failed: {}", msg)),
                );
                let _ = control_tx.send(AxonFrame::Standard(err_frame)).await;
                return true;
            }
            ParsedAuthCredentials::ApiKeySignature {
                key_id,
                timestamp,
                nonce,
                signature,
            } => {
                let now_ms = current_time_ms();
                let auth_res = {
                    let acls = self.ctx.state_machine.acls().read().await;
                    acls.authenticate_signature(&key_id, timestamp, &nonce, &signature, now_ms)
                };
                match auth_res {
                    Ok(id) => id,
                    Err(e) => {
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
            ParsedAuthCredentials::Token(token) => {
                let auth_res = if token.contains('.') {
                    self.ctx.auth_provider.authenticate_jwt(&token)
                } else {
                    self.ctx.auth_provider.authenticate_token(&token)
                };

                match auth_res {
                    Ok(id) => id,
                    Err(e) => {
                        let dyn_id = {
                            let acls = self.ctx.state_machine.acls().read().await;
                            let skip_dynamic_aegis = Arc::ptr_eq(
                                self.ctx.auth_provider.aegis_verifier(),
                                acls.aegis_verifier(),
                            ) && !token.starts_with("sk_")
                                && !token.contains('.')
                                && self
                                    .ctx
                                    .auth_provider
                                    .aegis_verifier()
                                    .matches_prefix(&token);
                            if skip_dynamic_aegis {
                                None
                            } else {
                                acls.authenticate_dynamic(&token, client_subject.as_deref())
                            }
                        };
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
                }
            }
        };

        if identity.aegis.is_some() {
            if let Some(ref req_t) = client_tenant
                && req_t != &identity.tenant_id
            {
                let err_frame = StandardFrame::new(
                    StandardOpcode::Error,
                    correlation_id,
                    Bytes::from("Authentication failed: Aegis token tenant mismatch"),
                );
                let _ = control_tx.send(AxonFrame::Standard(err_frame)).await;
                return true;
            }
            if let Some(ref req_sub) = client_subject
                && req_sub != &identity.subject
            {
                let err_frame = StandardFrame::new(
                    StandardOpcode::Error,
                    correlation_id,
                    Bytes::from("Authentication failed: Aegis token subject mismatch"),
                );
                let _ = control_tx.send(AxonFrame::Standard(err_frame)).await;
                return true;
            }
        } else if identity.tenant_id != "*"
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

        let effective_tenant = if identity.aegis.is_some()
            || (identity.tenant_id != "*" && identity.tenant_id != "default")
        {
            identity.tenant_id.clone()
        } else {
            client_tenant.unwrap_or_else(|| identity.tenant_id.clone())
        };

        // Check connection quota limit
        let conn_quota_res = {
            let qm = self.ctx.state_machine.quotas().read().await;
            qm.check_connection_limit(&effective_tenant)
        };
        if let Err(e) = conn_quota_res {
            let err_frame = StandardFrame::new(
                StandardOpcode::Error,
                correlation_id,
                Bytes::from(format!("Quota error: {}", e)),
            );
            let _ = control_tx.send(AxonFrame::Standard(err_frame)).await;
            return false;
        }

        if self.session_id.is_some() {
            self.cleanup_dispatcher();
            self.unregister_work_queues_on_close().await;
            self.ctx
                .state_machine
                .quotas()
                .read()
                .await
                .record_connection_closed(&self.authenticated_tenant);
        }

        self.ctx
            .state_machine
            .quotas()
            .read()
            .await
            .record_connection_opened(&effective_tenant);
        self.authenticated_tenant = effective_tenant;
        self.authenticated_roles = identity.get_roles();
        self.authenticated_role = Some(identity.role.clone());
        self.authenticated_aegis = identity.aegis.clone();
        *self.active_aegis.write().unwrap_or_else(|e| e.into_inner()) =
            self.authenticated_aegis.clone();
        let session_id = if identity.aegis.is_some() {
            identity.subject.clone()
        } else {
            client_subject.unwrap_or(identity.subject)
        };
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

            match self
                .ctx
                .multi_raft
                .write_or_forward_with_hint(cmd, Some(self.shard_hint))
                .await
            {
                Ok(MeshResponse::SessionResumed {
                    missed_count,
                    missed_messages,
                    overflow,
                    epoch,
                }) => {
                    self.epoch = epoch;

                    let resumed_subs: Vec<(String, String)> = {
                        let sessions = self.ctx.state_machine.sessions().read().await;
                        if let Some(sess) = sessions.get_session(&session_id) {
                            sess.subscriptions
                                .iter()
                                .filter_map(|sub| {
                                    sub.split_once(':')
                                        .map(|(q, pat)| (q.to_string(), pat.to_string()))
                                })
                                .collect()
                        } else {
                            Vec::new()
                        }
                    };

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

                    // Deliver missed messages in order before live push registration
                    for msg in missed_messages {
                        let deliver_frame =
                            StandardFrame::new(StandardOpcode::Deliver, 0, Bytes::from(msg));
                        let _ = data_tx.send(AxonFrame::Standard(deliver_frame)).await;
                    }

                    if !resumed_subs.is_empty() {
                        let mut pubsub_subs = Vec::new();
                        let mut work_queues = Vec::new();
                        {
                            let router = self.ctx.state_machine.router().read().await;
                            for (q, pat) in resumed_subs {
                                match router.get_queue(&q) {
                                    Some(axon_engine::QueueInstance::SingleConsumer { .. }) => {
                                        work_queues.push(q);
                                    }
                                    Some(axon_engine::QueueInstance::MultiConsumer { .. }) => {}
                                    _ => pubsub_subs.push((q, pat)),
                                }
                            }
                        }

                        if !pubsub_subs.is_empty() {
                            {
                                let mut guard =
                                    self.shared_subs.write().unwrap_or_else(|e| e.into_inner());
                                for pair in pubsub_subs {
                                    if !guard.contains(&pair) {
                                        guard.push(pair);
                                    }
                                }
                            }
                            if !self.session_registered {
                                self.ctx.state_machine.dispatcher().register_session(
                                    &session_id,
                                    self.conn_id,
                                    self.push_tx.clone(),
                                );
                                self.session_registered = true;
                            }
                        }

                        if !work_queues.is_empty() {
                            self.ensure_session_dispatched();
                            let is_standalone = self.is_standalone_cluster();
                            for wq in work_queues {
                                let is_mem = is_standalone
                                    && {
                                        let router = self.ctx.state_machine.router().read().await;
                                        matches!(
                                            router.get_queue(&wq),
                                            Some(axon_engine::QueueInstance::SingleConsumer { processor, .. })
                                                if processor.storage_tier() == StorageTier::Memory
                                        )
                                    };
                                let assigned = if is_mem {
                                    let router = self.ctx.state_machine.router().read().await;
                                    router
                                        .register_work_consumer_concurrent(
                                            &wq,
                                            &session_id,
                                            DEFAULT_WORK_PREFETCH,
                                            self.ctx.default_lease_timeout_ms,
                                            now_ms,
                                        )
                                        .unwrap_or_default()
                                } else {
                                    let cmd = MeshCommand::RegisterWorkConsumer {
                                        queue: wq.clone(),
                                        consumer_id: session_id.clone(),
                                        prefetch: DEFAULT_WORK_PREFETCH,
                                        lease_timeout_ms: self.ctx.default_lease_timeout_ms,
                                        now_ms,
                                    };
                                    match self
                                        .ctx
                                        .multi_raft
                                        .write_or_forward_with_hint(cmd, Some(self.shard_hint))
                                        .await
                                    {
                                        Ok(MeshResponse::WorkConsumerRegistered { assigned }) => {
                                            assigned
                                        }
                                        _ => Vec::new(),
                                    }
                                };
                                self.track_work_queue_subscription(&wq, is_mem);
                                for item in assigned {
                                    let deliver_payload =
                                        encode_work_deliver(&wq, item.message_id, &item.payload);
                                    let deliver_frame = StandardFrame::new(
                                        StandardOpcode::Deliver,
                                        0,
                                        deliver_payload,
                                    );
                                    let _ = data_tx.send(AxonFrame::Standard(deliver_frame)).await;
                                }
                            }
                        }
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

        match self
            .ctx
            .multi_raft
            .write_or_forward_with_hint(cmd, Some(self.shard_hint))
            .await
        {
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
        pipe_tx: Option<&mpsc::Sender<PipelineSlot>>,
    ) {
        if self.session_id.is_none() {
            let err = StandardFrame::new(
                StandardOpcode::Error,
                correlation_id,
                Bytes::from("Unauthenticated: please send AUTH frame first"),
            );
            self.send_reply(AxonFrame::Standard(err), control_tx, pipe_tx)
                .await;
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
                    self.send_reply(AxonFrame::Standard(err), control_tx, pipe_tx)
                        .await;
                    return;
                }
            };
            let queue = self.scoped_queue(&raw_queue);
            let total_bytes: usize = items.iter().map(|it| it.len()).sum();

            // Quotas (lock-free atomic CAS under shared read guard)
            let quota_err = {
                let qm = self.ctx.state_machine.quotas().read().await;
                if let Err(e) = qm.check_publish_rate(&self.authenticated_tenant, total_bytes) {
                    Some(format!("Quota error: {}", e))
                } else if let Err(e) =
                    qm.check_storage_quota(&self.authenticated_tenant, total_bytes)
                {
                    Some(format!("Quota error: {}", e))
                } else {
                    qm.record_storage_delta(&self.authenticated_tenant, total_bytes as i64);
                    None
                }
            };
            if let Some(msg) = quota_err {
                let err =
                    StandardFrame::new(StandardOpcode::Error, correlation_id, Bytes::from(msg));
                self.send_reply(AxonFrame::Standard(err), control_tx, pipe_tx)
                    .await;
                return;
            }

            // ACL check
            if self.authenticated_role.is_some() {
                let is_non_pubsub = self.is_non_pubsub_queue(&queue).await;
                let acl_topic = if is_non_pubsub {
                    None
                } else if topic.is_empty() && self.authenticated_aegis.is_some() {
                    Some("#")
                } else {
                    Some(topic.as_str())
                };
                let authorized = {
                    let acls = self.ctx.state_machine.acls().read().await;
                    self.check_acl(&acls, Permission::Publish, &raw_queue, &queue, acl_topic)
                };
                if !authorized {
                    let err = StandardFrame::new(
                        StandardOpcode::Error,
                        correlation_id,
                        Bytes::from("Unauthorized: publish permission denied by ACL"),
                    );
                    self.send_reply(AxonFrame::Standard(err), control_tx, pipe_tx)
                        .await;
                    return;
                }
            }

            // Fast path: ephemeral !retain PubSub batch (zero Raft log, zero WAL sync_data)
            if !flags.retain
                && !self.known_non_pubsub_queues.contains(&queue)
                && !self.ctx.state_machine.has_disconnected_grace_sessions()
            {
                let is_pubsub = {
                    let router = self.ctx.state_machine.router().read().await;
                    match router.get_queue(&queue) {
                        Some(axon_engine::QueueInstance::PubSub { .. }) => true,
                        Some(_) => {
                            self.known_non_pubsub_queues.insert(queue.clone());
                            false
                        }
                        None => false,
                    }
                };

                if is_pubsub {
                    let count = items.len();
                    let mut fast_err: Option<String> = None;
                    for item in items {
                        if let Err(e) = self
                            .ctx
                            .state_machine
                            .publish_pubsub_ephemeral(
                                self.ctx.node_id,
                                &queue,
                                &topic,
                                Bytes::from(item),
                                &self.ctx.network_hub,
                                &self.ctx.peers,
                            )
                            .await
                        {
                            fast_err = Some(e.to_string());
                            break;
                        }
                    }

                    let reply = if let Some(err) = fast_err {
                        AxonFrame::Standard(StandardFrame::new(
                            StandardOpcode::Error,
                            correlation_id,
                            Bytes::from(err),
                        ))
                    } else {
                        let resp_flags = FrameFlags {
                            batch: true,
                            ..Default::default()
                        };
                        AxonFrame::Standard(
                            StandardFrame::new(
                                StandardOpcode::PubAck,
                                correlation_id,
                                encode_fast_batch_puback(count),
                            )
                            .with_flags(resp_flags),
                        )
                    };
                    self.send_reply(reply, control_tx, pipe_tx).await;
                    return;
                }
            }

            // Fast path: standalone MultiConsumer stream (PageCache | Memory) or SingleConsumer WorkQueue (Memory)
            if self.is_standalone_cluster() {
                enum DirectBatchKind {
                    None,
                    Stream,
                    WorkMemory,
                }
                let direct_kind = {
                    let router = self.ctx.state_machine.router().read().await;
                    match router.get_queue(&queue) {
                        Some(axon_engine::QueueInstance::MultiConsumer { processor, .. })
                            if matches!(
                                processor.storage_tier(),
                                StorageTier::PageCache | StorageTier::Memory
                            ) =>
                        {
                            DirectBatchKind::Stream
                        }
                        Some(axon_engine::QueueInstance::SingleConsumer { processor, .. })
                            if processor.storage_tier() == StorageTier::Memory =>
                        {
                            DirectBatchKind::WorkMemory
                        }
                        _ => DirectBatchKind::None,
                    }
                };

                match direct_kind {
                    DirectBatchKind::Stream => {
                        let byte_items: Vec<Bytes> = items.into_iter().map(Bytes::from).collect();
                        let direct_res = {
                            let router = self.ctx.state_machine.router().read().await;
                            router.publish_stream_batch_partition_concurrent(
                                &queue, 0, byte_items, now_ms,
                            )
                        };
                        let reply = match direct_res {
                            Ok(offsets) => {
                                let count = offsets.len();
                                if count > 0 {
                                    self.ctx.state_machine.dispatcher().notify_queue_watchers(
                                        &queue,
                                        ServerPush::StreamAvailable {
                                            queue: Arc::from(queue.as_str()),
                                        },
                                    );
                                }
                                let resp_flags = FrameFlags {
                                    batch: true,
                                    ..Default::default()
                                };
                                AxonFrame::Standard(
                                    StandardFrame::new(
                                        StandardOpcode::PubAck,
                                        correlation_id,
                                        encode_fast_batch_puback(count),
                                    )
                                    .with_flags(resp_flags),
                                )
                            }
                            Err(e) => AxonFrame::Standard(StandardFrame::new(
                                StandardOpcode::Error,
                                correlation_id,
                                Bytes::from(e.to_string()),
                            )),
                        };
                        self.send_reply(reply, control_tx, pipe_tx).await;
                        return;
                    }
                    DirectBatchKind::WorkMemory => {
                        let byte_items: Vec<Bytes> = items.into_iter().map(Bytes::from).collect();
                        let direct_res = {
                            let router = self.ctx.state_machine.router().read().await;
                            router.publish_work_queue_batch_and_assign_concurrent(
                                &queue, byte_items, None, now_ms,
                            )
                        };
                        let reply = match direct_res {
                            Ok((count, assigned)) => {
                                self.ctx
                                    .state_machine
                                    .dispatch_assigned_work(&queue, assigned);
                                let resp_flags = FrameFlags {
                                    batch: true,
                                    ..Default::default()
                                };
                                AxonFrame::Standard(
                                    StandardFrame::new(
                                        StandardOpcode::PubAck,
                                        correlation_id,
                                        encode_fast_batch_puback(count as usize),
                                    )
                                    .with_flags(resp_flags),
                                )
                            }
                            Err(e) => AxonFrame::Standard(StandardFrame::new(
                                StandardOpcode::Error,
                                correlation_id,
                                Bytes::from(e.to_string()),
                            )),
                        };
                        self.send_reply(reply, control_tx, pipe_tx).await;
                        return;
                    }
                    DirectBatchKind::None => {}
                }
            }

            let cmd = MeshCommand::PublishBatch {
                queue,
                topic,
                payloads: items,
                retain: flags.retain,
                deliver_at_ms: None,
                now_ms,
            };

            if let Some(ptx) = pipe_tx {
                let (tx, rx) = oneshot::channel();
                self.in_flight_pending
                    .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                if ptx.send(PipelineSlot::InFlight(rx)).await.is_ok() {
                    self.stage_raft_op(StagedRaftOp::PublishBatch {
                        correlation_id,
                        cmd,
                        tx,
                    });
                } else {
                    self.in_flight_pending
                        .fetch_sub(1, std::sync::atomic::Ordering::Release);
                }
            } else {
                let write_res = self
                    .ctx
                    .multi_raft
                    .write_or_forward_with_hint(cmd, Some(self.shard_hint))
                    .await;
                if let Some(resp) = build_publish_batch_response_frame(correlation_id, write_res) {
                    let _ = control_tx.send(resp).await;
                }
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
                    self.send_reply(AxonFrame::Standard(err), control_tx, pipe_tx)
                        .await;
                    return;
                }
            };

        let queue = self.scoped_queue(&raw_queue);

        // Check tenant rate limit and storage quotas (lock-free atomic CAS under shared read guard)
        let quota_err = {
            let qm = self.ctx.state_machine.quotas().read().await;
            if let Err(e) = qm.check_publish_rate(&self.authenticated_tenant, data.len()) {
                Some(format!("Quota error: {}", e))
            } else if let Err(e) = qm.check_storage_quota(&self.authenticated_tenant, data.len()) {
                Some(format!("Quota error: {}", e))
            } else {
                qm.record_storage_delta(&self.authenticated_tenant, data.len() as i64);
                None
            }
        };
        if let Some(msg) = quota_err {
            let err = StandardFrame::new(StandardOpcode::Error, correlation_id, Bytes::from(msg));
            self.send_reply(AxonFrame::Standard(err), control_tx, pipe_tx)
                .await;
            return;
        }

        // ACL check
        if self.authenticated_role.is_some() {
            let is_non_pubsub = self.is_non_pubsub_queue(&queue).await;
            let acl_topic = if is_non_pubsub {
                None
            } else if topic.is_empty() && self.authenticated_aegis.is_some() {
                Some("#")
            } else {
                Some(topic.as_str())
            };
            let authorized = {
                let acls = self.ctx.state_machine.acls().read().await;
                self.check_acl(&acls, Permission::Publish, &raw_queue, &queue, acl_topic)
            };
            if !authorized {
                let err = StandardFrame::new(
                    StandardOpcode::Error,
                    correlation_id,
                    Bytes::from("Unauthorized: publish permission denied by ACL"),
                );
                self.send_reply(AxonFrame::Standard(err), control_tx, pipe_tx)
                    .await;
                return;
            }
        }

        // Fast path: ephemeral !retain PubSub single publish (zero Raft log, zero WAL sync_data)
        let eligible_for_ephemeral = !flags.retain
            && deliver_at_ms.is_none()
            && job_id.is_none()
            && repeat_every_ms.is_none()
            && partition.is_none()
            && priority.is_none()
            && !self.known_non_pubsub_queues.contains(&queue)
            && !self.ctx.state_machine.has_disconnected_grace_sessions();

        let data = if eligible_for_ephemeral {
            let data_bytes = Bytes::from(data);
            match self
                .ctx
                .state_machine
                .publish_pubsub_ephemeral(
                    self.ctx.node_id,
                    &queue,
                    &topic,
                    data_bytes.clone(),
                    &self.ctx.network_hub,
                    &self.ctx.peers,
                )
                .await
            {
                Ok((offset, _)) => {
                    let pub_ack = StandardFrame::new(
                        StandardOpcode::PubAck,
                        correlation_id,
                        encode_fast_puback(offset, 0, false),
                    );
                    self.send_reply(AxonFrame::Standard(pub_ack), control_tx, pipe_tx)
                        .await;
                    return;
                }
                Err(axon_engine::QueueRouterError::TypeMismatch { .. }) => {
                    self.known_non_pubsub_queues.insert(queue.clone());
                    data_bytes.to_vec()
                }
                Err(_) => data_bytes.to_vec(),
            }
        } else {
            data
        };

        // Fast path: standalone MultiConsumer stream (PageCache | Memory) or SingleConsumer WorkQueue (Memory)
        if self.is_standalone_cluster() {
            enum DirectSingleKind {
                None,
                Stream,
                WorkMemory,
            }
            let direct_kind = {
                let router = self.ctx.state_machine.router().read().await;
                match router.get_queue(&queue) {
                    Some(axon_engine::QueueInstance::MultiConsumer { processor, .. })
                        if matches!(
                            processor.storage_tier(),
                            StorageTier::PageCache | StorageTier::Memory
                        ) =>
                    {
                        DirectSingleKind::Stream
                    }
                    Some(axon_engine::QueueInstance::SingleConsumer { processor, .. })
                        if processor.storage_tier() == StorageTier::Memory =>
                    {
                        DirectSingleKind::WorkMemory
                    }
                    _ => DirectSingleKind::None,
                }
            };

            match direct_kind {
                DirectSingleKind::Stream => {
                    let payload_bytes = Bytes::from(data);
                    let direct_res = {
                        let router = self.ctx.state_machine.router().read().await;
                        if let Some(pid) = partition {
                            router
                                .publish_stream_partition_concurrent(
                                    &queue,
                                    pid,
                                    payload_bytes,
                                    if topic.is_empty() { None } else { Some(topic) },
                                    now_ms,
                                )
                                .map(|off| (pid, off))
                        } else if !topic.is_empty() {
                            router.publish_stream_keyed_concurrent(
                                &queue,
                                &topic,
                                payload_bytes,
                                now_ms,
                            )
                        } else {
                            router
                                .publish_stream_partition_concurrent(
                                    &queue,
                                    0,
                                    payload_bytes,
                                    None,
                                    now_ms,
                                )
                                .map(|off| (0usize, off))
                        }
                    };
                    let reply = match direct_res {
                        Ok((pid, offset)) => {
                            self.ctx.state_machine.dispatcher().notify_queue_watchers(
                                &queue,
                                ServerPush::StreamAvailable {
                                    queue: Arc::from(queue.as_str()),
                                },
                            );
                            AxonFrame::Standard(StandardFrame::new(
                                StandardOpcode::PubAck,
                                correlation_id,
                                encode_fast_puback(offset, pid, false),
                            ))
                        }
                        Err(e) => AxonFrame::Standard(StandardFrame::new(
                            StandardOpcode::Error,
                            correlation_id,
                            Bytes::from(format!("Publish rejected: {}", e)),
                        )),
                    };
                    self.send_reply(reply, control_tx, pipe_tx).await;
                    return;
                }
                DirectSingleKind::WorkMemory => {
                    let payload_bytes = Bytes::from(data);
                    let direct_res = {
                        let router = self.ctx.state_machine.router().read().await;
                        router.publish_work_queue_and_assign_concurrent(
                            &queue,
                            payload_bytes,
                            deliver_at_ms,
                            job_id,
                            priority,
                            repeat_every_ms,
                            Vec::new(),
                            now_ms,
                        )
                    };
                    let reply = match direct_res {
                        Ok((msg_id, deduplicated, assigned)) => {
                            self.ctx
                                .state_machine
                                .dispatch_assigned_work(&queue, assigned);
                            if !deduplicated
                                && let Some(target_time) = deliver_at_ms
                                && target_time > now_ms
                            {
                                let delay_dur = Duration::from_millis(
                                    target_time.saturating_sub(now_ms).saturating_add(2),
                                );
                                let sm_clone = self.ctx.state_machine.clone();
                                let q_name = queue.clone();
                                spawn(async move {
                                    sleep(delay_dur).await;
                                    let promo_now = current_time_ms().max(target_time);
                                    sm_clone.promote_delayed_memory(&q_name, promo_now).await;
                                });
                            }
                            AxonFrame::Standard(StandardFrame::new(
                                StandardOpcode::PubAck,
                                correlation_id,
                                encode_fast_puback(msg_id, 0, deduplicated),
                            ))
                        }
                        Err(e) => AxonFrame::Standard(StandardFrame::new(
                            StandardOpcode::Error,
                            correlation_id,
                            Bytes::from(format!("Publish rejected: {}", e)),
                        )),
                    };
                    self.send_reply(reply, control_tx, pipe_tx).await;
                    return;
                }
                DirectSingleKind::None => {}
            }
        }

        let cmd = MeshCommand::Publish {
            queue: queue.clone(),
            topic,
            payload: data,
            retain: flags.retain,
            deliver_at_ms,
            job_id,
            priority,
            partition,
            repeat_every_ms,
            now_ms,
        };

        if let Some(ptx) = pipe_tx {
            let (tx, rx) = oneshot::channel();
            self.in_flight_pending
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            if ptx.send(PipelineSlot::InFlight(rx)).await.is_ok() {
                self.stage_raft_op(StagedRaftOp::Publish {
                    correlation_id,
                    deliver_at_ms,
                    now_ms,
                    queue,
                    cmd,
                    tx,
                });
            } else {
                self.in_flight_pending
                    .fetch_sub(1, std::sync::atomic::Ordering::Release);
            }
        } else {
            let write_res = self
                .ctx
                .multi_raft
                .write_or_forward_with_hint(cmd, Some(self.shard_hint))
                .await;
            if let Some(resp) = build_publish_response_frame(
                correlation_id,
                deliver_at_ms,
                now_ms,
                queue,
                &self.ctx.multi_raft,
                write_res,
            ) {
                let _ = control_tx.send(resp).await;
            }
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

        let (raw_queue, pattern, raw_prefetch) = match parse_subscribe_payload(payload) {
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

        enum SubQueueKind {
            PubSub,
            WorkQueue { is_standalone_mem: bool },
            Stream,
        }

        let is_standalone = self.is_standalone_cluster();
        let queue_kind = {
            let router = self.ctx.state_machine.router().read().await;
            match router.get_queue(&queue) {
                Some(axon_engine::QueueInstance::SingleConsumer { processor, .. }) => {
                    SubQueueKind::WorkQueue {
                        is_standalone_mem: is_standalone
                            && processor.storage_tier() == StorageTier::Memory,
                    }
                }
                Some(axon_engine::QueueInstance::MultiConsumer { .. }) => SubQueueKind::Stream,
                _ => SubQueueKind::PubSub,
            }
        };

        // ACL check
        if self.authenticated_role.is_some() {
            let acl_pattern = match queue_kind {
                SubQueueKind::WorkQueue { .. } | SubQueueKind::Stream => None,
                SubQueueKind::PubSub => {
                    if pattern.is_empty() && self.authenticated_aegis.is_some() {
                        Some("#")
                    } else {
                        Some(pattern.as_str())
                    }
                }
            };
            let authorized = {
                let acls = self.ctx.state_machine.acls().read().await;
                self.check_acl(&acls, Permission::Consume, &raw_queue, &queue, acl_pattern)
            };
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

        if let SubQueueKind::WorkQueue { is_standalone_mem } = queue_kind {
            let max_leases = self
                .ctx
                .state_machine
                .quotas()
                .read()
                .await
                .get_tenant_quotas(&self.authenticated_tenant)
                .max_inflight_leases;
            let effective_prefetch = if max_leases > 0 && max_leases < usize::MAX {
                raw_prefetch.min(max_leases as u32).max(1)
            } else {
                raw_prefetch.max(1)
            };

            let Some(cid) = self.session_id.clone() else {
                return;
            };
            self.ensure_session_dispatched();
            self.work_sub_gates.begin_subscribe(correlation_id, &queue);

            let now_ms = current_time_ms();
            let reg_res = if is_standalone_mem {
                let router = self.ctx.state_machine.router().read().await;
                router
                    .register_work_consumer_concurrent(
                        &queue,
                        &cid,
                        effective_prefetch,
                        self.ctx.default_lease_timeout_ms,
                        now_ms,
                    )
                    .map_err(|e| e.to_string())
            } else {
                let cmd = MeshCommand::RegisterWorkConsumer {
                    queue: queue.clone(),
                    consumer_id: cid,
                    prefetch: effective_prefetch,
                    lease_timeout_ms: self.ctx.default_lease_timeout_ms,
                    now_ms,
                };
                match self
                    .ctx
                    .multi_raft
                    .write_or_forward_with_hint(cmd, Some(self.shard_hint))
                    .await
                {
                    Ok(MeshResponse::WorkConsumerRegistered { assigned }) => Ok(assigned),
                    Ok(MeshResponse::Error(err)) => Err(err),
                    Err(err) => Err(format!("Raft subscribe error: {}", err)),
                    _ => Ok(Vec::new()),
                }
            };

            match reg_res {
                Ok(assigned) => {
                    self.track_work_queue_subscription(&queue, is_standalone_mem);
                    let mut initial_frames = Vec::with_capacity(assigned.len());
                    for item in assigned {
                        let deliver_payload =
                            encode_work_deliver(&queue, item.message_id, &item.payload);
                        initial_frames.push(AxonFrame::Standard(StandardFrame::new(
                            StandardOpcode::Deliver,
                            0,
                            deliver_payload,
                        )));
                    }
                    self.work_sub_gates
                        .finish_subscribe(correlation_id, initial_frames);
                    let sub_ack = StandardFrame::new(
                        StandardOpcode::SubAck,
                        correlation_id,
                        Bytes::from_static(br#"{"status":"ok"}"#),
                    );
                    let _ = control_tx.send(AxonFrame::Standard(sub_ack)).await;
                }
                Err(err_msg) => {
                    self.work_sub_gates.abort_subscribe(correlation_id);
                    let err = StandardFrame::new(
                        StandardOpcode::Error,
                        correlation_id,
                        Bytes::from(err_msg),
                    );
                    let _ = control_tx.send(AxonFrame::Standard(err)).await;
                }
            }
            return;
        }

        if matches!(queue_kind, SubQueueKind::PubSub) {
            {
                let mut guard = self.shared_subs.write().unwrap_or_else(|e| e.into_inner());
                let pair = (queue.clone(), pattern.clone());
                if !guard.contains(&pair) {
                    guard.push(pair);
                }
            }
            self.ensure_session_dispatched();
        }

        // Register in session registry and router via Raft
        if let Some(ref s_id) = self.session_id {
            let full_sub = format!("{}:{}", queue, pattern);
            let cmd = MeshCommand::Subscribe {
                queue: queue.clone(),
                session_id: s_id.clone(),
                pattern: full_sub,
            };
            let _ = self
                .ctx
                .multi_raft
                .write_or_forward_with_hint(cmd, Some(self.shard_hint))
                .await;
        }

        let sub_ack = StandardFrame::new(
            StandardOpcode::SubAck,
            correlation_id,
            Bytes::from_static(br#"{"status":"ok"}"#),
        );
        let _ = control_tx.send(AxonFrame::Standard(sub_ack)).await;

        if matches!(queue_kind, SubQueueKind::PubSub) {
            // Read retained messages matching pattern (read lock only — MeshCommand::Subscribe already registered!)
            let retained_list: Vec<(String, Bytes)> = {
                let router = self.ctx.state_machine.router().read().await;
                if let Some(axon_engine::QueueInstance::PubSub { processor, .. }) =
                    router.get_queue(&queue)
                {
                    processor
                        .export_retained()
                        .into_iter()
                        .filter(|(top, _)| matches_topic(&pattern, top))
                        .collect()
                } else {
                    Vec::new()
                }
            };
            for (top, val) in retained_list {
                let deliver_payload = encode_pubsub_deliver(&queue, &top, &val);
                let deliver_frame = StandardFrame::new(StandardOpcode::Deliver, 0, deliver_payload)
                    .with_flags(FrameFlags {
                        retain: true,
                        ..Default::default()
                    });
                let _ = data_tx.send(AxonFrame::Standard(deliver_frame)).await;
            }
        }
    }

    async fn handle_ack(
        &mut self,
        correlation_id: u32,
        flags: FrameFlags,
        payload: &[u8],
        control_tx: &mpsc::Sender<AxonFrame>,
        pipe_tx: Option<&mpsc::Sender<PipelineSlot>>,
    ) {
        let (raw_queue, message_ids) = match parse_ack_payload(flags, payload) {
            Some(res) => res,
            None => {
                let err = StandardFrame::new(
                    StandardOpcode::Error,
                    correlation_id,
                    Bytes::from("Invalid ACK payload framing"),
                );
                self.send_reply(AxonFrame::Standard(err), control_tx, pipe_tx)
                    .await;
                return;
            }
        };

        let queue = self.scoped_queue(&raw_queue);

        if self.authenticated_role.is_some() {
            let authorized = {
                let acls = self.ctx.state_machine.acls().read().await;
                self.check_acl_any(
                    &acls,
                    &[Permission::Acknowledge, Permission::Consume],
                    &raw_queue,
                    &queue,
                    None,
                )
            };
            if !authorized {
                let err = StandardFrame::new(
                    StandardOpcode::Error,
                    correlation_id,
                    Bytes::from("Unauthorized: acknowledge permission denied by ACL"),
                );
                self.send_reply(AxonFrame::Standard(err), control_tx, pipe_tx)
                    .await;
                return;
            }
        }

        let consumer_id = self
            .session_id
            .clone()
            .unwrap_or_else(|| "anon".to_string());
        let now_ms = current_time_ms();
        let ack_count = message_ids.len().max(1) as i64;

        self.ctx
            .state_machine
            .quotas()
            .read()
            .await
            .record_storage_delta(&self.authenticated_tenant, -512 * ack_count);

        if self.is_standalone_cluster() {
            let is_mem = {
                let router = self.ctx.state_machine.router().read().await;
                matches!(
                    router.get_queue(&queue),
                    Some(axon_engine::QueueInstance::SingleConsumer { processor, .. })
                        if processor.storage_tier() == StorageTier::Memory
                )
            };
            if is_mem {
                let res = {
                    let router = self.ctx.state_machine.router().read().await;
                    router.ack_work_batch_concurrent(&queue, &message_ids, &consumer_id, now_ms)
                };
                if let Ok((_acked, assigned)) = res {
                    self.ctx
                        .state_machine
                        .dispatch_assigned_work(&queue, assigned);
                }
                let cmd_ack = StandardFrame::new(
                    StandardOpcode::CmdAck,
                    correlation_id,
                    Bytes::from_static(br#"{"status":"ok"}"#),
                );
                self.send_reply(AxonFrame::Standard(cmd_ack), control_tx, pipe_tx)
                    .await;
                return;
            }
        }

        if let Some(ptx) = pipe_tx {
            let (tx, rx) = oneshot::channel();
            self.in_flight_pending
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            if ptx.send(PipelineSlot::InFlight(rx)).await.is_ok() {
                self.stage_raft_op(StagedRaftOp::AckWork {
                    correlation_id,
                    queue,
                    message_ids,
                    consumer_id,
                    now_ms,
                    tx,
                });
            } else {
                self.in_flight_pending
                    .fetch_sub(1, std::sync::atomic::Ordering::Release);
            }
        } else {
            let cmd = MeshCommand::AckWork {
                queue,
                message_ids,
                consumer_id,
                now_ms,
            };
            let _ = self
                .ctx
                .multi_raft
                .write_or_forward_with_hint(cmd, Some(self.shard_hint))
                .await;
            let cmd_ack = StandardFrame::new(
                StandardOpcode::CmdAck,
                correlation_id,
                Bytes::from_static(br#"{"status":"ok"}"#),
            );
            let _ = control_tx.send(AxonFrame::Standard(cmd_ack)).await;
        }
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
            let authorized = {
                let acls = self.ctx.state_machine.acls().read().await;
                self.check_acl_any(
                    &acls,
                    &[Permission::Acknowledge, Permission::Consume],
                    &raw_queue,
                    &queue,
                    None,
                )
            };
            if !authorized {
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
        let is_standalone_mem = self.is_standalone_cluster() && {
            let router = self.ctx.state_machine.router().read().await;
            matches!(
                router.get_queue(&queue),
                Some(axon_engine::QueueInstance::SingleConsumer { processor, .. })
                    if processor.storage_tier() == StorageTier::Memory
            )
        };

        if is_standalone_mem {
            let res = {
                let router = self.ctx.state_machine.router().read().await;
                router.nack_work_and_assign_concurrent(
                    &queue,
                    message_id,
                    &consumer_id,
                    max_retries,
                    backoff_ms,
                    now_ms,
                )
            };
            if let Ok((_outcome, assigned)) = res {
                self.ctx
                    .state_machine
                    .dispatch_queue_assigned_work(assigned);
            }
        } else {
            let cmd = MeshCommand::Nack {
                queue: queue.clone(),
                message_id,
                consumer_id,
                max_retries,
                backoff_delay_ms: backoff_ms,
                now_ms,
            };
            let _ = self
                .ctx
                .multi_raft
                .write_or_forward_with_hint(cmd, Some(self.shard_hint))
                .await;
        }

        if let Some(delay) = backoff_ms
            && delay > 0
        {
            let target_time = now_ms.saturating_add(delay);
            let delay_dur = Duration::from_millis(delay.saturating_add(2));
            let q_name = queue;
            if is_standalone_mem {
                let sm_clone = self.ctx.state_machine.clone();
                spawn(async move {
                    sleep(delay_dur).await;
                    let promo_now = current_time_ms().max(target_time);
                    sm_clone.promote_delayed_memory(&q_name, promo_now).await;
                });
            } else {
                let mr_clone = self.ctx.multi_raft.clone();
                let shard_hint = self.shard_hint;
                spawn(async move {
                    sleep(delay_dur).await;
                    let promo_now = current_time_ms().max(target_time);
                    let _ = mr_clone
                        .write_or_forward_with_hint(
                            MeshCommand::PromoteDelayed {
                                queue: q_name,
                                now_ms: promo_now,
                            },
                            Some(shard_hint),
                        )
                        .await;
                });
            }
        }

        let cmd_ack = StandardFrame::new(
            StandardOpcode::CmdAck,
            correlation_id,
            Bytes::from_static(br#"{"status":"ok"}"#),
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

        if self.authenticated_role.is_some() {
            let authorized = {
                let acls = self.ctx.state_machine.acls().read().await;
                self.check_acl_any(
                    &acls,
                    &[Permission::Acknowledge, Permission::Consume],
                    &raw_queue,
                    &queue,
                    None,
                )
            };
            if !authorized {
                let err = StandardFrame::new(
                    StandardOpcode::Error,
                    correlation_id,
                    Bytes::from("Unauthorized: job progress permission denied by ACL"),
                );
                let _ = control_tx.send(AxonFrame::Standard(err)).await;
                return;
            }
        }

        let consumer_id = self
            .session_id
            .clone()
            .unwrap_or_else(|| "anon".to_string());

        let is_standalone_mem = self.is_standalone_cluster() && {
            let router = self.ctx.state_machine.router().read().await;
            matches!(
                router.get_queue(&queue),
                Some(axon_engine::QueueInstance::SingleConsumer { processor, .. })
                    if processor.storage_tier() == StorageTier::Memory
            )
        };

        if is_standalone_mem {
            let now_ms = current_time_ms();
            let router = self.ctx.state_machine.router().read().await;
            let _ = router.update_work_progress_concurrent(
                &queue,
                message_id,
                &consumer_id,
                progress,
                data.map(Bytes::from),
                None,
                now_ms,
            );
        } else {
            let cmd = MeshCommand::JobProgress {
                queue,
                message_id,
                consumer_id,
                progress,
                data,
            };

            let _ = self
                .ctx
                .multi_raft
                .write_or_forward_with_hint(cmd, Some(self.shard_hint))
                .await;
        }

        let cmd_ack = StandardFrame::new(
            StandardOpcode::CmdAck,
            correlation_id,
            Bytes::from(json::to_vec(&json::json!({ "status": "ok" })).unwrap_or_default()),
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
            let authorized = {
                let acls = self.ctx.state_machine.acls().read().await;
                self.check_acl_any(
                    &acls,
                    &[Permission::Consume, Permission::StateRead],
                    &raw_queue,
                    &queue,
                    None,
                )
            };
            if !authorized {
                let err = StandardFrame::new(
                    StandardOpcode::Error,
                    correlation_id,
                    Bytes::from("Unauthorized: fetch offset permission denied by ACL"),
                );
                let _ = control_tx.send(AxonFrame::Standard(err)).await;
                return;
            }
        }

        let records_opt = {
            let router = self.ctx.state_machine.router().read().await;
            if let Some(axon_engine::QueueInstance::MultiConsumer { processor, .. }) =
                router.get_queue(&queue)
            {
                Some(
                    processor
                        .fetch_partition_offset(partition, &group_id, offset, max_count)
                        .unwrap_or_default(),
                )
            } else {
                None
            }
        };

        if let Some(records) = records_opt {
            let resp_payload = axon_protocol::encode_fetch_records(records.iter().map(|r| {
                (
                    r.offset,
                    r.timestamp_ms,
                    r.key.as_deref(),
                    r.payload.as_ref(),
                )
            }));
            let fetch_resp =
                StandardFrame::new(StandardOpcode::FetchResp, correlation_id, resp_payload);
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
            let authorized = {
                let acls = self.ctx.state_machine.acls().read().await;
                self.check_acl_any(
                    &acls,
                    &[Permission::Acknowledge, Permission::Consume],
                    &raw_queue,
                    &queue,
                    None,
                )
            };
            if !authorized {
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
        let _ = self
            .ctx
            .multi_raft
            .write_or_forward_with_hint(cmd, Some(self.shard_hint))
            .await;

        let cmd_ack = StandardFrame::new(
            StandardOpcode::CmdAck,
            correlation_id,
            Bytes::from(json::to_vec(&json::json!({ "status": "ok" })).unwrap_or_default()),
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

        let is_super_admin = self.authenticated_aegis.is_none() && {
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
        let now_ms = current_time_ms();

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
                let scoped_dlq = dlq.map(|d| self.scoped_queue(&d));
                if !is_super_admin {
                    if self.authenticated_aegis.is_some()
                        && (scoped_name == "*"
                            || axon_engine::is_cross_tenant_aegis_queue(
                                &self.authenticated_tenant,
                                &scoped_name,
                            )
                            || scoped_dlq.as_deref().is_some_and(|d| {
                                d == "*"
                                    || axon_engine::is_cross_tenant_aegis_queue(
                                        &self.authenticated_tenant,
                                        d,
                                    )
                            }))
                    {
                        let err = StandardFrame::new(
                            StandardOpcode::Error,
                            correlation_id,
                            Bytes::from(
                                "Unauthorized: cross-tenant queue create denied by Aegis policy",
                            ),
                        );
                        let _ = control_tx.send(AxonFrame::Standard(err)).await;
                        return;
                    }
                    let authorized = {
                        let acls = self.ctx.state_machine.acls().read().await;
                        self.authorize_admin_any(
                            &acls,
                            &[
                                (Permission::QueueCreate, &scoped_name),
                                (Permission::TenantAdmin, "*"),
                            ],
                            now_ms,
                        )
                    };
                    if !authorized {
                        let err = StandardFrame::new(
                            StandardOpcode::Error,
                            correlation_id,
                            Bytes::from("Unauthorized: queue create permission denied"),
                        );
                        let _ = control_tx.send(AxonFrame::Standard(err)).await;
                        return;
                    }

                    let quota_res = {
                        let router = self.ctx.state_machine.router().read().await;
                        let current_count = router
                            .queue_names()
                            .filter(|q| q.starts_with(&format!("{}/", self.authenticated_tenant)))
                            .count();
                        let qm = self.ctx.state_machine.quotas().read().await;
                        qm.check_queue_limit(&self.authenticated_tenant, current_count)
                    };
                    if let Err(e) = quota_res {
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
                    dlq: scoped_dlq,
                    storage_tier,
                    partitions,
                }
            }
            AdminRequest::DeleteQueue { name } => {
                let scoped_name = self.scoped_queue(&name);
                if !is_super_admin {
                    if self.authenticated_aegis.is_some()
                        && (scoped_name == "*"
                            || axon_engine::is_cross_tenant_aegis_queue(
                                &self.authenticated_tenant,
                                &scoped_name,
                            ))
                    {
                        let err = StandardFrame::new(
                            StandardOpcode::Error,
                            correlation_id,
                            Bytes::from(
                                "Unauthorized: cross-tenant queue delete denied by Aegis policy",
                            ),
                        );
                        let _ = control_tx.send(AxonFrame::Standard(err)).await;
                        return;
                    }
                    let authorized = {
                        let acls = self.ctx.state_machine.acls().read().await;
                        self.authorize_admin_any(
                            &acls,
                            &[
                                (Permission::QueueDelete, &scoped_name),
                                (Permission::TenantAdmin, "*"),
                            ],
                            now_ms,
                        )
                    };
                    if !authorized {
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
                    if self.authenticated_aegis.is_some()
                        && (scoped_name == "*"
                            || axon_engine::is_cross_tenant_aegis_queue(
                                &self.authenticated_tenant,
                                &scoped_name,
                            ))
                    {
                        let err = StandardFrame::new(
                            StandardOpcode::Error,
                            correlation_id,
                            Bytes::from(
                                "Unauthorized: cross-tenant queue purge denied by Aegis policy",
                            ),
                        );
                        let _ = control_tx.send(AxonFrame::Standard(err)).await;
                        return;
                    }
                    let authorized = {
                        let acls = self.ctx.state_machine.acls().read().await;
                        self.authorize_admin_any(
                            &acls,
                            &[
                                (Permission::QueuePurge, &scoped_name),
                                (Permission::QueueDelete, &scoped_name),
                                (Permission::TenantAdmin, "*"),
                            ],
                            now_ms,
                        )
                    };
                    if !authorized {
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
                    if self.authenticated_aegis.is_some()
                        && (scoped_dlq == "*"
                            || scoped_target == "*"
                            || axon_engine::is_cross_tenant_aegis_queue(
                                &self.authenticated_tenant,
                                &scoped_dlq,
                            )
                            || axon_engine::is_cross_tenant_aegis_queue(
                                &self.authenticated_tenant,
                                &scoped_target,
                            ))
                    {
                        let err = StandardFrame::new(
                            StandardOpcode::Error,
                            correlation_id,
                            Bytes::from(
                                "Unauthorized: cross-tenant dlq replay denied by Aegis policy",
                            ),
                        );
                        let _ = control_tx.send(AxonFrame::Standard(err)).await;
                        return;
                    }
                    let authorized = {
                        let acls = self.ctx.state_machine.acls().read().await;
                        if self.authorize_admin_any(
                            &acls,
                            &[(Permission::TenantAdmin, "*")],
                            now_ms,
                        ) {
                            true
                        } else {
                            self.authorize_admin_any(
                                &acls,
                                &[(Permission::DlqReplay, &scoped_dlq)],
                                now_ms,
                            ) && acls.authorize_any_with_aegis(
                                &self.authenticated_tenant,
                                &self.authenticated_roles,
                                self.authenticated_aegis.as_ref(),
                                &[Permission::Publish, Permission::DlqReplay],
                                &scoped_target,
                                None,
                                now_ms,
                            )
                        }
                    };
                    if !authorized {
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
                    let authorized = {
                        let acls = self.ctx.state_machine.acls().read().await;
                        acls.can_manage_identity_with_aegis(
                            &self.authenticated_tenant,
                            &self.authenticated_roles,
                            self.authenticated_aegis.as_ref(),
                            &tenant_id,
                            &role,
                            &permissions,
                            true,
                            now_ms,
                        )
                    };
                    if !authorized {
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
                    if self.authenticated_tenant != "*" && tenant_id != self.authenticated_tenant {
                        let err = StandardFrame::new(
                            StandardOpcode::Error,
                            correlation_id,
                            Bytes::from("Unauthorized: cannot delete ACL for another tenant"),
                        );
                        let _ = control_tx.send(AxonFrame::Standard(err)).await;
                        return;
                    }
                    let authorized = {
                        let acls = self.ctx.state_machine.acls().read().await;
                        self.authorize_admin_any(
                            &acls,
                            &[
                                (Permission::TenantAdmin, "*"),
                                (Permission::UserManage, "*"),
                            ],
                            now_ms,
                        )
                    };
                    if !authorized {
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
                environment,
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
                    let authorized = {
                        let acls = self.ctx.state_machine.acls().read().await;
                        acls.can_manage_identity_with_aegis(
                            &self.authenticated_tenant,
                            &self.authenticated_roles,
                            self.authenticated_aegis.as_ref(),
                            &effective_target_tenant,
                            &role,
                            &permissions,
                            false,
                            now_ms,
                        )
                    };
                    if !authorized {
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
                    environment,
                    tenant_id: effective_target_tenant,
                    role,
                    permissions,
                }
            }
            AdminRequest::RevokeApiKey {
                id_or_name,
                tenant_id,
            } => {
                let effective_tenant_filter = match self
                    .resolve_user_manage_tenant_filter(
                        is_super_admin,
                        tenant_id,
                        now_ms,
                        "Unauthorized: cannot revoke API key for another tenant",
                    )
                    .await
                {
                    Ok(filter) => filter,
                    Err(msg) => {
                        let err = StandardFrame::new(
                            StandardOpcode::Error,
                            correlation_id,
                            Bytes::from(msg),
                        );
                        let _ = control_tx.send(AxonFrame::Standard(err)).await;
                        return;
                    }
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
                    let authorized = {
                        let acls = self.ctx.state_machine.acls().read().await;
                        acls.can_manage_identity_with_aegis(
                            &self.authenticated_tenant,
                            &self.authenticated_roles,
                            self.authenticated_aegis.as_ref(),
                            &effective_target_tenant,
                            &role,
                            &permissions,
                            false,
                            now_ms,
                        )
                    };
                    if !authorized {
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
                let effective_tenant_filter = match self
                    .resolve_user_manage_tenant_filter(
                        is_super_admin,
                        tenant_id,
                        now_ms,
                        "Unauthorized: cannot remove user from another tenant",
                    )
                    .await
                {
                    Ok(filter) => filter,
                    Err(msg) => {
                        let err = StandardFrame::new(
                            StandardOpcode::Error,
                            correlation_id,
                            Bytes::from(msg),
                        );
                        let _ = control_tx.send(AxonFrame::Standard(err)).await;
                        return;
                    }
                };
                AdminRequest::RemoveUser {
                    name,
                    tenant_id: effective_tenant_filter,
                }
            }
            AdminRequest::ClusterStatus => {
                if !is_super_admin {
                    let authorized = {
                        let acls = self.ctx.state_machine.acls().read().await;
                        self.authorize_admin_any(
                            &acls,
                            &[(Permission::TenantAdmin, "*"), (Permission::StateRead, "*")],
                            now_ms,
                        )
                    };
                    if !authorized {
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
                    let aegis_admin =
                        if self.authenticated_aegis.is_some() && self.authenticated_tenant == "*" {
                            let acls = self.ctx.state_machine.acls().read().await;
                            self.authorize_admin_any(&acls, &[(Permission::Admin, "*")], now_ms)
                        } else {
                            false
                        };
                    if !aegis_admin {
                        let err = StandardFrame::new(
                            StandardOpcode::Error,
                            correlation_id,
                            Bytes::from("Unauthorized: admin permission required"),
                        );
                        let _ = control_tx.send(AxonFrame::Standard(err)).await;
                        return;
                    }
                }
                admin_req
            }
        };

        self.known_non_pubsub_queues.clear();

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
}

fn server_push_to_frame(
    push: ServerPush,
    subs: &std::sync::RwLock<Vec<(String, String)>>,
) -> Option<AxonFrame> {
    match push {
        ServerPush::PubSub {
            queue,
            topic,
            message_id: _,
            payload,
            retain,
        } => {
            let matched = {
                let guard = subs.read().unwrap_or_else(|e| e.into_inner());
                guard.iter().any(|(sub_q, sub_pat)| {
                    sub_q == queue.as_ref() && matches_topic(sub_pat, &topic)
                })
            };
            if matched {
                let deliver_payload = encode_pubsub_deliver(&queue, &topic, &payload);
                let mut flags = FrameFlags::default();
                if retain {
                    flags.retain = true;
                }
                Some(AxonFrame::Standard(
                    StandardFrame::new(StandardOpcode::Deliver, 0, deliver_payload)
                        .with_flags(flags),
                ))
            } else {
                None
            }
        }
        ServerPush::WorkQueueDeliver {
            queue,
            message_id,
            payload,
            attempts: _,
        } => {
            let deliver_payload = encode_work_deliver(&queue, message_id, &payload);
            Some(AxonFrame::Standard(StandardFrame::new(
                StandardOpcode::Deliver,
                0,
                deliver_payload,
            )))
        }
        ServerPush::StreamAvailable { .. } | ServerPush::WorkQueueAvailable { .. } => None,
    }
}

fn build_publish_batch_response_frame(
    correlation_id: u32,
    write_res: Result<MeshResponse, String>,
) -> Option<AxonFrame> {
    match write_res {
        Ok(MeshResponse::BatchPublished { count }) => {
            let resp_flags = FrameFlags {
                batch: true,
                ..Default::default()
            };
            let pub_ack = StandardFrame::new(
                StandardOpcode::PubAck,
                correlation_id,
                encode_fast_batch_puback(count as usize),
            )
            .with_flags(resp_flags);
            Some(AxonFrame::Standard(pub_ack))
        }
        Ok(MeshResponse::Error(err)) => Some(AxonFrame::Standard(StandardFrame::new(
            StandardOpcode::Error,
            correlation_id,
            Bytes::from(err),
        ))),
        Err(err) => Some(AxonFrame::Standard(StandardFrame::new(
            StandardOpcode::Error,
            correlation_id,
            Bytes::from(format!("Raft publish error: {}", err)),
        ))),
        _ => None,
    }
}

fn build_publish_response_frame(
    correlation_id: u32,
    deliver_at_ms: Option<u64>,
    now_ms: u64,
    queue: String,
    multi_raft: &Arc<MultiRaftNode>,
    write_res: Result<MeshResponse, String>,
) -> Option<AxonFrame> {
    match write_res {
        Ok(MeshResponse::Published {
            offset,
            deduplicated,
            partition,
        }) => {
            if !deduplicated
                && let Some(target_time) = deliver_at_ms
                && target_time > now_ms
            {
                let delay_dur =
                    Duration::from_millis(target_time.saturating_sub(now_ms).saturating_add(2));
                let mr_clone = Arc::clone(multi_raft);
                let q_name = queue;
                spawn(async move {
                    sleep(delay_dur).await;
                    let promo_now = current_time_ms().max(target_time);
                    let _ = mr_clone
                        .write_or_forward(MeshCommand::PromoteDelayed {
                            queue: q_name,
                            now_ms: promo_now,
                        })
                        .await;
                });
            }

            let pub_ack = StandardFrame::new(
                StandardOpcode::PubAck,
                correlation_id,
                encode_fast_puback(offset, partition, deduplicated),
            );
            Some(AxonFrame::Standard(pub_ack))
        }
        Ok(MeshResponse::Ok) => Some(AxonFrame::Standard(StandardFrame::new(
            StandardOpcode::PubAck,
            correlation_id,
            Bytes::from_static(br#"{"status":"ok"}"#),
        ))),
        Ok(MeshResponse::Error(err)) => Some(AxonFrame::Standard(StandardFrame::new(
            StandardOpcode::Error,
            correlation_id,
            Bytes::from(format!("Publish rejected: {}", err)),
        ))),
        Err(err) => Some(AxonFrame::Standard(StandardFrame::new(
            StandardOpcode::Error,
            correlation_id,
            Bytes::from(format!("Publish Raft error: {}", err)),
        ))),
        _ => None,
    }
}

#[inline]
fn encode_fast_puback(offset: u64, partition: usize, deduplicated: bool) -> Bytes {
    let mut s = String::with_capacity(80);
    let _ = write!(
        s,
        r#"{{"status":"ok","offset":{},"partition":{},"deduplicated":{}}}"#,
        offset, partition, deduplicated
    );
    Bytes::from(s.into_bytes())
}

#[inline]
fn encode_fast_batch_puback(count: usize) -> Bytes {
    let mut s = String::with_capacity(64);
    let _ = write!(s, r#"{{"status":"ok","batch":true,"count":{}}}"#, count);
    Bytes::from(s.into_bytes())
}

fn current_time_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_millis() as u64
}

// Payload Parsers & Encoders

enum ParsedAuthCredentials {
    Token(String),
    ApiKeySignature {
        key_id: String,
        timestamp: u64,
        nonce: String,
        signature: String,
    },
    Invalid(String),
}

struct ParsedAuthFrame {
    credentials: ParsedAuthCredentials,
    grace_ms: u64,
    resume_token: Option<String>,
    subject: Option<String>,
    tenant: Option<String>,
}

fn parse_auth_payload(payload: &[u8], default_grace_ms: u64) -> ParsedAuthFrame {
    if payload.starts_with(b"{")
        && let Ok(val) = json::from_slice::<json::Value>(payload)
    {
        let grace_ms = val["grace_ms"].as_u64().unwrap_or(default_grace_ms);
        let resume_token = val["resume_token"].as_str().map(|s| s.to_string());
        let subject = val["subject"].as_str().map(|s| s.to_string());
        let tenant = val["tenant"]
            .as_str()
            .or_else(|| val["tenant_id"].as_str())
            .map(|s| s.to_string());

        if let Some(key_id) = val["key_id"].as_str() {
            let credentials = match (
                val["timestamp"].as_u64(),
                val["nonce"].as_str(),
                val["signature"].as_str(),
            ) {
                (Some(timestamp), Some(nonce), Some(signature)) => {
                    ParsedAuthCredentials::ApiKeySignature {
                        key_id: key_id.to_string(),
                        timestamp,
                        nonce: nonce.to_string(),
                        signature: signature.to_string(),
                    }
                }
                _ => ParsedAuthCredentials::Invalid(
                    "Missing timestamp, nonce, or signature for API key challenge".to_string(),
                ),
            };
            return ParsedAuthFrame {
                credentials,
                grace_ms,
                resume_token,
                subject,
                tenant,
            };
        }

        if let Some(token) = val["token"].as_str() {
            return ParsedAuthFrame {
                credentials: ParsedAuthCredentials::Token(token.to_string()),
                grace_ms,
                resume_token,
                subject,
                tenant,
            };
        }
    }

    // Binary / plain string fallback
    let s = String::from_utf8_lossy(payload).trim().to_string();
    ParsedAuthFrame {
        credentials: ParsedAuthCredentials::Token(s),
        grace_ms: default_grace_ms,
        resume_token: None,
        subject: None,
        tenant: None,
    }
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
            json::Value::Bytes(b) => b.to_vec(),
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
                json::Value::Bytes(b) => b.to_vec(),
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

fn parse_subscribe_payload(payload: &[u8]) -> Option<(String, String, u32)> {
    if payload.starts_with(b"{")
        && let Ok(val) = json::from_slice::<json::Value>(payload)
        && let Some(queue) = val["queue"].as_str()
    {
        let pattern = val["pattern"].as_str().unwrap_or_default().to_string();
        let prefetch = val["prefetch"]
            .as_u64()
            .map(|n| (n as u32).clamp(1, MAX_WORK_PREFETCH))
            .unwrap_or(DEFAULT_WORK_PREFETCH);
        return Some((queue.to_string(), pattern, prefetch));
    }

    // Binary format: [queue_len: u16 BE][queue][pattern_len: u16 BE][pattern][optional prefetch: u32 BE]
    if payload.len() >= 4 {
        let q_len = u16::from_be_bytes([payload[0], payload[1]]) as usize;
        if payload.len() >= 2 + q_len + 2 {
            let queue = std::str::from_utf8(&payload[2..2 + q_len]).ok()?;
            let p_start = 2 + q_len;
            let p_len = u16::from_be_bytes([payload[p_start], payload[p_start + 1]]) as usize;
            let end_pat = p_start + 2 + p_len;
            if payload.len() >= end_pat {
                let pattern = std::str::from_utf8(&payload[p_start + 2..end_pat]).ok()?;
                let prefetch = if payload.len() >= end_pat + 4 {
                    u32::from_be_bytes(payload[end_pat..end_pat + 4].try_into().ok()?)
                        .clamp(1, MAX_WORK_PREFETCH)
                } else {
                    DEFAULT_WORK_PREFETCH
                };
                return Some((queue.to_string(), pattern.to_string(), prefetch));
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
    Some((q, pat, DEFAULT_WORK_PREFETCH))
}

fn parse_ack_payload(flags: FrameFlags, payload: &[u8]) -> Option<(String, Vec<u64>)> {
    if payload.starts_with(b"{")
        && let Ok(val) = json::from_slice::<json::Value>(payload)
        && let Some(queue) = val["queue"].as_str()
    {
        if let Some(arr) = val["message_ids"].as_array() {
            let ids: Vec<u64> = arr.iter().filter_map(|v| v.as_u64()).collect();
            if !ids.is_empty() {
                return Some((queue.to_string(), ids));
            }
        }
        if let Some(message_id) = val["message_id"].as_u64() {
            return Some((queue.to_string(), vec![message_id]));
        }
        return None;
    }

    // Batch binary format (flags.batch == true): [queue_len: u16 BE][queue][count: u32 BE][message_id: u64 BE]*
    if flags.batch {
        if payload.len() < 6 {
            return None;
        }
        let q_len = u16::from_be_bytes([payload[0], payload[1]]) as usize;
        if payload.len() < 2 + q_len + 4 {
            return None;
        }
        let queue = std::str::from_utf8(&payload[2..2 + q_len]).ok()?;
        let c_start = 2 + q_len;
        let count = u32::from_be_bytes(payload[c_start..c_start + 4].try_into().ok()?) as usize;
        let ids_start = c_start + 4;
        if count == 0 || payload.len() < ids_start + count.saturating_mul(8) {
            return None;
        }
        let mut ids = Vec::with_capacity(count.min(65_536));
        for i in 0..count {
            let off = ids_start + i * 8;
            let id = u64::from_be_bytes(payload[off..off + 8].try_into().ok()?);
            ids.push(id);
        }
        return Some((queue.to_string(), ids));
    }

    // Single binary format: [queue_len: u16 BE][queue][message_id: u64 BE]
    if payload.len() >= 10 {
        let q_len = u16::from_be_bytes([payload[0], payload[1]]) as usize;
        if payload.len() >= 2 + q_len + 8 {
            let queue = std::str::from_utf8(&payload[2..2 + q_len]).ok()?;
            let m_start = 2 + q_len;
            let msg_id = u64::from_be_bytes(payload[m_start..m_start + 8].try_into().ok()?);
            return Some((queue.to_string(), vec![msg_id]));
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

fn parse_fetch_offset_payload(payload: &[u8]) -> Option<(String, String, u64, usize, usize)> {
    axon_protocol::decode_fetch_offset_request(payload)
        .ok()
        .map(|req| {
            (
                req.queue,
                req.group_id,
                req.offset,
                req.max_count as usize,
                req.partition as usize,
            )
        })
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
