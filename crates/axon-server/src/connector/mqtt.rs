use std::collections::HashSet;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU16, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use axon_protocol::bytes::{Bytes, BytesMut};
use axon_protocol::codec::{AsyncStream, Decoder, Encoder, Framed};
use axon_protocol::sync::CancellationToken;
use webergency_stack_core::net::{
    MqttConnAck, MqttPacket, MqttProperties, MqttPubAck, MqttPublish, MqttQoS, MqttSubAck,
    MqttUnsubAck, MqttVersion, TopicAliasTable,
};
use webergency_stack_core::rt::{mpsc, oneshot, select, spawn};
use webergency_stack_core::security::auth::{AegisVerifier, VerifiedAegisToken};

use axon_engine::Permission;
use axon_engine::processor::pubsub::matches_topic;
use axon_mesh::dispatch::ServerPush;
use axon_mesh::types::{MeshCommand, MeshResponse};

use crate::connector::connection::ConnectionContext;

const MAX_MQTT_IN_FLIGHT: usize = 256;

enum MqttPipeSlot {
    Ready((MqttPacket, MqttVersion)),
    InFlight(oneshot::Receiver<(MqttPacket, MqttVersion)>),
    Barrier(oneshot::Sender<()>),
}

struct StagedMqttOp {
    pid: u16,
    pkt_ver: MqttVersion,
    cmd: MeshCommand,
    tx: oneshot::Sender<(MqttPacket, MqttVersion)>,
}

#[inline]
fn flush_staged_mqtt_ops(
    staged_ops: &mut Vec<StagedMqttOp>,
    op_tx: &mpsc::Sender<Vec<StagedMqttOp>>,
) {
    if staged_ops.is_empty() {
        return;
    }
    let batch = std::mem::replace(staged_ops, Vec::with_capacity(MAX_MQTT_IN_FLIGHT));
    let _ = op_tx.try_send(batch);
}

async fn drain_mqtt_pipeline(
    staged_ops: &mut Vec<StagedMqttOp>,
    op_tx: &mpsc::Sender<Vec<StagedMqttOp>>,
    in_flight_dispatched: &mut usize,
    pipe_tx: &mpsc::Sender<MqttPipeSlot>,
) {
    flush_staged_mqtt_ops(staged_ops, op_tx);
    if *in_flight_dispatched == 0 {
        return;
    }
    let (btx, brx) = oneshot::channel();
    if pipe_tx.send(MqttPipeSlot::Barrier(btx)).await.is_ok() {
        let _ = brx.await;
    }
    *in_flight_dispatched = 0;
}

/// Codec for OASIS MQTT v3.1.1 and v5.0 packets backed by `webergency_stack_core::net::wire::mqtt`.
#[derive(Debug, Clone)]
pub struct MqttCodec {
    version: MqttVersion,
    max_frame_size: usize,
}

impl MqttCodec {
    pub fn new(max_frame_size: usize) -> Self {
        Self {
            version: MqttVersion::V5,
            max_frame_size,
        }
    }

    pub fn version(&self) -> MqttVersion {
        self.version
    }
}

impl Decoder for MqttCodec {
    type Item = (MqttPacket, MqttVersion);
    type Error = io::Error;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        if src.len() > self.max_frame_size {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "MQTT frame exceeds max_frame_size",
            ));
        }

        match MqttPacket::decode_frame(src, self.version) {
            Ok(Some((pkt, consumed, effective_ver))) => {
                self.version = effective_ver;
                let _ = src.split_to(consumed);
                Ok(Some((pkt, self.version)))
            }
            Ok(None) => Ok(None),
            Err(e) => Err(io::Error::new(io::ErrorKind::InvalidData, e.to_string())),
        }
    }
}

impl Encoder<(MqttPacket, MqttVersion)> for MqttCodec {
    type Error = io::Error;

    fn encode(
        &mut self,
        item: (MqttPacket, MqttVersion),
        dst: &mut BytesMut,
    ) -> Result<(), Self::Error> {
        let encoded = item.0.encode(item.1);
        dst.extend_from_slice(&encoded);
        Ok(())
    }
}

fn resolve_queue_and_topic<'a>(
    raw_topic: &'a str,
    explicit_queue: Option<&'a str>,
    default_queue: &'a str,
) -> (&'a str, &'a str) {
    if let Some(q) = explicit_queue {
        return (q, raw_topic);
    }
    if let Some((q, t)) = raw_topic.split_once(':')
        && !q.is_empty()
        && !t.is_empty()
    {
        return (q, t);
    }
    (default_queue, raw_topic)
}

fn current_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[inline]
fn mqtt_version_to_u8(ver: MqttVersion) -> u8 {
    match ver {
        MqttVersion::V311 => 4,
        MqttVersion::V5 => 5,
    }
}

#[inline]
fn u8_to_mqtt_version(raw: u8) -> MqttVersion {
    if raw == 4 {
        MqttVersion::V311
    } else {
        MqttVersion::V5
    }
}

#[inline]
fn alloc_mqtt_packet_id(seq: &AtomicU16) -> u16 {
    loop {
        let cur = seq.load(Ordering::Relaxed);
        let next = cur.wrapping_add(1).max(1);
        if seq
            .compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            return cur.max(1);
        }
    }
}

fn server_push_to_mqtt(
    push: ServerPush,
    subs: &std::sync::RwLock<Vec<(String, String, u8)>>,
    ver_atom: &AtomicU8,
    pkt_id_seq: &AtomicU16,
) -> Option<(MqttPacket, MqttVersion)> {
    match push {
        ServerPush::PubSub {
            queue,
            topic,
            message_id: _,
            payload,
            retain,
        } => {
            let matched_qos = {
                let guard = subs.read().unwrap_or_else(|e| e.into_inner());
                let mut best: Option<u8> = None;
                for (sub_q, pattern, qos) in guard.iter() {
                    if sub_q == queue.as_ref() && matches_topic(pattern, &topic) {
                        best = Some(best.map_or(*qos, |prev| prev.max(*qos)));
                    }
                }
                best
            };

            let qos_val = matched_qos?;
            let qos = MqttQoS::from_u8(qos_val).unwrap_or(MqttQoS::AtMostOnce);
            let pid = if qos != MqttQoS::AtMostOnce {
                Some(alloc_mqtt_packet_id(pkt_id_seq))
            } else {
                None
            };
            let ver = u8_to_mqtt_version(ver_atom.load(Ordering::Acquire));
            let out_pkt = MqttPacket::Publish(MqttPublish {
                dup: false,
                qos,
                retain,
                topic: topic.to_string(),
                packet_id: pid,
                properties: MqttProperties::default(),
                payload: payload.to_vec(),
            });
            Some((out_pkt, ver))
        }
        _ => None,
    }
}

async fn ensure_mqtt_queue_exists(
    ctx: &ConnectionContext,
    scoped_q: &str,
    default_queue: &str,
    default_queue_ready: &AtomicBool,
    known_queues: &mut HashSet<String>,
) {
    if (scoped_q == default_queue && default_queue_ready.load(Ordering::Acquire))
        || known_queues.contains(scoped_q)
    {
        return;
    }

    let router_exists = ctx
        .state_machine
        .router()
        .read()
        .await
        .get_queue(scoped_q)
        .is_some();

    if !router_exists {
        let upsert = MeshCommand::UpsertQueue {
            name: scoped_q.to_string(),
            queue_type: "pubsub".to_string(),
            max_messages: 10_000,
            max_bytes: 64 * 1024 * 1024,
            overflow_policy: "drop-oldest".to_string(),
            dlq: None,
            partitions: None,
        };
        let _ = ctx.multi_raft.write_or_forward(upsert).await;
    }

    known_queues.insert(scoped_q.to_string());
    if scoped_q == default_queue {
        default_queue_ready.store(true, Ordering::Release);
    }
}

/// Runs an MQTT v3.1.1 / v5.0 client session over any async stream (`TcpStream` or `AsyncTlsStream`).
pub async fn run_mqtt_stream<S>(
    stream: S,
    ctx: ConnectionContext,
    default_queue: String,
    max_frame_size: usize,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
where
    S: AsyncStream,
{
    let initial_ready = ctx
        .state_machine
        .router()
        .read()
        .await
        .get_queue(&default_queue)
        .is_some();
    let ready_flag = Arc::new(AtomicBool::new(initial_ready));
    run_mqtt_stream_cached(stream, ctx, default_queue, ready_flag, max_frame_size).await
}

/// Runs an MQTT v3.1.1 / v5.0 client session with listener-shared `default_queue_ready` caching,
/// sharded `SessionDispatcher` push delivery, and 64-frame socket write coalescing.
pub async fn run_mqtt_stream_cached<S>(
    stream: S,
    ctx: ConnectionContext,
    default_queue: String,
    default_queue_ready: Arc<AtomicBool>,
    max_frame_size: usize,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
where
    S: AsyncStream,
{
    let framed = Framed::new(stream, MqttCodec::new(max_frame_size));
    let (mut sink, mut stream_rx) = framed.try_split()?;

    let conn_id = ctx.state_machine.dispatcher().alloc_conn_id();
    let shard_hint = ctx.conn_seq.fetch_add(1, Ordering::Relaxed) as usize;
    let (out_tx, mut out_rx) = mpsc::channel::<(MqttPacket, MqttVersion)>(1024);
    let (push_tx, mut push_rx) = mpsc::channel::<ServerPush>(4096);
    let (mqtt_pipe_tx, mut mqtt_pipe_rx) = mpsc::channel::<MqttPipeSlot>(MAX_MQTT_IN_FLIGHT * 2);
    let pipe_out_tx = out_tx.clone();
    let mqtt_pipe_handle = spawn(async move {
        while let Some(slot) = mqtt_pipe_rx.recv().await {
            match slot {
                MqttPipeSlot::Ready(pkt) => {
                    if pipe_out_tx.send(pkt).await.is_err() {
                        break;
                    }
                }
                MqttPipeSlot::InFlight(rx) => {
                    if let Ok(pkt) = rx.await
                        && pipe_out_tx.send(pkt).await.is_err()
                    {
                        break;
                    }
                }
                MqttPipeSlot::Barrier(done) => {
                    let _ = done.send(());
                }
            }
        }
    });
    let (mqtt_op_tx, mut mqtt_op_rx) = mpsc::channel::<Vec<StagedMqttOp>>(MAX_MQTT_IN_FLIGHT * 8);
    let driver_multi_raft = ctx.multi_raft.clone();
    let mqtt_op_driver = spawn(async move {
        while let Some(mut ops) = mqtt_op_rx.recv().await {
            while ops.len() < MAX_MQTT_IN_FLIGHT * 2
                && let Some(more) = mqtt_op_rx.try_recv()
            {
                ops.extend(more);
            }
            let mut cmds = Vec::with_capacity(ops.len());
            let mut metas = Vec::with_capacity(ops.len());
            for op in ops {
                cmds.push(op.cmd);
                metas.push((op.pid, op.pkt_ver, op.tx));
            }
            let batch_res = driver_multi_raft
                .write_batch_or_forward_with_hint(cmds, Some(shard_hint))
                .await;
            match batch_res {
                Ok(resps) => {
                    for ((pid, pkt_ver, tx), resp) in metas.into_iter().zip(resps) {
                        let reason_code =
                            if matches!(resp, MeshResponse::Published { .. } | MeshResponse::Ok) {
                                0x00
                            } else {
                                0x80
                            };
                        let puback = MqttPacket::PubAck(MqttPubAck {
                            packet_id: pid,
                            reason_code,
                        });
                        let _ = tx.send((puback, pkt_ver));
                    }
                }
                Err(_) => {
                    for (pid, pkt_ver, tx) in metas {
                        let puback = MqttPacket::PubAck(MqttPubAck {
                            packet_id: pid,
                            reason_code: 0x80,
                        });
                        let _ = tx.send((puback, pkt_ver));
                    }
                }
            }
        }
    });
    let shared_subs: Arc<std::sync::RwLock<Vec<(String, String, u8)>>> =
        Arc::new(std::sync::RwLock::new(Vec::new()));
    let negotiated_version = Arc::new(AtomicU8::new(mqtt_version_to_u8(MqttVersion::V5)));
    let next_out_packet_id = Arc::new(AtomicU16::new(1));
    let active_aegis: Arc<std::sync::RwLock<Option<VerifiedAegisToken>>> =
        Arc::new(std::sync::RwLock::new(None));
    let conn_cancel = CancellationToken::new();

    let writer_subs = shared_subs.clone();
    let writer_ver = negotiated_version.clone();
    let writer_pkt_id = next_out_packet_id.clone();
    let writer_aegis = active_aegis.clone();
    let writer_verifier = ctx.auth_provider.aegis_verifier().clone();
    let writer_cancel = conn_cancel.clone();

    let is_writer_aegis_active = |state: &Arc<std::sync::RwLock<Option<VerifiedAegisToken>>>,
                                  verifier: &Arc<AegisVerifier>|
     -> bool {
        state
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .is_none_or(|tok| verifier.is_verified_token_active(tok, current_time_ms()))
    };

    // Dedicated MQTT coalescing writer task (up to 64 packets per flush)
    let writer_handle = spawn(async move {
        enum MqttOutbound {
            Cancel,
            Direct(Option<(MqttPacket, MqttVersion)>),
            Push(Option<ServerPush>),
        }
        'writer: loop {
            let item = select! {
                _ = writer_cancel.cancelled() => MqttOutbound::Cancel,
                d = out_rx.recv() => MqttOutbound::Direct(d),
                p = push_rx.recv() => MqttOutbound::Push(p),
            };
            match item {
                MqttOutbound::Cancel => break 'writer,
                MqttOutbound::Direct(Some(pkt)) => {
                    if sink.feed(pkt).await.is_err() {
                        break 'writer;
                    }
                    for _ in 0..(MAX_MQTT_IN_FLIGHT - 1) {
                        if let Some(next_direct) = out_rx.try_recv() {
                            if sink.feed(next_direct).await.is_err() {
                                break 'writer;
                            }
                        } else if let Some(next_push) = push_rx.try_recv() {
                            if !is_writer_aegis_active(&writer_aegis, &writer_verifier) {
                                writer_cancel.cancel();
                                break 'writer;
                            }
                            if let Some(mp) = server_push_to_mqtt(
                                next_push,
                                &writer_subs,
                                &writer_ver,
                                &writer_pkt_id,
                            ) && sink.feed(mp).await.is_err()
                            {
                                break 'writer;
                            }
                        } else {
                            break;
                        }
                    }
                    if sink.flush::<(MqttPacket, MqttVersion)>().await.is_err() {
                        break 'writer;
                    }
                }
                MqttOutbound::Push(Some(push)) => {
                    if !is_writer_aegis_active(&writer_aegis, &writer_verifier) {
                        writer_cancel.cancel();
                        break 'writer;
                    }
                    let mut fed = false;
                    if let Some(mp) =
                        server_push_to_mqtt(push, &writer_subs, &writer_ver, &writer_pkt_id)
                    {
                        if sink.feed(mp).await.is_err() {
                            break 'writer;
                        }
                        fed = true;
                    }
                    for _ in 0..63 {
                        if let Some(next_direct) = out_rx.try_recv() {
                            if sink.feed(next_direct).await.is_err() {
                                break 'writer;
                            }
                            fed = true;
                        } else if let Some(next_push) = push_rx.try_recv() {
                            if !is_writer_aegis_active(&writer_aegis, &writer_verifier) {
                                writer_cancel.cancel();
                                break 'writer;
                            }
                            if let Some(mp) = server_push_to_mqtt(
                                next_push,
                                &writer_subs,
                                &writer_ver,
                                &writer_pkt_id,
                            ) {
                                if sink.feed(mp).await.is_err() {
                                    break 'writer;
                                }
                                fed = true;
                            }
                        } else {
                            break;
                        }
                    }
                    if fed && sink.flush::<(MqttPacket, MqttVersion)>().await.is_err() {
                        break 'writer;
                    }
                }
                MqttOutbound::Direct(None) | MqttOutbound::Push(None) => {
                    let mut pending = false;
                    while let Some(d) = out_rx.try_recv() {
                        if sink.feed(d).await.is_err() {
                            break;
                        }
                        pending = true;
                    }
                    while let Some(p) = push_rx.try_recv() {
                        if !is_writer_aegis_active(&writer_aegis, &writer_verifier) {
                            writer_cancel.cancel();
                            break;
                        }
                        if let Some(mp) =
                            server_push_to_mqtt(p, &writer_subs, &writer_ver, &writer_pkt_id)
                        {
                            if sink.feed(mp).await.is_err() {
                                break;
                            }
                            pending = true;
                        }
                    }
                    if pending {
                        let _ = sink.flush::<(MqttPacket, MqttVersion)>().await;
                    }
                    break 'writer;
                }
            }
        }
    });

    let mut version = MqttVersion::V5;
    let mut client_id: Option<String> = None;
    let mut session_registered = false;
    let mut authenticated_tenant = "default".to_string();
    let mut authenticated_roles = vec!["admin".to_string()];
    let mut authenticated_aegis: Option<VerifiedAegisToken> = None;
    let mut grace_ms = 0u64;
    let mut topic_aliases = TopicAliasTable::new(64);
    let mut known_queues: HashSet<String> = HashSet::new();
    let mut in_flight_dispatched: usize = 0;
    let mut staged_mqtt_ops: Vec<StagedMqttOp> = Vec::new();

    // Pure inbound MQTT reader loop: drains ready buffered packets before flushing staged QoS 1 writes
    loop {
        if conn_cancel.is_cancelled() {
            break;
        }
        let frame_res = if staged_mqtt_ops.len() < MAX_MQTT_IN_FLIGHT {
            match stream_rx.try_next() {
                Ok(Some(item)) => Ok(item),
                Ok(None) => {
                    flush_staged_mqtt_ops(&mut staged_mqtt_ops, &mqtt_op_tx);
                    let next_item = select! {
                        _ = conn_cancel.cancelled() => None,
                        res = stream_rx.next() => res,
                    };
                    match next_item {
                        Some(res) => res,
                        None => break,
                    }
                }
                Err(e) => Err(e),
            }
        } else {
            flush_staged_mqtt_ops(&mut staged_mqtt_ops, &mqtt_op_tx);
            let next_item = select! {
                _ = conn_cancel.cancelled() => None,
                res = stream_rx.next() => res,
            };
            match next_item {
                Some(res) => res,
                None => break,
            }
        };
        let (pkt, pkt_ver) = match frame_res {
            Ok(v) => v,
            Err(_) => break,
        };
        if pkt_ver != version {
            version = pkt_ver;
            negotiated_version.store(mqtt_version_to_u8(version), Ordering::Release);
        }

        match pkt {
            MqttPacket::Connect(conn) => {
                drain_mqtt_pipeline(
                    &mut staged_mqtt_ops,
                    &mqtt_op_tx,
                    &mut in_flight_dispatched,
                    &mqtt_pipe_tx,
                )
                .await;

                if ctx.is_draining.load(Ordering::Relaxed) {
                    let ack = MqttPacket::ConnAck(MqttConnAck {
                        session_present: false,
                        reason_code: 0x89, // Server Busy
                        properties: MqttProperties::default(),
                    });
                    let _ = out_tx.send((ack, version)).await;
                    break;
                }

                // Authenticate if credentials are provided
                let token_candidate = conn
                    .password
                    .as_ref()
                    .and_then(|p| std::str::from_utf8(p).ok())
                    .or(conn.username.as_deref());

                if let Some(token) = token_candidate {
                    let resolved = match ctx
                        .auth_provider
                        .authenticate_token(token)
                        .or_else(|_| ctx.auth_provider.authenticate_jwt(token))
                    {
                        Ok(id) => Some(id),
                        Err(_) => ctx
                            .state_machine
                            .acls()
                            .read()
                            .await
                            .authenticate_dynamic(token, conn.username.as_deref()),
                    };
                    match resolved {
                        Some(identity) => {
                            authenticated_tenant = identity.tenant_id.clone();
                            authenticated_roles = identity.get_roles();
                            authenticated_aegis = identity.aegis.clone();
                            *active_aegis.write().unwrap_or_else(|e| e.into_inner()) =
                                authenticated_aegis.clone();
                        }
                        None => {
                            let ack = MqttPacket::ConnAck(MqttConnAck {
                                session_present: false,
                                reason_code: if version == MqttVersion::V5 {
                                    0x87
                                } else {
                                    0x05
                                },
                                properties: MqttProperties::default(),
                            });
                            let _ = out_tx.send((ack, version)).await;
                            break;
                        }
                    }
                }

                if session_registered && let Some(ref old_cid) = client_id {
                    ctx.state_machine
                        .dispatcher()
                        .unregister_session(old_cid, conn_id);
                    session_registered = false;
                }

                let cid = if conn.client_id.is_empty() {
                    format!("mqtt-auto-{}-{}", current_time_ms(), conn_id)
                } else {
                    conn.client_id.clone()
                };

                grace_ms = conn
                    .properties
                    .session_expiry_interval
                    .map(|secs| (secs as u64) * 1000)
                    .unwrap_or(if conn.clean_start {
                        0
                    } else {
                        ctx.default_grace_period_ms
                    });

                let reg_cmd = MeshCommand::RegisterSession {
                    session_id: cid.clone(),
                    requested_grace_ms: grace_ms,
                    max_grace_ms: ctx.max_grace_period_ms,
                };
                let _ = ctx
                    .multi_raft
                    .write_or_forward_with_hint(reg_cmd, Some(shard_hint))
                    .await;

                let mut ack_props = MqttProperties::default();
                if version == MqttVersion::V5 {
                    ack_props.topic_alias_maximum = Some(64);
                    if conn.client_id.is_empty() {
                        ack_props.assigned_client_identifier = Some(cid.clone());
                    }
                }

                client_id = Some(cid);

                let ack = MqttPacket::ConnAck(MqttConnAck {
                    session_present: false,
                    reason_code: 0x00,
                    properties: ack_props,
                });
                if out_tx.send((ack, version)).await.is_err() {
                    break;
                }
            }

            MqttPacket::Publish(pub_pkt) => {
                if client_id.is_none() {
                    break;
                }

                // Resolve MQTT v5 topic alias
                let resolved_topic = if let Some(alias) = pub_pkt.properties.topic_alias {
                    if !pub_pkt.topic.is_empty() {
                        let _ = topic_aliases.register_remote(alias, pub_pkt.topic.clone());
                        pub_pkt.topic.clone()
                    } else if let Some(existing) = topic_aliases.resolve(alias) {
                        existing.to_string()
                    } else {
                        break;
                    }
                } else {
                    pub_pkt.topic.clone()
                };

                let explicit_q = pub_pkt.properties.get_user_property("queue");
                let (raw_q, topic_str) =
                    resolve_queue_and_topic(&resolved_topic, explicit_q, &default_queue);

                let scoped_q = if authenticated_tenant == "default"
                    || authenticated_tenant == "*"
                    || raw_q.contains('/')
                {
                    raw_q.to_string()
                } else {
                    format!("{}/{}", authenticated_tenant, raw_q)
                };

                // Verify ACL
                let allowed = {
                    let acl = ctx.state_machine.acls().read().await;
                    acl.authorize_with_aegis(
                        &authenticated_tenant,
                        &authenticated_roles,
                        authenticated_aegis.as_ref(),
                        Permission::Publish,
                        &scoped_q,
                        Some(topic_str),
                        current_time_ms(),
                    )
                };
                if !allowed {
                    if let Some(pid) = pub_pkt.packet_id {
                        let nack = MqttPacket::PubAck(MqttPubAck {
                            packet_id: pid,
                            reason_code: 0x87, // Not Authorized
                        });
                        if mqtt_pipe_tx
                            .send(MqttPipeSlot::Ready((nack, version)))
                            .await
                            .is_ok()
                        {
                            in_flight_dispatched += 1;
                        } else {
                            break;
                        }
                    }
                    continue;
                }

                // Ensure target PubSub queue exists (O(1) atomic/local hit after first check)
                ensure_mqtt_queue_exists(
                    &ctx,
                    &scoped_q,
                    &default_queue,
                    &default_queue_ready,
                    &mut known_queues,
                )
                .await;

                // Fast path: QoS 0 !retain ephemeral PubSub (zero Raft log, zero WAL sync_data)
                if pub_pkt.qos == MqttQoS::AtMostOnce
                    && !pub_pkt.retain
                    && !ctx.state_machine.has_disconnected_grace_sessions()
                {
                    let payload_bytes = Bytes::from(pub_pkt.payload);
                    match ctx
                        .state_machine
                        .publish_pubsub_ephemeral(
                            ctx.node_id,
                            &scoped_q,
                            topic_str,
                            payload_bytes.clone(),
                            &ctx.network_hub,
                            &ctx.peers,
                        )
                        .await
                    {
                        Ok(_) => continue,
                        Err(axon_engine::QueueRouterError::QueueNotFound(_)) => {
                            if scoped_q == default_queue {
                                default_queue_ready.store(false, Ordering::Release);
                            }
                            known_queues.remove(&scoped_q);
                            ensure_mqtt_queue_exists(
                                &ctx,
                                &scoped_q,
                                &default_queue,
                                &default_queue_ready,
                                &mut known_queues,
                            )
                            .await;
                            let _ = ctx
                                .state_machine
                                .publish_pubsub_ephemeral(
                                    ctx.node_id,
                                    &scoped_q,
                                    topic_str,
                                    payload_bytes,
                                    &ctx.network_hub,
                                    &ctx.peers,
                                )
                                .await;
                            continue;
                        }
                        Err(_) => {
                            let cmd = MeshCommand::Publish {
                                queue: scoped_q,
                                topic: topic_str.to_string(),
                                payload: payload_bytes.to_vec(),
                                retain: false,
                                deliver_at_ms: None,
                                job_id: None,
                                priority: None,
                                partition: None,
                                repeat_every_ms: None,
                                now_ms: current_time_ms(),
                            };
                            let _ = ctx
                                .multi_raft
                                .write_or_forward_with_hint(cmd, Some(shard_hint))
                                .await;
                            continue;
                        }
                    }
                }

                // Durable Raft path (QoS 1+, retain=true, or disconnected grace sessions active)
                let cmd = MeshCommand::Publish {
                    queue: scoped_q,
                    topic: topic_str.to_string(),
                    payload: pub_pkt.payload,
                    retain: pub_pkt.retain,
                    deliver_at_ms: None,
                    job_id: None,
                    priority: None,
                    partition: None,
                    repeat_every_ms: None,
                    now_ms: current_time_ms(),
                };

                if pub_pkt.qos != MqttQoS::AtMostOnce
                    && let Some(pid) = pub_pkt.packet_id
                {
                    let (tx, rx) = oneshot::channel();
                    if mqtt_pipe_tx.send(MqttPipeSlot::InFlight(rx)).await.is_err() {
                        break;
                    }
                    in_flight_dispatched += 1;
                    staged_mqtt_ops.push(StagedMqttOp {
                        pid,
                        pkt_ver: version,
                        cmd,
                        tx,
                    });
                    if staged_mqtt_ops.len() >= MAX_MQTT_IN_FLIGHT {
                        flush_staged_mqtt_ops(&mut staged_mqtt_ops, &mqtt_op_tx);
                    }
                } else {
                    let _ = ctx
                        .multi_raft
                        .write_or_forward_with_hint(cmd, Some(shard_hint))
                        .await;
                }
            }

            MqttPacket::Subscribe(sub_pkt) => {
                drain_mqtt_pipeline(
                    &mut staged_mqtt_ops,
                    &mqtt_op_tx,
                    &mut in_flight_dispatched,
                    &mqtt_pipe_tx,
                )
                .await;

                let Some(ref cid) = client_id else {
                    break;
                };

                if !session_registered {
                    ctx.state_machine
                        .dispatcher()
                        .register_session(cid, conn_id, push_tx.clone());
                    session_registered = true;
                }

                let explicit_q = sub_pkt.properties.get_user_property("queue");
                let mut return_codes = Vec::with_capacity(sub_pkt.subscriptions.len());
                let mut retained_to_deliver = Vec::new();

                for sub in &sub_pkt.subscriptions {
                    let (raw_q, pattern) =
                        resolve_queue_and_topic(&sub.topic_filter, explicit_q, &default_queue);
                    let scoped_q = if authenticated_tenant == "default"
                        || authenticated_tenant == "*"
                        || raw_q.contains('/')
                    {
                        raw_q.to_string()
                    } else {
                        format!("{}/{}", authenticated_tenant, raw_q)
                    };

                    let sub_allowed = {
                        let acl = ctx.state_machine.acls().read().await;
                        acl.authorize_with_aegis(
                            &authenticated_tenant,
                            &authenticated_roles,
                            authenticated_aegis.as_ref(),
                            Permission::Consume,
                            &scoped_q,
                            Some(pattern),
                            current_time_ms(),
                        )
                    };
                    if !sub_allowed {
                        return_codes.push(if version == MqttVersion::V5 {
                            0x87
                        } else {
                            0x80
                        });
                        continue;
                    }

                    ensure_mqtt_queue_exists(
                        &ctx,
                        &scoped_q,
                        &default_queue,
                        &default_queue_ready,
                        &mut known_queues,
                    )
                    .await;

                    {
                        let mut guard = shared_subs.write().unwrap_or_else(|e| e.into_inner());
                        if let Some(existing) = guard
                            .iter_mut()
                            .find(|(q, p, _)| q == &scoped_q && p == pattern)
                        {
                            existing.2 = sub.qos as u8;
                        } else {
                            guard.push((scoped_q.clone(), pattern.to_string(), sub.qos as u8));
                        }
                    }

                    let cmd = MeshCommand::Subscribe {
                        queue: scoped_q.clone(),
                        session_id: cid.clone(),
                        pattern: pattern.to_string(),
                    };
                    let _ = ctx
                        .multi_raft
                        .write_or_forward_with_hint(cmd, Some(shard_hint))
                        .await;
                    return_codes.push(sub.qos as u8);

                    // Collect matching retained messages (read lock only)
                    let router = ctx.state_machine.router().read().await;
                    if let Some(axon_engine::QueueInstance::PubSub { processor, .. }) =
                        router.get_queue(&scoped_q)
                    {
                        for (ret_topic, ret_bytes) in processor.export_retained() {
                            if matches_topic(pattern, &ret_topic) {
                                retained_to_deliver.push((ret_topic, ret_bytes.to_vec(), sub.qos));
                            }
                        }
                    }
                }

                let suback = MqttPacket::SubAck(MqttSubAck {
                    packet_id: sub_pkt.packet_id,
                    return_codes,
                });
                if out_tx.send((suback, version)).await.is_err() {
                    break;
                }

                for (ret_topic, ret_payload, qos) in retained_to_deliver {
                    let pid = if qos != MqttQoS::AtMostOnce {
                        Some(alloc_mqtt_packet_id(&next_out_packet_id))
                    } else {
                        None
                    };
                    let pkt = MqttPacket::Publish(MqttPublish {
                        dup: false,
                        qos,
                        retain: true,
                        topic: ret_topic,
                        packet_id: pid,
                        properties: MqttProperties::default(),
                        payload: ret_payload,
                    });
                    if out_tx.send((pkt, version)).await.is_err() {
                        break;
                    }
                }
            }

            MqttPacket::Unsubscribe(unsub_pkt) => {
                drain_mqtt_pipeline(
                    &mut staged_mqtt_ops,
                    &mqtt_op_tx,
                    &mut in_flight_dispatched,
                    &mqtt_pipe_tx,
                )
                .await;

                let Some(ref cid) = client_id else {
                    break;
                };
                let mut reason_codes = Vec::with_capacity(unsub_pkt.topic_filters.len());
                for tf in &unsub_pkt.topic_filters {
                    let (raw_q, pattern) = resolve_queue_and_topic(tf, None, &default_queue);
                    let scoped_q = if authenticated_tenant == "default"
                        || authenticated_tenant == "*"
                        || raw_q.contains('/')
                    {
                        raw_q.to_string()
                    } else {
                        format!("{}/{}", authenticated_tenant, raw_q)
                    };
                    let cmd = MeshCommand::Unsubscribe {
                        queue: scoped_q.clone(),
                        session_id: cid.clone(),
                        pattern: pattern.to_string(),
                    };
                    let _ = ctx
                        .multi_raft
                        .write_or_forward_with_hint(cmd, Some(shard_hint))
                        .await;
                    shared_subs
                        .write()
                        .unwrap_or_else(|e| e.into_inner())
                        .retain(|(q, p, _)| !(q == &scoped_q && p == pattern));
                    reason_codes.push(0x00);
                }
                let unsuback = MqttPacket::UnsubAck(MqttUnsubAck {
                    packet_id: unsub_pkt.packet_id,
                    reason_codes,
                });
                if out_tx.send((unsuback, version)).await.is_err() {
                    break;
                }
            }

            MqttPacket::PingReq => {
                if out_tx.send((MqttPacket::PingResp, version)).await.is_err() {
                    break;
                }
            }

            MqttPacket::Disconnect(_) => {
                drain_mqtt_pipeline(
                    &mut staged_mqtt_ops,
                    &mqtt_op_tx,
                    &mut in_flight_dispatched,
                    &mqtt_pipe_tx,
                )
                .await;
                grace_ms = 0; // Clean disconnect
                break;
            }

            _ => {}
        }
    }
    flush_staged_mqtt_ops(&mut staged_mqtt_ops, &mqtt_op_tx);
    drop(mqtt_op_tx);
    let _ = mqtt_op_driver.await;

    drop(mqtt_pipe_tx);
    let _ = mqtt_pipe_handle.await;

    if session_registered && let Some(ref cid) = client_id {
        ctx.state_machine
            .dispatcher()
            .unregister_session(cid, conn_id);
    }

    if let Some(cid) = client_id
        && grace_ms > 0
    {
        let cmd = MeshCommand::DisconnectSession {
            session_id: cid,
            now_ms: current_time_ms(),
        };
        let _ = ctx
            .multi_raft
            .write_or_forward_with_hint(cmd, Some(shard_hint))
            .await;
    }

    drop(out_tx);
    drop(push_tx);
    let _ = writer_handle.await;

    Ok(())
}
