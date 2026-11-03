use std::io::Cursor;
use std::sync::Arc;
use tokio::sync::RwLock;

use bytes::Bytes;
use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine, Snapshot, SnapshotMeta};
use openraft::{EntryPayload, LogId, RaftLogId, StorageError, StoredMembership};

use axon_engine::processor::pubsub::OverflowPolicy;
use axon_engine::{
    AclEngine, AclRule, AclSnapshot, Permission, QueueConfig, QueueRouter, QueueRouterSnapshot,
    QueueType, QuotaManager, QuotaSnapshot, SessionRegistry, SessionRegistrySnapshot,
};

use crate::types::{MeshCommand, MeshResponse, MeshTypeConfig};

pub const SNAPSHOT_SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct SnapshotEnvelope {
    pub schema_version: u32,
    pub app_version: String,
    pub created_at_ms: u64,
    pub snapshot: AxonFullSnapshot,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct AxonFullSnapshot {
    pub version: u32,
    pub router: QueueRouterSnapshot,
    pub sessions: SessionRegistrySnapshot,
    pub acls: AclSnapshot,
    pub quotas: QuotaSnapshot,
}

#[derive(Debug, Clone)]
pub struct AxonSnapshotBuilder {
    data: Vec<u8>,
    last_applied_log: Option<LogId<u64>>,
    last_membership: StoredMembership<u64, openraft::BasicNode>,
}

impl RaftSnapshotBuilder<MeshTypeConfig> for AxonSnapshotBuilder {
    async fn build_snapshot(&mut self) -> Result<Snapshot<MeshTypeConfig>, StorageError<u64>> {
        let meta = SnapshotMeta {
            last_log_id: self.last_applied_log,
            last_membership: self.last_membership.clone(),
            snapshot_id: format!(
                "snapshot-{}",
                self.last_applied_log.map(|l| l.index).unwrap_or(0)
            ),
        };

        Ok(Snapshot {
            meta,
            snapshot: Box::new(Cursor::new(self.data.clone())),
        })
    }
}

#[derive(Debug, Clone)]
pub struct AxonStateMachine {
    router: Arc<RwLock<QueueRouter>>,
    sessions: Arc<RwLock<SessionRegistry>>,
    acls: Arc<RwLock<AclEngine>>,
    quotas: Arc<RwLock<QuotaManager>>,
    last_applied_log: Arc<RwLock<Option<LogId<u64>>>>,
    last_membership: Arc<RwLock<StoredMembership<u64, openraft::BasicNode>>>,
    current_snapshot: Arc<RwLock<Option<Snapshot<MeshTypeConfig>>>>,
}

impl Default for AxonStateMachine {
    fn default() -> Self {
        Self::new(
            Arc::new(RwLock::new(QueueRouter::new())),
            Arc::new(RwLock::new(SessionRegistry::new())),
            Arc::new(RwLock::new(AclEngine::new())),
            Arc::new(RwLock::new(QuotaManager::new())),
        )
    }
}

impl AxonStateMachine {
    pub fn new(
        router: Arc<RwLock<QueueRouter>>,
        sessions: Arc<RwLock<SessionRegistry>>,
        acls: Arc<RwLock<AclEngine>>,
        quotas: Arc<RwLock<QuotaManager>>,
    ) -> Self {
        Self {
            router,
            sessions,
            acls,
            quotas,
            last_applied_log: Arc::new(RwLock::new(None)),
            last_membership: Arc::new(RwLock::new(StoredMembership::default())),
            current_snapshot: Arc::new(RwLock::new(None)),
        }
    }

    pub fn router(&self) -> &Arc<RwLock<QueueRouter>> {
        &self.router
    }

    pub fn sessions(&self) -> &Arc<RwLock<SessionRegistry>> {
        &self.sessions
    }

    pub fn acls(&self) -> &Arc<RwLock<AclEngine>> {
        &self.acls
    }

    pub fn quotas(&self) -> &Arc<RwLock<QuotaManager>> {
        &self.quotas
    }

    pub async fn apply_command(&self, cmd: MeshCommand) -> MeshResponse {
        match cmd {
            MeshCommand::Publish {
                queue,
                topic,
                payload,
                retain,
                deliver_at_ms,
                job_id,
                priority,
                partition,
                repeat_every_ms,
                now_ms,
            } => {
                let payload = Bytes::from(payload);
                let mut router = self.router.write().await;
                let q = router.get_queue(&queue);
                if let Some(q) = q {
                    match q.config().queue_type {
                        QueueType::PubSub => {
                            let matched = router
                                .publish_pubsub(&queue, &topic, payload.clone(), retain)
                                .unwrap_or_default();

                            // Buffer missed messages for any matching disconnected sessions
                            if !matched.is_empty() {
                                let mut sessions = self.sessions.write().await;
                                for sub_id in matched {
                                    sessions.buffer_missed_message(&sub_id, payload.clone());
                                }
                            }
                            MeshResponse::Published {
                                offset: 0,
                                deduplicated: false,
                                partition: 0,
                            }
                        }
                        QueueType::SingleConsumer => {
                            match router.publish_work_queue_advanced(
                                &queue,
                                payload,
                                deliver_at_ms,
                                job_id,
                                priority,
                                repeat_every_ms,
                                vec![],
                                now_ms,
                            ) {
                                Ok((msg_id, deduplicated)) => MeshResponse::Published {
                                    offset: msg_id,
                                    deduplicated,
                                    partition: 0,
                                },
                                Err(e) => MeshResponse::Error(e.to_string()),
                            }
                        }
                        QueueType::MultiConsumer => {
                            if let Some(pid) = partition {
                                match router.publish_stream_partition(
                                    &queue,
                                    pid,
                                    payload,
                                    if topic.is_empty() { None } else { Some(topic) },
                                    now_ms,
                                ) {
                                    Ok(offset) => MeshResponse::Published {
                                        offset,
                                        deduplicated: false,
                                        partition: pid,
                                    },
                                    Err(e) => MeshResponse::Error(e.to_string()),
                                }
                            } else if !topic.is_empty() {
                                match router.publish_stream_keyed(&queue, &topic, payload, now_ms) {
                                    Ok((pid, offset)) => MeshResponse::Published {
                                        offset,
                                        deduplicated: false,
                                        partition: pid,
                                    },
                                    Err(e) => MeshResponse::Error(e.to_string()),
                                }
                            } else {
                                match router.publish_stream(&queue, payload) {
                                    Ok(offset) => MeshResponse::Published {
                                        offset,
                                        deduplicated: false,
                                        partition: 0,
                                    },
                                    Err(e) => MeshResponse::Error(e.to_string()),
                                }
                            }
                        }
                    }
                } else {
                    MeshResponse::Error(format!("Queue not found: {}", queue))
                }
            }

            MeshCommand::PublishBatch {
                queue,
                topic,
                payloads,
                retain,
                deliver_at_ms,
                now_ms,
            } => {
                let mut router = self.router.write().await;
                let q_type = router.get_queue(&queue).map(|q| q.queue_type());
                if let Some(q_type) = q_type {
                    let mut published_count = 0u32;
                    match q_type {
                        QueueType::PubSub => {
                            let mut session_buffers = Vec::new();
                            for payload in payloads {
                                let payload_bytes = Bytes::from(payload);
                                match router.publish_pubsub(
                                    &queue,
                                    &topic,
                                    payload_bytes.clone(),
                                    retain,
                                ) {
                                    Ok(matched) => {
                                        for sub_id in matched {
                                            session_buffers.push((sub_id, payload_bytes.clone()));
                                        }
                                        published_count += 1;
                                    }
                                    Err(_) => break,
                                }
                            }
                            if !session_buffers.is_empty() {
                                let mut sessions = self.sessions.write().await;
                                for (sub_id, payload_bytes) in session_buffers {
                                    sessions.buffer_missed_message(&sub_id, payload_bytes);
                                }
                            }
                        }
                        QueueType::SingleConsumer => {
                            for payload in payloads {
                                match router.publish_work_queue_with_options(
                                    &queue,
                                    Bytes::from(payload),
                                    deliver_at_ms,
                                    None,
                                    None,
                                    now_ms,
                                ) {
                                    Ok(_) => published_count += 1,
                                    Err(_) => break,
                                }
                            }
                        }
                        QueueType::MultiConsumer => {
                            let byte_payloads = payloads.into_iter().map(Bytes::from).collect();
                            if let Ok(offsets) = router.publish_stream_batch(&queue, byte_payloads)
                            {
                                published_count = offsets.len() as u32;
                            }
                        }
                    }
                    MeshResponse::BatchPublished {
                        count: published_count,
                    }
                } else {
                    MeshResponse::Error(format!("Queue not found: {}", queue))
                }
            }

            MeshCommand::Subscribe {
                queue,
                session_id,
                pattern,
            } => {
                let mut router = self.router.write().await;
                let _ = router.subscribe_pubsub(&queue, &session_id, &pattern);
                let mut sessions = self.sessions.write().await;
                sessions.add_subscription(&session_id, &pattern);
                MeshResponse::Ok
            }

            MeshCommand::Unsubscribe {
                queue: _,
                session_id,
                pattern,
            } => {
                let mut sessions = self.sessions.write().await;
                sessions.remove_subscription(&session_id, &pattern);
                MeshResponse::Ok
            }

            MeshCommand::AcquireLease {
                queue,
                consumer_id,
                now_ms,
                lease_timeout_ms,
            } => {
                let mut router = self.router.write().await;
                match router.acquire_lease(&queue, &consumer_id, now_ms, lease_timeout_ms) {
                    Ok(Some(item)) => MeshResponse::LeaseAcquired {
                        message_id: item.message_id,
                        payload: item.payload.to_vec(),
                        attempts: item.attempts,
                        priority: item.priority,
                    },
                    Ok(None) => MeshResponse::NoLeaseAvailable,
                    Err(e) => MeshResponse::Error(e.to_string()),
                }
            }

            MeshCommand::Ack {
                queue,
                message_id,
                consumer_id,
            } => {
                let mut router = self.router.write().await;
                let _ = router.ack(&queue, message_id, &consumer_id);
                MeshResponse::Ok
            }

            MeshCommand::Nack {
                queue,
                message_id,
                consumer_id,
                max_retries,
                backoff_delay_ms,
                now_ms,
            } => {
                let mut router = self.router.write().await;
                let _ = router.nack_with_backoff(
                    &queue,
                    message_id,
                    &consumer_id,
                    max_retries,
                    backoff_delay_ms,
                    now_ms,
                );
                MeshResponse::Ok
            }

            MeshCommand::JobProgress {
                queue,
                message_id,
                consumer_id,
                progress,
                data,
            } => {
                let mut router = self.router.write().await;
                let _ = router.update_progress(
                    &queue,
                    message_id,
                    &consumer_id,
                    progress,
                    data.map(Bytes::from),
                );
                MeshResponse::Ok
            }

            MeshCommand::CommitOffset {
                queue,
                group_id,
                offset,
                partition,
            } => {
                let mut router = self.router.write().await;
                if let Some(axon_engine::QueueInstance::MultiConsumer { processor, .. }) =
                    router.get_queue_mut(&queue)
                {
                    let _ = processor.commit_partition_offset(partition, &group_id, offset);
                }
                MeshResponse::Ok
            }

            MeshCommand::RegisterSession {
                session_id,
                requested_grace_ms,
                max_grace_ms,
            } => {
                let mut sessions = self.sessions.write().await;
                let (token, epoch) =
                    sessions.register_session(&session_id, requested_grace_ms, max_grace_ms);
                MeshResponse::SessionRegistered {
                    resume_token: token,
                    epoch,
                }
            }

            MeshCommand::DisconnectSession { session_id, now_ms } => {
                let mut sessions = self.sessions.write().await;
                let _ = sessions.disconnect_session(&session_id, now_ms);
                MeshResponse::Ok
            }

            MeshCommand::ResumeSession {
                session_id,
                resume_token,
                now_ms,
            } => {
                let mut sessions = self.sessions.write().await;
                match sessions.resume_session(&session_id, &resume_token, now_ms) {
                    Ok((missed, overflow, _new_token, epoch)) => MeshResponse::SessionResumed {
                        missed_count: missed.len(),
                        missed_messages: missed.into_iter().map(|b| b.to_vec()).collect(),
                        overflow,
                        epoch,
                    },
                    Err(e) => MeshResponse::Error(e.to_string()),
                }
            }

            MeshCommand::ExpireSession { now_ms } => {
                let mut sessions = self.sessions.write().await;
                let _ = sessions.expire_sessions(now_ms);
                MeshResponse::Ok
            }

            MeshCommand::ExpireLease {
                queue,
                now_ms,
                max_retries,
            } => {
                let mut router = self.router.write().await;
                if let Some(axon_engine::QueueInstance::SingleConsumer { config, processor }) =
                    router.get_queue_mut(&queue)
                {
                    let dlq_target = config.dlq.clone();
                    let outcomes = processor.expire_leases(now_ms, max_retries);
                    for (_id, outcome) in outcomes {
                        if let axon_engine::LeaseExpiryOutcome::DeadLetter(item) = outcome
                            && let Some(ref dlq_name) = dlq_target
                        {
                            let _ = router.publish_work_queue(dlq_name, item.payload);
                        }
                    }
                }
                MeshResponse::Ok
            }

            MeshCommand::UpsertQueue {
                name,
                queue_type,
                max_messages,
                max_bytes,
                overflow_policy,
                dlq,
                partitions,
            } => {
                let q_type = match queue_type.to_lowercase().as_str() {
                    "pubsub" => QueueType::PubSub,
                    "single_consumer" | "singleconsumer" => QueueType::SingleConsumer,
                    "multi_consumer" | "multiconsumer" => QueueType::MultiConsumer,
                    _ => QueueType::PubSub,
                };

                let ov_policy = match overflow_policy.to_lowercase().as_str() {
                    "drop-oldest" | "dropoldest" => OverflowPolicy::DropOldest,
                    "drop-newest" | "dropnewest" => OverflowPolicy::DropNewest,
                    _ => OverflowPolicy::RejectPublish,
                };

                let mut config =
                    QueueConfig::new(name, q_type).with_capacity(max_messages, ov_policy);
                config.max_bytes = max_bytes;
                if let Some(dlq_name) = dlq {
                    config = config.with_dlq(dlq_name);
                }
                if let Some(p) = partitions {
                    config = config.with_partitions(p);
                }

                let mut router = self.router.write().await;
                let _ = router.create_queue(config);
                MeshResponse::Ok
            }

            MeshCommand::DeleteQueue { name } => {
                let mut router = self.router.write().await;
                let _ = router.delete_queue(&name);
                MeshResponse::Ok
            }

            MeshCommand::UpsertAcl {
                tenant_id,
                role,
                permissions,
                pattern,
            } => {
                let mut perms = Vec::new();
                for p in permissions {
                    if let Some(perm) = Permission::from_str_name(&p) {
                        perms.push(perm);
                    }
                }
                let mut acls = self.acls.write().await;
                acls.add_rule(AclRule::new_tenant(tenant_id, role, perms, pattern));
                MeshResponse::Ok
            }

            MeshCommand::DeleteAcl { role } => {
                let mut acls = self.acls.write().await;
                let _ = acls.remove_rules_for_role(&role);
                MeshResponse::Ok
            }

            MeshCommand::DeleteTenantAcl { tenant_id } => {
                let mut acls = self.acls.write().await;
                let _ = acls.remove_rules_for_tenant(&tenant_id);
                MeshResponse::Ok
            }

            MeshCommand::UpsertTenantQuotas { tenant_id, quotas } => {
                let mut qm = self.quotas.write().await;
                qm.set_tenant_quotas(&tenant_id, quotas);
                MeshResponse::Ok
            }

            MeshCommand::ReplayDlq {
                dlq_name,
                target_queue,
                limit,
            } => {
                let mut router = self.router.write().await;
                match router.replay_dlq(&dlq_name, &target_queue, limit) {
                    Ok(count) => MeshResponse::Replayed { count },
                    Err(e) => MeshResponse::Error(e.to_string()),
                }
            }

            MeshCommand::PurgeQueue { queue_name } => {
                let mut router = self.router.write().await;
                match router.purge_queue(&queue_name) {
                    Ok(count) => MeshResponse::Purged { count },
                    Err(e) => MeshResponse::Error(e.to_string()),
                }
            }
        }
    }
}

impl RaftStateMachine<MeshTypeConfig> for AxonStateMachine {
    type SnapshotBuilder = AxonSnapshotBuilder;

    async fn applied_state(
        &mut self,
    ) -> Result<
        (
            Option<LogId<u64>>,
            StoredMembership<u64, openraft::BasicNode>,
        ),
        StorageError<u64>,
    > {
        let last_applied = *self.last_applied_log.read().await;
        let last_membership = self.last_membership.read().await.clone();
        Ok((last_applied, last_membership))
    }

    async fn apply<I>(&mut self, entries: I) -> Result<Vec<MeshResponse>, StorageError<u64>>
    where
        I: IntoIterator<Item = openraft::Entry<MeshTypeConfig>> + Send,
        I::IntoIter: Send,
    {
        let mut responses = Vec::new();
        let mut latest_log_id = None;

        for entry in entries {
            let log_id = *entry.get_log_id();
            latest_log_id = Some(log_id);

            match entry.payload {
                EntryPayload::Blank => {
                    responses.push(MeshResponse::Ok);
                }
                EntryPayload::Normal(cmd) => {
                    let resp = self.apply_command(cmd).await;
                    responses.push(resp);
                }
                EntryPayload::Membership(membership) => {
                    let mut last_mem = self.last_membership.write().await;
                    *last_mem = StoredMembership::new(Some(log_id), membership);
                    responses.push(MeshResponse::Ok);
                }
            }
        }

        if let Some(log_id) = latest_log_id {
            *self.last_applied_log.write().await = Some(log_id);
        }

        Ok(responses)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        let last_applied_log = *self.last_applied_log.read().await;
        let last_membership = self.last_membership.read().await.clone();

        let router_snap = self.router.read().await.export_snapshot();
        let sessions_snap = self.sessions.read().await.export_snapshot();
        let acls_snap = self.acls.read().await.export_snapshot();
        let quotas_snap = self.quotas.read().await.export_snapshot();

        let full_snapshot = AxonFullSnapshot {
            version: 1,
            router: router_snap,
            sessions: sessions_snap,
            acls: acls_snap,
            quotas: quotas_snap,
        };

        let envelope = SnapshotEnvelope {
            schema_version: SNAPSHOT_SCHEMA_VERSION,
            app_version: env!("CARGO_PKG_VERSION").to_string(),
            created_at_ms: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as u64)
                .unwrap_or(0),
            snapshot: full_snapshot,
        };

        let data = serde_json::to_vec(&envelope).unwrap_or_default();

        AxonSnapshotBuilder {
            data,
            last_applied_log,
            last_membership,
        }
    }

    async fn begin_receiving_snapshot(
        &mut self,
    ) -> Result<Box<Cursor<Vec<u8>>>, StorageError<u64>> {
        Ok(Box::new(Cursor::new(Vec::new())))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<u64, openraft::BasicNode>,
        snapshot: Box<Cursor<Vec<u8>>>,
    ) -> Result<(), StorageError<u64>> {
        let snap_bytes = snapshot.into_inner();
        if !snap_bytes.is_empty() {
            let full_snapshot_opt =
                if let Ok(envelope) = serde_json::from_slice::<SnapshotEnvelope>(&snap_bytes) {
                    Some(envelope.snapshot)
                } else {
                    serde_json::from_slice::<AxonFullSnapshot>(&snap_bytes).ok()
                };

            if let Some(full_snapshot) = full_snapshot_opt {
                self.router
                    .write()
                    .await
                    .import_snapshot(full_snapshot.router);
                self.sessions
                    .write()
                    .await
                    .import_snapshot(full_snapshot.sessions);
                self.acls.write().await.import_snapshot(full_snapshot.acls);
                self.quotas
                    .write()
                    .await
                    .import_snapshot(full_snapshot.quotas);
            }
        }

        let mut last_applied = self.last_applied_log.write().await;
        *last_applied = meta.last_log_id;
        let mut last_membership = self.last_membership.write().await;
        *last_membership = meta.last_membership.clone();
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<MeshTypeConfig>>, StorageError<u64>> {
        let snap = self.current_snapshot.read().await.clone();
        Ok(snap)
    }
}
