use std::io::Cursor;
use std::sync::Arc;
use tokio::sync::RwLock;

use bytes::Bytes;
use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine, Snapshot, SnapshotMeta};
use openraft::{EntryPayload, LogId, RaftLogId, StorageError, StoredMembership};

use axon_engine::processor::pubsub::OverflowPolicy;
use axon_engine::{
    AclEngine, AclRule, Permission, QueueConfig, QueueRouter, QueueType, QuotaManager,
    SessionRegistry,
};

use crate::types::{MeshCommand, MeshResponse, MeshTypeConfig};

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
                now_ms,
            } => {
                let mut router = self.router.write().await;
                let q = router.get_queue(&queue);
                if let Some(q) = q {
                    match q.config().queue_type {
                        QueueType::PubSub => {
                            let matched = router
                                .publish_pubsub(
                                    &queue,
                                    &topic,
                                    Bytes::from(payload.clone()),
                                    retain,
                                )
                                .unwrap_or_default();

                            // Buffer missed messages for any matching disconnected sessions
                            let mut sessions = self.sessions.write().await;
                            for sub_id in matched {
                                sessions
                                    .buffer_missed_message(&sub_id, Bytes::from(payload.clone()));
                            }
                            MeshResponse::Published {
                                offset: 0,
                                deduplicated: false,
                            }
                        }
                        QueueType::SingleConsumer => {
                            match router.publish_work_queue_with_options(
                                &queue,
                                Bytes::from(payload),
                                deliver_at_ms,
                                job_id,
                                priority,
                                now_ms,
                            ) {
                                Ok((msg_id, deduplicated)) => MeshResponse::Published {
                                    offset: msg_id,
                                    deduplicated,
                                },
                                Err(e) => MeshResponse::Error(e.to_string()),
                            }
                        }
                        QueueType::MultiConsumer => {
                            match router.publish_stream(&queue, Bytes::from(payload)) {
                                Ok(offset) => MeshResponse::Published {
                                    offset,
                                    deduplicated: false,
                                },
                                Err(e) => MeshResponse::Error(e.to_string()),
                            }
                        }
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
            } => {
                let mut router = self.router.write().await;
                if let Some(axon_engine::QueueInstance::MultiConsumer { processor, .. }) =
                    router.get_queue_mut(&queue)
                {
                    processor.commit_offset(&group_id, offset);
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
        for entry in entries {
            let log_id = *entry.get_log_id();
            {
                let mut last = self.last_applied_log.write().await;
                *last = Some(log_id);
            }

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
        Ok(responses)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        let last_applied_log = *self.last_applied_log.read().await;
        let last_membership = self.last_membership.read().await.clone();
        // Snapshots encode basic state placeholder
        AxonSnapshotBuilder {
            data: b"axon-snapshot-v1".to_vec(),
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
        _snapshot: Box<Cursor<Vec<u8>>>,
    ) -> Result<(), StorageError<u64>> {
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
