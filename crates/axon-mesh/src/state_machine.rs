use std::io::{Cursor, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use webergency_stack_core::rt::AsyncRwLock as RwLock;

use axon_protocol::bytes::Bytes;
use axon_protocol::json::{CodecError, FromJson, ToJson, Value, json};
use webergency_stack_core::codec::ConfigValue;
use webergency_stack_core::consensus::storage::{
    RaftLogStorage, RaftSnapshotBuilder, RaftStateMachine, Snapshot, SnapshotMeta,
};
use webergency_stack_core::consensus::{
    BasicNode, ConsensusError, Entry, EntryPayload, LogId, RaftLogId, StorageError,
    StoredMembership,
};

use axon_engine::processor::pubsub::OverflowPolicy;
use axon_engine::{
    AclEngine, AclRule, AclSnapshot, AssignedWorkItem, AxonApiKeyEntry, AxonUserEntry, Permission,
    QueueAssignedWorkItem, QueueConfig, QueueRouter, QueueRouterError, QueueRouterSnapshot,
    QueueType, QuotaManager, QuotaSnapshot, SessionRegistry, SessionRegistrySnapshot, SessionState,
    StorageTier,
};

use crate::dispatch::{ServerPush, SessionDispatcher};
use crate::network::{MeshNetworkHub, broadcast_ephemeral_pubsub};
use crate::types::{MeshCommand, MeshResponse, MeshTypeConfig};

pub const SNAPSHOT_SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Clone)]
pub struct SnapshotEnvelope {
    pub schema_version: u32,
    pub app_version: String,
    pub created_at_ms: u64,
    pub snapshot: AxonFullSnapshot,
}

impl ToJson for SnapshotEnvelope {
    fn to_json(&self) -> Value {
        json!({
            "schema_version": self.schema_version,
            "app_version": self.app_version,
            "created_at_ms": self.created_at_ms,
            "snapshot": self.snapshot,
        })
    }
}

impl FromJson for SnapshotEnvelope {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        Ok(Self {
            schema_version: val.get_as("schema_version")?,
            app_version: val.get_as("app_version")?,
            created_at_ms: val.get_as("created_at_ms")?,
            snapshot: val.get_as("snapshot")?,
        })
    }
}

#[derive(Debug, Clone)]
pub struct AxonFullSnapshot {
    pub version: u32,
    pub router: QueueRouterSnapshot,
    pub sessions: SessionRegistrySnapshot,
    pub acls: AclSnapshot,
    pub quotas: QuotaSnapshot,
}

impl ToJson for AxonFullSnapshot {
    fn to_json(&self) -> Value {
        json!({
            "version": self.version,
            "router": self.router,
            "sessions": self.sessions,
            "acls": self.acls,
            "quotas": self.quotas,
        })
    }
}

impl FromJson for AxonFullSnapshot {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        Ok(Self {
            version: val.get_as("version")?,
            router: val.get_as("router")?,
            sessions: val.get_as("sessions")?,
            acls: val.get_as("acls")?,
            quotas: val.get_as("quotas")?,
        })
    }
}

fn write_file_durable(path: &Path, bytes: &[u8]) -> Result<(), ConsensusError> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("snapshot");
    let tmp_path = parent.join(format!("{file_name}.tmp"));

    let mut file = std::fs::File::create(&tmp_path).map_err(|e| {
        ConsensusError::io_ctx(format!("Failed to create {}", tmp_path.display()), e)
    })?;
    file.write_all(bytes).map_err(|e| {
        ConsensusError::io_ctx(format!("Failed to write {}", tmp_path.display()), e)
    })?;
    file.sync_all().map_err(|e| {
        ConsensusError::io_ctx(format!("Failed to fsync {}", tmp_path.display()), e)
    })?;
    drop(file);

    std::fs::rename(&tmp_path, path).map_err(|e| {
        ConsensusError::io_ctx(
            format!(
                "Failed to rename {} -> {}",
                tmp_path.display(),
                path.display()
            ),
            e,
        )
    })?;

    let dir_file = std::fs::File::open(parent).map_err(|e| {
        ConsensusError::io_ctx(
            format!("Failed to open parent directory {}", parent.display()),
            e,
        )
    })?;
    dir_file.sync_all().map_err(|e| {
        ConsensusError::io_ctx(
            format!("Failed to fsync parent directory {}", parent.display()),
            e,
        )
    })?;

    Ok(())
}

fn persist_snapshot_meta_only(
    dir: &Path,
    last_applied_log: Option<LogId<u64>>,
    last_membership: &StoredMembership<u64, BasicNode>,
) -> Result<(), ConsensusError> {
    std::fs::create_dir_all(dir).map_err(|e| {
        ConsensusError::io_ctx(
            format!("Failed to create snapshot directory {}", dir.display()),
            e,
        )
    })?;

    let mut meta_map = std::collections::BTreeMap::new();
    meta_map.insert("last_applied_log".to_string(), last_applied_log.to_json());
    meta_map.insert("last_membership".to_string(), last_membership.to_json());
    let meta_json = webergency_stack_core::codec::to_json_string(&ConfigValue::Object(meta_map));

    let meta_path = dir.join("snapshot_meta.json");
    write_file_durable(&meta_path, meta_json.as_bytes())?;

    Ok(())
}

fn persist_snapshot_files(
    dir: &Path,
    snap_bytes: &[u8],
    last_applied_log: Option<LogId<u64>>,
    last_membership: &StoredMembership<u64, BasicNode>,
) -> Result<(), ConsensusError> {
    std::fs::create_dir_all(dir).map_err(|e| {
        ConsensusError::io_ctx(
            format!("Failed to create snapshot directory {}", dir.display()),
            e,
        )
    })?;

    let snap_path = dir.join("snapshot.json");
    write_file_durable(&snap_path, snap_bytes)?;

    persist_snapshot_meta_only(dir, last_applied_log, last_membership)
}

#[derive(Clone)]
pub struct AxonSnapshotBuilder {
    group_id: usize,
    data: Vec<u8>,
    last_applied_log: Option<LogId<u64>>,
    last_membership: StoredMembership<u64, BasicNode>,
    persistence_dir: Option<PathBuf>,
    router: Arc<RwLock<QueueRouter>>,
    current_snapshot: Arc<RwLock<Option<Snapshot<MeshTypeConfig>>>>,
    snapshot_gate: Arc<RwLock<()>>,
}

impl std::fmt::Debug for AxonSnapshotBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AxonSnapshotBuilder")
            .field("group_id", &self.group_id)
            .field("data_len", &self.data.len())
            .field("last_applied_log", &self.last_applied_log)
            .field("persistence_dir", &self.persistence_dir)
            .finish_non_exhaustive()
    }
}

impl RaftSnapshotBuilder<MeshTypeConfig> for AxonSnapshotBuilder {
    async fn build_snapshot(&mut self) -> Result<Snapshot<MeshTypeConfig>, StorageError<u64>> {
        let _gate = self.snapshot_gate.write().await;

        let should_persist = match *self.current_snapshot.read().await {
            None => true,
            Some(ref cur) => self.last_applied_log >= cur.meta.last_log_id,
        };

        let meta = SnapshotMeta {
            last_log_id: self.last_applied_log,
            last_membership: self.last_membership.clone(),
            snapshot_id: format!(
                "snapshot-g{}-{}",
                self.group_id,
                self.last_applied_log.map(|l| l.index).unwrap_or(0)
            ),
        };

        if should_persist {
            if let Some(ref dir) = self.persistence_dir {
                let _ = self.router.read().await.sync_all_stream_wals();
                if self.group_id == 0 {
                    persist_snapshot_files(
                        dir,
                        &self.data,
                        self.last_applied_log,
                        &self.last_membership,
                    )
                    .map_err(StorageError::new)?;
                } else {
                    if !self.data.is_empty()
                        && let Some(root_dir) = dir.parent()
                    {
                        write_file_durable(&root_dir.join("snapshot.json"), &self.data)
                            .map_err(StorageError::new)?;
                    }
                    persist_snapshot_meta_only(dir, self.last_applied_log, &self.last_membership)
                        .map_err(StorageError::new)?;
                }
            }

            *self.current_snapshot.write().await = Some(Snapshot {
                meta: meta.clone(),
                snapshot: Box::new(Cursor::new(self.data.clone())),
            });
        }

        Ok(Snapshot {
            meta,
            snapshot: Box::new(Cursor::new(self.data.clone())),
        })
    }
}

#[derive(Clone)]
pub struct AxonStateMachine {
    group_id: usize,
    router: Arc<RwLock<QueueRouter>>,
    sessions: Arc<RwLock<SessionRegistry>>,
    acls: Arc<RwLock<AclEngine>>,
    quotas: Arc<RwLock<QuotaManager>>,
    dispatcher: Arc<SessionDispatcher>,
    disconnected_grace_flag: Arc<AtomicBool>,
    last_observed_now_ms: Arc<AtomicU64>,
    last_applied_log: Arc<RwLock<Option<LogId<u64>>>>,
    last_membership: Arc<RwLock<StoredMembership<u64, BasicNode>>>,
    current_snapshot: Arc<RwLock<Option<Snapshot<MeshTypeConfig>>>>,
    snapshot_gate: Arc<RwLock<()>>,
    persistence_dir: Option<std::path::PathBuf>,
    cluster_secret: Arc<str>,
}

impl std::fmt::Debug for AxonStateMachine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AxonStateMachine")
            .field("group_id", &self.group_id)
            .finish_non_exhaustive()
    }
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
            group_id: 0,
            router,
            sessions,
            acls,
            quotas,
            dispatcher: Arc::new(SessionDispatcher::new()),
            disconnected_grace_flag: Arc::new(AtomicBool::new(false)),
            last_observed_now_ms: Arc::new(AtomicU64::new(0)),
            last_applied_log: Arc::new(RwLock::new(None)),
            last_membership: Arc::new(RwLock::new(StoredMembership::default())),
            current_snapshot: Arc::new(RwLock::new(None)),
            snapshot_gate: Arc::new(RwLock::new(())),
            persistence_dir: None,
            cluster_secret: Arc::from(""),
        }
    }

    pub fn with_persistence_dir(mut self, dir: impl Into<std::path::PathBuf>) -> Self {
        self.persistence_dir = Some(dir.into());
        self
    }

    pub fn with_cluster_secret(mut self, secret: impl Into<Arc<str>>) -> Self {
        self.cluster_secret = secret.into();
        self
    }

    /// Forks a sibling `AxonStateMachine` handle for Multi-Raft group `group_id`.
    /// Shares all broker state (`router`, `sessions`, `acls`, `quotas`, `dispatcher`,
    /// `snapshot_gate`) while isolating per-group Raft `last_applied_log` and `last_membership`.
    pub fn fork_for_group(
        &self,
        group_id: usize,
        persistence_dir: Option<std::path::PathBuf>,
    ) -> Self {
        Self {
            group_id,
            router: self.router.clone(),
            sessions: self.sessions.clone(),
            acls: self.acls.clone(),
            quotas: self.quotas.clone(),
            dispatcher: self.dispatcher.clone(),
            disconnected_grace_flag: self.disconnected_grace_flag.clone(),
            last_observed_now_ms: self.last_observed_now_ms.clone(),
            last_applied_log: Arc::new(RwLock::new(None)),
            last_membership: Arc::new(RwLock::new(StoredMembership::default())),
            current_snapshot: Arc::new(RwLock::new(None)),
            snapshot_gate: self.snapshot_gate.clone(),
            persistence_dir,
            cluster_secret: self.cluster_secret.clone(),
        }
    }

    pub fn group_id(&self) -> usize {
        self.group_id
    }

    pub async fn last_applied_index(&self) -> u64 {
        self.last_applied_log
            .read()
            .await
            .map(|l| l.index)
            .unwrap_or(0)
    }

    pub fn cluster_secret(&self) -> &str {
        &self.cluster_secret
    }

    #[inline]
    pub fn dispatcher(&self) -> &Arc<SessionDispatcher> {
        &self.dispatcher
    }

    #[inline]
    pub fn has_disconnected_grace_sessions(&self) -> bool {
        self.disconnected_grace_flag.load(Ordering::Acquire)
    }

    #[inline]
    pub fn observe_now_ms(&self, now_ms: u64) {
        if now_ms > 0 {
            self.last_observed_now_ms
                .fetch_max(now_ms, Ordering::Relaxed);
        }
    }

    #[inline]
    pub fn observed_now_ms(&self) -> u64 {
        self.last_observed_now_ms.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn dispatch_assigned_work(&self, queue: &str, assigned: Vec<AssignedWorkItem>) {
        if assigned.is_empty() {
            return;
        }
        let q_arc: Arc<str> = Arc::from(queue);
        for item in assigned {
            self.dispatcher.deliver_to_session(
                &item.consumer_id,
                ServerPush::WorkQueueDeliver {
                    queue: Arc::clone(&q_arc),
                    message_id: item.message_id,
                    payload: item.payload,
                    attempts: item.attempts,
                },
            );
        }
    }

    #[inline]
    pub fn dispatch_queue_assigned_work(&self, assigned: Vec<QueueAssignedWorkItem>) {
        if assigned.is_empty() {
            return;
        }
        for item in assigned {
            self.dispatcher.deliver_to_session(
                &item.assignment.consumer_id,
                ServerPush::WorkQueueDeliver {
                    queue: Arc::from(item.queue.as_str()),
                    message_id: item.assignment.message_id,
                    payload: item.assignment.payload,
                    attempts: item.assignment.attempts,
                },
            );
        }
    }

    /// Standalone `StorageTier::Memory` delayed/backoff promotion helper.
    pub async fn promote_delayed_memory(&self, queue: &str, now_ms: u64) {
        self.observe_now_ms(now_ms);
        let res = {
            let router = self.router.read().await;
            router.promote_delayed_and_assign_concurrent(queue, now_ms)
        };
        if let Ok((_promoted, assigned)) = res {
            self.dispatch_assigned_work(queue, assigned);
        }
    }

    /// Delivers an ephemeral `!retain` PubSub message received from a cluster peer node
    /// directly to local `SessionDispatcher` subscribers (read-lock only, zero Raft/WAL).
    pub async fn deliver_ephemeral_from_peer(
        &self,
        queue: &str,
        topic: &str,
        message_id: u64,
        payload: Bytes,
    ) -> Result<usize, QueueRouterError> {
        let matched = {
            let router = self.router.read().await;
            let (_id, matched) = router.match_pubsub_ephemeral(queue, topic)?;
            matched
        };
        if matched.is_empty() {
            return Ok(0);
        }
        let q_arc: Arc<str> = Arc::from(queue);
        let t_arc: Arc<str> = Arc::from(topic);
        Ok(self
            .dispatcher
            .deliver_pubsub_matched(&matched, &q_arc, &t_arc, message_id, &payload, false))
    }

    /// Direct RAM + async peer-mesh fast path for `!retain` `QueueType::PubSub` and MQTT `QoS::AtMostOnce`.
    ///
    /// Acquires only a brief `router.read()` lock (~30 ns), drops it before dispatching to
    /// `SessionDispatcher`, and asynchronously fans out to cluster peers without Raft or `sync_data()`.
    pub async fn publish_pubsub_ephemeral(
        &self,
        origin_node_id: u64,
        queue: &str,
        topic: &str,
        payload: Bytes,
        hub: &MeshNetworkHub,
        peers: &[String],
    ) -> Result<(u64, usize), QueueRouterError> {
        let (msg_id, matched) = {
            let router = self.router.read().await;
            router.match_pubsub_ephemeral(queue, topic)?
        };

        let has_cluster_peers = !peers.is_empty() || hub.state_machine_count() > 1;
        if matched.is_empty() && !has_cluster_peers {
            return Ok((msg_id, 0));
        }

        let q_arc: Arc<str> = Arc::from(queue);
        let t_arc: Arc<str> = Arc::from(topic);
        let delivered = self
            .dispatcher
            .deliver_pubsub_matched(&matched, &q_arc, &t_arc, msg_id, &payload, false);
        if has_cluster_peers {
            broadcast_ephemeral_pubsub(
                origin_node_id,
                hub,
                peers,
                &self.cluster_secret,
                &q_arc,
                &t_arc,
                msg_id,
                &payload,
            );
        }
        Ok((msg_id, delivered))
    }

    async fn rehydrate_subscriptions_and_grace(&self) {
        let active_subs: Vec<(String, String)> = {
            let sessions = self.sessions.read().await;
            self.disconnected_grace_flag.store(
                sessions.has_disconnected_grace_sessions(),
                Ordering::Release,
            );
            let mut pairs = Vec::new();
            for (sid, sess) in sessions.sessions_iter() {
                if sess.state != SessionState::Terminated {
                    for sub in &sess.subscriptions {
                        pairs.push((sid.clone(), sub.clone()));
                    }
                }
            }
            pairs
        };

        if !active_subs.is_empty() {
            let mut router = self.router.write().await;
            for (sid, sub) in active_subs {
                if let Some((q, pat)) = sub.split_once(':') {
                    let _ = router.subscribe_pubsub(q, &sid, pat);
                }
            }
        }
    }

    async fn capture_snapshot_envelope_unlocked(
        &self,
    ) -> (
        Option<LogId<u64>>,
        StoredMembership<u64, BasicNode>,
        SnapshotEnvelope,
    ) {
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

        (last_applied_log, last_membership, envelope)
    }

    async fn save_snapshot_to_disk_unlocked(&self) -> Result<(), ConsensusError> {
        let Some(ref dir) = self.persistence_dir else {
            return Ok(());
        };

        let _ = self.router.read().await.sync_all_stream_wals();

        if self.group_id > 0 {
            let last_applied_log = *self.last_applied_log.read().await;
            let last_membership = self.last_membership.read().await.clone();
            persist_snapshot_meta_only(dir, last_applied_log, &last_membership)?;
            let meta = SnapshotMeta {
                last_log_id: last_applied_log,
                last_membership,
                snapshot_id: format!(
                    "snapshot-g{}-{}",
                    self.group_id,
                    last_applied_log.map(|l| l.index).unwrap_or(0)
                ),
            };
            *self.current_snapshot.write().await = Some(Snapshot {
                meta,
                snapshot: Box::new(Cursor::new(Vec::new())),
            });
            return Ok(());
        }

        let (last_applied_log, last_membership, envelope) =
            self.capture_snapshot_envelope_unlocked().await;

        let snap_bytes = axon_protocol::json::to_vec(&envelope).map_err(|e| {
            ConsensusError::Storage(format!("Failed to serialize snapshot envelope: {e}"))
        })?;

        persist_snapshot_files(dir, &snap_bytes, last_applied_log, &last_membership)?;

        let meta = SnapshotMeta {
            last_log_id: last_applied_log,
            last_membership,
            snapshot_id: format!(
                "snapshot-{}",
                last_applied_log.map(|l| l.index).unwrap_or(0)
            ),
        };
        *self.current_snapshot.write().await = Some(Snapshot {
            meta,
            snapshot: Box::new(Cursor::new(snap_bytes)),
        });

        Ok(())
    }

    pub async fn save_snapshot_to_disk(&self) -> Result<(), ConsensusError> {
        let _gate = self.snapshot_gate.write().await;
        self.save_snapshot_to_disk_unlocked().await
    }

    /// Restores only `last_applied_log` and `last_membership` from `snapshot_meta.json`
    /// for non-zero Multi-Raft shard groups (`1..N-1`) after Group `0` loaded `snapshot.json`.
    pub async fn load_group_meta_from_disk(&mut self) -> Result<bool, String> {
        let _gate = self.snapshot_gate.write().await;
        let Some(ref dir) = self.persistence_dir else {
            return Ok(false);
        };
        let meta_path = dir.join("snapshot_meta.json");
        if !meta_path.exists() {
            return Ok(false);
        }
        let meta_str = std::fs::read_to_string(&meta_path)
            .map_err(|e| format!("Failed to read {}: {e}", meta_path.display()))?;
        if let Ok(val) = webergency_stack_core::codec::parse_json(&meta_str)
            && let Some(obj) = val.as_object()
        {
            if let Some(la_val) = obj.get("last_applied_log")
                && let Ok(la) = Option::<LogId<u64>>::from_json(la_val)
            {
                *self.last_applied_log.write().await = la;
            }
            if let Some(lm_val) = obj.get("last_membership")
                && let Ok(lm) = StoredMembership::<u64, BasicNode>::from_json(lm_val)
            {
                *self.last_membership.write().await = lm;
            }
            return Ok(true);
        }
        Ok(false)
    }

    pub async fn load_snapshot_from_disk(&mut self) -> Result<bool, String> {
        let _gate = self.snapshot_gate.write().await;

        let Some(ref dir) = self.persistence_dir else {
            return Ok(false);
        };
        let snap_path = dir.join("snapshot.json");
        if !snap_path.exists() {
            return Ok(false);
        }

        let snap_bytes = std::fs::read(&snap_path)
            .map_err(|e| format!("Failed to read {}: {e}", snap_path.display()))?;
        if snap_bytes.is_empty() {
            return Ok(false);
        }

        let full_snapshot = if let Ok(envelope) =
            axon_protocol::json::from_slice::<SnapshotEnvelope>(&snap_bytes)
        {
            envelope.snapshot
        } else {
            axon_protocol::json::from_slice::<AxonFullSnapshot>(&snap_bytes)
                .map_err(|e| format!("Failed to parse {}: {e}", snap_path.display()))?
        };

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
        self.rehydrate_subscriptions_and_grace().await;

        let meta_path = dir.join("snapshot_meta.json");
        if meta_path.exists()
            && let Ok(meta_str) = std::fs::read_to_string(&meta_path)
            && let Ok(val) = webergency_stack_core::codec::parse_json(&meta_str)
            && let Some(obj) = val.as_object()
        {
            if let Some(la_val) = obj.get("last_applied_log")
                && let Ok(la) = Option::<LogId<u64>>::from_json(la_val)
            {
                *self.last_applied_log.write().await = la;
            }
            if let Some(lm_val) = obj.get("last_membership")
                && let Ok(lm) = StoredMembership::<u64, BasicNode>::from_json(lm_val)
            {
                *self.last_membership.write().await = lm;
            }
        }

        Ok(true)
    }

    pub async fn replay_wal_from_disk<LS>(&mut self, log_store: &mut LS) -> Result<bool, String>
    where
        LS: RaftLogStorage<MeshTypeConfig>,
    {
        let log_state = log_store
            .get_log_state()
            .await
            .map_err(|e| format!("Failed to inspect Raft log state: {e}"))?;

        let last_applied_idx = self
            .last_applied_log
            .read()
            .await
            .map(|l| l.index)
            .unwrap_or(0);

        if let Some(last_log_id) = log_state.last_log_id {
            if last_log_id.index > last_applied_idx {
                let entries = log_store
                    .try_get_log_entries((last_applied_idx + 1)..=last_log_id.index)
                    .await
                    .map_err(|e| format!("Failed to read Raft WAL entries for replay: {e}"))?;

                if !entries.is_empty() {
                    self.apply(entries)
                        .await
                        .map_err(|e| format!("Failed to apply Raft WAL entries: {e}"))?;
                    self.save_snapshot_to_disk()
                        .await
                        .map_err(|e| format!("Failed to persist snapshot after WAL replay: {e}"))?;
                }
            }
            return Ok(true);
        }

        Ok(self.last_applied_log.read().await.is_some())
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
                self.observe_now_ms(now_ms);
                let payload = Bytes::from(payload);
                // Fast concurrent read-lock path for MultiConsumer streams, SingleConsumer work queues, and unbounded !retain PubSub
                {
                    let router = self.router.read().await;
                    match router.get_queue(&queue) {
                        None => return MeshResponse::Error(format!("Queue not found: {}", queue)),
                        Some(q) if q.config().queue_type == QueueType::MultiConsumer => {
                            let res = if let Some(pid) = partition {
                                router
                                    .publish_stream_partition_concurrent(
                                        &queue,
                                        pid,
                                        payload,
                                        if topic.is_empty() { None } else { Some(topic) },
                                        now_ms,
                                    )
                                    .map(|off| (pid, off))
                            } else if !topic.is_empty() {
                                router.publish_stream_keyed_concurrent(
                                    &queue, &topic, payload, now_ms,
                                )
                            } else {
                                router
                                    .publish_stream_concurrent(&queue, payload)
                                    .map(|off| (0usize, off))
                            };
                            drop(router);
                            return match res {
                                Ok((pid, offset)) => {
                                    self.dispatcher.notify_queue_watchers(
                                        &queue,
                                        ServerPush::StreamAvailable {
                                            queue: Arc::from(queue.as_str()),
                                        },
                                    );
                                    MeshResponse::Published {
                                        offset,
                                        deduplicated: false,
                                        partition: pid,
                                    }
                                }
                                Err(e) => MeshResponse::Error(e.to_string()),
                            };
                        }
                        Some(q) if q.config().queue_type == QueueType::SingleConsumer => {
                            let res = router.publish_work_queue_and_assign_concurrent(
                                &queue,
                                payload,
                                deliver_at_ms,
                                job_id,
                                priority,
                                repeat_every_ms,
                                vec![],
                                now_ms,
                            );
                            drop(router);
                            return match res {
                                Ok((msg_id, deduplicated, assigned)) => {
                                    self.dispatch_assigned_work(&queue, assigned);
                                    MeshResponse::Published {
                                        offset: msg_id,
                                        deduplicated,
                                        partition: 0,
                                    }
                                }
                                Err(e) => MeshResponse::Error(e.to_string()),
                            };
                        }
                        Some(q)
                            if q.config().queue_type == QueueType::PubSub
                                && !retain
                                && q.config().overflow_policy == OverflowPolicy::DropOldest =>
                        {
                            let (msg_id, matched) = router
                                .match_pubsub_ephemeral(&queue, &topic)
                                .unwrap_or((0, Default::default()));
                            drop(router);
                            if !matched.is_empty() {
                                let q_arc: Arc<str> = Arc::from(queue.as_str());
                                let t_arc: Arc<str> = Arc::from(topic.as_str());
                                self.dispatcher.deliver_pubsub_matched(
                                    &matched, &q_arc, &t_arc, msg_id, &payload, false,
                                );
                                if self.has_disconnected_grace_sessions() {
                                    let mut sessions = self.sessions.write().await;
                                    for sub_id in &matched {
                                        sessions.buffer_missed_message(sub_id, payload.clone());
                                    }
                                }
                            }
                            return MeshResponse::Published {
                                offset: 0,
                                deduplicated: false,
                                partition: 0,
                            };
                        }
                        _ => {}
                    }
                }

                let mut router = self.router.write().await;
                let q_type = router.get_queue(&queue).map(|q| q.config().queue_type);
                if let Some(q_type) = q_type {
                    match q_type {
                        QueueType::PubSub => {
                            let matched = router
                                .publish_pubsub(&queue, &topic, payload.clone(), retain)
                                .unwrap_or_default();
                            drop(router);

                            if !matched.is_empty() {
                                let q_arc: Arc<str> = Arc::from(queue.as_str());
                                let t_arc: Arc<str> = Arc::from(topic.as_str());
                                self.dispatcher.deliver_pubsub_matched(
                                    &matched, &q_arc, &t_arc, 0, &payload, retain,
                                );

                                if self.has_disconnected_grace_sessions() {
                                    let mut sessions = self.sessions.write().await;
                                    for sub_id in &matched {
                                        sessions.buffer_missed_message(sub_id, payload.clone());
                                    }
                                }
                            }
                            MeshResponse::Published {
                                offset: 0,
                                deduplicated: false,
                                partition: 0,
                            }
                        }
                        QueueType::SingleConsumer => {
                            let res = router.publish_work_queue_and_assign_concurrent(
                                &queue,
                                payload,
                                deliver_at_ms,
                                job_id,
                                priority,
                                repeat_every_ms,
                                vec![],
                                now_ms,
                            );
                            drop(router);
                            match res {
                                Ok((msg_id, deduplicated, assigned)) => {
                                    self.dispatch_assigned_work(&queue, assigned);
                                    MeshResponse::Published {
                                        offset: msg_id,
                                        deduplicated,
                                        partition: 0,
                                    }
                                }
                                Err(e) => MeshResponse::Error(e.to_string()),
                            }
                        }
                        QueueType::MultiConsumer => {
                            let res = if let Some(pid) = partition {
                                router
                                    .publish_stream_partition_concurrent(
                                        &queue,
                                        pid,
                                        payload,
                                        if topic.is_empty() { None } else { Some(topic) },
                                        now_ms,
                                    )
                                    .map(|off| (pid, off))
                            } else if !topic.is_empty() {
                                router.publish_stream_keyed_concurrent(
                                    &queue, &topic, payload, now_ms,
                                )
                            } else {
                                router
                                    .publish_stream_concurrent(&queue, payload)
                                    .map(|off| (0usize, off))
                            };
                            drop(router);
                            match res {
                                Ok((pid, offset)) => {
                                    self.dispatcher.notify_queue_watchers(
                                        &queue,
                                        ServerPush::StreamAvailable {
                                            queue: Arc::from(queue.as_str()),
                                        },
                                    );
                                    MeshResponse::Published {
                                        offset,
                                        deduplicated: false,
                                        partition: pid,
                                    }
                                }
                                Err(e) => MeshResponse::Error(e.to_string()),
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
                self.observe_now_ms(now_ms);
                {
                    let router = self.router.read().await;
                    match router.get_queue(&queue) {
                        None => return MeshResponse::Error(format!("Queue not found: {}", queue)),
                        Some(q) if q.queue_type() == QueueType::MultiConsumer => {
                            let byte_payloads = payloads.into_iter().map(Bytes::from).collect();
                            let published_count = router
                                .publish_stream_batch_concurrent(&queue, byte_payloads)
                                .map(|offsets| offsets.len() as u32)
                                .unwrap_or(0);
                            drop(router);
                            if published_count > 0 {
                                self.dispatcher.notify_queue_watchers(
                                    &queue,
                                    ServerPush::StreamAvailable {
                                        queue: Arc::from(queue.as_str()),
                                    },
                                );
                            }
                            return MeshResponse::BatchPublished {
                                count: published_count,
                            };
                        }
                        Some(q) if q.queue_type() == QueueType::SingleConsumer => {
                            let byte_payloads = payloads.into_iter().map(Bytes::from).collect();
                            let res = router.publish_work_queue_batch_and_assign_concurrent(
                                &queue,
                                byte_payloads,
                                deliver_at_ms,
                                now_ms,
                            );
                            drop(router);
                            return match res {
                                Ok((published_count, assigned)) => {
                                    self.dispatch_assigned_work(&queue, assigned);
                                    MeshResponse::BatchPublished {
                                        count: published_count,
                                    }
                                }
                                Err(e) => MeshResponse::Error(e.to_string()),
                            };
                        }
                        _ => {}
                    }
                }

                let mut router = self.router.write().await;
                let q_type = router.get_queue(&queue).map(|q| q.queue_type());
                if let Some(q_type) = q_type {
                    let mut published_count = 0u32;
                    match q_type {
                        QueueType::PubSub => {
                            let mut batch_matches = Vec::with_capacity(payloads.len());
                            for payload in payloads {
                                let payload_bytes = Bytes::from(payload);
                                match router.publish_pubsub(
                                    &queue,
                                    &topic,
                                    payload_bytes.clone(),
                                    retain,
                                ) {
                                    Ok(matched) => {
                                        if !matched.is_empty() {
                                            batch_matches.push((payload_bytes, matched));
                                        }
                                        published_count += 1;
                                    }
                                    Err(_) => break,
                                }
                            }
                            drop(router);

                            if !batch_matches.is_empty() {
                                let q_arc: Arc<str> = Arc::from(queue.as_str());
                                let t_arc: Arc<str> = Arc::from(topic.as_str());
                                for (idx, (payload_bytes, matched)) in
                                    batch_matches.iter().enumerate()
                                {
                                    self.dispatcher.deliver_pubsub_matched(
                                        matched,
                                        &q_arc,
                                        &t_arc,
                                        idx as u64,
                                        payload_bytes,
                                        retain,
                                    );
                                }
                                if self.has_disconnected_grace_sessions() {
                                    let mut sessions = self.sessions.write().await;
                                    for (payload_bytes, matched) in &batch_matches {
                                        for sub_id in matched {
                                            sessions.buffer_missed_message(
                                                sub_id,
                                                payload_bytes.clone(),
                                            );
                                        }
                                    }
                                }
                            }
                        }
                        QueueType::SingleConsumer => {
                            let byte_payloads = payloads.into_iter().map(Bytes::from).collect();
                            let res = router.publish_work_queue_batch_and_assign_concurrent(
                                &queue,
                                byte_payloads,
                                deliver_at_ms,
                                now_ms,
                            );
                            drop(router);
                            if let Ok((count, assigned)) = res {
                                published_count = count;
                                self.dispatch_assigned_work(&queue, assigned);
                            }
                        }
                        QueueType::MultiConsumer => {
                            let byte_payloads = payloads.into_iter().map(Bytes::from).collect();
                            if let Ok(offsets) = router.publish_stream_batch(&queue, byte_payloads)
                            {
                                published_count = offsets.len() as u32;
                            }
                            drop(router);
                            if published_count > 0 {
                                self.dispatcher.notify_queue_watchers(
                                    &queue,
                                    ServerPush::StreamAvailable {
                                        queue: Arc::from(queue.as_str()),
                                    },
                                );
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
                let prefix = format!("{}:", queue);
                let raw_pattern = pattern.strip_prefix(&prefix).unwrap_or(&pattern);
                let full_sub = format!("{}:{}", queue, raw_pattern);
                {
                    let mut router = self.router.write().await;
                    let _ = router.subscribe_pubsub(&queue, &session_id, raw_pattern);
                }
                {
                    let mut sessions = self.sessions.write().await;
                    sessions.add_subscription(&session_id, &full_sub);
                }
                MeshResponse::Ok
            }

            MeshCommand::Unsubscribe {
                queue,
                session_id,
                pattern,
            } => {
                let prefix = format!("{}:", queue);
                let raw_pattern = pattern.strip_prefix(&prefix).unwrap_or(&pattern);
                let full_sub = format!("{}:{}", queue, raw_pattern);
                {
                    let mut router = self.router.write().await;
                    let _ = router.unsubscribe_pubsub(&queue, &session_id, raw_pattern);
                    let _ = router.unregister_work_consumer_concurrent(&queue, &session_id);
                }
                {
                    let mut sessions = self.sessions.write().await;
                    sessions.remove_subscription(&session_id, &full_sub);
                    sessions.remove_subscription(&session_id, raw_pattern);
                }
                MeshResponse::Ok
            }

            MeshCommand::AcquireLease {
                queue,
                consumer_id,
                now_ms,
                lease_timeout_ms,
            } => {
                self.observe_now_ms(now_ms);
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

            MeshCommand::RegisterWorkConsumer {
                queue,
                consumer_id,
                prefetch,
                lease_timeout_ms,
                now_ms,
            } => {
                self.observe_now_ms(now_ms);
                let res = {
                    let router = self.router.read().await;
                    router.register_work_consumer_concurrent(
                        &queue,
                        &consumer_id,
                        prefetch,
                        lease_timeout_ms,
                        now_ms,
                    )
                };
                match res {
                    Ok(assigned) => {
                        let full_sub = format!("{}:", queue);
                        let mut sessions = self.sessions.write().await;
                        sessions.add_subscription(&consumer_id, &full_sub);
                        MeshResponse::WorkConsumerRegistered { assigned }
                    }
                    Err(e) => MeshResponse::Error(e.to_string()),
                }
            }

            MeshCommand::UnregisterWorkConsumer { queue, consumer_id } => {
                let router = self.router.read().await;
                let _ = router.unregister_work_consumer_concurrent(&queue, &consumer_id);
                MeshResponse::Ok
            }

            MeshCommand::Ack {
                queue,
                message_id,
                consumer_id,
            } => {
                let now_ms = self.observed_now_ms();
                let res = {
                    let router = self.router.read().await;
                    router.ack_work_and_assign_concurrent(&queue, message_id, &consumer_id, now_ms)
                };
                if let Ok((_acked, assigned)) = res {
                    self.dispatch_assigned_work(&queue, assigned);
                }
                MeshResponse::Ok
            }

            MeshCommand::AckWork {
                queue,
                message_ids,
                consumer_id,
                now_ms,
            } => {
                self.observe_now_ms(now_ms);
                let res = {
                    let router = self.router.read().await;
                    router.ack_work_batch_concurrent(&queue, &message_ids, &consumer_id, now_ms)
                };
                if let Ok((_acked, assigned)) = res {
                    self.dispatch_assigned_work(&queue, assigned);
                }
                MeshResponse::Ok
            }

            MeshCommand::PromoteDelayed { queue, now_ms } => {
                self.observe_now_ms(now_ms);
                let res = {
                    let router = self.router.read().await;
                    router.promote_delayed_and_assign_concurrent(&queue, now_ms)
                };
                if let Ok((_promoted, assigned)) = res {
                    self.dispatch_assigned_work(&queue, assigned);
                }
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
                self.observe_now_ms(now_ms);
                let res = {
                    let router = self.router.read().await;
                    router.nack_work_and_assign_concurrent(
                        &queue,
                        message_id,
                        &consumer_id,
                        max_retries,
                        backoff_delay_ms,
                        now_ms,
                    )
                };
                if let Ok((_outcome, assigned)) = res {
                    self.dispatch_queue_assigned_work(assigned);
                }
                MeshResponse::Ok
            }

            MeshCommand::JobProgress {
                queue,
                message_id,
                consumer_id,
                progress,
                data,
            } => {
                let now_ms = self.observed_now_ms();
                let router = self.router.read().await;
                let _ = router.update_work_progress_concurrent(
                    &queue,
                    message_id,
                    &consumer_id,
                    progress,
                    data.map(Bytes::from),
                    None,
                    now_ms,
                );
                MeshResponse::Ok
            }

            MeshCommand::CommitOffset {
                queue,
                group_id,
                offset,
                partition,
            } => {
                let router = self.router.read().await;
                let _ = router.commit_stream_partition_offset_concurrent(
                    &queue, partition, &group_id, offset,
                );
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
                self.disconnected_grace_flag.store(
                    sessions.has_disconnected_grace_sessions(),
                    Ordering::Release,
                );
                MeshResponse::SessionRegistered {
                    resume_token: token,
                    epoch,
                }
            }

            MeshCommand::DisconnectSession { session_id, now_ms } => {
                self.observe_now_ms(now_ms);
                {
                    let router = self.router.read().await;
                    let _ = router.unregister_work_consumer_all(&session_id);
                }
                let mut sessions = self.sessions.write().await;
                let _ = sessions.disconnect_session(&session_id, now_ms);
                self.disconnected_grace_flag.store(
                    sessions.has_disconnected_grace_sessions(),
                    Ordering::Release,
                );
                MeshResponse::Ok
            }

            MeshCommand::ResumeSession {
                session_id,
                resume_token,
                now_ms,
            } => {
                self.observe_now_ms(now_ms);
                let mut sessions = self.sessions.write().await;
                let res = sessions.resume_session(&session_id, &resume_token, now_ms);
                self.disconnected_grace_flag.store(
                    sessions.has_disconnected_grace_sessions(),
                    Ordering::Release,
                );
                match res {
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
                self.observe_now_ms(now_ms);
                let expired_subs: Vec<(String, Vec<String>)> = {
                    let mut sessions = self.sessions.write().await;
                    let expired_ids = sessions.expire_sessions(now_ms);
                    self.disconnected_grace_flag.store(
                        sessions.has_disconnected_grace_sessions(),
                        Ordering::Release,
                    );
                    expired_ids
                        .into_iter()
                        .filter_map(|sid| {
                            sessions
                                .get_session(&sid)
                                .map(|s| (sid, s.subscriptions.iter().cloned().collect()))
                        })
                        .collect()
                };
                if !expired_subs.is_empty() {
                    let mut router = self.router.write().await;
                    for (sid, subs) in expired_subs {
                        let _ = router.unregister_work_consumer_all(&sid);
                        for sub in subs {
                            if let Some((q, pat)) = sub.split_once(':') {
                                let _ = router.unsubscribe_pubsub(q, &sid, pat);
                            }
                        }
                    }
                }
                MeshResponse::Ok
            }

            MeshCommand::ExpireLease {
                queue,
                now_ms,
                max_retries,
            } => {
                self.observe_now_ms(now_ms);
                let res = {
                    let router = self.router.read().await;
                    router.expire_work_leases_and_assign_concurrent(&queue, now_ms, max_retries)
                };
                if let Ok((_outcomes, assigned)) = res {
                    self.dispatch_queue_assigned_work(assigned);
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

            MeshCommand::SetQueueStorageTier { name, storage_tier } => {
                let tier = StorageTier::from_str_name(&storage_tier);
                let router = self.router.read().await;
                match router.set_queue_storage_tier(&name, tier) {
                    Ok(()) => MeshResponse::Ok,
                    Err(e) => MeshResponse::Error(e.to_string()),
                }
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
                let now_ms = self.observed_now_ms();
                let res = {
                    let router = self.router.read().await;
                    router.replay_dlq_and_assign_concurrent(&dlq_name, &target_queue, limit, now_ms)
                };
                match res {
                    Ok((count, assigned)) => {
                        self.dispatch_assigned_work(&target_queue, assigned);
                        MeshResponse::Replayed { count }
                    }
                    Err(e) => MeshResponse::Error(e.to_string()),
                }
            }

            MeshCommand::PurgeQueue { queue_name } => {
                let router = self.router.read().await;
                match router.purge_queue_concurrent(&queue_name) {
                    Ok(count) => MeshResponse::Purged { count },
                    Err(e) => MeshResponse::Error(e.to_string()),
                }
            }

            MeshCommand::UpsertApiKey {
                id,
                name,
                tenant_id,
                role,
                permissions,
                token_hash,
                public_key,
                service,
                environment,
                created_at_ms,
            } => {
                let perms: Vec<Permission> = permissions
                    .iter()
                    .filter_map(|p| Permission::from_str_name(p))
                    .collect();
                let mut acls = self.acls.write().await;
                acls.upsert_api_key(AxonApiKeyEntry {
                    id,
                    name,
                    tenant_id,
                    role,
                    permissions: perms,
                    token_hash,
                    public_key,
                    service,
                    environment,
                    created_at_ms,
                });
                MeshResponse::Ok
            }

            MeshCommand::RevokeApiKey {
                id_or_name,
                tenant_id,
            } => {
                let mut acls = self.acls.write().await;
                let _ = acls.revoke_api_key(&id_or_name, tenant_id.as_deref());
                MeshResponse::Ok
            }

            MeshCommand::UpsertUser {
                name,
                tenant_id,
                role,
                permissions,
                password_hash,
                created_at_ms,
            } => {
                let perms: Vec<Permission> = permissions
                    .iter()
                    .filter_map(|p| Permission::from_str_name(p))
                    .collect();
                let mut acls = self.acls.write().await;
                acls.upsert_user(AxonUserEntry {
                    name,
                    tenant_id,
                    role,
                    permissions: perms,
                    password_hash,
                    created_at_ms,
                });
                MeshResponse::Ok
            }

            MeshCommand::RemoveUser { name, tenant_id } => {
                let mut acls = self.acls.write().await;
                let _ = acls.remove_user(&name, tenant_id.as_deref());
                MeshResponse::Ok
            }
        }
    }
}

impl RaftStateMachine<MeshTypeConfig> for AxonStateMachine {
    type SnapshotBuilder = AxonSnapshotBuilder;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId<u64>>, StoredMembership<u64, BasicNode>), StorageError<u64>> {
        let _gate = self.snapshot_gate.write().await;
        let last_applied = *self.last_applied_log.read().await;
        let last_membership = self.last_membership.read().await.clone();
        Ok((last_applied, last_membership))
    }

    async fn apply<I>(&mut self, entries: I) -> Result<Vec<MeshResponse>, StorageError<u64>>
    where
        I: IntoIterator<Item = Entry<MeshTypeConfig>> + Send,
        I::IntoIter: Send,
    {
        let _gate = self.snapshot_gate.read().await;

        let mut iter = entries.into_iter().peekable();
        let (lower, _) = iter.size_hint();
        let mut responses = Vec::with_capacity(lower);
        let mut latest_log_id = None;

        while let Some(entry) = iter.next() {
            let log_id = *entry.get_log_id();
            latest_log_id = Some(log_id);

            match entry.payload {
                EntryPayload::Blank => {
                    responses.push(MeshResponse::Ok);
                }
                EntryPayload::Normal(MeshCommand::Publish {
                    queue,
                    topic,
                    payload,
                    retain: false,
                    deliver_at_ms: None,
                    job_id: None,
                    priority: None,
                    partition,
                    repeat_every_ms: None,
                    now_ms,
                }) if topic.is_empty()
                    && matches!(
                        iter.peek().map(|e| &e.payload),
                        Some(EntryPayload::Normal(MeshCommand::Publish {
                            queue: q2,
                            topic: t2,
                            retain: false,
                            deliver_at_ms: None,
                            job_id: None,
                            priority: None,
                            partition: p2,
                            repeat_every_ms: None,
                            ..
                        })) if q2 == &queue && t2.is_empty() && *p2 == partition
                    ) =>
                {
                    let pid = partition.unwrap_or(0);
                    let coalesce_meta = {
                        let router = self.router.read().await;
                        match router.get_queue(&queue) {
                            Some(axon_engine::QueueInstance::MultiConsumer {
                                config,
                                processor,
                            }) => Some((
                                QueueType::MultiConsumer,
                                config.max_messages,
                                processor.len(),
                                processor.num_partitions(),
                            )),
                            Some(axon_engine::QueueInstance::SingleConsumer {
                                config,
                                processor,
                            }) if partition.is_none() => Some((
                                QueueType::SingleConsumer,
                                config.max_messages,
                                processor.total_messages(),
                                1,
                            )),
                            _ => None,
                        }
                    };

                    if let Some((q_type, max_msgs, cur_len, num_parts)) = coalesce_meta
                        && pid < num_parts
                        && cur_len.saturating_add(2) <= max_msgs
                    {
                        let mut max_now_ms = now_ms;
                        let mut batch_payloads = Vec::with_capacity(64);
                        batch_payloads.push(Bytes::from(payload));

                        while cur_len.saturating_add(batch_payloads.len()) < max_msgs {
                            let matches_next = matches!(
                                iter.peek().map(|e| &e.payload),
                                Some(EntryPayload::Normal(MeshCommand::Publish {
                                    queue: q2,
                                    topic: t2,
                                    retain: false,
                                    deliver_at_ms: None,
                                    job_id: None,
                                    priority: None,
                                    partition: p2,
                                    repeat_every_ms: None,
                                    ..
                                })) if q2 == &queue && t2.is_empty() && *p2 == partition
                            );
                            if !matches_next {
                                break;
                            }
                            let next_entry = iter.next().unwrap();
                            latest_log_id = Some(*next_entry.get_log_id());
                            if let EntryPayload::Normal(MeshCommand::Publish {
                                payload: next_payload,
                                now_ms: next_now_ms,
                                ..
                            }) = next_entry.payload
                            {
                                max_now_ms = max_now_ms.max(next_now_ms);
                                batch_payloads.push(Bytes::from(next_payload));
                            }
                        }

                        self.observe_now_ms(max_now_ms);
                        let run_len = batch_payloads.len();
                        if q_type == QueueType::MultiConsumer {
                            let batch_res = {
                                let router = self.router.read().await;
                                router.publish_stream_batch_partition_concurrent(
                                    &queue,
                                    pid,
                                    batch_payloads,
                                    max_now_ms,
                                )
                            };
                            match batch_res {
                                Ok(offsets) => {
                                    if !offsets.is_empty() {
                                        self.dispatcher.notify_queue_watchers(
                                            &queue,
                                            ServerPush::StreamAvailable {
                                                queue: Arc::from(queue.as_str()),
                                            },
                                        );
                                    }
                                    for offset in offsets {
                                        responses.push(MeshResponse::Published {
                                            offset,
                                            deduplicated: false,
                                            partition: pid,
                                        });
                                    }
                                }
                                Err(e) => {
                                    let msg = e.to_string();
                                    for _ in 0..run_len {
                                        responses.push(MeshResponse::Error(msg.clone()));
                                    }
                                }
                            }
                        } else {
                            let batch_res = {
                                let router = self.router.read().await;
                                router.publish_work_queue_batch_ids_and_assign_concurrent(
                                    &queue,
                                    batch_payloads,
                                    None,
                                    max_now_ms,
                                )
                            };
                            match batch_res {
                                Ok((ids, assigned)) => {
                                    self.dispatch_assigned_work(&queue, assigned);
                                    for id in ids {
                                        responses.push(MeshResponse::Published {
                                            offset: id,
                                            deduplicated: false,
                                            partition: 0,
                                        });
                                    }
                                }
                                Err(e) => {
                                    let msg = e.to_string();
                                    for _ in 0..run_len {
                                        responses.push(MeshResponse::Error(msg.clone()));
                                    }
                                }
                            }
                        }
                    } else {
                        let resp = self
                            .apply_command(MeshCommand::Publish {
                                queue,
                                topic,
                                payload,
                                retain: false,
                                deliver_at_ms: None,
                                job_id: None,
                                priority: None,
                                partition,
                                repeat_every_ms: None,
                                now_ms,
                            })
                            .await;
                        responses.push(resp);
                    }
                }
                EntryPayload::Normal(MeshCommand::AckWork {
                    queue,
                    mut message_ids,
                    consumer_id,
                    now_ms,
                }) if matches!(
                    iter.peek().map(|e| &e.payload),
                    Some(EntryPayload::Normal(MeshCommand::AckWork {
                        queue: q2,
                        consumer_id: c2,
                        ..
                    })) if q2 == &queue && c2 == &consumer_id
                ) =>
                {
                    let mut max_now_ms = now_ms;
                    let mut run_entries = 1usize;
                    while matches!(
                        iter.peek().map(|e| &e.payload),
                        Some(EntryPayload::Normal(MeshCommand::AckWork {
                            queue: q2,
                            consumer_id: c2,
                            ..
                        })) if q2 == &queue && c2 == &consumer_id
                    ) {
                        let next_entry = iter.next().unwrap();
                        latest_log_id = Some(*next_entry.get_log_id());
                        if let EntryPayload::Normal(MeshCommand::AckWork {
                            message_ids: next_ids,
                            now_ms: next_now_ms,
                            ..
                        }) = next_entry.payload
                        {
                            max_now_ms = max_now_ms.max(next_now_ms);
                            message_ids.extend(next_ids);
                            run_entries += 1;
                        }
                    }

                    self.observe_now_ms(max_now_ms);
                    let res = {
                        let router = self.router.read().await;
                        router.ack_work_batch_concurrent(
                            &queue,
                            &message_ids,
                            &consumer_id,
                            max_now_ms,
                        )
                    };
                    if let Ok((_acked, assigned)) = res {
                        self.dispatch_assigned_work(&queue, assigned);
                    }
                    for _ in 0..run_entries {
                        responses.push(MeshResponse::Ok);
                    }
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
        let _gate = self.snapshot_gate.write().await;

        let (last_applied_log, last_membership, envelope) =
            self.capture_snapshot_envelope_unlocked().await;
        let data = axon_protocol::json::to_vec(&envelope).unwrap_or_default();

        AxonSnapshotBuilder {
            group_id: self.group_id,
            data,
            last_applied_log,
            last_membership,
            persistence_dir: self.persistence_dir.clone(),
            router: self.router.clone(),
            current_snapshot: self.current_snapshot.clone(),
            snapshot_gate: self.snapshot_gate.clone(),
        }
    }

    async fn begin_receiving_snapshot(
        &mut self,
    ) -> Result<Box<Cursor<Vec<u8>>>, StorageError<u64>> {
        Ok(Box::new(Cursor::new(Vec::new())))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<u64, BasicNode>,
        snapshot: Box<Cursor<Vec<u8>>>,
    ) -> Result<(), StorageError<u64>> {
        let _gate = self.snapshot_gate.write().await;

        let snap_bytes = snapshot.into_inner();
        if !snap_bytes.is_empty() {
            let full_snapshot_opt = if let Ok(envelope) =
                axon_protocol::json::from_slice::<SnapshotEnvelope>(&snap_bytes)
            {
                Some(envelope.snapshot)
            } else {
                axon_protocol::json::from_slice::<AxonFullSnapshot>(&snap_bytes).ok()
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
                self.rehydrate_subscriptions_and_grace().await;
            }
        }

        let mut last_applied = self.last_applied_log.write().await;
        *last_applied = meta.last_log_id;
        drop(last_applied);
        let mut last_membership = self.last_membership.write().await;
        *last_membership = meta.last_membership.clone();
        drop(last_membership);

        self.save_snapshot_to_disk_unlocked()
            .await
            .map_err(StorageError::new)?;
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<MeshTypeConfig>>, StorageError<u64>> {
        let _gate = self.snapshot_gate.write().await;
        let snap = self.current_snapshot.read().await.clone();
        Ok(snap)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axon_engine::quotas::TenantQuotas;
    use std::sync::atomic::{AtomicBool, Ordering};
    use webergency_stack_core::consensus::LeaderId;
    use webergency_stack_core::rt::{Runtime, block_on, spawn};

    #[test]
    fn test_durable_snapshot_persistence_and_io_error_propagation() {
        block_on(async {
            let base =
                std::env::temp_dir().join(format!("axon-sm-durable-test-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&base);
            std::fs::create_dir_all(&base).unwrap();

            // 1. Valid persistence directory writes snapshot.json and snapshot_meta.json durably
            let snap_dir = base.join("valid_snap");
            let mut sm = AxonStateMachine::default().with_persistence_dir(&snap_dir);
            sm.apply_command(MeshCommand::UpsertQueue {
                name: "durable.jobs".to_string(),
                queue_type: "single_consumer".to_string(),
                max_messages: 1000,
                max_bytes: 1024 * 1024,
                overflow_policy: "reject".to_string(),
                dlq: None,
                partitions: None,
            })
            .await;

            let mut builder = sm.get_snapshot_builder().await;
            let built = builder.build_snapshot().await.expect("build_snapshot ok");
            assert!(snap_dir.join("snapshot.json").exists());
            assert!(snap_dir.join("snapshot_meta.json").exists());
            assert!(!snap_dir.join("snapshot.json.tmp").exists());
            assert!(!snap_dir.join("snapshot_meta.json.tmp").exists());

            // Reload into fresh state machine
            let mut sm_reloaded = AxonStateMachine::default().with_persistence_dir(&snap_dir);
            assert!(sm_reloaded.load_snapshot_from_disk().await.unwrap());
            assert!(
                sm_reloaded
                    .router()
                    .read()
                    .await
                    .get_queue("durable.jobs")
                    .is_some()
            );

            // 2. Unwritable persistence path (pointing beneath a regular file) MUST propagate StorageError
            let blocker_file = base.join("not_a_directory");
            std::fs::write(&blocker_file, b"regular file").unwrap();
            let invalid_dir = blocker_file.join("nested");

            let mut bad_sm = AxonStateMachine::default().with_persistence_dir(&invalid_dir);
            let mut bad_builder = bad_sm.get_snapshot_builder().await;
            let build_err = bad_builder
                .build_snapshot()
                .await
                .expect_err("build_snapshot must propagate disk I/O error");
            assert!(build_err.message.contains("consensus I/O error"));

            let install_err = bad_sm
                .install_snapshot(&built.meta, built.snapshot)
                .await
                .expect_err("install_snapshot must propagate disk I/O error");
            assert!(install_err.message.contains("consensus I/O error"));

            let _ = std::fs::remove_dir_all(&base);
        });
    }

    fn assert_snapshot_log_consistency(snap: &Snapshot<MeshTypeConfig>) -> u64 {
        let idx = snap.meta.last_log_id.map(|l| l.index).unwrap_or(0);
        assert_eq!(
            idx % 4,
            0,
            "snapshot log index {idx} must align with 4-entry batch boundaries"
        );
        let expected_count = (idx / 4) as usize;
        let bytes = snap.snapshot.get_ref();
        let env: SnapshotEnvelope =
            axon_protocol::json::from_slice(bytes).expect("valid SnapshotEnvelope JSON");
        assert_eq!(
            env.snapshot.router.queues.len(),
            expected_count,
            "router queue count mismatch at log index {idx}"
        );
        assert_eq!(
            env.snapshot.sessions.sessions.len(),
            expected_count,
            "session count mismatch at log index {idx}"
        );
        assert_eq!(
            env.snapshot.acls.rules.len(),
            expected_count,
            "acl rule count mismatch at log index {idx}"
        );
        assert_eq!(
            env.snapshot.quotas.quotas.len(),
            expected_count,
            "tenant quota count mismatch at log index {idx}"
        );
        idx
    }

    #[test]
    fn test_consistent_snapshot_under_concurrent_apply_and_snapshot_export() {
        let rt = Runtime::new().unwrap();
        rt.block_on(async {
            let snap_dir = std::env::temp_dir().join(format!(
                "axon-sm-concurrent-snap-test-{}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&snap_dir);
            std::fs::create_dir_all(&snap_dir).unwrap();

            let mut sm = AxonStateMachine::default().with_persistence_dir(&snap_dir);
            let done = Arc::new(AtomicBool::new(false));

            let mut sm_writer = sm.clone();
            let done_writer = done.clone();
            let writer_task = spawn(async move {
                let leader = LeaderId::new(1, 1);
                for step in 1u64..=60 {
                    let base = (step - 1) * 4;
                    let batch = vec![
                        Entry {
                            log_id: LogId::new(leader, base + 1),
                            payload: EntryPayload::Normal(MeshCommand::UpsertQueue {
                                name: format!("q-{step}"),
                                queue_type: "single_consumer".to_string(),
                                max_messages: 100,
                                max_bytes: 65536,
                                overflow_policy: "reject".to_string(),
                                dlq: None,
                                partitions: None,
                            }),
                        },
                        Entry {
                            log_id: LogId::new(leader, base + 2),
                            payload: EntryPayload::Normal(MeshCommand::RegisterSession {
                                session_id: format!("sess-{step}"),
                                requested_grace_ms: 5_000,
                                max_grace_ms: 10_000,
                            }),
                        },
                        Entry {
                            log_id: LogId::new(leader, base + 3),
                            payload: EntryPayload::Normal(MeshCommand::UpsertAcl {
                                tenant_id: format!("t-{step}"),
                                role: format!("role-{step}"),
                                permissions: vec!["publish".to_string()],
                                pattern: "*".to_string(),
                            }),
                        },
                        Entry {
                            log_id: LogId::new(leader, base + 4),
                            payload: EntryPayload::Normal(MeshCommand::UpsertTenantQuotas {
                                tenant_id: format!("t-{step}"),
                                quotas: TenantQuotas::default(),
                            }),
                        },
                    ];
                    let res = sm_writer.apply(batch).await.expect("apply batch ok");
                    assert_eq!(res.len(), 4);
                }
                done_writer.store(true, Ordering::Release);
            });

            let mut sm_builder_reader = sm.clone();
            let done_builder = done.clone();
            let builder_task = spawn(async move {
                let mut checks = 0usize;
                loop {
                    let mut builder = sm_builder_reader.get_snapshot_builder().await;
                    let snap = builder.build_snapshot().await.expect("build_snapshot ok");
                    assert_snapshot_log_consistency(&snap);
                    checks += 1;
                    if done_builder.load(Ordering::Acquire) && checks >= 4 {
                        break;
                    }
                }
                checks
            });

            let mut sm_disk_saver = sm.clone();
            let done_saver = done.clone();
            let saver_task = spawn(async move {
                let mut checks = 0usize;
                loop {
                    sm_disk_saver
                        .save_snapshot_to_disk()
                        .await
                        .expect("save_snapshot_to_disk ok");
                    if let Some(cur) = sm_disk_saver
                        .get_current_snapshot()
                        .await
                        .expect("get_current_snapshot ok")
                    {
                        assert_snapshot_log_consistency(&cur);
                    }
                    checks += 1;
                    if done_saver.load(Ordering::Acquire) && checks >= 4 {
                        break;
                    }
                }
                checks
            });

            writer_task.await.unwrap();
            let builder_checks = builder_task.await.unwrap();
            let saver_checks = saver_task.await.unwrap();
            assert!(builder_checks >= 4);
            assert!(saver_checks >= 4);

            // Final snapshot save + reload must reflect all 60 batches (log index 240)
            sm.save_snapshot_to_disk()
                .await
                .expect("final save_snapshot_to_disk ok");
            let final_cur = sm
                .get_current_snapshot()
                .await
                .unwrap()
                .expect("current snapshot present");
            assert_eq!(assert_snapshot_log_consistency(&final_cur), 240);

            let mut reloaded = AxonStateMachine::default().with_persistence_dir(&snap_dir);
            assert!(reloaded.load_snapshot_from_disk().await.unwrap());
            let (applied_log, _) = reloaded.applied_state().await.unwrap();
            assert_eq!(applied_log, Some(LogId::new(LeaderId::new(1, 1), 240)));
            let router_snap = reloaded.router().read().await.export_snapshot();
            let sessions_snap = reloaded.sessions().read().await.export_snapshot();
            let acls_snap = reloaded.acls().read().await.export_snapshot();
            let quotas_snap = reloaded.quotas().read().await.export_snapshot();
            assert_eq!(router_snap.queues.len(), 60);
            assert_eq!(sessions_snap.sessions.len(), 60);
            assert_eq!(acls_snap.rules.len(), 60);
            assert_eq!(quotas_snap.quotas.len(), 60);

            let _ = std::fs::remove_dir_all(&snap_dir);
        });
    }
}
