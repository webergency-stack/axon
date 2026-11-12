use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use webergency_stack_core::rt::{
    AsyncRwLock as RwLock, CancellationToken, JoinHandle, mpsc, oneshot, select, spawn,
};

use axon_storage::RaftLogStore;
use webergency_stack_core::consensus::storage::{FileRaftLogStore, RaftLogStorage};
use webergency_stack_core::consensus::{BasicNode, Config, Raft};

use crate::network::{MeshNetworkFactory, MeshNetworkHub};
use crate::sharding::{shard_id_for_key, shard_id_for_partition};
use crate::state_machine::AxonStateMachine;
use crate::types::{MeshCommand, MeshResponse, MeshTypeConfig};
use crate::write_many_or_forward_for_shard;

pub const DEFAULT_RAFT_GROUPS: usize = 4;
const MAX_GROUP_COALESCED_CMDS: usize = 512;

struct QueuedGroupBatch {
    cmds: Vec<MeshCommand>,
    tx: oneshot::Sender<Result<Vec<MeshResponse>, String>>,
}

fn spawn_group_flusher(
    group_id: usize,
    raft: Raft<MeshTypeConfig>,
    hub: MeshNetworkHub,
    cluster_secret: Arc<str>,
    standalone_fast: bool,
    cancel: CancellationToken,
) -> (mpsc::Sender<QueuedGroupBatch>, JoinHandle<()>) {
    let (tx, mut rx) = mpsc::channel::<QueuedGroupBatch>(4096);
    let handle = spawn(async move {
        loop {
            let first = select! {
                _ = cancel.cancelled() => break,
                item = rx.recv() => match item {
                    Some(b) => b,
                    None => break,
                },
            };

            let mut total_cmds = first.cmds.len();
            let mut drained = Vec::with_capacity(16);
            drained.push(first);

            if total_cmds == 1 {
                match rx.try_recv() {
                    Some(second) => {
                        total_cmds += second.cmds.len();
                        drained.push(second);
                    }
                    None => {
                        std::thread::yield_now();
                    }
                }
            }

            while total_cmds < MAX_GROUP_COALESCED_CMDS
                && let Some(next) = rx.try_recv()
            {
                total_cmds += next.cmds.len();
                drained.push(next);
            }

            let mut flat_cmds = Vec::with_capacity(total_cmds);
            let mut callers = Vec::with_capacity(drained.len());
            for item in drained {
                let count = item.cmds.len();
                flat_cmds.extend(item.cmds);
                callers.push((item.tx, count));
            }

            match write_many_or_forward_for_shard(
                &raft,
                &hub,
                group_id as u16,
                &cluster_secret,
                flat_cmds,
                standalone_fast,
            )
            .await
            {
                Ok(resps) => {
                    let mut iter = resps.into_iter();
                    for (caller_tx, count) in callers {
                        let chunk: Vec<MeshResponse> = iter.by_ref().take(count).collect();
                        let _ = caller_tx.send(Ok(chunk));
                    }
                }
                Err(err) => {
                    for (caller_tx, _) in callers {
                        let _ = caller_tx.send(Err(err.clone()));
                    }
                }
            }
        }
    });
    (tx, handle)
}

/// Coordinates independent `MeshNetworkHub` instances per Raft consensus group (`group_id`).
#[derive(Clone)]
pub struct MultiRaftNetworkHub {
    groups: Arc<RwLock<HashMap<usize, MeshNetworkHub>>>,
}

impl Default for MultiRaftNetworkHub {
    fn default() -> Self {
        Self::new(DEFAULT_RAFT_GROUPS)
    }
}

impl MultiRaftNetworkHub {
    pub fn new(num_groups: usize) -> Self {
        let mut map = HashMap::with_capacity(num_groups.max(1));
        for g in 0..num_groups.max(1) {
            map.insert(g, MeshNetworkHub::new());
        }
        Self {
            groups: Arc::new(RwLock::new(map)),
        }
    }

    pub fn with_group0_hub(num_groups: usize, group0_hub: MeshNetworkHub) -> Self {
        let mut map = HashMap::with_capacity(num_groups.max(1));
        map.insert(0, group0_hub);
        for g in 1..num_groups.max(1) {
            map.insert(g, MeshNetworkHub::new());
        }
        Self {
            groups: Arc::new(RwLock::new(map)),
        }
    }

    pub async fn hub_for_group(&self, group_id: usize) -> MeshNetworkHub {
        let mut guard = self.groups.write().await;
        guard.entry(group_id).or_default().clone()
    }
}

/// Multi-Raft consensus coordinator that partitions `total_shards` (e.g., 360 shards) across
/// `num_groups` independent `Raft<MeshTypeConfig>` consensus groups per node, eliminating single-leader
/// write serialization bottlenecks.
#[derive(Clone)]
pub struct MultiRaftNode {
    node_id: u64,
    num_groups: usize,
    total_shards: usize,
    groups: Vec<Raft<MeshTypeConfig>>,
    hubs: Vec<MeshNetworkHub>,
    group_txs: Vec<mpsc::Sender<QueuedGroupBatch>>,
    flusher_cancel: CancellationToken,
    flusher_handles: Arc<std::sync::Mutex<Vec<JoinHandle<()>>>>,
    group_state_machines: Vec<AxonStateMachine>,
    state_machine: AxonStateMachine,
    cluster_secret: Arc<str>,
    standalone: bool,
    group_recovered: Vec<bool>,
    shutting_down: Arc<AtomicBool>,
}

impl MultiRaftNode {
    /// Starts `num_groups` independent in-memory Raft consensus instances on `node_id` sharing `state_machine`.
    pub async fn start(
        node_id: u64,
        num_groups: usize,
        total_shards: usize,
        state_machine: AxonStateMachine,
        multi_hub: &MultiRaftNetworkHub,
        cluster_secret: &str,
    ) -> Result<Self, String> {
        let num_groups = num_groups.max(1);
        let total_shards = total_shards.max(1);

        let mut groups = Vec::with_capacity(num_groups);
        let mut hubs = Vec::with_capacity(num_groups);
        let mut group_state_machines = Vec::with_capacity(num_groups);

        for group_id in 0..num_groups {
            let hub = multi_hub.hub_for_group(group_id).await;
            let raft_cfg = Config {
                election_timeout_min: 100,
                election_timeout_max: 200,
                heartbeat_interval: 30,
                snapshot_logs_since_last: 32_768,
                max_in_snapshot_log_to_keep: 2_048,
                ..Default::default()
            };
            let log_store = RaftLogStore::<MeshTypeConfig>::new();
            let network =
                MeshNetworkFactory::new(hub.clone(), cluster_secret).with_shard_id(group_id as u16);

            let group_sm = if group_id == 0 {
                state_machine.clone()
            } else {
                state_machine.fork_for_group(group_id, None)
            };

            let raft = Raft::new(
                node_id,
                Arc::new(raft_cfg),
                network,
                log_store,
                group_sm.clone(),
            )
            .await
            .map_err(|e| e.to_string())?;

            hub.register(node_id, raft.clone()).await;
            if group_id == 0 {
                hub.register_state_machine(node_id, state_machine.clone())
                    .await;
            }
            groups.push(raft);
            hubs.push(hub);
            group_state_machines.push(group_sm);
        }

        let cluster_secret_arc: Arc<str> = Arc::from(cluster_secret);
        let flusher_cancel = CancellationToken::new();
        let mut group_txs = Vec::with_capacity(num_groups);
        let mut flusher_handles = Vec::with_capacity(num_groups);
        for gid in 0..num_groups {
            let (tx, handle) = spawn_group_flusher(
                gid,
                groups[gid].clone(),
                hubs[gid].clone(),
                cluster_secret_arc.clone(),
                false,
                flusher_cancel.clone(),
            );
            group_txs.push(tx);
            flusher_handles.push(handle);
        }
        Ok(Self {
            node_id,
            num_groups,
            total_shards,
            groups,
            hubs,
            group_txs,
            flusher_cancel,
            flusher_handles: Arc::new(std::sync::Mutex::new(flusher_handles)),
            group_state_machines,
            state_machine,
            cluster_secret: cluster_secret_arc,
            standalone: false,
            group_recovered: vec![false; num_groups],
            shutting_down: Arc::new(AtomicBool::new(false)),
        })
    }

    /// Starts `num_groups` persistent `FileRaftLogStore`-backed Raft consensus instances under `raft_dir`.
    ///
    /// Group `0` (`<raft_dir>`) replays its WAL first so all queue definitions, ACLs, sessions, and
    /// storage-tier configurations exist before Groups `1..num_groups` (`<raft_dir>/group_{g}`)
    /// replay sharded data-plane commands.
    #[allow(clippy::too_many_arguments)]
    pub async fn start_persistent(
        node_id: u64,
        num_groups: usize,
        total_shards: usize,
        raft_dir: &Path,
        mut state_machine: AxonStateMachine,
        multi_hub: &MultiRaftNetworkHub,
        cluster_secret: &str,
        snap_loaded: bool,
        standalone: bool,
    ) -> Result<(Self, bool), String> {
        let num_groups = num_groups.max(1);
        let total_shards = total_shards.max(1);

        state_machine.router().read().await.set_replaying(true);

        // 1. Open and replay Group 0 (control plane + shard 0) FIRST
        let mut log_store_0 = FileRaftLogStore::<MeshTypeConfig>::open(raft_dir).map_err(|e| {
            format!(
                "Failed to open persistent Raft WAL at {}: {e}",
                raft_dir.display()
            )
        })?;
        let ls0_state = log_store_0
            .get_log_state()
            .await
            .map_err(|e| format!("Failed to read Group 0 log state: {e}"))?;
        let ls0_has_state = ls0_state.last_log_id.is_some()
            || ls0_state.last_purged_log_id.is_some()
            || log_store_0.read_vote().await.ok().flatten().is_some();
        let wal0_replayed = state_machine.replay_wal_from_disk(&mut log_store_0).await?;

        let mut log_stores = Vec::with_capacity(num_groups);
        let mut group_state_machines = Vec::with_capacity(num_groups);
        let mut group_recovered = Vec::with_capacity(num_groups);

        log_stores.push(log_store_0);
        group_state_machines.push(state_machine.clone());
        group_recovered.push(snap_loaded || wal0_replayed || ls0_has_state);

        // 2. Open and replay Groups 1..num_groups
        for group_id in 1..num_groups {
            let group_dir = raft_dir.join(format!("group_{group_id}"));
            let mut group_sm = state_machine.fork_for_group(group_id, Some(group_dir.clone()));
            let meta_loaded = if snap_loaded {
                group_sm.load_group_meta_from_disk().await?
            } else {
                false
            };

            let mut group_ls =
                FileRaftLogStore::<MeshTypeConfig>::open(&group_dir).map_err(|e| {
                    format!(
                        "Failed to open persistent Raft WAL at {}: {e}",
                        group_dir.display()
                    )
                })?;
            let ls_state = group_ls
                .get_log_state()
                .await
                .map_err(|e| format!("Failed to read Group {group_id} log state: {e}"))?;
            let ls_has_state = ls_state.last_log_id.is_some()
                || ls_state.last_purged_log_id.is_some()
                || group_ls.read_vote().await.ok().flatten().is_some();
            let group_replayed = group_sm.replay_wal_from_disk(&mut group_ls).await?;

            log_stores.push(group_ls);
            group_state_machines.push(group_sm);
            group_recovered.push(meta_loaded || group_replayed || ls_has_state);
        }

        // Reconcile stream WAL offsets now that Raft log replay across all groups is complete
        state_machine.router().read().await.set_replaying(false);

        let mut groups = Vec::with_capacity(num_groups);
        let mut hubs = Vec::with_capacity(num_groups);

        for (group_id, (log_store, group_sm)) in log_stores
            .into_iter()
            .zip(group_state_machines.iter().cloned())
            .enumerate()
        {
            let hub = multi_hub.hub_for_group(group_id).await;
            let raft_cfg = Config {
                election_timeout_min: 150,
                election_timeout_max: 300,
                heartbeat_interval: 50,
                snapshot_logs_since_last: 32_768,
                max_in_snapshot_log_to_keep: 2_048,
                ..Default::default()
            };
            let network =
                MeshNetworkFactory::new(hub.clone(), cluster_secret).with_shard_id(group_id as u16);

            let raft = Raft::new(node_id, Arc::new(raft_cfg), network, log_store, group_sm)
                .await
                .map_err(|e| format!("Failed to start Raft group {group_id}: {e}"))?;

            hub.register(node_id, raft.clone()).await;
            if group_id == 0 {
                hub.register_state_machine(node_id, state_machine.clone())
                    .await;
            }
            groups.push(raft);
            hubs.push(hub);
        }

        let any_recovered = group_recovered.iter().copied().any(|r| r);
        let cluster_secret_arc: Arc<str> = Arc::from(cluster_secret);
        let flusher_cancel = CancellationToken::new();
        let mut group_txs = Vec::with_capacity(num_groups);
        let mut flusher_handles = Vec::with_capacity(num_groups);
        for gid in 0..num_groups {
            let (tx, handle) = spawn_group_flusher(
                gid,
                groups[gid].clone(),
                hubs[gid].clone(),
                cluster_secret_arc.clone(),
                standalone,
                flusher_cancel.clone(),
            );
            group_txs.push(tx);
            flusher_handles.push(handle);
        }
        Ok((
            Self {
                node_id,
                num_groups,
                total_shards,
                groups,
                hubs,
                group_txs,
                flusher_cancel,
                flusher_handles: Arc::new(std::sync::Mutex::new(flusher_handles)),
                group_state_machines,
                state_machine,
                cluster_secret: cluster_secret_arc,
                standalone,
                group_recovered,
                shutting_down: Arc::new(AtomicBool::new(false)),
            },
            any_recovered,
        ))
    }

    pub fn node_id(&self) -> u64 {
        self.node_id
    }

    pub fn num_groups(&self) -> usize {
        self.num_groups
    }

    pub fn total_shards(&self) -> usize {
        self.total_shards
    }

    pub fn is_standalone(&self) -> bool {
        self.standalone
    }

    pub fn cluster_secret(&self) -> &str {
        &self.cluster_secret
    }

    pub fn groups_slice(&self) -> &[Raft<MeshTypeConfig>] {
        &self.groups
    }

    pub fn state_machine(&self) -> &AxonStateMachine {
        &self.state_machine
    }

    /// Initializes cluster membership across all Raft groups on this bootstrap node.
    pub async fn initialize_all(&self, members: BTreeMap<u64, BasicNode>) -> Result<(), String> {
        for raft in &self.groups {
            raft.initialize(members.clone())
                .await
                .map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    /// Initializes any Raft groups that did not recover persisted membership/log state from disk,
    /// and triggers immediate leader election on groups that did recover.
    pub async fn initialize_unrecovered(
        &self,
        members: BTreeMap<u64, BasicNode>,
    ) -> Result<(), String> {
        for (group_id, raft) in self.groups.iter().enumerate() {
            if !self.group_recovered.get(group_id).copied().unwrap_or(false) {
                let _ = raft.initialize(members.clone()).await;
            } else {
                let _ = raft.trigger().elect().await;
            }
        }
        Ok(())
    }

    /// Persists snapshot + per-group `snapshot_meta.json` across all groups on graceful shutdown.
    pub async fn save_snapshots_to_disk(&self) -> Result<(), String> {
        for sm in &self.group_state_machines {
            sm.save_snapshot_to_disk()
                .await
                .map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    /// Computes the logical shard ID (`0..total_shards`) for a given `MeshCommand`.
    pub fn shard_id_for_command(&self, cmd: &MeshCommand) -> Option<usize> {
        if cmd.is_control_plane() {
            return None;
        }
        match cmd {
            MeshCommand::Publish {
                queue,
                partition: Some(p),
                ..
            } => Some(shard_id_for_partition(queue, *p, self.total_shards)),
            MeshCommand::CommitOffset {
                queue, partition, ..
            } => Some(shard_id_for_partition(queue, *partition, self.total_shards)),
            _ => cmd
                .routing_key()
                .map(|k| shard_id_for_key(k, self.total_shards)),
        }
    }

    /// Computes the Raft consensus group ID (`0..num_groups`) responsible for `cmd`.
    pub fn group_id_for_command(&self, cmd: &MeshCommand) -> usize {
        if self.num_groups <= 1 || cmd.is_control_plane() {
            return 0;
        }
        match self.shard_id_for_command(cmd) {
            Some(shard_id) => shard_id % self.num_groups,
            None => 0,
        }
    }

    /// Computes the Raft consensus group ID (`0..num_groups`) using an optional per-connection
    /// coalescing hint on standalone nodes so single-connection pipelined writes batch into a
    /// single group's `F_FULLFSYNC` while multiple connections spread evenly across all groups.
    #[inline]
    pub fn group_id_for_command_with_hint(
        &self,
        cmd: &MeshCommand,
        shard_hint: Option<usize>,
    ) -> usize {
        if self.num_groups <= 1 || cmd.is_control_plane() {
            return 0;
        }
        if self.standalone
            && let Some(hint) = shard_hint
        {
            return hint % self.num_groups;
        }
        self.group_id_for_command(cmd)
    }

    /// Returns a reference to the `Raft` instance for `group_id`.
    pub fn raft_for_group(&self, group_id: usize) -> &Raft<MeshTypeConfig> {
        &self.groups[group_id % self.num_groups]
    }

    async fn submit_group_batch(
        &self,
        group_id: usize,
        cmds: Vec<MeshCommand>,
    ) -> Result<Vec<MeshResponse>, String> {
        if cmds.is_empty() {
            return Ok(Vec::new());
        }
        let (tx, rx) = oneshot::channel();
        self.group_txs[group_id]
            .send(QueuedGroupBatch { cmds, tx })
            .await
            .map_err(|_| "MultiRaftNode group flusher stopped".to_string())?;
        rx.await
            .unwrap_or_else(|_| Err("MultiRaftNode group flusher stopped".to_string()))
    }

    /// Routes `cmd` to its assigned Raft consensus group (or forwards to that group's leader).
    pub async fn write_or_forward(&self, cmd: MeshCommand) -> Result<MeshResponse, String> {
        self.write_or_forward_with_hint(cmd, None).await
    }

    /// Routes `cmd` to its assigned Raft consensus group using an optional connection `shard_hint`.
    pub async fn write_or_forward_with_hint(
        &self,
        cmd: MeshCommand,
        shard_hint: Option<usize>,
    ) -> Result<MeshResponse, String> {
        if self.shutting_down.load(Ordering::Acquire) {
            return Err("MultiRaftNode is shutting down".to_string());
        }
        let group_id = self.group_id_for_command_with_hint(&cmd, shard_hint);
        let mut resps = self.submit_group_batch(group_id, vec![cmd]).await?;
        resps
            .pop()
            .ok_or_else(|| "Empty batch response".to_string())
    }

    /// Routes an ordered batch of commands (`cmds`) to their assigned Raft consensus group(s),
    /// preserving strict per-connection FIFO log & WAL ordering while coalescing across connections.
    pub async fn write_batch_or_forward_with_hint(
        &self,
        cmds: Vec<MeshCommand>,
        shard_hint: Option<usize>,
    ) -> Result<Vec<MeshResponse>, String> {
        if cmds.is_empty() {
            return Ok(Vec::new());
        }
        if self.shutting_down.load(Ordering::Acquire) {
            return Err("MultiRaftNode is shutting down".to_string());
        }
        let first_group = self.group_id_for_command_with_hint(&cmds[0], shard_hint);
        let single_group = self.num_groups <= 1
            || cmds[1..]
                .iter()
                .all(|c| self.group_id_for_command_with_hint(c, shard_hint) == first_group);
        if single_group {
            return self.submit_group_batch(first_group, cmds).await;
        }

        let total = cmds.len();
        let mut per_group: Vec<Vec<(usize, MeshCommand)>> =
            (0..self.num_groups).map(|_| Vec::new()).collect();
        for (idx, cmd) in cmds.into_iter().enumerate() {
            let gid = self.group_id_for_command_with_hint(&cmd, shard_hint);
            per_group[gid].push((idx, cmd));
        }

        let mut results: Vec<Option<MeshResponse>> = (0..total).map(|_| None).collect();
        for (gid, items) in per_group.into_iter().enumerate() {
            if items.is_empty() {
                continue;
            }
            let mut indices = Vec::with_capacity(items.len());
            let mut group_cmds = Vec::with_capacity(items.len());
            for (idx, cmd) in items {
                indices.push(idx);
                group_cmds.push(cmd);
            }
            let group_resps = self.submit_group_batch(gid, group_cmds).await?;
            for (idx, resp) in indices.into_iter().zip(group_resps) {
                results[idx] = Some(resp);
            }
        }

        results
            .into_iter()
            .map(|r| r.ok_or_else(|| "Missing batch response slot".to_string()))
            .collect()
    }

    /// Shuts down all Raft consensus groups on this node.
    pub async fn shutdown(&self) {
        self.shutting_down.store(true, Ordering::Release);
        self.flusher_cancel.cancel();
        let handles: Vec<JoinHandle<()>> = self
            .flusher_handles
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain(..)
            .collect();
        for h in handles {
            let _ = h.await;
        }
        for (idx, raft) in self.groups.iter().enumerate() {
            self.hubs[idx].unregister(self.node_id).await;
            let _ = raft.shutdown().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sharding::DEFAULT_CLUSTER_SHARDS;
    use std::time::Duration;
    use webergency_stack_core::rt::{AsyncRwLock as RwLock, sleep};

    fn make_state_machine() -> AxonStateMachine {
        AxonStateMachine::new(
            Arc::new(RwLock::new(axon_engine::QueueRouter::new())),
            Arc::new(RwLock::new(axon_engine::SessionRegistry::new())),
            Arc::new(RwLock::new(axon_engine::AclEngine::new())),
            Arc::new(RwLock::new(axon_engine::QuotaManager::new())),
        )
    }

    #[test]
    fn test_multi_raft_3_nodes_4_groups_parallel_sharded_writes() {
        let rt = webergency_stack_core::rt::Runtime::new().unwrap();
        rt.block_on(async {
            let num_groups = 4;
            let multi_hub = MultiRaftNetworkHub::new(num_groups);

            let n1 = MultiRaftNode::start(
                1,
                num_groups,
                DEFAULT_CLUSTER_SHARDS,
                make_state_machine(),
                &multi_hub,
                "secret",
            )
            .await
            .unwrap();
            let n2 = MultiRaftNode::start(
                2,
                num_groups,
                DEFAULT_CLUSTER_SHARDS,
                make_state_machine(),
                &multi_hub,
                "secret",
            )
            .await
            .unwrap();
            let n3 = MultiRaftNode::start(
                3,
                num_groups,
                DEFAULT_CLUSTER_SHARDS,
                make_state_machine(),
                &multi_hub,
                "secret",
            )
            .await
            .unwrap();

            let mut members = BTreeMap::new();
            members.insert(
                1,
                BasicNode {
                    addr: String::new(),
                },
            );
            members.insert(
                2,
                BasicNode {
                    addr: String::new(),
                },
            );
            members.insert(
                3,
                BasicNode {
                    addr: String::new(),
                },
            );

            n1.initialize_all(members).await.unwrap();
            sleep(Duration::from_millis(250)).await;

            // Create 8 distinct queues via Group 0 control plane, then publish in parallel across all 4 Raft groups
            let mut distinct_groups = std::collections::HashSet::new();
            for i in 0..8 {
                let q_name = format!("stream-shard-{}", i);
                let upsert = MeshCommand::UpsertQueue {
                    name: q_name,
                    queue_type: "multi_consumer".to_string(),
                    max_messages: 1000,
                    max_bytes: 1024 * 1024,
                    overflow_policy: "reject".to_string(),
                    dlq: None,
                    partitions: Some(4),
                };
                assert_eq!(n1.group_id_for_command(&upsert), 0);
                let resp = n2.write_or_forward(upsert).await.unwrap();
                assert_eq!(resp, MeshResponse::Ok);
            }

            sleep(Duration::from_millis(80)).await;

            for i in 0..8 {
                let q_name = format!("stream-shard-{}", i);
                let pub_cmd = MeshCommand::Publish {
                    queue: q_name,
                    topic: "events".to_string(),
                    payload: format!("payload-{}", i).into_bytes(),
                    retain: false,
                    deliver_at_ms: None,
                    job_id: None,
                    priority: None,
                    partition: Some(i % 4),
                    repeat_every_ms: None,
                    now_ms: 1000,
                };
                distinct_groups.insert(n1.group_id_for_command(&pub_cmd));
                let pub_resp = n3.write_or_forward(pub_cmd).await.unwrap();
                assert!(matches!(pub_resp, MeshResponse::Published { .. }));
            }

            // Verify multiple Raft groups were exercised by sharded data-plane writes
            assert!(distinct_groups.len() >= 2);

            sleep(Duration::from_millis(100)).await;

            // Verify all 3 nodes replicated all 8 queues across the independent Raft groups
            assert_eq!(
                n1.state_machine()
                    .router()
                    .read()
                    .await
                    .queue_names()
                    .count(),
                8
            );
            assert_eq!(
                n2.state_machine()
                    .router()
                    .read()
                    .await
                    .queue_names()
                    .count(),
                8
            );
            assert_eq!(
                n3.state_machine()
                    .router()
                    .read()
                    .await
                    .queue_names()
                    .count(),
                8
            );

            n1.shutdown().await;
            n2.shutdown().await;
            n3.shutdown().await;
        });
    }

    #[test]
    fn test_persistent_multi_raft_cold_restart_and_wal_only_recovery() {
        struct TempGuard(std::path::PathBuf);
        impl Drop for TempGuard {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }

        let rt = webergency_stack_core::rt::Runtime::new().unwrap();
        rt.block_on(async {
            let unique_ns = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let data_dir = std::env::temp_dir().join(format!(
                "axon-multi-raft-test-{}-{unique_ns}",
                std::process::id()
            ));
            let _guard = TempGuard(data_dir.clone());
            let raft_dir = data_dir.join("raft");

            let make_sm = || {
                let router = axon_engine::QueueRouter::with_data_dir(data_dir.clone(), true);
                AxonStateMachine::new(
                    Arc::new(RwLock::new(router)),
                    Arc::new(RwLock::new(axon_engine::SessionRegistry::new())),
                    Arc::new(RwLock::new(axon_engine::AclEngine::new())),
                    Arc::new(RwLock::new(axon_engine::QuotaManager::new())),
                )
                .with_persistence_dir(&raft_dir)
                .with_cluster_secret("secret-test-key")
            };

            let mut members = BTreeMap::new();
            members.insert(
                1,
                BasicNode {
                    addr: "127.0.0.1:0".to_string(),
                },
            );

            // Phase 1: Start 4-group persistent MultiRaftNode, create stream + work queue, write across all 4 groups
            {
                let mut sm1 = make_sm();
                let snap_loaded = sm1.load_snapshot_from_disk().await.unwrap();
                assert!(!snap_loaded);

                let hub1 = MultiRaftNetworkHub::new(4);
                let (mr1, _) = MultiRaftNode::start_persistent(
                    1,
                    4,
                    DEFAULT_CLUSTER_SHARDS,
                    &raft_dir,
                    sm1,
                    &hub1,
                    "secret-test-key",
                    snap_loaded,
                    true,
                )
                .await
                .unwrap();
                mr1.initialize_unrecovered(members.clone()).await.unwrap();
                sleep(Duration::from_millis(250)).await;

                // Control-plane DDL goes to Group 0
                for (name, qtype) in [
                    ("orders.wal", "multi_consumer"),
                    ("jobs.wq", "single_consumer"),
                ] {
                    let cmd = MeshCommand::UpsertQueue {
                        name: name.to_string(),
                        queue_type: qtype.to_string(),
                        max_messages: 100_000,
                        max_bytes: 64 * 1024 * 1024,
                        overflow_policy: "reject-publish".to_string(),
                        dlq: None,
                        partitions: Some(4),
                    };
                    assert_eq!(mr1.group_id_for_command(&cmd), 0);
                    mr1.write_or_forward(cmd).await.unwrap();
                }

                // Publish across all 4 Raft groups via shard_hint 0..4
                for hint in 0..8usize {
                    let pub_stream = MeshCommand::Publish {
                        queue: "orders.wal".to_string(),
                        topic: String::new(),
                        payload: format!("ev-{hint}").into_bytes(),
                        retain: false,
                        deliver_at_ms: None,
                        job_id: None,
                        priority: None,
                        partition: Some(hint % 4),
                        repeat_every_ms: None,
                        now_ms: 1000,
                    };
                    mr1.write_or_forward_with_hint(pub_stream, Some(hint))
                        .await
                        .unwrap();

                    let pub_wq = MeshCommand::Publish {
                        queue: "jobs.wq".to_string(),
                        topic: String::new(),
                        payload: format!("job-{hint}").into_bytes(),
                        retain: false,
                        deliver_at_ms: None,
                        job_id: None,
                        priority: None,
                        partition: None,
                        repeat_every_ms: None,
                        now_ms: 1000,
                    };
                    mr1.write_or_forward_with_hint(pub_wq, Some(hint))
                        .await
                        .unwrap();
                }

                mr1.shutdown().await;
                mr1.save_snapshots_to_disk().await.unwrap();
            }

            // Phase 2: Snapshot + WAL cold restart
            {
                let mut sm2 = make_sm();
                let snap_loaded = sm2.load_snapshot_from_disk().await.unwrap();
                assert!(snap_loaded);

                let hub2 = MultiRaftNetworkHub::new(4);
                let (mr2, recovered) = MultiRaftNode::start_persistent(
                    1,
                    4,
                    DEFAULT_CLUSTER_SHARDS,
                    &raft_dir,
                    sm2,
                    &hub2,
                    "secret-test-key",
                    snap_loaded,
                    true,
                )
                .await
                .unwrap();
                assert!(recovered);
                mr2.initialize_unrecovered(members.clone()).await.unwrap();
                sleep(Duration::from_millis(120)).await;

                let router = mr2.state_machine().router().read().await;
                if let Some(axon_engine::QueueInstance::MultiConsumer { processor, .. }) =
                    router.get_queue("orders.wal")
                {
                    assert_eq!(processor.len(), 8);
                    assert_eq!(processor.in_memory_record_count(), 0);
                } else {
                    panic!("orders.wal missing after snapshot cold restart");
                }
                if let Some(axon_engine::QueueInstance::SingleConsumer { processor, .. }) =
                    router.get_queue("jobs.wq")
                {
                    assert_eq!(processor.total_messages(), 8);
                } else {
                    panic!("jobs.wq missing after snapshot cold restart");
                }
                drop(router);

                mr2.shutdown().await;
            }

            // Phase 3: Delete snapshot.json (simulate kill -9 before snapshot) -> ordered Group 0 then Group 1..3 WAL replay
            let _ = std::fs::remove_file(raft_dir.join("snapshot.json"));
            let _ = std::fs::remove_file(raft_dir.join("snapshot_meta.json"));
            {
                let mut sm3 = make_sm();
                let snap_loaded = sm3.load_snapshot_from_disk().await.unwrap();
                assert!(!snap_loaded);

                let hub3 = MultiRaftNetworkHub::new(4);
                let (mr3, recovered) = MultiRaftNode::start_persistent(
                    1,
                    4,
                    DEFAULT_CLUSTER_SHARDS,
                    &raft_dir,
                    sm3,
                    &hub3,
                    "secret-test-key",
                    snap_loaded,
                    true,
                )
                .await
                .unwrap();
                assert!(recovered);
                mr3.initialize_unrecovered(members).await.unwrap();

                let router = mr3.state_machine().router().read().await;
                if let Some(axon_engine::QueueInstance::MultiConsumer { processor, .. }) =
                    router.get_queue("orders.wal")
                {
                    // Idempotent WAL replay must not duplicate the 8 records already in SegmentWalStore!
                    assert_eq!(processor.len(), 8);
                    assert_eq!(processor.in_memory_record_count(), 0);
                } else {
                    panic!("orders.wal missing after WAL-only recovery");
                }
                if let Some(axon_engine::QueueInstance::SingleConsumer { processor, .. }) =
                    router.get_queue("jobs.wq")
                {
                    assert_eq!(processor.total_messages(), 8);
                } else {
                    panic!("jobs.wq missing after WAL-only recovery");
                }
                drop(router);

                mr3.shutdown().await;
            }
        });
    }
}
