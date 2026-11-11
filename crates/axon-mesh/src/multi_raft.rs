use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use webergency_stack_core::rt::AsyncRwLock as RwLock;

use axon_storage::RaftLogStore;
use webergency_stack_core::consensus::{BasicNode, Config, Raft};

use crate::network::{MeshNetworkFactory, MeshNetworkHub};
use crate::sharding::{shard_id_for_key, shard_id_for_partition};
use crate::state_machine::AxonStateMachine;
use crate::types::{MeshCommand, MeshResponse, MeshTypeConfig};
use crate::write_or_forward;

pub const DEFAULT_RAFT_GROUPS: usize = 4;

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
        let mut map = HashMap::with_capacity(num_groups);
        for g in 0..num_groups.max(1) {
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
    state_machine: AxonStateMachine,
}

impl MultiRaftNode {
    /// Starts `num_groups` independent Raft consensus instances on `node_id` sharing `state_machine`.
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

        for group_id in 0..num_groups {
            let hub = multi_hub.hub_for_group(group_id).await;
            let raft_cfg = Config {
                election_timeout_min: 100,
                election_timeout_max: 200,
                heartbeat_interval: 30,
                ..Default::default()
            };
            let log_store = RaftLogStore::<MeshTypeConfig>::new();
            let network =
                MeshNetworkFactory::new(hub.clone(), cluster_secret).with_shard_id(group_id as u16);

            let raft = Raft::new(
                node_id,
                Arc::new(raft_cfg),
                network,
                log_store,
                state_machine.clone(),
            )
            .await
            .map_err(|e| e.to_string())?;

            hub.register(node_id, raft.clone()).await;
            groups.push(raft);
            hubs.push(hub);
        }

        Ok(Self {
            node_id,
            num_groups,
            total_shards,
            groups,
            hubs,
            state_machine,
        })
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

    /// Computes the logical shard ID (`0..total_shards`) for a given `MeshCommand`.
    pub fn shard_id_for_command(&self, cmd: &MeshCommand) -> Option<usize> {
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
        match self.shard_id_for_command(cmd) {
            Some(shard_id) => shard_id % self.num_groups,
            None => 0,
        }
    }

    /// Returns a reference to the `Raft` instance for `group_id`.
    pub fn raft_for_group(&self, group_id: usize) -> &Raft<MeshTypeConfig> {
        &self.groups[group_id % self.num_groups]
    }

    /// Routes `cmd` to its assigned Raft consensus group (or forwards to that group's leader).
    pub async fn write_or_forward(&self, cmd: MeshCommand) -> Result<MeshResponse, String> {
        let group_id = self.group_id_for_command(&cmd);
        let raft = &self.groups[group_id];
        let hub = &self.hubs[group_id];
        write_or_forward(raft, hub, cmd).await
    }

    /// Shuts down all Raft consensus groups on this node.
    pub async fn shutdown(&self) {
        for raft in &self.groups {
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

            // Create 8 distinct queues and publish in parallel across all 4 Raft groups
            let mut distinct_groups = std::collections::HashSet::new();
            for i in 0..8 {
                let q_name = format!("stream-shard-{}", i);
                let upsert = MeshCommand::UpsertQueue {
                    name: q_name.clone(),
                    queue_type: "multi_consumer".to_string(),
                    max_messages: 1000,
                    max_bytes: 1024 * 1024,
                    overflow_policy: "reject".to_string(),
                    dlq: None,
                    partitions: Some(4),
                };
                distinct_groups.insert(n1.group_id_for_command(&upsert));
                let resp = n2.write_or_forward(upsert).await.unwrap();
                assert_eq!(resp, MeshResponse::Ok);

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
                let pub_resp = n3.write_or_forward(pub_cmd).await.unwrap();
                assert!(matches!(pub_resp, MeshResponse::Published { .. }));
            }

            // Verify multiple Raft groups were exercised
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
}
