pub mod leader_timers;
pub mod multi_raft;
pub mod network;
pub mod sharding;
pub mod state_machine;
pub mod types;

pub use leader_timers::LeaderTimerLoop;
pub use multi_raft::{DEFAULT_RAFT_GROUPS, MultiRaftNetworkHub, MultiRaftNode};
pub use network::{MeshNetwork, MeshNetworkFactory, MeshNetworkHub};
pub use sharding::{
    DEFAULT_CLUSTER_SHARDS, DEFAULT_STREAM_PARTITIONS, ShardPlacement, ShardTopology,
    shard_id_for_key, shard_id_for_partition,
};
pub use state_machine::{
    AxonFullSnapshot, AxonStateMachine, SNAPSHOT_SCHEMA_VERSION, SnapshotEnvelope,
};
pub use types::{MeshCommand, MeshResponse, MeshTypeConfig};

pub async fn write_or_forward(
    raft: &webergency_stack_core::consensus::Raft<MeshTypeConfig>,
    hub: &MeshNetworkHub,
    cmd: MeshCommand,
) -> Result<MeshResponse, String> {
    match raft.client_write(cmd.clone()).await {
        Ok(resp) => Ok(resp.response().clone()),
        Err(webergency_stack_core::consensus::error::RaftError::APIError(
            webergency_stack_core::consensus::error::ClientWriteError::ForwardToLeader(f),
        )) => {
            if let Some(leader_id) = f.leader_id {
                if let Some(leader_raft) = hub.get(leader_id).await {
                    let res = leader_raft
                        .client_write(cmd)
                        .await
                        .map_err(|e| e.to_string())?;
                    return Ok(res.response().clone());
                } else if let Some(ref leader_node) = f.leader_node {
                    return network::forward_raft_client_write_tcp(&leader_node.addr, "", cmd)
                        .await;
                }
            }
            Err("Leader unavailable for write forwarding".to_string())
        }
        Err(e) => Err(e.to_string()),
    }
}
