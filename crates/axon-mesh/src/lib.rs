pub mod dispatch;
pub mod leader_timers;
pub mod multi_raft;
pub mod network;
pub mod sharding;
pub mod state_machine;
pub mod types;

pub use dispatch::{DISPATCH_SHARDS, ServerPush, SessionDispatcher};
pub use leader_timers::LeaderTimerLoop;
pub use multi_raft::{DEFAULT_RAFT_GROUPS, MultiRaftNetworkHub, MultiRaftNode};
pub use network::{
    MeshNetwork, MeshNetworkFactory, MeshNetworkHub, RPC_EPHEMERAL_PUBSUB,
    broadcast_ephemeral_pubsub, handle_cluster_tcp_connection_with_mtls,
};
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
    for attempt in 0..15 {
        match raft.client_write(cmd.clone()).await {
            Ok(resp) => return Ok(resp.response().clone()),
            Err(webergency_stack_core::consensus::error::RaftError::APIError(
                webergency_stack_core::consensus::error::ClientWriteError::ForwardToLeader(f),
            )) => {
                let leader_id = f
                    .leader_id
                    .or_else(|| raft.metrics().borrow().current_leader);
                if let Some(lid) = leader_id {
                    if let Some(leader_raft) = hub.get(lid).await {
                        match leader_raft.client_write(cmd.clone()).await {
                            Ok(res) => return Ok(res.response().clone()),
                            Err(_) if attempt < 14 => {}
                            Err(e) => return Err(e.to_string()),
                        }
                    } else if let Some(ref leader_node) = f.leader_node {
                        match network::forward_raft_client_write_tcp(
                            &leader_node.addr,
                            "",
                            cmd.clone(),
                        )
                        .await
                        {
                            Ok(res) => return Ok(res),
                            Err(_) if attempt < 14 => {}
                            Err(e) => return Err(e),
                        }
                    }
                }
                if attempt < 14 {
                    webergency_stack_core::rt::sleep(std::time::Duration::from_millis(35)).await;
                    continue;
                }
                return Err("Leader unavailable for write forwarding".to_string());
            }
            Err(e) => return Err(e.to_string()),
        }
    }
    Err("Leader unavailable for write forwarding".to_string())
}
