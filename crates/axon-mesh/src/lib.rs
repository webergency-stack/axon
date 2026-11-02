pub mod leader_timers;
pub mod network;
pub mod state_machine;
pub mod types;

pub use leader_timers::LeaderTimerLoop;
pub use network::{MeshNetwork, MeshNetworkFactory, MeshNetworkHub};
pub use state_machine::AxonStateMachine;
pub use types::{MeshCommand, MeshResponse, MeshTypeConfig};

pub async fn write_or_forward(
    raft: &openraft::Raft<MeshTypeConfig>,
    hub: &MeshNetworkHub,
    cmd: MeshCommand,
) -> Result<MeshResponse, String> {
    match raft.client_write(cmd.clone()).await {
        Ok(resp) => Ok(resp.response().clone()),
        Err(openraft::error::RaftError::APIError(
            openraft::error::ClientWriteError::ForwardToLeader(f),
        )) => {
            if let Some(leader_id) = f.leader_id
                && let Some(leader_raft) = hub.get(leader_id).await
            {
                let res = leader_raft
                    .client_write(cmd)
                    .await
                    .map_err(|e| e.to_string())?;
                return Ok(res.response().clone());
            }
            Err("Leader unavailable for write forwarding".to_string())
        }
        Err(e) => Err(e.to_string()),
    }
}
