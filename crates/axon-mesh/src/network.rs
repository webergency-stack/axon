use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

use openraft::BasicNode;
use openraft::error::{NetworkError, RPCError, RaftError};
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};

use crate::types::MeshTypeConfig;

#[derive(Clone, Default)]
pub struct MeshNetworkHub {
    nodes: Arc<RwLock<HashMap<u64, openraft::Raft<MeshTypeConfig>>>>,
}

impl std::fmt::Debug for MeshNetworkHub {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MeshNetworkHub").finish_non_exhaustive()
    }
}

impl MeshNetworkHub {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn register(&self, node_id: u64, raft: openraft::Raft<MeshTypeConfig>) {
        let mut nodes = self.nodes.write().await;
        nodes.insert(node_id, raft);
    }

    pub async fn unregister(&self, node_id: u64) {
        let mut nodes = self.nodes.write().await;
        nodes.remove(&node_id);
    }

    pub async fn get(&self, node_id: u64) -> Option<openraft::Raft<MeshTypeConfig>> {
        let nodes = self.nodes.read().await;
        nodes.get(&node_id).cloned()
    }
}

#[derive(Debug, Clone)]
pub struct MeshNetworkFactory {
    hub: MeshNetworkHub,
    cluster_secret: String,
}

impl MeshNetworkFactory {
    pub fn new(hub: MeshNetworkHub, cluster_secret: impl Into<String>) -> Self {
        Self {
            hub,
            cluster_secret: cluster_secret.into(),
        }
    }

    pub fn cluster_secret(&self) -> &str {
        &self.cluster_secret
    }
}

pub struct MeshNetwork {
    target: u64,
    target_node: BasicNode,
    hub: MeshNetworkHub,
}

impl RaftNetworkFactory<MeshTypeConfig> for MeshNetworkFactory {
    type Network = MeshNetwork;

    async fn new_client(&mut self, target: u64, node: &BasicNode) -> Self::Network {
        MeshNetwork {
            target,
            target_node: node.clone(),
            hub: self.hub.clone(),
        }
    }
}

impl RaftNetwork<MeshTypeConfig> for MeshNetwork {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<MeshTypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendEntriesResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        let raft = self.hub.get(self.target).await.ok_or_else(|| {
            RPCError::Network(NetworkError::new(&std::io::Error::new(
                std::io::ErrorKind::ConnectionRefused,
                format!(
                    "Node {} unreachable at {}",
                    self.target, self.target_node.addr
                ),
            )))
        })?;

        raft.append_entries(rpc)
            .await
            .map_err(|e| RPCError::RemoteError(openraft::error::RemoteError::new(self.target, e)))
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<MeshTypeConfig>,
        _option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<u64>,
        RPCError<u64, BasicNode, RaftError<u64, openraft::error::InstallSnapshotError>>,
    > {
        let raft = self.hub.get(self.target).await.ok_or_else(|| {
            RPCError::Network(NetworkError::new(&std::io::Error::new(
                std::io::ErrorKind::ConnectionRefused,
                format!(
                    "Node {} unreachable at {}",
                    self.target, self.target_node.addr
                ),
            )))
        })?;

        raft.install_snapshot(rpc)
            .await
            .map_err(|e| RPCError::RemoteError(openraft::error::RemoteError::new(self.target, e)))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<u64>,
        _option: RPCOption,
    ) -> Result<VoteResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        let raft = self.hub.get(self.target).await.ok_or_else(|| {
            RPCError::Network(NetworkError::new(&std::io::Error::new(
                std::io::ErrorKind::ConnectionRefused,
                format!(
                    "Node {} unreachable at {}",
                    self.target, self.target_node.addr
                ),
            )))
        })?;

        raft.vote(rpc)
            .await
            .map_err(|e| RPCError::RemoteError(openraft::error::RemoteError::new(self.target, e)))
    }
}
