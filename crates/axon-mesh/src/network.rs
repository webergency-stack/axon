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
    cluster_secret: String,
}

pub const RAFT_TCP_MAGIC: u32 = 0xAA01_A801;
pub const RAFT_TCP_MAGIC_V2: u32 = 0xAA02_A801;
pub const CURRENT_CLUSTER_RPC_VERSION: u8 = 2;

async fn send_raft_tcp_rpc(
    addr: &str,
    secret: &str,
    rpc_type: u8,
    payload: &[u8],
) -> Result<Vec<u8>, std::io::Error> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    let mut stream = TcpStream::connect(addr).await?;
    let _ = stream.set_nodelay(true);

    let sec_bytes = secret.as_bytes();
    let mut header = Vec::with_capacity(4 + 1 + 2 + sec_bytes.len() + 1 + 4);
    header.extend_from_slice(&RAFT_TCP_MAGIC_V2.to_be_bytes());
    header.push(CURRENT_CLUSTER_RPC_VERSION);
    header.extend_from_slice(&(sec_bytes.len() as u16).to_be_bytes());
    header.extend_from_slice(sec_bytes);
    header.push(rpc_type);
    header.extend_from_slice(&(payload.len() as u32).to_be_bytes());

    stream.write_all(&header).await?;
    stream.write_all(payload).await?;
    stream.flush().await?;

    let mut status_buf = [0u8; 1];
    stream.read_exact(&mut status_buf).await?;
    let status = status_buf[0];

    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await?;
    let resp_len = u32::from_be_bytes(len_buf) as usize;

    let mut resp_data = vec![0u8; resp_len];
    stream.read_exact(&mut resp_data).await?;

    if status != 0 {
        let err_msg = String::from_utf8_lossy(&resp_data).to_string();
        return Err(std::io::Error::other(err_msg));
    }

    Ok(resp_data)
}

pub async fn handle_raft_tcp_connection(
    mut stream: tokio::net::TcpStream,
    expected_secret: String,
    raft: openraft::Raft<MeshTypeConfig>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut magic_buf = [0u8; 4];
    stream.read_exact(&mut magic_buf).await?;
    let magic = u32::from_be_bytes(magic_buf);

    let _cluster_version = if magic == RAFT_TCP_MAGIC_V2 {
        let mut ver_buf = [0u8; 1];
        stream.read_exact(&mut ver_buf).await?;
        ver_buf[0]
    } else if magic == RAFT_TCP_MAGIC {
        1u8 // Legacy V1 node RPC
    } else {
        return Err("Invalid Raft TCP magic".into());
    };

    let mut sec_len_buf = [0u8; 2];
    stream.read_exact(&mut sec_len_buf).await?;
    let sec_len = u16::from_be_bytes(sec_len_buf) as usize;

    let mut sec_buf = vec![0u8; sec_len];
    stream.read_exact(&mut sec_buf).await?;
    if sec_buf != expected_secret.as_bytes() {
        let err_msg = b"Unauthorized: invalid cluster secret";
        stream.write_all(&[1]).await?;
        stream
            .write_all(&(err_msg.len() as u32).to_be_bytes())
            .await?;
        stream.write_all(err_msg).await?;
        return Ok(());
    }

    let mut rpc_type_buf = [0u8; 1];
    stream.read_exact(&mut rpc_type_buf).await?;
    let rpc_type = rpc_type_buf[0];

    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await?;
    let payload_len = u32::from_be_bytes(len_buf) as usize;

    let mut payload = vec![0u8; payload_len];
    stream.read_exact(&mut payload).await?;

    let resp_bytes = match rpc_type {
        1 => {
            let req: AppendEntriesRequest<MeshTypeConfig> = serde_json::from_slice(&payload)?;
            let res = raft.append_entries(req).await;
            serde_json::to_vec(&res)?
        }
        2 => {
            let req: InstallSnapshotRequest<MeshTypeConfig> = serde_json::from_slice(&payload)?;
            let res = raft.install_snapshot(req).await;
            serde_json::to_vec(&res)?
        }
        3 => {
            let req: VoteRequest<u64> = serde_json::from_slice(&payload)?;
            let res = raft.vote(req).await;
            serde_json::to_vec(&res)?
        }
        4 => {
            let cmd: crate::types::MeshCommand = serde_json::from_slice(&payload)?;
            let res = raft
                .client_write(cmd)
                .await
                .map(|r| r.data)
                .map_err(|e| e.to_string());
            serde_json::to_vec(&res)?
        }
        _ => return Err(format!("Unknown Raft RPC type: {}", rpc_type).into()),
    };

    stream.write_all(&[0]).await?;
    stream
        .write_all(&(resp_bytes.len() as u32).to_be_bytes())
        .await?;
    stream.write_all(&resp_bytes).await?;
    stream.flush().await?;

    Ok(())
}

pub async fn forward_raft_client_write_tcp(
    addr: &str,
    secret: &str,
    cmd: crate::types::MeshCommand,
) -> Result<crate::types::MeshResponse, String> {
    let payload = serde_json::to_vec(&cmd).map_err(|e| e.to_string())?;
    let resp_bytes = send_raft_tcp_rpc(addr, secret, 4, &payload)
        .await
        .map_err(|e| e.to_string())?;
    let res: Result<crate::types::MeshResponse, String> =
        serde_json::from_slice(&resp_bytes).map_err(|e| e.to_string())?;
    res
}

impl RaftNetworkFactory<MeshTypeConfig> for MeshNetworkFactory {
    type Network = MeshNetwork;

    async fn new_client(&mut self, target: u64, node: &BasicNode) -> Self::Network {
        MeshNetwork {
            target,
            target_node: node.clone(),
            hub: self.hub.clone(),
            cluster_secret: self.cluster_secret.clone(),
        }
    }
}

impl RaftNetwork<MeshTypeConfig> for MeshNetwork {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<MeshTypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendEntriesResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        if let Some(raft) = self.hub.get(self.target).await {
            return raft.append_entries(rpc).await.map_err(|e| {
                RPCError::RemoteError(openraft::error::RemoteError::new(self.target, e))
            });
        }

        let payload = serde_json::to_vec(&rpc).map_err(|e| {
            RPCError::Network(NetworkError::new(&std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                e,
            )))
        })?;

        let resp_bytes =
            send_raft_tcp_rpc(&self.target_node.addr, &self.cluster_secret, 1, &payload)
                .await
                .map_err(|e| RPCError::Network(NetworkError::new(&e)))?;

        let res: Result<AppendEntriesResponse<u64>, RaftError<u64>> =
            serde_json::from_slice(&resp_bytes).map_err(|e| {
                RPCError::Network(NetworkError::new(&std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    e,
                )))
            })?;

        res.map_err(|e| RPCError::RemoteError(openraft::error::RemoteError::new(self.target, e)))
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<MeshTypeConfig>,
        _option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<u64>,
        RPCError<u64, BasicNode, RaftError<u64, openraft::error::InstallSnapshotError>>,
    > {
        if let Some(raft) = self.hub.get(self.target).await {
            return raft.install_snapshot(rpc).await.map_err(|e| {
                RPCError::RemoteError(openraft::error::RemoteError::new(self.target, e))
            });
        }

        let payload = serde_json::to_vec(&rpc).map_err(|e| {
            RPCError::Network(NetworkError::new(&std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                e,
            )))
        })?;

        let resp_bytes =
            send_raft_tcp_rpc(&self.target_node.addr, &self.cluster_secret, 2, &payload)
                .await
                .map_err(|e| RPCError::Network(NetworkError::new(&e)))?;

        let res: Result<
            InstallSnapshotResponse<u64>,
            RaftError<u64, openraft::error::InstallSnapshotError>,
        > = serde_json::from_slice(&resp_bytes).map_err(|e| {
            RPCError::Network(NetworkError::new(&std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                e,
            )))
        })?;

        res.map_err(|e| RPCError::RemoteError(openraft::error::RemoteError::new(self.target, e)))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<u64>,
        _option: RPCOption,
    ) -> Result<VoteResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        if let Some(raft) = self.hub.get(self.target).await {
            return raft.vote(rpc).await.map_err(|e| {
                RPCError::RemoteError(openraft::error::RemoteError::new(self.target, e))
            });
        }

        let payload = serde_json::to_vec(&rpc).map_err(|e| {
            RPCError::Network(NetworkError::new(&std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                e,
            )))
        })?;

        let resp_bytes =
            send_raft_tcp_rpc(&self.target_node.addr, &self.cluster_secret, 3, &payload)
                .await
                .map_err(|e| RPCError::Network(NetworkError::new(&e)))?;

        let res: Result<VoteResponse<u64>, RaftError<u64>> = serde_json::from_slice(&resp_bytes)
            .map_err(|e| {
                RPCError::Network(NetworkError::new(&std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    e,
                )))
            })?;

        res.map_err(|e| RPCError::RemoteError(openraft::error::RemoteError::new(self.target, e)))
    }
}
