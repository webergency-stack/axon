use std::collections::HashMap;
use std::sync::{Arc, OnceLock};
use webergency_stack_core::net::TcpStream;
use webergency_stack_core::rt::{AsyncRwLock as RwLock, mpsc, spawn, spawn_blocking};

use webergency_stack_core::consensus::BasicNode;
use webergency_stack_core::consensus::error::{NetworkError, RaftError, RpcError};
use webergency_stack_core::consensus::network::{RaftNetwork, RaftNetworkFactory, RpcOption};
use webergency_stack_core::consensus::rpc::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use webergency_stack_core::net::lanes::{
    CURRENT_LANE_RPC_VERSION, ClusterMtlsConfig, LANE_RPC_MAGIC_V1, LANE_RPC_MAGIC_V2,
    LANE_RPC_MAGIC_V3, MultiLanePool, decode_rpc_payload, encode_rpc_binary,
};
use webergency_stack_core::net::tls::TrafficCipher;

use crate::types::MeshTypeConfig;

pub const RAFT_TCP_MAGIC: u32 = LANE_RPC_MAGIC_V1;
pub const RAFT_TCP_MAGIC_V2: u32 = LANE_RPC_MAGIC_V2;
pub const RAFT_TCP_MAGIC_V3: u32 = LANE_RPC_MAGIC_V3;
pub const CURRENT_CLUSTER_RPC_VERSION: u8 = CURRENT_LANE_RPC_VERSION;

fn global_lane_pool() -> &'static MultiLanePool {
    static POOL: OnceLock<MultiLanePool> = OnceLock::new();
    POOL.get_or_init(MultiLanePool::default)
}

#[derive(Clone)]
pub struct MeshNetworkHub {
    nodes: Arc<RwLock<HashMap<u64, webergency_stack_core::consensus::Raft<MeshTypeConfig>>>>,
}

impl Default for MeshNetworkHub {
    fn default() -> Self {
        Self {
            nodes: Arc::new(RwLock::new(HashMap::new())),
        }
    }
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

    pub async fn register(
        &self,
        node_id: u64,
        raft: webergency_stack_core::consensus::Raft<MeshTypeConfig>,
    ) {
        let mut nodes = self.nodes.write().await;
        nodes.insert(node_id, raft);
    }

    pub async fn unregister(&self, node_id: u64) {
        let mut nodes = self.nodes.write().await;
        nodes.remove(&node_id);
    }

    pub async fn get(
        &self,
        node_id: u64,
    ) -> Option<webergency_stack_core::consensus::Raft<MeshTypeConfig>> {
        let nodes = self.nodes.read().await;
        nodes.get(&node_id).cloned()
    }
}

#[derive(Debug, Clone)]
pub struct MeshNetworkFactory {
    hub: MeshNetworkHub,
    cluster_secret: String,
    lane_pool: MultiLanePool,
    shard_id: u16,
}

impl MeshNetworkFactory {
    pub fn new(hub: MeshNetworkHub, cluster_secret: impl Into<String>) -> Self {
        Self {
            hub,
            cluster_secret: cluster_secret.into(),
            lane_pool: global_lane_pool().clone(),
            shard_id: 0,
        }
    }

    pub fn with_shard_id(mut self, shard_id: u16) -> Self {
        self.shard_id = shard_id;
        self
    }

    pub fn with_mtls_config(self, mtls: Option<ClusterMtlsConfig>) -> Self {
        self.lane_pool.set_mtls_config(mtls);
        self
    }

    pub fn cluster_secret(&self) -> &str {
        &self.cluster_secret
    }
}

/// Configures the global cluster lane pool's mTLS configuration.
pub fn set_global_cluster_mtls_config(mtls: Option<ClusterMtlsConfig>) {
    global_lane_pool().set_mtls_config(mtls);
}

pub struct MeshNetwork {
    target: u64,
    target_node: BasicNode,
    hub: MeshNetworkHub,
    cluster_secret: String,
    lane_pool: MultiLanePool,
    shard_id: u16,
}

async fn send_raft_tcp_rpc(
    pool: &MultiLanePool,
    addr: &str,
    secret: &str,
    shard_id: u16,
    rpc_type: u8,
    payload: &[u8],
) -> Result<Vec<u8>, std::io::Error> {
    pool.send_rpc(addr, secret, shard_id, rpc_type, payload)
        .await
}

async fn execute_raft_rpc(
    raft: &webergency_stack_core::consensus::Raft<MeshTypeConfig>,
    rpc_type: u8,
    payload: &[u8],
) -> Result<Vec<u8>, Box<dyn std::error::Error + Send + Sync>> {
    match rpc_type {
        1 => {
            let req: AppendEntriesRequest<MeshTypeConfig> = decode_rpc_payload(payload)?;
            let res = raft.append_entries(req).await;
            Ok(encode_rpc_binary(&res))
        }
        2 => {
            let req: InstallSnapshotRequest<MeshTypeConfig> = decode_rpc_payload(payload)?;
            let res = raft.install_snapshot(req).await;
            Ok(encode_rpc_binary(&res))
        }
        3 => {
            let req: VoteRequest<u64> = decode_rpc_payload(payload)?;
            let res = raft.vote(req).await;
            Ok(encode_rpc_binary(&res))
        }
        4 => {
            let cmd: crate::types::MeshCommand = axon_protocol::json::from_slice(payload)?;
            let res = raft
                .client_write(cmd)
                .await
                .map(|r| r.data)
                .map_err(|e| e.to_string());
            Ok(axon_protocol::json::to_vec(&res)?)
        }
        _ => Err(format!("Unknown Raft RPC type: {}", rpc_type).into()),
    }
}

async fn read_tls_exact(
    reader: &mut TcpStream,
    cipher: &mut TrafficCipher,
    plain_buf: &mut Vec<u8>,
    plain_pos: &mut usize,
    out: &mut [u8],
) -> std::io::Result<()> {
    let mut filled = 0;
    while filled < out.len() {
        if *plain_pos < plain_buf.len() {
            let avail = plain_buf.len() - *plain_pos;
            let take = (out.len() - filled).min(avail);
            out[filled..filled + take].copy_from_slice(&plain_buf[*plain_pos..*plain_pos + take]);
            *plain_pos += take;
            filled += take;
            if *plain_pos == plain_buf.len() {
                plain_buf.clear();
                *plain_pos = 0;
            }
            continue;
        }

        let mut hdr = [0u8; 5];
        reader.read_exact(&mut hdr).await?;
        let rec_len = u16::from_be_bytes([hdr[3], hdr[4]]) as usize;
        if rec_len > 16384 + 256 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "TLS 1.3 record exceeds maximum allowed size",
            ));
        }
        let mut body = vec![0u8; rec_len];
        reader.read_exact(&mut body).await?;

        let (inner_type, plain) = cipher
            .decrypt_record(&hdr, &body)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e.to_string()))?;

        match inner_type {
            0x17 => {
                *plain_buf = plain;
                *plain_pos = 0;
            }
            0x15 => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "TLS close_notify or alert received on cluster lane",
                ));
            }
            _ => continue,
        }
    }

    Ok(())
}

async fn write_tls_all(
    writer: &mut TcpStream,
    cipher: &mut TrafficCipher,
    rec_buf: &mut Vec<u8>,
    mut data: &[u8],
) -> std::io::Result<()> {
    while !data.is_empty() {
        let chunk_len = data.len().min(16384);
        cipher.encrypt_record_into(0x17, &data[..chunk_len], rec_buf);
        writer.write_all(rec_buf).await?;
        data = &data[chunk_len..];
    }
    writer.flush().await
}

pub async fn handle_raft_tcp_connection(
    stream: TcpStream,
    expected_secret: String,
    raft: webergency_stack_core::consensus::Raft<MeshTypeConfig>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mtls = ClusterMtlsConfig::from_cluster_secret(&expected_secret);
    handle_raft_tcp_connection_with_mtls(stream, expected_secret, raft, mtls).await
}

pub async fn handle_raft_tcp_connection_with_mtls(
    stream: TcpStream,
    expected_secret: String,
    raft: webergency_stack_core::consensus::Raft<MeshTypeConfig>,
    mtls: ClusterMtlsConfig,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let _ = stream.set_nodelay(true);

    // 1. Enforce mandatory mutual TLS 1.3 (mTLS) handshake with client certificate verification
    let std_stream = stream.try_clone_std()?;
    drop(stream);
    std_stream.set_nonblocking(false)?;
    let (std_stream, mut read_cipher, mut write_cipher, _suite, peer_cert) =
        spawn_blocking(move || mtls.accept_stream(std_stream))
            .await
            .map_err(std::io::Error::other)??;

    if peer_cert.is_none() {
        return Err("Cluster mTLS client certificate is required".into());
    }

    std_stream.set_nonblocking(true)?;
    let mut read_half = TcpStream::from_std(std_stream)?;
    let mut write_half = read_half.try_clone()?;

    let mut plain_buf = Vec::new();
    let mut plain_pos = 0usize;
    let mut write_rec_buf = Vec::with_capacity(16384 + 32);

    let mut magic_buf = [0u8; 4];
    read_tls_exact(
        &mut read_half,
        &mut read_cipher,
        &mut plain_buf,
        &mut plain_pos,
        &mut magic_buf,
    )
    .await?;
    let magic = u32::from_be_bytes(magic_buf);

    if magic == RAFT_TCP_MAGIC_V3 {
        let mut ver_buf = [0u8; 1];
        read_tls_exact(
            &mut read_half,
            &mut read_cipher,
            &mut plain_buf,
            &mut plain_pos,
            &mut ver_buf,
        )
        .await?;

        let mut sec_len_buf = [0u8; 2];
        read_tls_exact(
            &mut read_half,
            &mut read_cipher,
            &mut plain_buf,
            &mut plain_pos,
            &mut sec_len_buf,
        )
        .await?;
        let sec_len = u16::from_be_bytes(sec_len_buf) as usize;

        let mut sec_buf = vec![0u8; sec_len];
        read_tls_exact(
            &mut read_half,
            &mut read_cipher,
            &mut plain_buf,
            &mut plain_pos,
            &mut sec_buf,
        )
        .await?;

        if sec_buf != expected_secret.as_bytes() {
            let err_msg = b"Unauthorized: invalid cluster secret";
            let mut err_frame = Vec::with_capacity(13 + err_msg.len());
            err_frame.extend_from_slice(&0u64.to_be_bytes());
            err_frame.push(1u8);
            err_frame.extend_from_slice(&(err_msg.len() as u32).to_be_bytes());
            err_frame.extend_from_slice(err_msg);
            let _ = write_tls_all(
                &mut write_half,
                &mut write_cipher,
                &mut write_rec_buf,
                &err_frame,
            )
            .await;
            return Ok(());
        }

        // Spawn Coalescing Encrypted Response Writer Task for concurrent pipelined RPCs
        let (resp_tx, mut resp_rx) = mpsc::channel::<Vec<u8>>(512);
        let writer_handle = spawn(async move {
            let mut batch_buf = Vec::with_capacity(16384);
            while let Some(first_resp) = resp_rx.recv().await {
                batch_buf.clear();
                batch_buf.extend_from_slice(&first_resp);

                for _ in 0..64 {
                    if batch_buf.len() >= 16384 {
                        break;
                    }
                    match resp_rx.try_recv() {
                        Some(next_resp) => batch_buf.extend_from_slice(&next_resp),
                        None => break,
                    }
                }

                if write_tls_all(
                    &mut write_half,
                    &mut write_cipher,
                    &mut write_rec_buf,
                    &batch_buf,
                )
                .await
                .is_err()
                {
                    break;
                }
            }
        });

        // Persistent V3 pipelined frame reader loop — dispatches each RPC concurrently!
        loop {
            let mut req_hdr = [0u8; 15];
            if read_tls_exact(
                &mut read_half,
                &mut read_cipher,
                &mut plain_buf,
                &mut plain_pos,
                &mut req_hdr,
            )
            .await
            .is_err()
            {
                break;
            }
            let req_id = u64::from_be_bytes(req_hdr[0..8].try_into().unwrap());
            let _shard_id = u16::from_be_bytes([req_hdr[8], req_hdr[9]]);
            let rpc_type = req_hdr[10];
            let payload_len = u32::from_be_bytes(req_hdr[11..15].try_into().unwrap()) as usize;

            let mut payload = vec![0u8; payload_len];
            if payload_len > 0
                && read_tls_exact(
                    &mut read_half,
                    &mut read_cipher,
                    &mut plain_buf,
                    &mut plain_pos,
                    &mut payload,
                )
                .await
                .is_err()
            {
                break;
            }

            let raft_clone = raft.clone();
            let resp_tx_clone = resp_tx.clone();
            spawn(async move {
                let (status, body) = match execute_raft_rpc(&raft_clone, rpc_type, &payload).await {
                    Ok(resp_bytes) => (0u8, resp_bytes),
                    Err(e) => (1u8, e.to_string().into_bytes()),
                };

                let mut out = Vec::with_capacity(13 + body.len());
                out.extend_from_slice(&req_id.to_be_bytes());
                out.push(status);
                out.extend_from_slice(&(body.len() as u32).to_be_bytes());
                out.extend_from_slice(&body);
                let _ = resp_tx_clone.send(out).await;
            });
        }

        drop(resp_tx);
        let _ = writer_handle.await;

        return Ok(());
    }

    Err("Unsupported legacy Raft TCP magic on mTLS cluster lane".into())
}

pub async fn forward_raft_client_write_tcp(
    addr: &str,
    secret: &str,
    cmd: crate::types::MeshCommand,
) -> Result<crate::types::MeshResponse, String> {
    let payload = axon_protocol::json::to_vec(&cmd)?;
    let resp_bytes = send_raft_tcp_rpc(global_lane_pool(), addr, secret, 0, 4, &payload)
        .await
        .map_err(|e| e.to_string())?;
    let res: Result<crate::types::MeshResponse, String> =
        axon_protocol::json::from_slice(&resp_bytes)?;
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
            lane_pool: self.lane_pool.clone(),
            shard_id: self.shard_id,
        }
    }
}

impl RaftNetwork<MeshTypeConfig> for MeshNetwork {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<MeshTypeConfig>,
        _option: RpcOption,
    ) -> Result<AppendEntriesResponse<u64>, RpcError<u64, BasicNode, RaftError<u64>>> {
        if let Some(raft) = self.hub.get(self.target).await {
            return raft.append_entries(rpc).await.map_err(|e| {
                RpcError::RemoteError(webergency_stack_core::consensus::error::RemoteError::new(
                    self.target,
                    e,
                ))
            });
        }

        let payload = encode_rpc_binary(&rpc);

        let resp_bytes = send_raft_tcp_rpc(
            &self.lane_pool,
            &self.target_node.addr,
            &self.cluster_secret,
            self.shard_id,
            1,
            &payload,
        )
        .await
        .map_err(|e| RpcError::Network(NetworkError::new(&e)))?;

        let res: Result<AppendEntriesResponse<u64>, RaftError<u64>> =
            decode_rpc_payload(&resp_bytes).map_err(|e| {
                RpcError::Network(NetworkError::new(&std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    e,
                )))
            })?;

        res.map_err(|e| {
            RpcError::RemoteError(webergency_stack_core::consensus::error::RemoteError::new(
                self.target,
                e,
            ))
        })
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<MeshTypeConfig>,
        _option: RpcOption,
    ) -> Result<
        InstallSnapshotResponse<u64>,
        RpcError<
            u64,
            BasicNode,
            RaftError<u64, webergency_stack_core::consensus::error::InstallSnapshotError>,
        >,
    > {
        if let Some(raft) = self.hub.get(self.target).await {
            return raft.install_snapshot(rpc).await.map_err(|e| {
                RpcError::RemoteError(webergency_stack_core::consensus::error::RemoteError::new(
                    self.target,
                    e,
                ))
            });
        }

        let payload = encode_rpc_binary(&rpc);

        let resp_bytes = send_raft_tcp_rpc(
            &self.lane_pool,
            &self.target_node.addr,
            &self.cluster_secret,
            self.shard_id,
            2,
            &payload,
        )
        .await
        .map_err(|e| RpcError::Network(NetworkError::new(&e)))?;

        let res: Result<
            InstallSnapshotResponse<u64>,
            RaftError<u64, webergency_stack_core::consensus::error::InstallSnapshotError>,
        > = decode_rpc_payload(&resp_bytes).map_err(|e| {
            RpcError::Network(NetworkError::new(&std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                e,
            )))
        })?;

        res.map_err(|e| {
            RpcError::RemoteError(webergency_stack_core::consensus::error::RemoteError::new(
                self.target,
                e,
            ))
        })
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<u64>,
        _option: RpcOption,
    ) -> Result<VoteResponse<u64>, RpcError<u64, BasicNode, RaftError<u64>>> {
        if let Some(raft) = self.hub.get(self.target).await {
            return raft.vote(rpc).await.map_err(|e| {
                RpcError::RemoteError(webergency_stack_core::consensus::error::RemoteError::new(
                    self.target,
                    e,
                ))
            });
        }

        let payload = encode_rpc_binary(&rpc);

        let resp_bytes = send_raft_tcp_rpc(
            &self.lane_pool,
            &self.target_node.addr,
            &self.cluster_secret,
            self.shard_id,
            3,
            &payload,
        )
        .await
        .map_err(|e| RpcError::Network(NetworkError::new(&e)))?;

        let res: Result<VoteResponse<u64>, RaftError<u64>> = decode_rpc_payload(&resp_bytes)
            .map_err(|e| {
                RpcError::Network(NetworkError::new(&std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    e,
                )))
            })?;

        res.map_err(|e| {
            RpcError::RemoteError(webergency_stack_core::consensus::error::RemoteError::new(
                self.target,
                e,
            ))
        })
    }
}
