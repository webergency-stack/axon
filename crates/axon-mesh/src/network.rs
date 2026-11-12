use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use webergency_stack_core::codec::Bytes;
use webergency_stack_core::net::TcpStream;
use webergency_stack_core::rt::{AsyncRwLock as RwLock, mpsc, spawn};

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
use webergency_stack_core::net::tls::TlsAcceptor;

use crate::state_machine::AxonStateMachine;
use crate::types::MeshTypeConfig;

pub const RAFT_TCP_MAGIC: u32 = LANE_RPC_MAGIC_V1;
pub const RAFT_TCP_MAGIC_V2: u32 = LANE_RPC_MAGIC_V2;
pub const RAFT_TCP_MAGIC_V3: u32 = LANE_RPC_MAGIC_V3;
pub const CURRENT_CLUSTER_RPC_VERSION: u8 = CURRENT_LANE_RPC_VERSION;

/// Cluster lane RPC type for Raft-bypassing ephemeral `!retain` PubSub / MQTT QoS 0 peer fanout.
pub const RPC_EPHEMERAL_PUBSUB: u8 = 5;

fn global_lane_pool() -> &'static MultiLanePool {
    static POOL: OnceLock<MultiLanePool> = OnceLock::new();
    POOL.get_or_init(MultiLanePool::default)
}

#[derive(Clone)]
pub struct MeshNetworkHub {
    nodes: Arc<RwLock<HashMap<u64, webergency_stack_core::consensus::Raft<MeshTypeConfig>>>>,
    state_machines: Arc<RwLock<HashMap<u64, AxonStateMachine>>>,
    sm_count: Arc<AtomicUsize>,
}

impl Default for MeshNetworkHub {
    fn default() -> Self {
        Self {
            nodes: Arc::new(RwLock::new(HashMap::new())),
            state_machines: Arc::new(RwLock::new(HashMap::new())),
            sm_count: Arc::new(AtomicUsize::new(0)),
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

    pub async fn register_state_machine(&self, node_id: u64, sm: AxonStateMachine) {
        let mut sms = self.state_machines.write().await;
        sms.insert(node_id, sm);
        self.sm_count.store(sms.len(), Ordering::Release);
    }

    pub async fn unregister(&self, node_id: u64) {
        {
            let mut nodes = self.nodes.write().await;
            nodes.remove(&node_id);
        }
        {
            let mut sms = self.state_machines.write().await;
            sms.remove(&node_id);
            self.sm_count.store(sms.len(), Ordering::Release);
        }
    }

    pub async fn get(
        &self,
        node_id: u64,
    ) -> Option<webergency_stack_core::consensus::Raft<MeshTypeConfig>> {
        let nodes = self.nodes.read().await;
        nodes.get(&node_id).cloned()
    }

    pub async fn get_state_machine(&self, node_id: u64) -> Option<AxonStateMachine> {
        let sms = self.state_machines.read().await;
        sms.get(&node_id).cloned()
    }

    #[inline]
    pub fn state_machine_count(&self) -> usize {
        self.sm_count.load(Ordering::Acquire)
    }

    pub async fn peer_state_machines(&self, exclude_node_id: u64) -> Vec<AxonStateMachine> {
        let sms = self.state_machines.read().await;
        sms.iter()
            .filter(|(id, _)| **id != exclude_node_id)
            .map(|(_, sm)| sm.clone())
            .collect()
    }
}

#[inline]
pub fn encode_ephemeral_pubsub_frame(
    queue: &str,
    topic: &str,
    message_id: u64,
    payload: &[u8],
) -> Vec<u8> {
    let qb = queue.as_bytes();
    let tb = topic.as_bytes();
    let mut out = Vec::with_capacity(2 + qb.len() + 2 + tb.len() + 8 + payload.len());
    out.extend_from_slice(&(qb.len() as u16).to_be_bytes());
    out.extend_from_slice(qb);
    out.extend_from_slice(&(tb.len() as u16).to_be_bytes());
    out.extend_from_slice(tb);
    out.extend_from_slice(&message_id.to_be_bytes());
    out.extend_from_slice(payload);
    out
}

#[inline]
pub fn decode_ephemeral_pubsub_frame(buf: &[u8]) -> Result<(&str, &str, u64, Bytes), String> {
    if buf.len() < 12 {
        return Err("Ephemeral PubSub frame truncated (< 12B)".into());
    }
    let q_len = u16::from_be_bytes([buf[0], buf[1]]) as usize;
    let q_end = 2usize
        .checked_add(q_len)
        .ok_or_else(|| "queue_len overflow".to_string())?;
    if buf.len() < q_end + 10 {
        return Err("Ephemeral PubSub frame truncated at topic header".into());
    }
    let queue = std::str::from_utf8(&buf[2..q_end]).map_err(|e| e.to_string())?;
    let t_len = u16::from_be_bytes([buf[q_end], buf[q_end + 1]]) as usize;
    let t_start = q_end + 2;
    let t_end = t_start
        .checked_add(t_len)
        .ok_or_else(|| "topic_len overflow".to_string())?;
    if buf.len() < t_end + 8 {
        return Err("Ephemeral PubSub frame truncated at message_id".into());
    }
    let topic = std::str::from_utf8(&buf[t_start..t_end]).map_err(|e| e.to_string())?;
    let msg_id = u64::from_be_bytes(buf[t_end..t_end + 8].try_into().unwrap());
    let payload = Bytes::copy_from_slice(&buf[t_end + 8..]);
    Ok((queue, topic, msg_id, payload))
}

/// Fire-and-forget async peer fanout for ephemeral `!retain` PubSub & MQTT QoS 0 messages.
///
/// Fast-paths to an inline no-op (~2 ns, zero allocations, zero task spawn) on standalone nodes.
#[inline]
#[allow(clippy::too_many_arguments)]
pub fn broadcast_ephemeral_pubsub(
    origin_node_id: u64,
    hub: &MeshNetworkHub,
    peers: &[String],
    cluster_secret: &str,
    queue: &Arc<str>,
    topic: &Arc<str>,
    message_id: u64,
    payload: &Bytes,
) {
    if peers.is_empty() && hub.state_machine_count() <= 1 {
        return;
    }

    let hub_clone = hub.clone();
    let peers_vec: Vec<String> = peers.to_vec();
    let secret_owned = cluster_secret.to_string();
    let q_arc = Arc::clone(queue);
    let t_arc = Arc::clone(topic);
    let payload_clone = payload.clone();

    spawn(async move {
        let in_proc_peers = hub_clone.peer_state_machines(origin_node_id).await;
        if !in_proc_peers.is_empty() {
            for peer_sm in in_proc_peers {
                let _ = peer_sm
                    .deliver_ephemeral_from_peer(&q_arc, &t_arc, message_id, payload_clone.clone())
                    .await;
            }
            return;
        }

        if peers_vec.is_empty() {
            return;
        }

        let wire = Arc::new(encode_ephemeral_pubsub_frame(
            &q_arc,
            &t_arc,
            message_id,
            &payload_clone,
        ));
        for addr in peers_vec {
            if addr.is_empty() {
                continue;
            }
            let wire_c = Arc::clone(&wire);
            let sec_c = secret_owned.clone();
            spawn(async move {
                let _ = send_raft_tcp_rpc(
                    global_lane_pool(),
                    &addr,
                    &sec_c,
                    0,
                    RPC_EPHEMERAL_PUBSUB,
                    &wire_c,
                )
                .await;
            });
        }
    });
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
    state_machine: Option<&AxonStateMachine>,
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
        RPC_EPHEMERAL_PUBSUB => {
            if let Some(sm) = state_machine {
                let (queue, topic, msg_id, body) = decode_ephemeral_pubsub_frame(payload)?;
                let _ = sm
                    .deliver_ephemeral_from_peer(queue, topic, msg_id, body)
                    .await;
            }
            Ok(Vec::new())
        }
        _ => Err(format!("Unknown Raft RPC type: {}", rpc_type).into()),
    }
}

pub async fn handle_raft_tcp_connection(
    stream: TcpStream,
    expected_secret: String,
    raft: webergency_stack_core::consensus::Raft<MeshTypeConfig>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mtls = ClusterMtlsConfig::from_cluster_secret(&expected_secret);
    handle_cluster_tcp_connection_with_mtls(stream, expected_secret, raft, None, mtls).await
}

pub async fn handle_raft_tcp_connection_with_mtls(
    stream: TcpStream,
    expected_secret: String,
    raft: webergency_stack_core::consensus::Raft<MeshTypeConfig>,
    mtls: ClusterMtlsConfig,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    handle_cluster_tcp_connection_with_mtls(stream, expected_secret, raft, None, mtls).await
}

pub async fn handle_cluster_tcp_connection_with_mtls(
    stream: TcpStream,
    expected_secret: String,
    raft: webergency_stack_core::consensus::Raft<MeshTypeConfig>,
    state_machine: Option<AxonStateMachine>,
    mtls: ClusterMtlsConfig,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    handle_cluster_tcp_groups_with_mtls(
        stream,
        expected_secret,
        Arc::from([raft]),
        state_machine,
        mtls,
    )
    .await
}

pub async fn handle_multi_raft_cluster_tcp_connection_with_mtls(
    stream: TcpStream,
    expected_secret: String,
    multi_raft: Arc<crate::multi_raft::MultiRaftNode>,
    mtls: ClusterMtlsConfig,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let groups: Arc<[webergency_stack_core::consensus::Raft<MeshTypeConfig>]> =
        Arc::from(multi_raft.groups_slice());
    let sm = Some(multi_raft.state_machine().clone());
    handle_cluster_tcp_groups_with_mtls(stream, expected_secret, groups, sm, mtls).await
}

async fn handle_cluster_tcp_groups_with_mtls(
    stream: TcpStream,
    expected_secret: String,
    groups: Arc<[webergency_stack_core::consensus::Raft<MeshTypeConfig>]>,
    state_machine: Option<AxonStateMachine>,
    mtls: ClusterMtlsConfig,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let _ = stream.set_nodelay(true);

    // 1. Enforce mandatory mutual TLS 1.3 (mTLS) handshake with client certificate verification
    let acceptor = TlsAcceptor::from_arc(mtls.server_config.clone());
    let tls_stream = acceptor.accept(stream).await?;

    if tls_stream.peer_certificate.is_none() {
        return Err("Cluster mTLS client certificate is required".into());
    }

    let (mut read_half, mut write_half) = tls_stream.try_split_io()?;

    let mut magic_buf = [0u8; 4];
    read_half.read_exact(&mut magic_buf).await?;
    let magic = u32::from_be_bytes(magic_buf);

    if magic == RAFT_TCP_MAGIC_V3 {
        let mut ver_buf = [0u8; 1];
        read_half.read_exact(&mut ver_buf).await?;

        let mut sec_len_buf = [0u8; 2];
        read_half.read_exact(&mut sec_len_buf).await?;
        let sec_len = u16::from_be_bytes(sec_len_buf) as usize;

        let mut sec_buf = vec![0u8; sec_len];
        read_half.read_exact(&mut sec_buf).await?;

        if sec_buf != expected_secret.as_bytes() {
            let err_msg = b"Unauthorized: invalid cluster secret";
            let mut err_frame = Vec::with_capacity(13 + err_msg.len());
            err_frame.extend_from_slice(&0u64.to_be_bytes());
            err_frame.push(1u8);
            err_frame.extend_from_slice(&(err_msg.len() as u32).to_be_bytes());
            err_frame.extend_from_slice(err_msg);
            let _ = write_half.write_all(&err_frame).await;
            let _ = write_half.flush().await;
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

                if write_half.write_all(&batch_buf).await.is_err()
                    || write_half.flush().await.is_err()
                {
                    break;
                }
            }
        });

        // Persistent V3 pipelined frame reader loop — dispatches each RPC concurrently by shard_id!
        let num_groups = groups.len().max(1);
        loop {
            let mut req_hdr = [0u8; 15];
            if read_half.read_exact(&mut req_hdr).await.is_err() {
                break;
            }
            let req_id = u64::from_be_bytes(req_hdr[0..8].try_into().unwrap());
            let shard_id = u16::from_be_bytes([req_hdr[8], req_hdr[9]]);
            let rpc_type = req_hdr[10];
            let payload_len = u32::from_be_bytes(req_hdr[11..15].try_into().unwrap()) as usize;

            let mut payload = vec![0u8; payload_len];
            if payload_len > 0 && read_half.read_exact(&mut payload).await.is_err() {
                break;
            }

            let raft_clone = groups[(shard_id as usize) % num_groups].clone();
            let sm_clone = state_machine.clone();
            let resp_tx_clone = resp_tx.clone();
            spawn(async move {
                let (status, body) = match execute_raft_rpc(
                    &raft_clone,
                    sm_clone.as_ref(),
                    rpc_type,
                    &payload,
                )
                .await
                {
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
    forward_raft_client_write_tcp_for_shard(addr, secret, 0, cmd).await
}

pub async fn forward_raft_client_write_tcp_for_shard(
    addr: &str,
    secret: &str,
    shard_id: u16,
    cmd: crate::types::MeshCommand,
) -> Result<crate::types::MeshResponse, String> {
    let payload = axon_protocol::json::to_vec(&cmd)?;
    let resp_bytes = send_raft_tcp_rpc(global_lane_pool(), addr, secret, shard_id, 4, &payload)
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
