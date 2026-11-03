pub mod admin;
pub mod config;
pub mod connector;
pub mod tls;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::{RwLock, broadcast};
use tokio_util::sync::CancellationToken;

use axon_engine::processor::pubsub::OverflowPolicy;
use axon_engine::{
    AclEngine, AclRule, AuthIdentity, AuthProvider, Permission, QueueConfig, QueueRouter,
    QueueType, SessionRegistry,
};
use axon_mesh::leader_timers::LeaderTimerLoop;
use axon_mesh::network::{MeshNetworkFactory, MeshNetworkHub};
use axon_mesh::state_machine::AxonStateMachine;
use axon_mesh::types::MeshTypeConfig;
use axon_storage::RaftLogStore;
use openraft::{BasicNode, Config, Raft};

use crate::config::ServerConfig;
use crate::connector::connection::{BrokerEvent, ConnectionContext, ConnectionHandler};

pub struct AxonServer {
    pub node_id: u64,
    pub config: ServerConfig,
    pub raft: Raft<MeshTypeConfig>,
    pub state_machine: AxonStateMachine,
    pub network_hub: Arc<MeshNetworkHub>,
    pub auth_provider: Arc<AuthProvider>,
    pub leader_timers: LeaderTimerLoop,
    pub cancel_token: CancellationToken,
    pub ht_addr: Option<SocketAddr>,
    pub lb_addr: Option<SocketAddr>,
    pub ws_addr: Option<SocketAddr>,
    pub http_addr: Option<SocketAddr>,
    pub cluster_addr: Option<SocketAddr>,
    ht_handle: Option<tokio::task::JoinHandle<()>>,
    lb_handle: Option<tokio::task::JoinHandle<()>>,
    ws_handle: Option<tokio::task::JoinHandle<()>>,
    http_handle: Option<tokio::task::JoinHandle<()>>,
    cluster_handle: Option<tokio::task::JoinHandle<()>>,
}

impl AxonServer {
    pub async fn start(
        config: ServerConfig,
        hub: Option<MeshNetworkHub>,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let node_id = config.node_id;

        // 1. Auth Provider setup
        let mut auth_provider = AuthProvider::new();
        for p in &config.auth.providers {
            if p.provider_type == "api_token" {
                if let Some(ref tokens) = p.tokens {
                    for t in tokens {
                        let tenant = t.tenant_id.clone().unwrap_or_else(|| "default".to_string());
                        let roles = t.roles.clone().unwrap_or_else(|| vec![t.role.clone()]);
                        auth_provider.add_static_token(
                            &t.token,
                            AuthIdentity::new_tenant(tenant, t.subject.clone(), roles),
                        );
                    }
                }
            } else if p.provider_type == "jwt"
                && let Some(ref secret) = p.secret
            {
                auth_provider.set_jwt_secret(secret.as_bytes());
            }
        }
        let auth_provider = Arc::new(auth_provider);

        // 2. ACL Engine setup
        let mut acl_engine = AclEngine::new();
        for acl in &config.acls {
            let mut perms = Vec::new();
            for p_str in &acl.permissions {
                if let Some(perm) = Permission::from_str_name(p_str) {
                    perms.push(perm);
                }
            }
            let tenant = acl.tenant_id.as_deref().unwrap_or("*");
            acl_engine.add_rule(AclRule::new_tenant(tenant, &acl.role, perms, &acl.pattern));
        }
        let acl_engine = Arc::new(RwLock::new(acl_engine));

        // 3. Queue Router setup
        let mut router = QueueRouter::new();
        for q in &config.queues {
            let q_type = match q.queue_type.as_str() {
                "pubsub" => QueueType::PubSub,
                "single_consumer" => QueueType::SingleConsumer,
                "multi_consumer" => QueueType::MultiConsumer,
                _ => QueueType::PubSub,
            };
            let policy = match q.overflow_policy.as_str() {
                "drop-oldest" => OverflowPolicy::DropOldest,
                "drop-newest" => OverflowPolicy::DropNewest,
                _ => OverflowPolicy::RejectPublish,
            };

            let mut qc = QueueConfig::new(&q.name, q_type).with_capacity(q.max_messages, policy);
            qc.max_bytes = q.max_bytes;
            if let Some(ref dlq) = q.dlq {
                qc = qc.with_dlq(dlq);
            }
            let _ = router.create_queue(qc);
        }
        let router = Arc::new(RwLock::new(router));

        // 4. Session Registry & Quota Manager setup
        let sessions = Arc::new(RwLock::new(SessionRegistry::new()));

        let mut quota_manager = axon_engine::quotas::QuotaManager::new();
        for t in &config.tenants {
            let mut q = axon_engine::quotas::TenantQuotas::default();
            if let Some(mq) = t.max_queues {
                q.max_queues = mq;
            }
            if let Some(ms) = t.max_storage_bytes {
                q.max_storage_bytes = ms;
            }
            if let Some(mr) = t.max_publish_rate_bytes_per_sec {
                q.max_publish_rate_bytes_per_sec = mr;
            }
            if let Some(mc) = t.max_connections {
                q.max_connections = mc;
            }
            if let Some(mi) = t.max_inflight_leases {
                q.max_inflight_leases = mi;
            }
            quota_manager.set_tenant_quotas(&t.name, q);
        }
        let quotas = Arc::new(RwLock::new(quota_manager));

        // 5. State Machine setup
        let state_machine = AxonStateMachine::new(router, sessions, acl_engine, quotas);

        // 6. Mesh & Raft consensus setup
        let mesh_hub = hub.unwrap_or_default();
        let network_hub = Arc::new(mesh_hub.clone());

        let raft_cfg = Config {
            election_timeout_min: 100,
            election_timeout_max: 200,
            heartbeat_interval: 30,
            ..Default::default()
        };

        let log_store = RaftLogStore::<MeshTypeConfig>::new();
        let network = MeshNetworkFactory::new(mesh_hub.clone(), &config.cluster.secret);

        let raft = Raft::new(
            node_id,
            Arc::new(raft_cfg),
            network,
            log_store,
            state_machine.clone(),
        )
        .await?;

        mesh_hub.register(node_id, raft.clone()).await;

        // Auto-initialize cluster if no peers defined (standalone bootstrap)
        if config.cluster.peers.is_empty() {
            let mut members = BTreeMap::new();
            members.insert(
                node_id,
                BasicNode {
                    addr: config.cluster.listen_addr.clone(),
                },
            );
            let _ = raft.initialize(members).await;
        }

        // 7. Leader Timers
        let leader_timers = LeaderTimerLoop::new();
        leader_timers.start(raft.clone(), 300);

        // 8. Event Broadcast Channel
        let (event_tx, _) = broadcast::channel::<BrokerEvent>(4096);
        let is_draining = Arc::new(std::sync::atomic::AtomicBool::new(false));

        let context = ConnectionContext {
            raft: raft.clone(),
            network_hub: network_hub.clone(),
            state_machine: state_machine.clone(),
            auth_provider: auth_provider.clone(),
            event_tx,
            default_grace_period_ms: config
                .connectors
                .low_bandwidth
                .as_ref()
                .map(|c| c.default_grace_period_ms)
                .unwrap_or(60_000),
            max_grace_period_ms: 300_000,
            default_lease_timeout_ms: 10_000,
            default_max_retries: 3,
            is_draining: is_draining.clone(),
        };

        let cancel_token = CancellationToken::new();

        // 9. Start High-Throughput Listener (if enabled)
        let mut ht_addr = None;
        let mut ht_handle = None;
        if let Some(ref ht_cfg) = config.connectors.high_throughput
            && ht_cfg.enabled
        {
            let listener = TcpListener::bind(&ht_cfg.listen_addr).await?;
            let bound_addr = listener.local_addr()?;
            ht_addr = Some(bound_addr);

            let ht_tls = ht_cfg.tls.as_ref().or(config.connectors.tls.as_ref());
            let ht_acceptor = if let Some(tls_cfg) = ht_tls
                && tls_cfg.enabled
            {
                Some(crate::tls::create_tls_acceptor(tls_cfg)?)
            } else {
                None
            };

            let ctx = context.clone();
            let token = cancel_token.clone();
            let max_frame = ht_cfg.max_frame_size;

            let handle = tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = token.cancelled() => break,
                        accept_res = listener.accept() => {
                            match accept_res {
                                Ok((stream, _)) => {
                                    let h = ConnectionHandler::new(ctx.clone());
                                    let tls = ht_acceptor.clone();
                                    tokio::spawn(async move {
                                        if let Some(acceptor) = tls {
                                            if let Ok(tls_stream) = acceptor.accept(stream).await {
                                                let _ = h.run_stream(tls_stream, max_frame).await;
                                            }
                                        } else {
                                            let _ = h.run(stream, max_frame, false).await;
                                        }
                                    });
                                }
                                Err(_) => break,
                            }
                        }
                    }
                }
            });
            ht_handle = Some(handle);
        }

        // 10. Start Low-Bandwidth Listener (if enabled)
        let mut lb_addr = None;
        let mut lb_handle = None;
        if let Some(ref lb_cfg) = config.connectors.low_bandwidth
            && lb_cfg.enabled
        {
            let listener = TcpListener::bind(&lb_cfg.listen_addr).await?;
            let bound_addr = listener.local_addr()?;
            lb_addr = Some(bound_addr);

            let lb_tls = lb_cfg.tls.as_ref().or(config.connectors.tls.as_ref());
            let lb_acceptor = if let Some(tls_cfg) = lb_tls
                && tls_cfg.enabled
            {
                Some(crate::tls::create_tls_acceptor(tls_cfg)?)
            } else {
                None
            };

            let ctx = context.clone();
            let token = cancel_token.clone();
            let max_frame = lb_cfg.max_frame_size;
            let nodelay = lb_cfg.tcp_nodelay;

            let handle = tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = token.cancelled() => break,
                        accept_res = listener.accept() => {
                            match accept_res {
                                Ok((stream, _)) => {
                                    let h = ConnectionHandler::new(ctx.clone());
                                    let tls = lb_acceptor.clone();
                                    tokio::spawn(async move {
                                        if nodelay {
                                            let _ = stream.set_nodelay(true);
                                        }
                                        if let Some(acceptor) = tls {
                                            if let Ok(tls_stream) = acceptor.accept(stream).await {
                                                let _ = h.run_stream(tls_stream, max_frame).await;
                                            }
                                        } else {
                                            let _ = h.run_stream(stream, max_frame).await;
                                        }
                                    });
                                }
                                Err(_) => break,
                            }
                        }
                    }
                }
            });
            lb_handle = Some(handle);
        }

        // 11. Start WebSocket Listener (if enabled)
        let mut ws_addr = None;
        let mut ws_handle = None;
        if let Some(ref ws_cfg) = config.connectors.websocket
            && ws_cfg.enabled
        {
            let listener = TcpListener::bind(&ws_cfg.listen_addr).await?;
            let bound_addr = listener.local_addr()?;
            ws_addr = Some(bound_addr);

            let ws_tls = ws_cfg.tls.as_ref().or(config.connectors.tls.as_ref());
            let ws_acceptor = if let Some(tls_cfg) = ws_tls
                && tls_cfg.enabled
            {
                Some(crate::tls::create_tls_acceptor(tls_cfg)?)
            } else {
                None
            };

            let ctx = context.clone();
            let token = cancel_token.clone();
            let max_frame = ws_cfg.max_frame_size;

            let handle = tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = token.cancelled() => break,
                        accept_res = listener.accept() => {
                            match accept_res {
                                Ok((stream, _)) => {
                                    let h = ConnectionHandler::new(ctx.clone());
                                    let tls = ws_acceptor.clone();
                                    tokio::spawn(async move {
                                        if let Some(acceptor) = tls {
                                            if let Ok(tls_stream) = acceptor.accept(stream).await {
                                                let _ = h.run_websocket(tls_stream, max_frame).await;
                                            }
                                        } else {
                                            let _ = h.run_websocket(stream, max_frame).await;
                                        }
                                    });
                                }
                                Err(_) => break,
                            }
                        }
                    }
                }
            });
            ws_handle = Some(handle);
        }

        // 12. Start HTTP Metrics & Health Server (if enabled)
        let mut http_addr = None;
        let mut http_handle = None;
        if let Some(ref http_cfg) = config.connectors.http
            && http_cfg.enabled
        {
            let server = crate::connector::HttpServer::new(
                http_cfg.listen_addr.clone(),
                raft.clone(),
                state_machine.clone(),
                is_draining.clone(),
            );
            let (addr, handle) = server.run().await?;
            http_addr = Some(addr);
            http_handle = Some(handle);
        }

        // 13. Start Cluster Raft Inter-Node TCP Listener (if cluster.listen_addr is set)
        let mut cluster_addr = None;
        let mut cluster_handle = None;
        if !config.cluster.listen_addr.is_empty() {
            match TcpListener::bind(&config.cluster.listen_addr).await {
                Ok(listener) => {
                    let bound_addr = listener.local_addr().ok();
                    cluster_addr = bound_addr;
                    let raft_for_listener = raft.clone();
                    let secret_for_listener = config.cluster.secret.clone();
                    let token = cancel_token.clone();

                    let handle = tokio::spawn(async move {
                        loop {
                            tokio::select! {
                                _ = token.cancelled() => break,
                                accept_res = listener.accept() => {
                                    match accept_res {
                                        Ok((stream, _)) => {
                                            let raft_clone = raft_for_listener.clone();
                                            let secret_clone = secret_for_listener.clone();
                                            tokio::spawn(async move {
                                                let _ = axon_mesh::network::handle_raft_tcp_connection(
                                                    stream,
                                                    secret_clone,
                                                    raft_clone,
                                                ).await;
                                            });
                                        }
                                        Err(_) => break,
                                    }
                                }
                            }
                        }
                    });
                    cluster_handle = Some(handle);
                }
                Err(e) => {
                    tracing::debug!(
                        "Cluster Raft TCP listener not bound on {}: {}",
                        config.cluster.listen_addr,
                        e
                    );
                }
            }
        }

        Ok(Self {
            node_id,
            config,
            raft,
            state_machine,
            network_hub,
            auth_provider,
            leader_timers,
            cancel_token,
            ht_addr,
            lb_addr,
            ws_addr,
            http_addr,
            cluster_addr,
            ht_handle,
            lb_handle,
            ws_handle,
            http_handle,
            cluster_handle,
        })
    }

    pub fn ht_addr(&self) -> Option<SocketAddr> {
        self.ht_addr
    }

    pub fn lb_addr(&self) -> Option<SocketAddr> {
        self.lb_addr
    }

    pub fn ws_addr(&self) -> Option<SocketAddr> {
        self.ws_addr
    }

    pub fn http_addr(&self) -> Option<SocketAddr> {
        self.http_addr
    }

    pub fn cluster_addr(&self) -> Option<SocketAddr> {
        self.cluster_addr
    }

    pub async fn shutdown(&self) {
        self.cancel_token.cancel();
        self.leader_timers.stop();
        if let Some(ref h) = self.ht_handle {
            h.abort();
        }
        if let Some(ref h) = self.lb_handle {
            h.abort();
        }
        if let Some(ref h) = self.ws_handle {
            h.abort();
        }
        if let Some(ref h) = self.http_handle {
            h.abort();
        }
        if let Some(ref h) = self.cluster_handle {
            h.abort();
        }
    }
}
