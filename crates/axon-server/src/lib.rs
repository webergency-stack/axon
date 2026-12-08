pub mod admin;
pub mod config;
pub mod connector;
pub mod http_routes;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axon_engine::processor::pubsub::OverflowPolicy;
use axon_engine::{
    AclEngine, AclRule, AuthIdentity, AuthProvider, Permission, QueueConfig, QueueRouter,
    QueueType, SessionRegistry, StorageTier,
};
use axon_mesh::leader_timers::LeaderTimerLoop;
use axon_mesh::multi_raft::{MultiRaftNetworkHub, MultiRaftNode};
use axon_mesh::network::MeshNetworkHub;
use axon_mesh::state_machine::AxonStateMachine;
use axon_mesh::types::MeshTypeConfig;
use axon_protocol::log;
use axon_protocol::sync::CancellationToken;
use webergency_stack_core::consensus::{BasicNode, Raft};
use webergency_stack_core::net::TcpListener;
use webergency_stack_core::rt::{AsyncRwLock as RwLock, JoinHandle, select, spawn, timeout};
use webergency_stack_core::sys::PidFileLock;

use crate::config::ServerConfig;
use crate::connector::connection::{ConnectionContext, ConnectionHandler};
use crate::http_routes::{AxonHttpState, spawn_http_server};

static ACTIVE_CLUSTER_MTLS_INFO: std::sync::OnceLock<std::sync::RwLock<(String, String)>> =
    std::sync::OnceLock::new();

pub(crate) fn set_active_cluster_mtls_info(
    cfg: &webergency_stack_core::net::ClusterMtlsConfig,
) {
    let cert_alg = cfg
        .server_config
        .cert_chain_der
        .first()
        .and_then(|der| webergency_stack_core::security::crypto::x509::X509Certificate::from_der(der).ok())
        .map(|c| c.sig_alg.name().to_string())
        .unwrap_or_else(|| "unknown".to_string());
    let kex_group = cfg
        .server_config
        .supported_groups
        .first()
        .map(|&g| webergency_stack_core::net::tls::tls_group_name(g).to_string())
        .unwrap_or_else(|| "unknown".to_string());

    let lock = ACTIVE_CLUSTER_MTLS_INFO.get_or_init(|| {
        std::sync::RwLock::new((cert_alg.clone(), kex_group.clone()))
    });
    if let Ok(mut w) = lock.write() {
        *w = (cert_alg, kex_group);
    }
}

pub(crate) fn active_cluster_mtls_info() -> (String, String) {
    ACTIVE_CLUSTER_MTLS_INFO
        .get()
        .and_then(|lock| lock.read().ok().map(|g| g.clone()))
        .unwrap_or_else(|| ("ML-DSA-65".to_string(), "X25519MLKEM768".to_string()))
}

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
    pub mqtt_addr: Option<SocketAddr>,
    pub http_addr: Option<SocketAddr>,
    pub cluster_addr: Option<SocketAddr>,
    multi_raft: Arc<MultiRaftNode>,
    connector_handles: Mutex<Vec<JoinHandle<()>>>,
    pid_lock: Mutex<Option<PidFileLock>>,
}

impl AxonServer {
    pub async fn start(
        config: ServerConfig,
        hub: Option<MeshNetworkHub>,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let node_id = config.node_id;

        // 0a. Ensure data_dir exists and acquire exclusive per-data_dir PID lockfile
        std::fs::create_dir_all(&config.data_dir)?;
        let pid_path = std::path::Path::new(&config.data_dir).join("axon-server.pid");
        let pid_lock = PidFileLock::acquire(&pid_path)?;

        // 0. In-process storage verification & automated backward-compatible migration
        let storage_report = axon_storage::inspect_storage(&config.data_dir)?;
        if !storage_report.is_compatible() {
            return Err(format!(
                "Incompatible on-disk storage format in {}: found {} incompatible segment(s)",
                config.data_dir, storage_report.incompatible_segments
            )
            .into());
        }
        if storage_report.needs_migration() {
            if config.auto_migrate {
                log::info!(
                    "Auto-migrating on-disk storage in {} (detected {} legacy segment(s))...",
                    config.data_dir,
                    storage_report.legacy_segments
                );
                let count = axon_storage::migrate_storage(&config.data_dir)?;
                log::info!(
                    "Storage auto-migration completed: upgraded {} segment(s) to V{}",
                    count,
                    axon_storage::segment::CURRENT_STORAGE_FORMAT
                );
            } else {
                return Err(format!(
                    "On-disk storage in {} requires migration ({} legacy segment(s)), but auto_migrate is disabled",
                    config.data_dir, storage_report.legacy_segments
                )
                .into());
            }
        }

        // 1. Auth Provider setup
        let custom_aegis_prefix = std::env::var("AXON_AEGIS_PREFIX")
            .ok()
            .filter(|s| !s.is_empty())
            .or_else(|| {
                config
                    .auth
                    .providers
                    .iter()
                    .find(|p| p.provider_type == "aegis")
                    .and_then(|p| p.algorithm.as_deref())
                    .map(str::trim)
                    .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("ed25519"))
                    .map(str::to_string)
            });
        let mut auth_provider = AuthProvider::new();
        if let Some(ref prefix) = custom_aegis_prefix {
            let verifier =
                webergency_stack_core::security::auth::AegisVerifier::for_prefix(prefix.clone())
                    .map_err(|e| format!("Invalid Aegis prefix '{}': {}", prefix, e))?;
            auth_provider = auth_provider.with_aegis_verifier(Arc::new(verifier));
        }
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
            } else if p.provider_type == "aegis"
                && let Some(ref key_spec) = p.secret
            {
                let default_kid = p.issuer.as_deref().unwrap_or("root");
                for entry in key_spec.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                    let (kid, pk_str) = match entry.split_once(':') {
                        Some((k, pk)) => (k.trim(), pk.trim()),
                        None => (default_kid, entry),
                    };
                    if let Err(e) = auth_provider.register_aegis_root_key_encoded(kid, pk_str) {
                        return Err(format!("Invalid Aegis root key '{}': {}", kid, e).into());
                    }
                }
            }
        }
        let auth_provider = Arc::new(auth_provider);

        // 2. State Machine & Persistent Multi-Raft Log Store setup + Cold-Restart Recovery
        // On a single physical `data_dir` NVMe volume, 1 persistent WAL group coalesces all
        // concurrent clients into the 1,024-entry `RaftShared` group-commit batcher (`1` `F_FULLFSYNC`
        // barrier per flush instead of 4 serialized `F_FULLFSYNC` calls on the same controller),
        // while 12-partition `SegmentWalStore`s, `QueueRouter`, and `QuotaManager` run concurrently.
        let is_standalone = config.cluster.peers.is_empty();
        let num_groups = 1usize;
        let data_dir_path = std::path::PathBuf::from(&config.data_dir);
        let raft_dir = data_dir_path.join("raft");

        let acl_engine = Arc::new(RwLock::new(AclEngine::new()));
        let initial_router = if is_standalone {
            QueueRouter::with_data_dir(data_dir_path.clone(), true)
        } else {
            QueueRouter::new()
        };
        let router = Arc::new(RwLock::new(initial_router));
        let sessions = Arc::new(RwLock::new(SessionRegistry::new()));
        let quotas = Arc::new(RwLock::new(axon_engine::quotas::QuotaManager::new()));

        let mut state_machine =
            AxonStateMachine::new(router.clone(), sessions, acl_engine.clone(), quotas.clone())
                .with_persistence_dir(&raft_dir)
                .with_cluster_secret(config.cluster.secret.as_str());

        // Step A: Load persisted Group 0 snapshot if present (before seeding static config)
        state_machine.router().read().await.set_replaying(true);
        let snap_loaded = state_machine.load_snapshot_from_disk().await?;

        // Step B: Ensure static config items (ACLs, queues, tenant quotas) exist without
        // overwriting any queues/messages already recovered from snapshot
        {
            let mut acls_guard = acl_engine.write().await;
            acls_guard.set_aegis_verifier(auth_provider.aegis_verifier().clone());
            for acl in &config.acls {
                let mut perms = Vec::new();
                for p_str in &acl.permissions {
                    if let Some(perm) = Permission::from_str_name(p_str) {
                        perms.push(perm);
                    }
                }
                let tenant = acl.tenant_id.as_deref().unwrap_or("*");
                let already_exists = acls_guard.rules().iter().any(|r| {
                    r.tenant_id == tenant
                        && r.role == acl.role
                        && r.pattern == acl.pattern
                        && r.permissions == perms
                });
                if !already_exists {
                    acls_guard.add_rule(AclRule::new_tenant(
                        tenant,
                        &acl.role,
                        perms,
                        &acl.pattern,
                    ));
                }
            }
        }
        {
            let mut router_guard = router.write().await;
            for q in &config.queues {
                let q_type = match q.queue_type.as_str() {
                    "pubsub" => QueueType::PubSub,
                    "single_consumer" => QueueType::SingleConsumer,
                    "multi_consumer" => QueueType::MultiConsumer,
                    _ => QueueType::PubSub,
                };
                if router_guard.get_queue(&q.name).is_none() {
                    let policy = match q.overflow_policy.as_str() {
                        "drop-oldest" => OverflowPolicy::DropOldest,
                        "drop-newest" => OverflowPolicy::DropNewest,
                        _ => OverflowPolicy::RejectPublish,
                    };

                    let mut qc =
                        QueueConfig::new(&q.name, q_type).with_capacity(q.max_messages, policy);
                    qc.max_bytes = q.max_bytes;
                    if let Some(ref dlq) = q.dlq {
                        qc = qc.with_dlq(dlq);
                    }
                    let _ = router_guard.create_queue(qc);
                }
                if q_type == QueueType::MultiConsumer {
                    let tier = StorageTier::from_str_name(&q.storage_tier);
                    if !is_standalone
                        && tier != StorageTier::Memory
                        && router_guard.data_dir().is_none()
                    {
                        router_guard.set_data_dir(Some(data_dir_path.clone()), true);
                    }
                    let _ = router_guard.set_queue_storage_tier(&q.name, tier);
                } else if q_type == QueueType::SingleConsumer {
                    let tier = StorageTier::from_str_name(&q.storage_tier);
                    let _ = router_guard.set_queue_storage_tier(&q.name, tier);
                }
            }
        }
        {
            let mut quota_guard = quotas.write().await;
            for t in &config.tenants {
                let mut q = quota_guard.get_tenant_quotas(&t.name);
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
                quota_guard.set_tenant_quotas(&t.name, q);
            }
        }

        // 6. Mesh & Persistent Multi-Raft consensus setup + ordered WAL replay
        let mesh_hub = hub.unwrap_or_default();
        let network_hub = Arc::new(mesh_hub.clone());
        let multi_hub = MultiRaftNetworkHub::with_group0_hub(num_groups, mesh_hub.clone());

        let (initial_mtls, reloadable_mtls) = if let Some(ref tls_cfg) = config.connectors.tls
            && tls_cfg.enabled
            && let Some(ref ca_path) = tls_cfg.ca_cert_path
        {
            let reloadable = webergency_stack_core::net::ReloadableClusterMtlsConfig::from_pem_files(
                &tls_cfg.cert_path,
                &tls_cfg.key_path,
                ca_path,
                None,
            )?;
            let current = reloadable.current();
            axon_mesh::network::set_global_cluster_mtls_config(Some(current.clone()));
            (
                current,
                Some((
                    reloadable,
                    tls_cfg.cert_path.clone(),
                    tls_cfg.key_path.clone(),
                    ca_path.clone(),
                )),
            )
        } else {
            axon_mesh::network::set_global_cluster_mtls_config(None);
            (
                webergency_stack_core::net::ClusterMtlsConfig::from_cluster_secret(
                    &config.cluster.secret,
                ),
                None,
            )
        };
        set_active_cluster_mtls_info(&initial_mtls);
        let cluster_mtls = Arc::new(std::sync::RwLock::new(initial_mtls));

        let (multi_raft_node, _recovered) = MultiRaftNode::start_persistent(
            node_id,
            num_groups,
            config.cluster.shards,
            &raft_dir,
            state_machine.clone(),
            &multi_hub,
            &config.cluster.secret,
            snap_loaded,
            is_standalone,
        )
        .await?;
        let multi_raft = Arc::new(multi_raft_node);
        let raft = multi_raft.raft_for_group(0).clone();

        // Auto-initialize cluster groups if standalone, or trigger immediate leader election on recovered groups
        if is_standalone {
            state_machine
                .router()
                .read()
                .await
                .clear_all_work_consumers();
            let mut members = BTreeMap::new();
            members.insert(
                node_id,
                BasicNode {
                    addr: config.cluster.listen_addr.clone(),
                },
            );
            multi_raft.initialize_unrecovered(members).await?;
        }

        // 7. Leader Timers
        let leader_timers = LeaderTimerLoop::new();
        leader_timers.start(raft.clone(), 300);

        // 8. Shared Connection Context (sharded SessionDispatcher replaces global broadcast)
        let is_draining = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let peer_addrs: Arc<Vec<String>> = Arc::new(
            config
                .cluster
                .peers
                .iter()
                .map(|p| p.addr.clone())
                .collect(),
        );
        let cluster_secret: Arc<str> = Arc::from(config.cluster.secret.as_str());

        let context = ConnectionContext {
            node_id,
            raft: raft.clone(),
            multi_raft: multi_raft.clone(),
            network_hub: network_hub.clone(),
            state_machine: state_machine.clone(),
            auth_provider: auth_provider.clone(),
            peers: peer_addrs,
            cluster_secret,
            default_grace_period_ms: config
                .connectors
                .low_bandwidth
                .as_ref()
                .map(|c| c.default_grace_period_ms)
                .unwrap_or(60_000),
            max_grace_period_ms: 300_000,
            default_lease_timeout_ms: 10_000,
            default_max_retries: 3,
            pipelining_enabled: false,
            conn_seq: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            is_draining: is_draining.clone(),
        };

        let cancel_token = CancellationToken::new();

        // 9. Start High-Throughput Listener (if enabled)
        let mut ht_addr = None;
        let mut ht_handle = None;
        if let Some(ref ht_cfg) = config.connectors.high_throughput
            && ht_cfg.enabled
        {
            let listener = TcpListener::bind(&ht_cfg.listen_addr)?;
            let bound_addr = listener.local_addr()?;
            ht_addr = Some(bound_addr);

            let ht_tls = ht_cfg.tls.as_ref().or(config.connectors.tls.as_ref());
            let ht_acceptor = if let Some(tls_cfg) = ht_tls
                && tls_cfg.enabled
            {
                Some(tls_cfg.build_acceptor()?)
            } else {
                None
            };

            let mut ctx = context.clone();
            ctx.pipelining_enabled = ht_cfg.pipelining_enabled;
            let token = cancel_token.clone();
            let max_frame = ht_cfg.max_frame_size;
            let mqtt_default_q = config
                .connectors
                .mqtt
                .as_ref()
                .map(|m| m.default_queue.clone())
                .unwrap_or_else(|| "mqtt".to_string());
            let initial_mqtt_ready = state_machine
                .router()
                .read()
                .await
                .get_queue(&mqtt_default_q)
                .is_some();
            let mqtt_ready_flag = Arc::new(std::sync::atomic::AtomicBool::new(initial_mqtt_ready));

            let handle = spawn(async move {
                use axon_protocol::mux::sniff_and_upgrade;
                let sniff_timeout = Duration::from_millis(5000);

                loop {
                    select! {
                        _ = token.cancelled() => break,
                        accept_res = listener.accept() => {
                            match accept_res {
                                Ok((stream, _)) => {
                                    let c = ctx.clone();
                                    let tls = ht_acceptor.clone();
                                    let mq_q = mqtt_default_q.clone();
                                    let mq_ready = Arc::clone(&mqtt_ready_flag);
                                    spawn(async move {
                                        let _ = stream.set_nodelay(true);
                                        if let Some(acceptor) = tls {
                                            if let Ok(Ok(tls_stream)) =
                                                timeout(sniff_timeout, acceptor.accept(stream)).await
                                                && let Ok(sniffed) =
                                                    sniff_and_upgrade(tls_stream, sniff_timeout).await
                                            {
                                                dispatch_sniffed(sniffed, c, mq_q, mq_ready, max_frame).await;
                                            }
                                        } else if let Ok(sniffed) =
                                            sniff_and_upgrade(stream, sniff_timeout).await
                                        {
                                            dispatch_sniffed(sniffed, c, mq_q, mq_ready, max_frame).await;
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
            let listener = TcpListener::bind(&lb_cfg.listen_addr)?;
            let bound_addr = listener.local_addr()?;
            lb_addr = Some(bound_addr);

            let lb_tls = lb_cfg.tls.as_ref().or(config.connectors.tls.as_ref());
            let lb_acceptor = if let Some(tls_cfg) = lb_tls
                && tls_cfg.enabled
            {
                Some(tls_cfg.build_acceptor()?)
            } else {
                None
            };

            let ctx = context.clone();
            let token = cancel_token.clone();
            let max_frame = lb_cfg.max_frame_size;
            let nodelay = lb_cfg.tcp_nodelay;

            let handle = spawn(async move {
                loop {
                    select! {
                        _ = token.cancelled() => break,
                        accept_res = listener.accept() => {
                            match accept_res {
                                Ok((stream, _)) => {
                                    let h = ConnectionHandler::new(ctx.clone());
                                    let tls = lb_acceptor.clone();
                                    spawn(async move {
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
            let listener = TcpListener::bind(&ws_cfg.listen_addr)?;
            let bound_addr = listener.local_addr()?;
            ws_addr = Some(bound_addr);

            let ws_tls = ws_cfg.tls.as_ref().or(config.connectors.tls.as_ref());
            let ws_acceptor = if let Some(tls_cfg) = ws_tls
                && tls_cfg.enabled
            {
                Some(tls_cfg.build_acceptor()?)
            } else {
                None
            };

            let ctx = context.clone();
            let token = cancel_token.clone();
            let max_frame = ws_cfg.max_frame_size;

            let handle = spawn(async move {
                loop {
                    select! {
                        _ = token.cancelled() => break,
                        accept_res = listener.accept() => {
                            match accept_res {
                                Ok((stream, _)) => {
                                    let h = ConnectionHandler::new(ctx.clone());
                                    let tls = ws_acceptor.clone();
                                    spawn(async move {
                                        let _ = stream.set_nodelay(true);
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

        // 11b. Start MQTT 3.1.1 / 5.0 Listener (if enabled)
        let mut mqtt_addr = None;
        let mut mqtt_handle = None;
        if let Some(ref mqtt_cfg) = config.connectors.mqtt
            && mqtt_cfg.enabled
        {
            let listener = TcpListener::bind(&mqtt_cfg.listen_addr)?;
            let bound_addr = listener.local_addr()?;
            mqtt_addr = Some(bound_addr);

            let mqtt_tls = mqtt_cfg.tls.as_ref().or(config.connectors.tls.as_ref());
            let mqtt_acceptor = if let Some(tls_cfg) = mqtt_tls
                && tls_cfg.enabled
            {
                Some(tls_cfg.build_acceptor()?)
            } else {
                None
            };

            let ctx = context.clone();
            let token = cancel_token.clone();
            let max_frame = mqtt_cfg.max_frame_size;
            let default_q = mqtt_cfg.default_queue.clone();
            let initial_ready = state_machine
                .router()
                .read()
                .await
                .get_queue(&default_q)
                .is_some();
            let default_q_ready = Arc::new(std::sync::atomic::AtomicBool::new(initial_ready));

            let handle = spawn(async move {
                loop {
                    select! {
                        _ = token.cancelled() => break,
                        accept_res = listener.accept() => {
                            match accept_res {
                                Ok((stream, _)) => {
                                    let conn_ctx = ctx.clone();
                                    let tls = mqtt_acceptor.clone();
                                    let def_q = default_q.clone();
                                    let def_q_ready = default_q_ready.clone();
                                    spawn(async move {
                                        let _ = stream.set_nodelay(true);
                                        if let Some(acceptor) = tls {
                                            if let Ok(tls_stream) = acceptor.accept(stream).await {
                                                let _ = crate::connector::run_mqtt_stream_cached(
                                                    tls_stream,
                                                    conn_ctx,
                                                    def_q,
                                                    def_q_ready,
                                                    max_frame,
                                                )
                                                .await;
                                            }
                                        } else {
                                            let _ = crate::connector::run_mqtt_stream_cached(
                                                stream,
                                                conn_ctx,
                                                def_q,
                                                def_q_ready,
                                                max_frame,
                                            )
                                            .await;
                                        }
                                    });
                                }
                                Err(_) => break,
                            }
                        }
                    }
                }
            });
            mqtt_handle = Some(handle);
        }

        // 12. Start HTTP/HTTPS Metrics, Health & Admin Server (if enabled)
        let mut http_addr = None;
        let mut http_handle = None;
        if let Some(ref http_cfg) = config.connectors.http
            && http_cfg.enabled
        {
            let http_state = AxonHttpState {
                raft: raft.clone(),
                state_machine: state_machine.clone(),
                start_time: Instant::now(),
                is_draining: is_draining.clone(),
                admin_token: http_cfg
                    .admin_token
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .map(Arc::from),
                auth_provider: Some(auth_provider.clone()),
            };
            let (addr, handle) =
                spawn_http_server(http_cfg, http_state, cancel_token.clone()).await?;
            http_addr = Some(addr);
            http_handle = Some(handle);
        }

        // 13. Start Cluster Raft Inter-Node TCP Listener (if cluster.listen_addr is set)
        if let Some((reloadable, cert_path, key_path, ca_path)) = reloadable_mtls {
            let shared_mtls = cluster_mtls.clone();
            let watch_token = cancel_token.clone();
            let read_mtimes = move || {
                (
                    std::fs::metadata(&cert_path).and_then(|m| m.modified()).ok(),
                    std::fs::metadata(&key_path).and_then(|m| m.modified()).ok(),
                    std::fs::metadata(&ca_path).and_then(|m| m.modified()).ok(),
                )
            };
            let mut last_mtimes = read_mtimes();
            spawn(async move {
                loop {
                    select! {
                        _ = watch_token.cancelled() => break,
                        _ = webergency_stack_core::rt::sleep(Duration::from_secs(5)) => {
                            let cur_mtimes = read_mtimes();
                            if cur_mtimes != last_mtimes {
                                match reloadable.reload() {
                                    Ok(()) => {
                                        last_mtimes = cur_mtimes;
                                        let next = reloadable.current();
                                        set_active_cluster_mtls_info(&next);
                                        axon_mesh::network::set_global_cluster_mtls_config(Some(next.clone()));
                                        if let Ok(mut w) = shared_mtls.write() {
                                            *w = next;
                                        }
                                        let (cert_alg, kex_group) = active_cluster_mtls_info();
                                        log::info!(
                                            "Hot-reloaded cluster mTLS certificates (cert_alg={}, kex_group={})",
                                            cert_alg,
                                            kex_group
                                        );
                                    }
                                    Err(e) => {
                                        log::warn!(
                                            "Cluster mTLS hot-reload failed (keeping previous valid config): {}",
                                            e
                                        );
                                    }
                                }
                            }
                        }
                    }
                }
            });
        }

        let mut cluster_addr = None;
        let mut cluster_handle = None;
        if !config.cluster.listen_addr.is_empty() {
            match TcpListener::bind(&config.cluster.listen_addr) {
                Ok(listener) => {
                    let bound_addr = listener.local_addr().ok();
                    cluster_addr = bound_addr;
                    let mr_for_listener = multi_raft.clone();
                    let secret_for_listener = config.cluster.secret.clone();
                    let mtls_for_listener = cluster_mtls.clone();
                    let token = cancel_token.clone();

                    let handle = spawn(async move {
                        loop {
                            select! {
                                _ = token.cancelled() => break,
                                accept_res = listener.accept() => {
                                    match accept_res {
                                        Ok((stream, _)) => {
                                            let mr_clone = mr_for_listener.clone();
                                            let secret_clone = secret_for_listener.clone();
                                            let mtls_clone = mtls_for_listener
                                                .read()
                                                .unwrap_or_else(|p| p.into_inner())
                                                .clone();
                                            spawn(async move {
                                                let _ = axon_mesh::network::handle_multi_raft_cluster_tcp_connection_with_mtls(
                                                    stream,
                                                    secret_clone,
                                                    mr_clone,
                                                    mtls_clone,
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
                    log::debug!(
                        "Cluster Raft TCP listener not bound on {}: {}",
                        config.cluster.listen_addr,
                        e
                    );
                }
            }
        }

        crate::admin::register_node_cluster_secret(
            node_id,
            &config.cluster.listen_addr,
            cluster_addr,
            &config.cluster.secret,
        );

        let mut handles = Vec::with_capacity(6);
        for h in [
            ht_handle,
            lb_handle,
            ws_handle,
            mqtt_handle,
            http_handle,
            cluster_handle,
        ]
        .into_iter()
        .flatten()
        {
            handles.push(h);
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
            mqtt_addr,
            http_addr,
            cluster_addr,
            multi_raft,
            connector_handles: Mutex::new(handles),
            pid_lock: Mutex::new(Some(pid_lock)),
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

    pub fn mqtt_addr(&self) -> Option<SocketAddr> {
        self.mqtt_addr
    }

    pub fn http_addr(&self) -> Option<SocketAddr> {
        self.http_addr
    }

    pub fn cluster_addr(&self) -> Option<SocketAddr> {
        self.cluster_addr
    }

    pub fn multi_raft(&self) -> &Arc<MultiRaftNode> {
        &self.multi_raft
    }

    pub async fn shutdown(&self) {
        self.cancel_token.cancel();
        self.leader_timers.shutdown().await;

        let handles: Vec<JoinHandle<()>> = self
            .connector_handles
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .drain(..)
            .collect();
        if !handles.is_empty() {
            let _ = timeout(Duration::from_secs(5), async move {
                for handle in handles {
                    let _ = handle.await;
                }
            })
            .await;
        }

        self.network_hub.unregister(self.node_id).await;
        self.multi_raft.shutdown().await;
        if let Err(err) = self.multi_raft.save_snapshots_to_disk().await {
            log::warn!(
                "Failed to persist state machine snapshot on shutdown: {}",
                err
            );
        }
        let _ = self
            .pid_lock
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
    }
}

impl Drop for AxonServer {
    fn drop(&mut self) {
        self.cancel_token.cancel();
        self.leader_timers.stop();
        let multi_raft = self.multi_raft.clone();
        std::mem::drop(webergency_stack_core::rt::spawn(async move {
            multi_raft.shutdown().await;
        }));
    }
}

async fn dispatch_sniffed<S>(
    sniffed: axon_protocol::mux::SniffedConnection<S>,
    ctx: ConnectionContext,
    mqtt_default_q: String,
    mqtt_ready: Arc<std::sync::atomic::AtomicBool>,
    max_frame: usize,
) where
    S: axon_protocol::codec::AsyncStream,
{
    use axon_protocol::mux::SniffedConnection;

    match sniffed {
        SniffedConnection::AxonBinary(prefixed) => {
            let _ = ConnectionHandler::new(ctx)
                .run_stream(prefixed, max_frame)
                .await;
        }
        SniffedConnection::AxonWebSocket(ws_framed) => {
            let _ = ConnectionHandler::new(ctx)
                .run_ws_framed(ws_framed, max_frame)
                .await;
        }
        SniffedConnection::Mqtt(prefixed) => {
            let _ = crate::connector::mqtt::run_mqtt_stream_cached(
                prefixed,
                ctx,
                mqtt_default_q,
                mqtt_ready,
                max_frame,
            )
            .await;
        }
        SniffedConnection::MqttOverWs(ws_bytes) => {
            let _ = crate::connector::mqtt::run_mqtt_stream_cached(
                ws_bytes,
                ctx,
                mqtt_default_q,
                mqtt_ready,
                max_frame,
            )
            .await;
        }
        SniffedConnection::HttpProbe { mut stream, .. } => {
            let resp = b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
            let _ = stream.write_all(resp).await;
            let _ = stream.flush().await;
        }
    }
}
