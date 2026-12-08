use std::fmt::Write as _;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use axon_engine::{AclEngine, AuthProvider, Permission};
use axon_mesh::state_machine::AxonStateMachine;
use axon_mesh::types::MeshTypeConfig;
use axon_protocol::sync::CancellationToken;
use axon_protocol::{json, log};
use webergency_stack_core::consensus::Raft;
use webergency_stack_core::net::TcpListener;
use webergency_stack_core::net::http::web::extract::State;
use webergency_stack_core::net::http::web::headers::{HeaderMap, HeaderValue, header};
use webergency_stack_core::net::http::web::middleware::{Next, from_fn_with_state};
use webergency_stack_core::net::http::web::request::{Method, Request};
use webergency_stack_core::net::http::web::response::{Response, ResponseBody};
use webergency_stack_core::net::http::web::router::{Router, routing};
use webergency_stack_core::net::http::web::server::{
    WebServerConfig, serve_tls_with_shutdown, serve_with_shutdown,
};
use webergency_stack_core::net::http::web::status::StatusCode;
use webergency_stack_core::rt::{JoinHandle, spawn};

use crate::admin::{AdminRequest, AdminResponse, handle_admin_request_with_secret};
use crate::config::HttpMetricsConfig;

#[derive(Clone)]
pub struct AxonHttpState {
    pub raft: Raft<MeshTypeConfig>,
    pub state_machine: AxonStateMachine,
    pub start_time: Instant,
    pub is_draining: Arc<AtomicBool>,
    pub admin_token: Option<Arc<str>>,
    pub auth_provider: Option<Arc<AuthProvider>>,
}

#[derive(Debug, Clone)]
struct HttpCaller {
    tenant_id: String,
    roles: Vec<String>,
}

impl HttpCaller {
    fn is_super_admin(&self) -> bool {
        AclEngine::has_super_admin_role(&self.roles)
    }

    fn is_super_reader(&self) -> bool {
        AclEngine::has_super_read_role(&self.roles)
    }

    fn can_view_all_tenants(&self) -> bool {
        self.tenant_id == "*" || self.is_super_reader()
    }

    fn scoped_queue(&self, raw_queue: &str) -> String {
        if self.can_view_all_tenants() || self.tenant_id == "default" || raw_queue.contains('/') {
            raw_queue.to_string()
        } else {
            format!("{}/{}", self.tenant_id, raw_queue)
        }
    }

    fn owns_queue(&self, q_name: &str) -> bool {
        if self.can_view_all_tenants() {
            return true;
        }
        if let Some((q_tenant, _)) = q_name.split_once('/') {
            q_tenant == self.tenant_id
        } else {
            self.tenant_id == "default"
        }
    }
}

fn caller_from_req(req: &Request) -> HttpCaller {
    req.extensions()
        .get::<HttpCaller>()
        .cloned()
        .unwrap_or_else(|| HttpCaller {
            tenant_id: "*".to_string(),
            roles: vec!["super_reader".to_string()],
        })
}

fn text_response(status: StatusCode, body: impl Into<String>) -> Response {
    let mut headers = HeaderMap::new();
    headers.insert("Content-Type", HeaderValue::new("text/plain"));
    Response {
        status,
        headers,
        body: ResponseBody::Bytes(body.into().into_bytes()),
    }
}

fn unauthorized_text(msg: &str) -> Response {
    text_response(StatusCode::UNAUTHORIZED, format!("{msg}\n"))
}

fn forbidden_text(msg: &str) -> Response {
    text_response(StatusCode::FORBIDDEN, format!("{msg}\n"))
}

fn json_response(status: StatusCode, json_bytes: Vec<u8>) -> Response {
    let mut headers = HeaderMap::new();
    headers.insert("Content-Type", HeaderValue::new("application/json"));
    headers.insert("Access-Control-Allow-Origin", HeaderValue::new("*"));
    Response {
        status,
        headers,
        body: ResponseBody::Bytes(json_bytes),
    }
}

fn query_param<'a>(query_str: &'a str, keys: &[&str]) -> Option<&'a str> {
    query_str.split('&').find_map(|pair| {
        let (k, v) = pair.split_once('=')?;
        if keys.contains(&k) { Some(v) } else { None }
    })
}

async fn reply_admin(
    raft: &Raft<MeshTypeConfig>,
    cluster_secret: &str,
    req: AdminRequest,
) -> Response {
    match handle_admin_request_with_secret(raft, cluster_secret, req).await {
        Ok(res) => json_response(StatusCode::OK, json::to_vec(&res).unwrap_or_default()),
        Err(err) => json_response(
            StatusCode::BAD_REQUEST,
            json::to_vec(&json::json!({ "status": "error", "message": err })).unwrap_or_default(),
        ),
    }
}

async fn auth_middleware(
    State(state): State<AxonHttpState>,
    mut req: Request,
    next: Next,
) -> Response {
    if req.method() == &Method::OPTIONS {
        let mut headers = HeaderMap::new();
        headers.insert("Access-Control-Allow-Origin", HeaderValue::new("*"));
        headers.insert(
            "Access-Control-Allow-Methods",
            HeaderValue::new("GET, POST, DELETE, OPTIONS"),
        );
        headers.insert(
            "Access-Control-Allow-Headers",
            HeaderValue::new("Content-Type, Authorization, X-Axon-Admin-Token, X-Axon-Tenant"),
        );
        return Response {
            status: StatusCode::NO_CONTENT,
            headers,
            body: ResponseBody::Empty,
        };
    }

    let mut provided_token: Option<String> = None;
    if let Some(auth_val) = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    {
        let trimmed = auth_val.trim();
        if trimmed.len() > 7 && trimmed[..7].eq_ignore_ascii_case("bearer ") {
            provided_token = Some(trimmed[7..].trim().to_string());
        }
    }
    if let Some(admin_hdr) = req
        .headers()
        .get("x-axon-admin-token")
        .and_then(|v| v.to_str().ok())
    {
        provided_token = Some(admin_hdr.trim().to_string());
    }

    let header_tenant = req
        .headers()
        .get("x-axon-tenant")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let configured_token = state.admin_token.as_deref();

    let norm_path = normalize_http_path(req.uri().path());
    let path = norm_path.as_str();
    let method = req.method();
    let requires_explicit_auth = path.starts_with("/admin")
        || (path.starts_with("/api") && method != &Method::GET && method != &Method::OPTIONS);
    let is_admin_drain = path == "/admin/drain";

    let caller = if let Some(ref tok) = provided_token {
        if let Some(expected) = configured_token
            && tok == expected
        {
            HttpCaller {
                tenant_id: header_tenant.unwrap_or_else(|| "*".to_string()),
                roles: vec!["super_admin".to_string()],
            }
        } else if !tok.starts_with("sk_")
            && !tok.contains('.')
            && (state
                .auth_provider
                .as_ref()
                .is_some_and(|ap| ap.aegis_verifier().matches_prefix(tok))
                || tok.starts_with("aegis_"))
        {
            return unauthorized_text(
                "UNAUTHORIZED: Aegis tokens are not supported on HTTP routes",
            );
        } else {
            let from_provider = state.auth_provider.as_ref().and_then(|ap| {
                ap.authenticate_token(tok)
                    .or_else(|_| ap.authenticate_jwt(tok))
                    .ok()
            });
            let resolved = match from_provider {
                Some(id) => Some(id),
                None => state
                    .state_machine
                    .acls()
                    .read()
                    .await
                    .authenticate_dynamic(tok, None),
            };
            match resolved {
                Some(id) if id.aegis.is_some() => {
                    return unauthorized_text(
                        "UNAUTHORIZED: Aegis tokens are not supported on HTTP routes",
                    );
                }
                Some(id) => {
                    let eff_tenant = if id.tenant_id != "*" && id.tenant_id != "default" {
                        if let Some(ref ht) = header_tenant
                            && ht != &id.tenant_id
                        {
                            return forbidden_text("FORBIDDEN: Token is scoped to another tenant");
                        }
                        id.tenant_id.clone()
                    } else {
                        header_tenant.unwrap_or_else(|| id.tenant_id.clone())
                    };
                    HttpCaller {
                        tenant_id: eff_tenant,
                        roles: id.get_roles(),
                    }
                }
                None => {
                    return unauthorized_text("UNAUTHORIZED: Invalid token or API key");
                }
            }
        }
    } else if requires_explicit_auth {
        if configured_token.is_some() {
            return unauthorized_text("UNAUTHORIZED: Valid token or API key required");
        }
        let is_loopback = req.peer_addr().is_some_and(|addr| addr.ip().is_loopback());
        let has_forwarding_or_cross_origin = req.headers().contains_key("x-forwarded-for")
            || req.headers().contains_key("forwarded")
            || req.headers().contains_key("x-real-ip")
            || req.headers().contains_key(header::ORIGIN);
        if !is_loopback || has_forwarding_or_cross_origin {
            return forbidden_text(
                "FORBIDDEN: Admin endpoints are restricted to localhost (127.0.0.1). Configure admin_token to allow remote access.",
            );
        }
        HttpCaller {
            tenant_id: header_tenant.unwrap_or_else(|| "*".to_string()),
            roles: vec!["super_admin".to_string()],
        }
    } else {
        HttpCaller {
            tenant_id: header_tenant.unwrap_or_else(|| "*".to_string()),
            roles: vec!["super_reader".to_string()],
        }
    };

    if is_admin_drain && !caller.is_super_admin() {
        return forbidden_text("FORBIDDEN: SuperAdmin permission required for node drain");
    }

    req.extensions_mut().insert(caller);
    let mut resp = next.run(req).await;
    if let Some(allow_val) = resp.headers_mut().remove(header::ALLOW) {
        resp.headers_mut().insert("Allow", allow_val);
    }
    resp
}

fn normalize_http_path(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len().max(1));
    let mut prev_slash = false;
    for ch in raw.chars() {
        if ch == '/' {
            if !prev_slash {
                out.push('/');
                prev_slash = true;
            }
        } else {
            out.push(ch);
            prev_slash = false;
        }
    }
    if out.is_empty() {
        out.push('/');
    } else if out.len() > 1 && out.ends_with('/') {
        out.pop();
    }
    out
}

pub fn build_http_router(mut state: AxonHttpState) -> Router<()> {
    state.admin_token = state.admin_token.filter(|s| !s.is_empty()).or_else(|| {
        std::env::var("AXON_ADMIN_TOKEN")
            .ok()
            .filter(|s| !s.is_empty())
            .map(Arc::from)
    });

    Router::<AxonHttpState>::new()
        .route("/healthz", routing::get(handle_healthz))
        .route("/livez", routing::get(handle_healthz))
        .route("/readyz", routing::get(handle_readyz))
        .route("/", routing::get(handle_dashboard))
        .route("/dashboard", routing::get(handle_dashboard))
        .route("/metrics", routing::get(handle_metrics))
        .route("/admin/drain", routing::post(handle_post_drain))
        .route("/api/cluster", routing::get(handle_get_cluster))
        .route(
            "/api/queues",
            routing::get(handle_get_queues)
                .post(handle_post_queues)
                .delete(handle_delete_queues),
        )
        .route(
            "/admin/queues",
            routing::get(handle_get_queues)
                .post(handle_post_queues)
                .delete(handle_delete_queues),
        )
        .route("/admin/action", routing::post(handle_post_action))
        .route("/api/action", routing::post(handle_post_action))
        .route(
            "/admin/tenants",
            routing::get(handle_get_tenants).post(handle_post_tenants),
        )
        .route("/admin/tenants/quotas", routing::post(handle_post_tenants))
        .route(
            "/api/tenants",
            routing::get(handle_get_tenants).post(handle_post_tenants),
        )
        .route(
            "/admin/acls",
            routing::get(handle_get_acls)
                .post(handle_post_acls)
                .delete(handle_delete_acls),
        )
        .route(
            "/admin/roles",
            routing::get(handle_get_acls)
                .post(handle_post_acls)
                .delete(handle_delete_acls),
        )
        .route(
            "/api/acls",
            routing::get(handle_get_acls)
                .post(handle_post_acls)
                .delete(handle_delete_acls),
        )
        .route(
            "/api/roles",
            routing::get(handle_get_acls)
                .post(handle_post_acls)
                .delete(handle_delete_acls),
        )
        .route(
            "/admin/apikeys",
            routing::get(handle_get_apikeys)
                .post(handle_post_apikeys)
                .delete(handle_revoke_apikey),
        )
        .route(
            "/api/apikeys",
            routing::get(handle_get_apikeys)
                .post(handle_post_apikeys)
                .delete(handle_revoke_apikey),
        )
        .route("/admin/apikeys/revoke", routing::post(handle_revoke_apikey))
        .route("/api/apikeys/revoke", routing::post(handle_revoke_apikey))
        .route(
            "/admin/users",
            routing::get(handle_get_users)
                .post(handle_post_users)
                .delete(handle_delete_users),
        )
        .route(
            "/api/users",
            routing::get(handle_get_users)
                .post(handle_post_users)
                .delete(handle_delete_users),
        )
        .route("/admin/dlq/replay", routing::post(handle_post_dlq_replay))
        .route("/api/dlq/replay", routing::post(handle_post_dlq_replay))
        .route("/admin/dlq/purge", routing::post(handle_post_dlq_purge))
        .route("/api/dlq/purge", routing::post(handle_post_dlq_purge))
        .route("/admin/nodes/add", routing::post(handle_post_nodes_add))
        .route(
            "/admin/nodes/remove",
            routing::post(handle_post_nodes_remove),
        )
        .layer(from_fn_with_state(state.clone(), auth_middleware))
        .with_state(state)
}

pub async fn spawn_http_server(
    http_cfg: &HttpMetricsConfig,
    state: AxonHttpState,
    cancel_token: CancellationToken,
) -> Result<(SocketAddr, JoinHandle<()>), Box<dyn std::error::Error + Send + Sync>> {
    let listener = TcpListener::bind(&http_cfg.listen_addr)?;
    let local_addr = listener.local_addr()?;
    let router = build_http_router(state);
    let web_cfg = WebServerConfig::default().with_drain_timeout(Duration::from_secs(3));

    if let Some(ref tls_cfg) = http_cfg.tls
        && tls_cfg.enabled
    {
        let acceptor = tls_cfg.build_acceptor()?;
        log::info!(
            "HTTPS Metrics & Dashboard server listening on https://{}",
            local_addr
        );
        let handle = spawn(async move {
            let _ =
                serve_tls_with_shutdown(listener, acceptor, router, web_cfg, cancel_token).await;
        });
        Ok((local_addr, handle))
    } else {
        log::info!(
            "HTTP Metrics & Dashboard server listening on http://{}",
            local_addr
        );
        let handle = spawn(async move {
            let _ = serve_with_shutdown(listener, router, web_cfg, cancel_token).await;
        });
        Ok((local_addr, handle))
    }
}

async fn handle_healthz() -> Response {
    text_response(StatusCode::OK, "OK\n")
}

async fn handle_readyz(State(state): State<AxonHttpState>) -> Response {
    if state.is_draining.load(Ordering::Relaxed) {
        text_response(StatusCode::SERVICE_UNAVAILABLE, "DRAINING\n")
    } else if state.raft.metrics().borrow().current_leader.is_some() {
        text_response(StatusCode::OK, "READY\n")
    } else {
        text_response(StatusCode::SERVICE_UNAVAILABLE, "NO_LEADER_ELECTED\n")
    }
}

async fn handle_post_drain(State(state): State<AxonHttpState>) -> Response {
    state.is_draining.store(true, Ordering::SeqCst);
    text_response(StatusCode::OK, "DRAINING_STARTED\n")
}

async fn handle_dashboard() -> Response {
    let mut headers = HeaderMap::new();
    headers.insert("Content-Type", HeaderValue::new("text/html; charset=utf-8"));
    Response {
        status: StatusCode::OK,
        headers,
        body: ResponseBody::Bytes(DASHBOARD_HTML.as_bytes().to_vec()),
    }
}

async fn handle_metrics(State(state): State<AxonHttpState>, req: Request) -> Response {
    let caller = caller_from_req(&req);
    {
        let acls = state.state_machine.acls().read().await;
        if !acls.is_authorized_tenant(
            &caller.tenant_id,
            &caller.roles,
            Permission::MetricsRead,
            "*",
        ) {
            return forbidden_text("FORBIDDEN: metrics:read permission required");
        }
    }

    let uptime = state.start_time.elapsed().as_secs();
    let (node_id, term, is_leader) = {
        let rx = state.raft.metrics();
        let m = rx.borrow();
        let leader = m.current_leader.unwrap_or(0);
        (m.id, m.current_term, u8::from(leader == m.id))
    };

    let (cert_alg, kex_group) = crate::active_cluster_mtls_info();
    let mut body = String::with_capacity(1024);
    let _ = writeln!(
        body,
        "# HELP axon_uptime_seconds Total runtime seconds\n\
         # TYPE axon_uptime_seconds counter\n\
         axon_uptime_seconds {uptime}\n\
         # HELP axon_raft_node_id Node ID of this broker\n\
         # TYPE axon_raft_node_id gauge\n\
         axon_raft_node_id {node_id}\n\
         # HELP axon_raft_current_term Current Raft election term\n\
         # TYPE axon_raft_current_term gauge\n\
         axon_raft_current_term {term}\n\
         # HELP axon_raft_is_leader Whether this node is cluster leader (1 or 0)\n\
         # TYPE axon_raft_is_leader gauge\n\
         axon_raft_is_leader {is_leader}\n\
         # HELP axon_cluster_mtls_info Active inter-node cluster mTLS certificate algorithm and key-exchange group\n\
         # TYPE axon_cluster_mtls_info gauge\n\
         axon_cluster_mtls_info{{cert_alg=\"{cert_alg}\",kex_group=\"{kex_group}\"}} 1\n\
         # HELP axon_queue_messages Number of messages stored in queue\n\
         # TYPE axon_queue_messages gauge"
    );

    {
        let router = state.state_machine.router().read().await;
        for q_name in router.queue_names() {
            if !caller.owns_queue(q_name) {
                continue;
            }
            if let Some(q_inst) = router.get_queue(q_name) {
                let msg_count = match q_inst {
                    axon_engine::QueueInstance::PubSub { message_count, .. } => *message_count,
                    axon_engine::QueueInstance::SingleConsumer { processor, .. } => {
                        processor.total_messages()
                    }
                    axon_engine::QueueInstance::MultiConsumer { processor, .. } => processor.len(),
                };
                let _ = writeln!(
                    body,
                    "axon_queue_messages{{queue=\"{q_name}\"}} {msg_count}"
                );
            }
        }
    }

    let mut headers = HeaderMap::new();
    headers.insert(
        "Content-Type",
        HeaderValue::new("text/plain; version=0.0.4"),
    );
    Response {
        status: StatusCode::OK,
        headers,
        body: ResponseBody::Bytes(body.into_bytes()),
    }
}

async fn require_state_read(state: &AxonHttpState, caller: &HttpCaller) -> Result<(), Response> {
    let acls = state.state_machine.acls().read().await;
    if !acls.is_authorized_tenant(&caller.tenant_id, &caller.roles, Permission::StateRead, "*") {
        return Err(forbidden_text("FORBIDDEN: state:read permission required"));
    }
    Ok(())
}

fn authorize_identity_list_filter<'a>(
    acls: &AclEngine,
    caller: &'a HttpCaller,
    query_str: &'a str,
) -> Result<Option<&'a str>, Response> {
    let allowed = caller.can_view_all_tenants()
        || acls.is_authorized_tenant(
            &caller.tenant_id,
            &caller.roles,
            Permission::UserManage,
            "*",
        )
        || acls.is_authorized_tenant(
            &caller.tenant_id,
            &caller.roles,
            Permission::TenantAdmin,
            "*",
        );
    if !allowed {
        return Err(forbidden_text("FORBIDDEN: user:manage permission required"));
    }
    let tenant_filter = if caller.can_view_all_tenants() {
        query_param(query_str, &["tenant", "tenant_id"])
    } else {
        Some(caller.tenant_id.as_str())
    };
    Ok(tenant_filter)
}

fn scope_and_authorize_identity_create(
    acls: &AclEngine,
    caller: &HttpCaller,
    is_super: bool,
    tenant_id: String,
    role: &str,
    permissions: &[String],
    denied_msg: &str,
) -> Result<String, String> {
    let effective_tenant = if !is_super && tenant_id == "*" && caller.tenant_id != "*" {
        caller.tenant_id.clone()
    } else {
        tenant_id
    };
    if !is_super
        && !acls.can_manage_identity(
            &caller.tenant_id,
            &caller.roles,
            &effective_tenant,
            role,
            permissions,
        )
    {
        return Err(denied_msg.to_string());
    }
    Ok(effective_tenant)
}

fn scope_and_authorize_identity_remove(
    acls: &AclEngine,
    caller: &HttpCaller,
    is_super: bool,
    tenant_id: Option<String>,
    cross_tenant_msg: &str,
) -> Result<Option<String>, String> {
    if is_super {
        return Ok(tenant_id);
    }
    if let Some(ref req_t) = tenant_id
        && req_t != &caller.tenant_id
    {
        return Err(cross_tenant_msg.to_string());
    }
    if !acls.is_authorized_tenant(
        &caller.tenant_id,
        &caller.roles,
        Permission::UserManage,
        "*",
    ) && !acls.is_authorized_tenant(
        &caller.tenant_id,
        &caller.roles,
        Permission::TenantAdmin,
        "*",
    ) {
        return Err("FORBIDDEN: user:manage permission required".to_string());
    }
    Ok(Some(caller.tenant_id.clone()))
}

async fn handle_get_cluster(State(state): State<AxonHttpState>, req: Request) -> Response {
    let caller = caller_from_req(&req);
    if let Err(resp) = require_state_read(&state, &caller).await {
        return resp;
    }
    let res = handle_admin_request_with_secret(
        &state.raft,
        state.state_machine.cluster_secret(),
        AdminRequest::ClusterStatus,
    )
    .await;
    let resp_obj = res.unwrap_or(AdminResponse {
        status: "error".to_string(),
        message: Some("Cluster status error".to_string()),
        ..Default::default()
    });
    let mut val = webergency_stack_core::codec::traits::ToJson::to_json(&resp_obj);
    if let webergency_stack_core::codec::ConfigValue::Object(ref mut map) = val {
        let (cert_alg, kex_group) = crate::active_cluster_mtls_info();
        let pq = cert_alg == "ML-DSA-65" && kex_group == "X25519MLKEM768";
        map.insert(
            "mtls_cert_alg".to_string(),
            webergency_stack_core::codec::ConfigValue::String(cert_alg),
        );
        map.insert(
            "mtls_kex_group".to_string(),
            webergency_stack_core::codec::ConfigValue::String(kex_group),
        );
        map.insert(
            "post_quantum_mtls".to_string(),
            webergency_stack_core::codec::ConfigValue::Bool(pq),
        );
    }
    let json_bytes = json::to_vec(&val).unwrap_or_default();
    json_response(StatusCode::OK, json_bytes)
}

async fn handle_get_queues(State(state): State<AxonHttpState>, req: Request) -> Response {
    let caller = caller_from_req(&req);
    if let Err(resp) = require_state_read(&state, &caller).await {
        return resp;
    }
    let router = state.state_machine.router().read().await;
    let mut queues = Vec::new();
    for q_name in router.queue_names() {
        if !caller.owns_queue(q_name) {
            continue;
        }
        if let Some(inst) = router.get_queue(q_name) {
            let (q_type, msg_count, partitions) = match inst {
                axon_engine::QueueInstance::PubSub { message_count, .. } => {
                    ("pub_sub", *message_count, None)
                }
                axon_engine::QueueInstance::SingleConsumer { processor, .. } => {
                    ("work_queue", processor.total_messages(), None)
                }
                axon_engine::QueueInstance::MultiConsumer { processor, .. } => {
                    ("stream", processor.len(), Some(processor.partition_count()))
                }
            };
            let cfg = inst.config();
            queues.push(json::json!({
                "name": q_name,
                "type": q_type,
                "messages": msg_count,
                "partitions": partitions,
                "dlq": cfg.dlq,
                "overflow": format!("{:?}", cfg.overflow_policy),
            }));
        }
    }
    json_response(StatusCode::OK, json::to_vec(&queues).unwrap_or_default())
}

async fn execute_scoped_admin(
    state: &AxonHttpState,
    caller: &HttpCaller,
    admin_req: AdminRequest,
) -> Response {
    match authorize_and_scope_http_admin(&state.state_machine, caller, admin_req).await {
        Ok(scoped_req) => {
            reply_admin(
                &state.raft,
                state.state_machine.cluster_secret(),
                scoped_req,
            )
            .await
        }
        Err(msg) => forbidden_text(&msg),
    }
}

async fn handle_post_action(State(state): State<AxonHttpState>, req: Request) -> Response {
    let caller = caller_from_req(&req);
    match json::from_slice::<AdminRequest>(req.body()) {
        Ok(admin_req) => execute_scoped_admin(&state, &caller, admin_req).await,
        Err(err) => json_response(
            StatusCode::BAD_REQUEST,
            json::to_vec(&json::json!({
                "status": "error",
                "message": format!("Invalid AdminRequest payload: {err}")
            }))
            .unwrap_or_default(),
        ),
    }
}

async fn handle_post_queues(State(state): State<AxonHttpState>, req: Request) -> Response {
    let caller = caller_from_req(&req);
    let parsed: json::Value = json::from_slice(req.body()).unwrap_or(json::Value::Null);
    let name = parsed["name"].as_str().unwrap_or("").to_string();
    let queue_type = parsed["queue_type"]
        .as_str()
        .or_else(|| parsed["type"].as_str())
        .unwrap_or("work_queue")
        .to_string();
    let max_messages = parsed["max_messages"].as_u64().unwrap_or(50000) as usize;
    let max_bytes = parsed["max_bytes"].as_u64().unwrap_or(64 * 1024 * 1024) as usize;
    let overflow_policy = parsed["overflow_policy"]
        .as_str()
        .or_else(|| parsed["overflow"].as_str())
        .unwrap_or("reject-publish")
        .to_string();
    let dlq = parsed["dlq"].as_str().map(str::to_string);
    let storage_tier = parsed["storage_tier"].as_str().map(str::to_string);
    let partitions = parsed["partitions"].as_u64().map(|n| n as usize);

    let admin_req = AdminRequest::CreateQueue {
        name,
        queue_type,
        max_messages,
        max_bytes,
        overflow_policy,
        dlq,
        storage_tier,
        partitions,
    };
    execute_scoped_admin(&state, &caller, admin_req).await
}

async fn handle_delete_queues(State(state): State<AxonHttpState>, req: Request) -> Response {
    let caller = caller_from_req(&req);
    let parsed: json::Value = json::from_slice(req.body()).unwrap_or(json::Value::Null);
    let query_str = req.uri().query().unwrap_or("");
    let name_from_body = parsed["name"].as_str().or_else(|| parsed["queue"].as_str());
    let name_from_query = query_param(query_str, &["name", "queue"]);
    let name = name_from_body.or(name_from_query).unwrap_or("").to_string();
    execute_scoped_admin(&state, &caller, AdminRequest::DeleteQueue { name }).await
}

async fn handle_post_tenants(State(state): State<AxonHttpState>, req: Request) -> Response {
    let caller = caller_from_req(&req);
    let parsed: json::Value = json::from_slice(req.body()).unwrap_or(json::Value::Null);
    let tenant_id = parsed["tenant_id"]
        .as_str()
        .or_else(|| parsed["tenant"].as_str())
        .unwrap_or("")
        .to_string();
    let mut quotas: axon_engine::quotas::TenantQuotas = if parsed.get("quotas").is_some() {
        json::from_value(parsed["quotas"].clone()).unwrap_or_default()
    } else {
        json::from_value(parsed.clone()).unwrap_or_default()
    };
    if let Some(rate) = parsed["max_publish_rate"]
        .as_u64()
        .or_else(|| parsed["quotas"]["max_publish_rate"].as_u64())
    {
        quotas.max_publish_rate_bytes_per_sec = rate;
    }
    execute_scoped_admin(
        &state,
        &caller,
        AdminRequest::SetTenantQuotas { tenant_id, quotas },
    )
    .await
}

async fn handle_get_tenants(State(state): State<AxonHttpState>, req: Request) -> Response {
    let caller = caller_from_req(&req);
    if let Err(resp) = require_state_read(&state, &caller).await {
        return resp;
    }
    let mut snapshot = state.state_machine.quotas().read().await.export_snapshot();
    if !caller.can_view_all_tenants() {
        snapshot.quotas.retain(|(k, _)| k == &caller.tenant_id);
    }
    json_response(StatusCode::OK, json::to_vec(&snapshot).unwrap_or_default())
}

async fn handle_post_acls(State(state): State<AxonHttpState>, req: Request) -> Response {
    let caller = caller_from_req(&req);
    let parsed: json::Value = json::from_slice(req.body()).unwrap_or(json::Value::Null);
    let tenant_id = parsed["tenant_id"]
        .as_str()
        .or_else(|| parsed["tenant"].as_str())
        .unwrap_or("*")
        .to_string();
    let role = parsed["role"].as_str().unwrap_or("").to_string();
    let pattern = parsed["pattern"].as_str().unwrap_or("*").to_string();
    let permissions: Vec<String> = parsed["permissions"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_else(|| {
            parsed["permission"]
                .as_str()
                .map(|p| vec![p.to_string()])
                .unwrap_or_default()
        });
    let admin_req = AdminRequest::SetAcl {
        tenant_id,
        role,
        permissions,
        pattern,
    };
    execute_scoped_admin(&state, &caller, admin_req).await
}

async fn handle_delete_acls(State(state): State<AxonHttpState>, req: Request) -> Response {
    let caller = caller_from_req(&req);
    let parsed: json::Value = json::from_slice(req.body()).unwrap_or(json::Value::Null);
    let query_str = req.uri().query().unwrap_or("");
    let role_from_body = parsed["role"].as_str();
    let tenant_from_body = parsed["tenant_id"]
        .as_str()
        .or_else(|| parsed["tenant"].as_str());
    let role_from_query = query_param(query_str, &["role"]);
    let tenant_from_query = query_param(query_str, &["tenant_id", "tenant"]);

    let admin_req = if let Some(tenant_id) = tenant_from_body.or(tenant_from_query) {
        AdminRequest::DeleteTenantAcl {
            tenant_id: tenant_id.to_string(),
        }
    } else {
        let role = role_from_body.or(role_from_query).unwrap_or("").to_string();
        AdminRequest::DeleteAcl { role }
    };
    execute_scoped_admin(&state, &caller, admin_req).await
}

async fn handle_get_acls(State(state): State<AxonHttpState>, req: Request) -> Response {
    let caller = caller_from_req(&req);
    let mut snapshot = {
        let acls = state.state_machine.acls().read().await;
        if !acls.is_authorized_tenant(&caller.tenant_id, &caller.roles, Permission::StateRead, "*")
        {
            return forbidden_text("FORBIDDEN: state:read permission required");
        }
        acls.export_snapshot()
    };
    if !caller.can_view_all_tenants() {
        snapshot.rules.retain(|r| r.tenant_id == caller.tenant_id);
        snapshot
            .api_keys
            .retain(|k| k.tenant_id == caller.tenant_id);
        snapshot.users.retain(|u| u.tenant_id == caller.tenant_id);
    }
    json_response(StatusCode::OK, json::to_vec(&snapshot).unwrap_or_default())
}

async fn handle_get_apikeys(State(state): State<AxonHttpState>, req: Request) -> Response {
    let caller = caller_from_req(&req);
    let query_str = req.uri().query().unwrap_or("");
    let acls = state.state_machine.acls().read().await;
    let tenant_filter = match authorize_identity_list_filter(&acls, &caller, query_str) {
        Ok(filter) => filter,
        Err(resp) => return resp,
    };
    let keys: Vec<json::Value> = acls
        .list_api_keys(tenant_filter)
        .into_iter()
        .map(|k| {
            json::json!({
                "id": k.id,
                "name": k.name,
                "tenant_id": k.tenant_id,
                "role": k.role,
                "permissions": k.permissions.iter().map(|p| p.as_str()).collect::<Vec<_>>(),
                "public_key": k.public_key,
                "service": k.service,
                "environment": k.environment,
                "created_at_ms": k.created_at_ms,
            })
        })
        .collect();
    drop(acls);
    json_response(StatusCode::OK, json::to_vec(&keys).unwrap_or_default())
}

async fn handle_post_apikeys(State(state): State<AxonHttpState>, req: Request) -> Response {
    let caller = caller_from_req(&req);
    let parsed: json::Value = json::from_slice(req.body()).unwrap_or(json::Value::Null);
    let name = parsed["name"].as_str().unwrap_or("").to_string();
    let environment = parsed["environment"].as_str().map(str::to_string);
    let tenant_id = parsed["tenant_id"]
        .as_str()
        .or_else(|| parsed["tenant"].as_str())
        .unwrap_or("*")
        .to_string();
    let role = parsed["role"].as_str().unwrap_or("readonly").to_string();
    let permissions: Vec<String> = parsed["permissions"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default();
    let admin_req = AdminRequest::CreateApiKey {
        name,
        environment,
        tenant_id,
        role,
        permissions,
    };
    execute_scoped_admin(&state, &caller, admin_req).await
}

async fn handle_revoke_apikey(State(state): State<AxonHttpState>, req: Request) -> Response {
    let caller = caller_from_req(&req);
    let parsed: json::Value = json::from_slice(req.body()).unwrap_or(json::Value::Null);
    let query_str = req.uri().query().unwrap_or("");
    let id_from_body = parsed["id_or_name"]
        .as_str()
        .or_else(|| parsed["id"].as_str())
        .or_else(|| parsed["name"].as_str());
    let id_from_query = query_param(query_str, &["id", "name", "id_or_name"]);
    let id_or_name = id_from_body.or(id_from_query).unwrap_or("").to_string();
    let tenant_id = parsed["tenant_id"]
        .as_str()
        .or_else(|| parsed["tenant"].as_str())
        .map(str::to_string);
    execute_scoped_admin(
        &state,
        &caller,
        AdminRequest::RevokeApiKey {
            id_or_name,
            tenant_id,
        },
    )
    .await
}

async fn handle_get_users(State(state): State<AxonHttpState>, req: Request) -> Response {
    let caller = caller_from_req(&req);
    let query_str = req.uri().query().unwrap_or("");
    let acls = state.state_machine.acls().read().await;
    let tenant_filter = match authorize_identity_list_filter(&acls, &caller, query_str) {
        Ok(filter) => filter,
        Err(resp) => return resp,
    };
    let users: Vec<json::Value> = acls
        .list_users(tenant_filter)
        .into_iter()
        .map(|u| {
            json::json!({
                "name": u.name,
                "tenant_id": u.tenant_id,
                "role": u.role,
                "permissions": u.permissions.iter().map(|p| p.as_str()).collect::<Vec<_>>(),
                "created_at_ms": u.created_at_ms,
            })
        })
        .collect();
    drop(acls);
    json_response(StatusCode::OK, json::to_vec(&users).unwrap_or_default())
}

async fn handle_post_users(State(state): State<AxonHttpState>, req: Request) -> Response {
    let caller = caller_from_req(&req);
    let parsed: json::Value = json::from_slice(req.body()).unwrap_or(json::Value::Null);
    let name = parsed["name"]
        .as_str()
        .or_else(|| parsed["username"].as_str())
        .unwrap_or("")
        .to_string();
    let password = parsed["password"].as_str().unwrap_or("").to_string();
    let tenant_id = parsed["tenant_id"]
        .as_str()
        .or_else(|| parsed["tenant"].as_str())
        .unwrap_or("*")
        .to_string();
    let role = parsed["role"].as_str().unwrap_or("readonly").to_string();
    let permissions: Vec<String> = parsed["permissions"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default();
    let admin_req = AdminRequest::CreateUser {
        name,
        password,
        tenant_id,
        role,
        permissions,
    };
    execute_scoped_admin(&state, &caller, admin_req).await
}

async fn handle_delete_users(State(state): State<AxonHttpState>, req: Request) -> Response {
    let caller = caller_from_req(&req);
    let parsed: json::Value = json::from_slice(req.body()).unwrap_or(json::Value::Null);
    let query_str = req.uri().query().unwrap_or("");
    let name_from_body = parsed["name"]
        .as_str()
        .or_else(|| parsed["username"].as_str());
    let name_from_query = query_param(query_str, &["name", "username"]);
    let name = name_from_body.or(name_from_query).unwrap_or("").to_string();
    let tenant_id = parsed["tenant_id"]
        .as_str()
        .or_else(|| parsed["tenant"].as_str())
        .map(str::to_string);
    execute_scoped_admin(
        &state,
        &caller,
        AdminRequest::RemoveUser { name, tenant_id },
    )
    .await
}

async fn handle_post_dlq_replay(State(state): State<AxonHttpState>, req: Request) -> Response {
    let caller = caller_from_req(&req);
    let parsed: json::Value = json::from_slice(req.body()).unwrap_or(json::Value::Null);
    let dlq_name = parsed["dlq_name"].as_str().unwrap_or("").to_string();
    let target_queue = parsed["target_queue"].as_str().unwrap_or("").to_string();
    let limit = parsed["limit"].as_u64().map(|n| n as usize);
    execute_scoped_admin(
        &state,
        &caller,
        AdminRequest::ReplayDlq {
            dlq_name,
            target_queue,
            limit,
        },
    )
    .await
}

async fn handle_post_dlq_purge(State(state): State<AxonHttpState>, req: Request) -> Response {
    let caller = caller_from_req(&req);
    let parsed: json::Value = json::from_slice(req.body()).unwrap_or(json::Value::Null);
    let name = parsed["name"]
        .as_str()
        .or_else(|| parsed["queue"].as_str())
        .unwrap_or("")
        .to_string();
    execute_scoped_admin(&state, &caller, AdminRequest::PurgeQueue { name }).await
}

async fn handle_post_nodes_add(State(state): State<AxonHttpState>, req: Request) -> Response {
    let caller = caller_from_req(&req);
    let parsed: json::Value = json::from_slice(req.body()).unwrap_or(json::Value::Null);
    let node_id = parsed["node_id"].as_u64().unwrap_or(0);
    let addr = parsed["addr"].as_str().unwrap_or("").to_string();
    execute_scoped_admin(&state, &caller, AdminRequest::AddNode { node_id, addr }).await
}

async fn handle_post_nodes_remove(State(state): State<AxonHttpState>, req: Request) -> Response {
    let caller = caller_from_req(&req);
    let parsed: json::Value = json::from_slice(req.body()).unwrap_or(json::Value::Null);
    let node_id = parsed["node_id"].as_u64().unwrap_or(0);
    execute_scoped_admin(&state, &caller, AdminRequest::RemoveNode { node_id }).await
}

async fn authorize_and_scope_http_admin(
    state_machine: &AxonStateMachine,
    caller: &HttpCaller,
    admin_req: AdminRequest,
) -> Result<AdminRequest, String> {
    let acls = state_machine.acls().read().await;
    let is_super = caller.is_super_admin()
        || acls.is_authorized_tenant(&caller.tenant_id, &caller.roles, Permission::Admin, "*");

    match admin_req {
        AdminRequest::CreateQueue {
            name,
            queue_type,
            max_messages,
            max_bytes,
            overflow_policy,
            dlq,
            storage_tier,
            partitions,
        } => {
            let scoped_name = caller.scoped_queue(&name);
            let scoped_dlq = dlq.map(|d| caller.scoped_queue(&d));
            if !is_super {
                if !caller.owns_queue(&scoped_name) {
                    return Err("FORBIDDEN: Cross-tenant queue creation denied".to_string());
                }
                if let Some(ref d) = scoped_dlq
                    && !caller.owns_queue(d)
                {
                    return Err("FORBIDDEN: Cross-tenant DLQ binding denied".to_string());
                }
                if !acls.is_authorized_tenant(
                    &caller.tenant_id,
                    &caller.roles,
                    Permission::QueueCreate,
                    &scoped_name,
                ) && !acls.is_authorized_tenant(
                    &caller.tenant_id,
                    &caller.roles,
                    Permission::TenantAdmin,
                    "*",
                ) {
                    return Err("FORBIDDEN: queue:create permission required".to_string());
                }
                drop(acls);

                let current_count = state_machine
                    .router()
                    .read()
                    .await
                    .queue_names()
                    .filter(|q| caller.owns_queue(q))
                    .count();
                if let Err(e) = state_machine
                    .quotas()
                    .read()
                    .await
                    .check_queue_limit(&caller.tenant_id, current_count)
                {
                    return Err(format!("FORBIDDEN: Quota error: {e}"));
                }
            }
            Ok(AdminRequest::CreateQueue {
                name: scoped_name,
                queue_type,
                max_messages,
                max_bytes,
                overflow_policy,
                dlq: scoped_dlq,
                storage_tier,
                partitions,
            })
        }
        AdminRequest::DeleteQueue { name } => {
            let scoped_name = caller.scoped_queue(&name);
            if !is_super {
                if !caller.owns_queue(&scoped_name) {
                    return Err("FORBIDDEN: Cross-tenant queue deletion denied".to_string());
                }
                if !acls.is_authorized_tenant(
                    &caller.tenant_id,
                    &caller.roles,
                    Permission::QueueDelete,
                    &scoped_name,
                ) && !acls.is_authorized_tenant(
                    &caller.tenant_id,
                    &caller.roles,
                    Permission::TenantAdmin,
                    "*",
                ) {
                    return Err("FORBIDDEN: queue:delete permission required".to_string());
                }
            }
            Ok(AdminRequest::DeleteQueue { name: scoped_name })
        }
        AdminRequest::PurgeQueue { name } => {
            let scoped_name = caller.scoped_queue(&name);
            if !is_super {
                if !caller.owns_queue(&scoped_name) {
                    return Err("FORBIDDEN: Cross-tenant queue purge denied".to_string());
                }
                if !acls.is_authorized_tenant(
                    &caller.tenant_id,
                    &caller.roles,
                    Permission::QueuePurge,
                    &scoped_name,
                ) && !acls.is_authorized_tenant(
                    &caller.tenant_id,
                    &caller.roles,
                    Permission::QueueDelete,
                    &scoped_name,
                ) && !acls.is_authorized_tenant(
                    &caller.tenant_id,
                    &caller.roles,
                    Permission::TenantAdmin,
                    "*",
                ) {
                    return Err("FORBIDDEN: queue:purge permission required".to_string());
                }
            }
            Ok(AdminRequest::PurgeQueue { name: scoped_name })
        }
        AdminRequest::ReplayDlq {
            dlq_name,
            target_queue,
            limit,
        } => {
            let scoped_dlq = caller.scoped_queue(&dlq_name);
            let scoped_target = caller.scoped_queue(&target_queue);
            if !is_super {
                if !caller.owns_queue(&scoped_dlq) || !caller.owns_queue(&scoped_target) {
                    return Err("FORBIDDEN: Cross-tenant DLQ replay denied".to_string());
                }
                if !acls.is_authorized_tenant(
                    &caller.tenant_id,
                    &caller.roles,
                    Permission::DlqReplay,
                    &scoped_dlq,
                ) && !acls.is_authorized_tenant(
                    &caller.tenant_id,
                    &caller.roles,
                    Permission::TenantAdmin,
                    "*",
                ) {
                    return Err("FORBIDDEN: dlq:replay permission required".to_string());
                }
            }
            Ok(AdminRequest::ReplayDlq {
                dlq_name: scoped_dlq,
                target_queue: scoped_target,
                limit,
            })
        }
        AdminRequest::SetAcl {
            tenant_id,
            role,
            permissions,
            pattern,
        } => {
            let effective_tenant = scope_and_authorize_identity_create(
                &acls,
                caller,
                is_super,
                tenant_id,
                &role,
                &permissions,
                "FORBIDDEN: Insufficient permissions to manage ACL for tenant/role",
            )?;
            Ok(AdminRequest::SetAcl {
                tenant_id: effective_tenant,
                role,
                permissions,
                pattern,
            })
        }
        AdminRequest::DeleteTenantAcl { tenant_id } => {
            if !is_super {
                if tenant_id != caller.tenant_id {
                    return Err("FORBIDDEN: Cannot delete ACL for another tenant".to_string());
                }
                if !acls.is_authorized_tenant(
                    &caller.tenant_id,
                    &caller.roles,
                    Permission::TenantAdmin,
                    "*",
                ) && !acls.is_authorized_tenant(
                    &caller.tenant_id,
                    &caller.roles,
                    Permission::UserManage,
                    "*",
                ) {
                    return Err("FORBIDDEN: tenant_admin permission required".to_string());
                }
            }
            Ok(AdminRequest::DeleteTenantAcl { tenant_id })
        }
        AdminRequest::CreateApiKey {
            name,
            environment,
            tenant_id,
            role,
            permissions,
        } => {
            let effective_tenant = scope_and_authorize_identity_create(
                &acls,
                caller,
                is_super,
                tenant_id,
                &role,
                &permissions,
                "FORBIDDEN: Insufficient permissions to create API key for target tenant/role",
            )?;
            Ok(AdminRequest::CreateApiKey {
                name,
                environment,
                tenant_id: effective_tenant,
                role,
                permissions,
            })
        }
        AdminRequest::RevokeApiKey {
            id_or_name,
            tenant_id,
        } => {
            let effective_filter = scope_and_authorize_identity_remove(
                &acls,
                caller,
                is_super,
                tenant_id,
                "FORBIDDEN: Cannot revoke API key for another tenant",
            )?;
            Ok(AdminRequest::RevokeApiKey {
                id_or_name,
                tenant_id: effective_filter,
            })
        }
        AdminRequest::CreateUser {
            name,
            password,
            tenant_id,
            role,
            permissions,
        } => {
            let effective_tenant = scope_and_authorize_identity_create(
                &acls,
                caller,
                is_super,
                tenant_id,
                &role,
                &permissions,
                "FORBIDDEN: Insufficient permissions to create user for target tenant/role",
            )?;
            Ok(AdminRequest::CreateUser {
                name,
                password,
                tenant_id: effective_tenant,
                role,
                permissions,
            })
        }
        AdminRequest::RemoveUser { name, tenant_id } => {
            let effective_filter = scope_and_authorize_identity_remove(
                &acls,
                caller,
                is_super,
                tenant_id,
                "FORBIDDEN: Cannot remove user from another tenant",
            )?;
            Ok(AdminRequest::RemoveUser {
                name,
                tenant_id: effective_filter,
            })
        }
        AdminRequest::ClusterStatus => {
            if !is_super
                && !acls.is_authorized_tenant(
                    &caller.tenant_id,
                    &caller.roles,
                    Permission::TenantAdmin,
                    "*",
                )
                && !acls.is_authorized_tenant(
                    &caller.tenant_id,
                    &caller.roles,
                    Permission::StateRead,
                    "*",
                )
            {
                return Err("FORBIDDEN: state:read permission required".to_string());
            }
            Ok(AdminRequest::ClusterStatus)
        }
        other => {
            if !is_super {
                Err("FORBIDDEN: SuperAdmin permission required".to_string())
            } else {
                Ok(other)
            }
        }
    }
}

pub const DASHBOARD_HTML: &str = r#"<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>⚡ AXON — Control Plane Dashboard</title>
<style>
  :root { --bg: #0b0f19; --card: #131929; --accent: #38bdf8; --text: #e2e8f0; --muted: #94a3b8; }
  body { margin: 0; font-family: system-ui, -apple-system, sans-serif; background: var(--bg); color: var(--text); padding: 24px; }
  h1, h2 { margin-top: 0; }
  .card { background: var(--card); border: 1px solid #1e293b; border-radius: 10px; padding: 16px; margin-bottom: 16px; }
  .badge { display: inline-block; padding: 2px 8px; border-radius: 999px; background: #0f172a; color: var(--accent); font-size: 12px; }
  table { width: 100%; border-collapse: collapse; margin-top: 8px; }
  th, td { text-align: left; padding: 8px; border-bottom: 1px solid #1e293b; font-size: 14px; }
  input, select, button { background: #0f172a; color: var(--text); border: 1px solid #334155; border-radius: 6px; padding: 6px 10px; }
  button { cursor: pointer; border-color: var(--accent); color: var(--accent); }
</style>
</head>
<body>
  <h1>⚡ AXON Mesh Broker Dashboard <span class="badge">12 Partitions Default</span></h1>
  <div class="card">
    <h2>360-Shard Multi-Raft Cluster Heatmap</h2>
    <pre id="cluster">Loading /api/cluster ...</pre>
  </div>
  <div class="card">
    <h2>Active Queues &amp; Streams (12 Partitions)</h2>
    <table>
      <thead><tr><th>Name</th><th>Type</th><th>Messages</th><th>Partitions</th><th>DLQ</th></tr></thead>
      <tbody id="queues"></tbody>
    </table>
  </div>
  <script>
    async function refresh() {
      const c = await fetch('/api/cluster').then(r => r.json()).catch(() => ({}));
      document.getElementById('cluster').textContent = JSON.stringify(c, null, 2);
      const q = await fetch('/api/queues').then(r => r.json()).catch(() => []);
      document.getElementById('queues').innerHTML = q.map(x =>
        `<tr><td>${x.name}</td><td>${x.type}</td><td>${x.messages}</td><td>${x.partitions ?? '-'}</td><td>${x.dlq ?? '-'}</td></tr>`
      ).join('');
    }
    refresh();
    setInterval(refresh, 3000);
  </script>
</body>
</html>
"#;
