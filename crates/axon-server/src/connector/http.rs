use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Instant;
use webergency_stack_core::consensus::Raft;
use webergency_stack_core::net::{TcpListener, TcpStream};
use webergency_stack_core::rt::{JoinHandle, select, spawn};

use axon_engine::{AclEngine, AuthProvider, Permission};
use axon_mesh::state_machine::AxonStateMachine;
use axon_mesh::types::MeshTypeConfig;
use axon_protocol::sync::CancellationToken;
use axon_protocol::{json, log};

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

pub struct HttpServer {
    listen_addr: String,
    raft: Raft<MeshTypeConfig>,
    state_machine: AxonStateMachine,
    start_time: Instant,
    is_draining: std::sync::Arc<std::sync::atomic::AtomicBool>,
    admin_token: Option<String>,
    auth_provider: Option<Arc<AuthProvider>>,
    cancel_token: Option<CancellationToken>,
}

impl HttpServer {
    pub fn new(
        listen_addr: String,
        raft: Raft<MeshTypeConfig>,
        state_machine: AxonStateMachine,
        is_draining: std::sync::Arc<std::sync::atomic::AtomicBool>,
        admin_token: Option<String>,
    ) -> Self {
        Self {
            listen_addr,
            raft,
            state_machine,
            start_time: Instant::now(),
            is_draining,
            admin_token,
            auth_provider: None,
            cancel_token: None,
        }
    }

    pub fn with_auth_provider(mut self, auth_provider: Arc<AuthProvider>) -> Self {
        self.auth_provider = Some(auth_provider);
        self
    }

    pub fn with_cancel_token(mut self, token: CancellationToken) -> Self {
        self.cancel_token = Some(token);
        self
    }

    pub async fn run(
        self,
    ) -> Result<(SocketAddr, JoinHandle<()>), Box<dyn std::error::Error + Send + Sync>> {
        let listener = TcpListener::bind(&self.listen_addr)?;
        let local_addr = listener.local_addr()?;
        log::info!(
            "HTTP Metrics & Dashboard server listening on http://{}",
            local_addr
        );

        let raft = self.raft.clone();
        let sm = self.state_machine.clone();
        let start_time = self.start_time;
        let is_draining = self.is_draining.clone();
        let admin_token = self.admin_token.clone();
        let auth_provider = self.auth_provider.clone();
        let token = self.cancel_token.unwrap_or_default();

        let handle = spawn(async move {
            loop {
                let accept_res = select! {
                    _ = token.cancelled() => break,
                    res = listener.accept() => res,
                };
                let (mut socket, peer_addr) = match accept_res {
                    Ok(res) => res,
                    Err(_) => break,
                };

                let raft = raft.clone();
                let sm = sm.clone();
                let is_draining = is_draining.clone();
                let admin_token = admin_token.clone();
                let auth_provider = auth_provider.clone();

                spawn(async move {
                    let _ = socket.set_nodelay(true);
                    let mut buf = Vec::with_capacity(4096);
                    let mut temp = [0u8; 4096];
                    let mut header_end = None;
                    let mut content_length = 0;
                    let mut scan_pos: usize = 0;

                    loop {
                        let n = match socket.read(&mut temp).await {
                            Ok(n) if n > 0 => n,
                            _ => break,
                        };
                        buf.extend_from_slice(&temp[..n]);

                        if header_end.is_none() {
                            let search_start = scan_pos.saturating_sub(3);
                            if let Some(rel) =
                                buf[search_start..].windows(4).position(|w| w == b"\r\n\r\n")
                            {
                                let pos = search_start + rel;
                                header_end = Some(pos + 4);
                                let header_str =
                                    std::str::from_utf8(&buf[..pos]).unwrap_or_default();
                                for line in header_str.lines() {
                                    if let Some(val) =
                                        line.to_ascii_lowercase().strip_prefix("content-length:")
                                    {
                                        content_length = val.trim().parse::<usize>().unwrap_or(0);
                                    }
                                }
                            } else {
                                scan_pos = buf.len();
                            }
                        }

                        if let Some(h_end) = header_end
                            && buf.len() >= h_end + content_length
                        {
                            break;
                        }
                    }

                    let h_end = match header_end {
                        Some(pos) => pos,
                        None => return,
                    };

                    let header_str = match std::str::from_utf8(&buf[..h_end - 4]) {
                        Ok(s) => s,
                        Err(_) => return,
                    };

                    let mut lines = header_str.lines();
                    let first_line = lines.next().unwrap_or("");
                    let mut parts = first_line.split_whitespace();
                    let method = parts.next().unwrap_or("GET");
                    let raw_path = parts.next().unwrap_or("/");
                    let (path, query_str) = raw_path.split_once('?').unwrap_or((raw_path, ""));
                    let body = &buf[h_end..h_end + content_length];

                    if method == "OPTIONS" {
                        let resp = b"HTTP/1.1 204 No Content\r\nAccess-Control-Allow-Origin: *\r\nAccess-Control-Allow-Methods: GET, POST, DELETE, OPTIONS\r\nAccess-Control-Allow-Headers: Content-Type, Authorization, X-Axon-Admin-Token\r\nConnection: close\r\n\r\n";
                        let _ = socket.write_all(resp).await;
                        return;
                    }

                    // Extract token and optional X-Axon-Tenant header (preserving token case)
                    let mut provided_token: Option<String> = None;
                    let mut header_tenant: Option<String> = None;
                    for line in header_str.lines() {
                        if let Some((name, val)) = line.split_once(':') {
                            let name_lower = name.trim().to_ascii_lowercase();
                            let val_trimmed = val.trim();
                            if name_lower == "authorization" {
                                if val_trimmed.len() > 7
                                    && val_trimmed[..7].eq_ignore_ascii_case("bearer ")
                                {
                                    provided_token = Some(val_trimmed[7..].trim().to_string());
                                }
                            } else if name_lower == "x-axon-admin-token" {
                                provided_token = Some(val_trimmed.to_string());
                            } else if name_lower == "x-axon-tenant" && !val_trimmed.is_empty() {
                                header_tenant = Some(val_trimmed.to_string());
                            }
                        }
                    }

                    let env_token = std::env::var("AXON_ADMIN_TOKEN").ok();
                    let configured_token = admin_token.as_deref().or(env_token.as_deref());

                    let requires_explicit_auth = path.starts_with("/admin")
                        || (path.starts_with("/api") && method != "GET" && method != "OPTIONS");

                    let caller = if let Some(ref tok) = provided_token {
                        if let Some(expected) = configured_token
                            && tok == expected
                        {
                            HttpCaller {
                                tenant_id: header_tenant.unwrap_or_else(|| "*".to_string()),
                                roles: vec!["super_admin".to_string()],
                            }
                        } else {
                            let from_provider = auth_provider.as_ref().and_then(|ap| {
                                ap.authenticate_token(tok)
                                    .or_else(|_| ap.authenticate_jwt(tok))
                                    .ok()
                            });
                            let resolved = match from_provider {
                                Some(id) => Some(id),
                                None => sm.acls().read().await.authenticate_dynamic(tok, None),
                            };
                            match resolved {
                                Some(id) => {
                                    let eff_tenant = if id.tenant_id != "*"
                                        && id.tenant_id != "default"
                                    {
                                        if let Some(ref ht) = header_tenant
                                            && ht != &id.tenant_id
                                        {
                                            write_forbidden(
                                                &mut socket,
                                                "FORBIDDEN: Token is scoped to another tenant",
                                            )
                                            .await;
                                            return;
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
                                    write_unauthorized(
                                        &mut socket,
                                        "UNAUTHORIZED: Invalid token or API key",
                                    )
                                    .await;
                                    return;
                                }
                            }
                        }
                    } else if requires_explicit_auth {
                        if configured_token.is_some() {
                            write_unauthorized(
                                &mut socket,
                                "UNAUTHORIZED: Valid token or API key required",
                            )
                            .await;
                            return;
                        } else if !peer_addr.ip().is_loopback() {
                            write_forbidden(
                                &mut socket,
                                "FORBIDDEN: Admin endpoints are restricted to localhost (127.0.0.1). Configure admin_token to allow remote access.",
                            )
                            .await;
                            return;
                        } else {
                            HttpCaller {
                                tenant_id: header_tenant.unwrap_or_else(|| "*".to_string()),
                                roles: vec!["super_admin".to_string()],
                            }
                        }
                    } else {
                        // Unauthenticated GET on read endpoints (e.g. local dashboard or Prometheus scraper when no token header sent)
                        HttpCaller {
                            tenant_id: header_tenant.unwrap_or_else(|| "*".to_string()),
                            roles: vec!["super_reader".to_string()],
                        }
                    };

                    match (method, path) {
                        ("GET", "/healthz" | "/livez") => {
                            let _ = socket
                                .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 3\r\nConnection: close\r\n\r\nOK\n")
                                .await;
                        }
                        ("GET", "/readyz") => {
                            let draining = is_draining.load(std::sync::atomic::Ordering::Relaxed);
                            if draining {
                                let _ = socket
                                    .write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Type: text/plain\r\nContent-Length: 9\r\nConnection: close\r\n\r\nDRAINING\n")
                                    .await;
                            } else {
                                let has_leader = raft.metrics().borrow().current_leader.is_some();
                                let resp: &[u8] = if has_leader {
                                    b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 6\r\nConnection: close\r\n\r\nREADY\n"
                                } else {
                                    b"HTTP/1.1 503 Service Unavailable\r\nContent-Type: text/plain\r\nContent-Length: 18\r\nConnection: close\r\n\r\nNO_LEADER_ELECTED\n"
                                };
                                let _ = socket.write_all(resp).await;
                            }
                        }
                        ("POST", "/admin/drain") => {
                            if !caller.is_super_admin() {
                                write_forbidden(
                                    &mut socket,
                                    "FORBIDDEN: SuperAdmin permission required for node drain",
                                )
                                .await;
                                return;
                            }
                            is_draining.store(true, std::sync::atomic::Ordering::SeqCst);
                            let _ = socket
                                .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 17\r\nConnection: close\r\n\r\nDRAINING_STARTED\n")
                                .await;
                        }
                        ("GET", "/admin/drain") => {
                            if !caller.is_super_admin() {
                                write_forbidden(
                                    &mut socket,
                                    "FORBIDDEN: SuperAdmin permission required",
                                )
                                .await;
                                return;
                            }
                            let _ = socket
                                .write_all(b"HTTP/1.1 405 Method Not Allowed\r\nAllow: POST\r\nContent-Type: text/plain\r\nContent-Length: 19\r\nConnection: close\r\n\r\nMETHOD_NOT_ALLOWED\n")
                                .await;
                        }
                        ("GET", "/metrics") => {
                            {
                                let acls = sm.acls().read().await;
                                if !acls.is_authorized_tenant(
                                    &caller.tenant_id,
                                    &caller.roles,
                                    Permission::MetricsRead,
                                    "*",
                                ) {
                                    write_forbidden(
                                        &mut socket,
                                        "FORBIDDEN: metrics:read permission required",
                                    )
                                    .await;
                                    return;
                                }
                            }
                            use std::fmt::Write;
                            let uptime = start_time.elapsed().as_secs();
                            let (node_id, term, is_leader) = {
                                let rx = raft.metrics();
                                let m = rx.borrow();
                                let leader = m.current_leader.unwrap_or(0);
                                (m.id, m.current_term, u8::from(leader == m.id))
                            };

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
                                 # HELP axon_queue_messages Number of messages stored in queue\n\
                                 # TYPE axon_queue_messages gauge"
                            );

                            {
                                let router = sm.router().read().await;
                                for q_name in router.queue_names() {
                                    if !caller.owns_queue(q_name) {
                                        continue;
                                    }
                                    if let Some(q_inst) = router.get_queue(q_name) {
                                        let msg_count = match q_inst {
                                            axon_engine::QueueInstance::PubSub {
                                                message_count,
                                                ..
                                            } => *message_count,
                                            axon_engine::QueueInstance::SingleConsumer {
                                                processor,
                                                ..
                                            } => processor.total_messages(),
                                            axon_engine::QueueInstance::MultiConsumer {
                                                processor,
                                                ..
                                            } => processor.len(),
                                        };
                                        let _ = writeln!(
                                            body,
                                            "axon_queue_messages{{queue=\"{q_name}\"}} {msg_count}"
                                        );
                                    }
                                }
                            }

                            let mut resp = String::with_capacity(128 + body.len());
                            let _ = write!(
                                resp,
                                "HTTP/1.1 200 OK\r\nContent-Type: text/plain; version=0.0.4\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                body.len(),
                                body
                            );
                            let _ = socket.write_all(resp.as_bytes()).await;
                        }
                        ("GET", "/" | "/dashboard") => {
                            let resp = format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                DASHBOARD_HTML.len(),
                                DASHBOARD_HTML
                            );
                            let _ = socket.write_all(resp.as_bytes()).await;
                        }
                        ("GET", "/api/cluster") => {
                            {
                                let acls = sm.acls().read().await;
                                if !acls.is_authorized_tenant(
                                    &caller.tenant_id,
                                    &caller.roles,
                                    Permission::StateRead,
                                    "*",
                                ) {
                                    write_forbidden(
                                        &mut socket,
                                        "FORBIDDEN: state:read permission required",
                                    )
                                    .await;
                                    return;
                                }
                            }
                            let res = crate::admin::handle_admin_request(
                                &raft,
                                crate::admin::AdminRequest::ClusterStatus,
                            )
                            .await;
                            let json_bytes =
                                json::to_vec(&res.unwrap_or(crate::admin::AdminResponse {
                                    status: "error".to_string(),
                                    message: Some("Cluster status error".to_string()),
                                    ..Default::default()
                                }))
                                .unwrap_or_default();

                            write_json_ok(&mut socket, &json_bytes).await;
                        }
                        ("GET", "/api/queues") => {
                            {
                                let acls = sm.acls().read().await;
                                if !acls.is_authorized_tenant(
                                    &caller.tenant_id,
                                    &caller.roles,
                                    Permission::StateRead,
                                    "*",
                                ) {
                                    write_forbidden(
                                        &mut socket,
                                        "FORBIDDEN: state:read permission required",
                                    )
                                    .await;
                                    return;
                                }
                            }
                            let router = sm.router().read().await;
                            let mut queues = Vec::new();
                            for q_name in router.queue_names() {
                                if !caller.owns_queue(q_name) {
                                    continue;
                                }
                                if let Some(inst) = router.get_queue(q_name) {
                                    let (q_type, msg_count, partitions) = match inst {
                                        axon_engine::QueueInstance::PubSub {
                                            message_count,
                                            ..
                                        } => ("pub_sub", *message_count, None),
                                        axon_engine::QueueInstance::SingleConsumer {
                                            processor,
                                            ..
                                        } => ("work_queue", processor.total_messages(), None),
                                        axon_engine::QueueInstance::MultiConsumer {
                                            processor,
                                            ..
                                        } => (
                                            "stream",
                                            processor.len(),
                                            Some(processor.partition_count()),
                                        ),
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
                            let json_bytes = json::to_vec(&queues).unwrap_or_default();
                            write_json_ok(&mut socket, &json_bytes).await;
                        }
                        ("POST", "/admin/action" | "/api/action") => {
                            match json::from_slice::<crate::admin::AdminRequest>(body) {
                                Ok(admin_req) => {
                                    match authorize_and_scope_http_admin(&sm, &caller, admin_req).await {
                                        Ok(scoped_req) => {
                                            reply_admin(&mut socket, &raft, scoped_req).await;
                                        }
                                        Err(msg) => {
                                            write_forbidden(&mut socket, &msg).await;
                                        }
                                    }
                                }
                                Err(err) => {
                                    let resp_bytes = json::to_vec(&json::json!({
                                        "status": "error",
                                        "message": format!("Invalid AdminRequest payload: {err}")
                                    }))
                                    .unwrap_or_default();
                                    let resp = format!(
                                        "HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nAccess-Control-Allow-Origin: *\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                        resp_bytes.len()
                                    );
                                    let _ = socket.write_all(resp.as_bytes()).await;
                                    let _ = socket.write_all(&resp_bytes).await;
                                }
                            }
                        }
                        ("POST", "/admin/queues" | "/api/queues") => {
                            let parsed: json::Value =
                                json::from_slice(body).unwrap_or(json::Value::Null);
                            let name = parsed["name"].as_str().unwrap_or("").to_string();
                            let queue_type = parsed["queue_type"]
                                .as_str()
                                .or_else(|| parsed["type"].as_str())
                                .unwrap_or("work_queue")
                                .to_string();
                            let max_messages =
                                parsed["max_messages"].as_u64().unwrap_or(50000) as usize;
                            let max_bytes =
                                parsed["max_bytes"].as_u64().unwrap_or(64 * 1024 * 1024) as usize;
                            let overflow_policy = parsed["overflow_policy"]
                                .as_str()
                                .or_else(|| parsed["overflow"].as_str())
                                .unwrap_or("reject-publish")
                                .to_string();
                            let dlq = parsed["dlq"].as_str().map(|s| s.to_string());
                            let storage_tier =
                                parsed["storage_tier"].as_str().map(|s| s.to_string());
                            let partitions = parsed["partitions"].as_u64().map(|n| n as usize);

                            let admin_req = crate::admin::AdminRequest::CreateQueue {
                                name,
                                queue_type,
                                max_messages,
                                max_bytes,
                                overflow_policy,
                                dlq,
                                storage_tier,
                                partitions,
                            };
                            match authorize_and_scope_http_admin(&sm, &caller, admin_req).await {
                                Ok(scoped_req) => reply_admin(&mut socket, &raft, scoped_req).await,
                                Err(msg) => write_forbidden(&mut socket, &msg).await,
                            }
                        }
                        ("DELETE", "/admin/queues" | "/api/queues") => {
                            let parsed: json::Value =
                                json::from_slice(body).unwrap_or(json::Value::Null);
                            let name_from_body =
                                parsed["name"].as_str().or_else(|| parsed["queue"].as_str());
                            let name_from_query = query_str.split('&').find_map(|pair| {
                                let (k, v) = pair.split_once('=')?;
                                if k == "name" || k == "queue" {
                                    Some(v)
                                } else {
                                    None
                                }
                            });
                            let name = name_from_body.or(name_from_query).unwrap_or("").to_string();

                            let admin_req = crate::admin::AdminRequest::DeleteQueue { name };
                            match authorize_and_scope_http_admin(&sm, &caller, admin_req).await {
                                Ok(scoped_req) => reply_admin(&mut socket, &raft, scoped_req).await,
                                Err(msg) => write_forbidden(&mut socket, &msg).await,
                            }
                        }
                        ("POST", "/admin/tenants" | "/admin/tenants/quotas" | "/api/tenants") => {
                            let parsed: json::Value =
                                json::from_slice(body).unwrap_or(json::Value::Null);
                            let tenant_id = parsed["tenant_id"]
                                .as_str()
                                .or_else(|| parsed["tenant"].as_str())
                                .unwrap_or("")
                                .to_string();
                            let mut quotas: axon_engine::quotas::TenantQuotas =
                                if parsed.get("quotas").is_some() {
                                    json::from_value(parsed["quotas"].clone())
                                        .unwrap_or_default()
                                } else {
                                    json::from_value(parsed.clone()).unwrap_or_default()
                                };
                            if let Some(rate) = parsed["max_publish_rate"]
                                .as_u64()
                                .or_else(|| parsed["quotas"]["max_publish_rate"].as_u64())
                            {
                                quotas.max_publish_rate_bytes_per_sec = rate;
                            }
                            let admin_req =
                                crate::admin::AdminRequest::SetTenantQuotas { tenant_id, quotas };
                            match authorize_and_scope_http_admin(&sm, &caller, admin_req).await {
                                Ok(scoped_req) => reply_admin(&mut socket, &raft, scoped_req).await,
                                Err(msg) => write_forbidden(&mut socket, &msg).await,
                            }
                        }
                        ("GET", "/admin/tenants" | "/api/tenants") => {
                            {
                                let acls = sm.acls().read().await;
                                if !acls.is_authorized_tenant(
                                    &caller.tenant_id,
                                    &caller.roles,
                                    Permission::StateRead,
                                    "*",
                                ) {
                                    write_forbidden(
                                        &mut socket,
                                        "FORBIDDEN: state:read permission required",
                                    )
                                    .await;
                                    return;
                                }
                            }
                            let mut snapshot = sm.quotas().read().await.export_snapshot();
                            if !caller.can_view_all_tenants() {
                                snapshot
                                    .quotas
                                    .retain(|(k, _)| k == &caller.tenant_id);
                            }
                            let json_bytes = json::to_vec(&snapshot).unwrap_or_default();
                            write_json_ok(&mut socket, &json_bytes).await;
                        }
                        ("POST", "/admin/acls" | "/admin/roles" | "/api/roles") => {
                            let parsed: json::Value =
                                json::from_slice(body).unwrap_or(json::Value::Null);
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
                                        .filter_map(|v| v.as_str().map(|s| s.to_string()))
                                        .collect()
                                })
                                .unwrap_or_else(|| {
                                    parsed["permission"]
                                        .as_str()
                                        .map(|p| vec![p.to_string()])
                                        .unwrap_or_default()
                                });

                            let admin_req = crate::admin::AdminRequest::SetAcl {
                                tenant_id,
                                role,
                                permissions,
                                pattern,
                            };
                            match authorize_and_scope_http_admin(&sm, &caller, admin_req).await {
                                Ok(scoped_req) => reply_admin(&mut socket, &raft, scoped_req).await,
                                Err(msg) => write_forbidden(&mut socket, &msg).await,
                            }
                        }
                        ("DELETE", "/admin/acls" | "/admin/roles" | "/api/roles") => {
                            let parsed: json::Value =
                                json::from_slice(body).unwrap_or(json::Value::Null);
                            let role_from_body = parsed["role"].as_str();
                            let tenant_from_body = parsed["tenant_id"]
                                .as_str()
                                .or_else(|| parsed["tenant"].as_str());

                            let role_from_query = query_str.split('&').find_map(|pair| {
                                let (k, v) = pair.split_once('=')?;
                                if k == "role" { Some(v) } else { None }
                            });
                            let tenant_from_query = query_str.split('&').find_map(|pair| {
                                let (k, v) = pair.split_once('=')?;
                                if k == "tenant_id" || k == "tenant" {
                                    Some(v)
                                } else {
                                    None
                                }
                            });

                            let admin_req = if let Some(tenant_id) =
                                tenant_from_body.or(tenant_from_query)
                            {
                                crate::admin::AdminRequest::DeleteTenantAcl {
                                    tenant_id: tenant_id.to_string(),
                                }
                            } else {
                                let role =
                                    role_from_body.or(role_from_query).unwrap_or("").to_string();
                                crate::admin::AdminRequest::DeleteAcl { role }
                            };
                            match authorize_and_scope_http_admin(&sm, &caller, admin_req).await {
                                Ok(scoped_req) => reply_admin(&mut socket, &raft, scoped_req).await,
                                Err(msg) => write_forbidden(&mut socket, &msg).await,
                            }
                        }
                        ("GET", "/admin/acls" | "/admin/roles" | "/api/roles" | "/api/acls") => {
                            {
                                let acls = sm.acls().read().await;
                                if !acls.is_authorized_tenant(
                                    &caller.tenant_id,
                                    &caller.roles,
                                    Permission::StateRead,
                                    "*",
                                ) {
                                    write_forbidden(
                                        &mut socket,
                                        "FORBIDDEN: state:read permission required",
                                    )
                                    .await;
                                    return;
                                }
                            }
                            let mut snapshot = sm.acls().read().await.export_snapshot();
                            if !caller.can_view_all_tenants() {
                                snapshot.rules.retain(|r| r.tenant_id == caller.tenant_id);
                                snapshot
                                    .api_keys
                                    .retain(|k| k.tenant_id == caller.tenant_id);
                                snapshot.users.retain(|u| u.tenant_id == caller.tenant_id);
                            }
                            let json_bytes = json::to_vec(&snapshot).unwrap_or_default();
                            write_json_ok(&mut socket, &json_bytes).await;
                        }
                        ("GET", "/admin/apikeys" | "/api/apikeys") => {
                            let acls = sm.acls().read().await;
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
                                write_forbidden(
                                    &mut socket,
                                    "FORBIDDEN: user:manage permission required",
                                )
                                .await;
                                return;
                            }
                            let tenant_filter = if caller.can_view_all_tenants() {
                                query_str.split('&').find_map(|pair| {
                                    let (k, v) = pair.split_once('=')?;
                                    if k == "tenant" || k == "tenant_id" {
                                        Some(v)
                                    } else {
                                        None
                                    }
                                })
                            } else {
                                Some(caller.tenant_id.as_str())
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
                                        "created_at_ms": k.created_at_ms,
                                    })
                                })
                                .collect();
                            drop(acls);
                            let json_bytes = json::to_vec(&keys).unwrap_or_default();
                            write_json_ok(&mut socket, &json_bytes).await;
                        }
                        ("POST", "/admin/apikeys" | "/api/apikeys") => {
                            let parsed: json::Value =
                                json::from_slice(body).unwrap_or(json::Value::Null);
                            let name = parsed["name"].as_str().unwrap_or("").to_string();
                            let tenant_id = parsed["tenant_id"]
                                .as_str()
                                .or_else(|| parsed["tenant"].as_str())
                                .unwrap_or("*")
                                .to_string();
                            let role = parsed["role"]
                                .as_str()
                                .unwrap_or("readonly")
                                .to_string();
                            let permissions: Vec<String> = parsed["permissions"]
                                .as_array()
                                .map(|arr| {
                                    arr.iter()
                                        .filter_map(|v| v.as_str().map(|s| s.to_string()))
                                        .collect()
                                })
                                .unwrap_or_default();

                            let admin_req = crate::admin::AdminRequest::CreateApiKey {
                                name,
                                tenant_id,
                                role,
                                permissions,
                            };
                            match authorize_and_scope_http_admin(&sm, &caller, admin_req).await {
                                Ok(scoped_req) => reply_admin(&mut socket, &raft, scoped_req).await,
                                Err(msg) => write_forbidden(&mut socket, &msg).await,
                            }
                        }
                        ("DELETE", "/admin/apikeys" | "/api/apikeys")
                        | ("POST", "/admin/apikeys/revoke" | "/api/apikeys/revoke") => {
                            let parsed: json::Value =
                                json::from_slice(body).unwrap_or(json::Value::Null);
                            let id_from_body = parsed["id_or_name"]
                                .as_str()
                                .or_else(|| parsed["id"].as_str())
                                .or_else(|| parsed["name"].as_str());
                            let id_from_query = query_str.split('&').find_map(|pair| {
                                let (k, v) = pair.split_once('=')?;
                                if k == "id" || k == "name" || k == "id_or_name" {
                                    Some(v)
                                } else {
                                    None
                                }
                            });
                            let id_or_name =
                                id_from_body.or(id_from_query).unwrap_or("").to_string();
                            let tenant_id = parsed["tenant_id"]
                                .as_str()
                                .or_else(|| parsed["tenant"].as_str())
                                .map(|s| s.to_string());

                            let admin_req = crate::admin::AdminRequest::RevokeApiKey {
                                id_or_name,
                                tenant_id,
                            };
                            match authorize_and_scope_http_admin(&sm, &caller, admin_req).await {
                                Ok(scoped_req) => reply_admin(&mut socket, &raft, scoped_req).await,
                                Err(msg) => write_forbidden(&mut socket, &msg).await,
                            }
                        }
                        ("GET", "/admin/users" | "/api/users") => {
                            let acls = sm.acls().read().await;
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
                                write_forbidden(
                                    &mut socket,
                                    "FORBIDDEN: user:manage permission required",
                                )
                                .await;
                                return;
                            }
                            let tenant_filter = if caller.can_view_all_tenants() {
                                query_str.split('&').find_map(|pair| {
                                    let (k, v) = pair.split_once('=')?;
                                    if k == "tenant" || k == "tenant_id" {
                                        Some(v)
                                    } else {
                                        None
                                    }
                                })
                            } else {
                                Some(caller.tenant_id.as_str())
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
                            let json_bytes = json::to_vec(&users).unwrap_or_default();
                            write_json_ok(&mut socket, &json_bytes).await;
                        }
                        ("POST", "/admin/users" | "/api/users") => {
                            let parsed: json::Value =
                                json::from_slice(body).unwrap_or(json::Value::Null);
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
                            let role = parsed["role"]
                                .as_str()
                                .unwrap_or("readonly")
                                .to_string();
                            let permissions: Vec<String> = parsed["permissions"]
                                .as_array()
                                .map(|arr| {
                                    arr.iter()
                                        .filter_map(|v| v.as_str().map(|s| s.to_string()))
                                        .collect()
                                })
                                .unwrap_or_default();

                            let admin_req = crate::admin::AdminRequest::CreateUser {
                                name,
                                password,
                                tenant_id,
                                role,
                                permissions,
                            };
                            match authorize_and_scope_http_admin(&sm, &caller, admin_req).await {
                                Ok(scoped_req) => reply_admin(&mut socket, &raft, scoped_req).await,
                                Err(msg) => write_forbidden(&mut socket, &msg).await,
                            }
                        }
                        ("DELETE", "/admin/users" | "/api/users") => {
                            let parsed: json::Value =
                                json::from_slice(body).unwrap_or(json::Value::Null);
                            let name_from_body = parsed["name"]
                                .as_str()
                                .or_else(|| parsed["username"].as_str());
                            let name_from_query = query_str.split('&').find_map(|pair| {
                                let (k, v) = pair.split_once('=')?;
                                if k == "name" || k == "username" {
                                    Some(v)
                                } else {
                                    None
                                }
                            });
                            let name = name_from_body.or(name_from_query).unwrap_or("").to_string();
                            let tenant_id = parsed["tenant_id"]
                                .as_str()
                                .or_else(|| parsed["tenant"].as_str())
                                .map(|s| s.to_string());

                            let admin_req = crate::admin::AdminRequest::RemoveUser {
                                name,
                                tenant_id,
                            };
                            match authorize_and_scope_http_admin(&sm, &caller, admin_req).await {
                                Ok(scoped_req) => reply_admin(&mut socket, &raft, scoped_req).await,
                                Err(msg) => write_forbidden(&mut socket, &msg).await,
                            }
                        }
                        ("POST", "/admin/dlq/replay") => {
                            let parsed: json::Value =
                                json::from_slice(body).unwrap_or(json::Value::Null);
                            let dlq_name = parsed["dlq_name"].as_str().unwrap_or("").to_string();
                            let target_queue =
                                parsed["target_queue"].as_str().unwrap_or("").to_string();
                            let limit = parsed["limit"].as_u64().map(|n| n as usize);

                            let admin_req = crate::admin::AdminRequest::ReplayDlq {
                                dlq_name,
                                target_queue,
                                limit,
                            };
                            match authorize_and_scope_http_admin(&sm, &caller, admin_req).await {
                                Ok(scoped_req) => reply_admin(&mut socket, &raft, scoped_req).await,
                                Err(msg) => write_forbidden(&mut socket, &msg).await,
                            }
                        }
                        ("POST", "/admin/dlq/purge") => {
                            let parsed: json::Value =
                                json::from_slice(body).unwrap_or(json::Value::Null);
                            let name = parsed["name"]
                                .as_str()
                                .or_else(|| parsed["queue"].as_str())
                                .unwrap_or("")
                                .to_string();

                            let admin_req = crate::admin::AdminRequest::PurgeQueue { name };
                            match authorize_and_scope_http_admin(&sm, &caller, admin_req).await {
                                Ok(scoped_req) => reply_admin(&mut socket, &raft, scoped_req).await,
                                Err(msg) => write_forbidden(&mut socket, &msg).await,
                            }
                        }
                        ("POST", "/admin/nodes/add") => {
                            let parsed: json::Value =
                                json::from_slice(body).unwrap_or(json::Value::Null);
                            let node_id = parsed["node_id"].as_u64().unwrap_or(0);
                            let addr = parsed["addr"].as_str().unwrap_or("").to_string();

                            let admin_req = crate::admin::AdminRequest::AddNode { node_id, addr };
                            match authorize_and_scope_http_admin(&sm, &caller, admin_req).await {
                                Ok(scoped_req) => reply_admin(&mut socket, &raft, scoped_req).await,
                                Err(msg) => write_forbidden(&mut socket, &msg).await,
                            }
                        }
                        ("POST", "/admin/nodes/remove") => {
                            let parsed: json::Value =
                                json::from_slice(body).unwrap_or(json::Value::Null);
                            let node_id = parsed["node_id"].as_u64().unwrap_or(0);

                            let admin_req = crate::admin::AdminRequest::RemoveNode { node_id };
                            match authorize_and_scope_http_admin(&sm, &caller, admin_req).await {
                                Ok(scoped_req) => reply_admin(&mut socket, &raft, scoped_req).await,
                                Err(msg) => write_forbidden(&mut socket, &msg).await,
                            }
                        }
                        _ => {
                            let _ = socket
                                .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Type: text/plain\r\nContent-Length: 10\r\nConnection: close\r\n\r\nNot Found\n")
                                .await;
                        }
                    }
                });
            }
        });

        Ok((local_addr, handle))
    }
}

async fn authorize_and_scope_http_admin(
    sm: &AxonStateMachine,
    caller: &HttpCaller,
    req: crate::admin::AdminRequest,
) -> Result<crate::admin::AdminRequest, String> {
    use crate::admin::AdminRequest;
    let is_super = caller.is_super_admin();

    match req {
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
            if !is_super {
                if !caller.owns_queue(&scoped_name) {
                    return Err("FORBIDDEN: Cannot create queue for another tenant".to_string());
                }
                let acls = sm.acls().read().await;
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
                    return Err("FORBIDDEN: topic:create permission required".to_string());
                }
            }
            Ok(AdminRequest::CreateQueue {
                name: scoped_name,
                queue_type,
                max_messages,
                max_bytes,
                overflow_policy,
                dlq,
                storage_tier,
                partitions,
            })
        }
        AdminRequest::DeleteQueue { name } => {
            let scoped_name = caller.scoped_queue(&name);
            if !is_super {
                if !caller.owns_queue(&scoped_name) {
                    return Err("FORBIDDEN: Cannot delete queue for another tenant".to_string());
                }
                let acls = sm.acls().read().await;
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
                    return Err("FORBIDDEN: topic:delete permission required".to_string());
                }
            }
            Ok(AdminRequest::DeleteQueue { name: scoped_name })
        }
        AdminRequest::PurgeQueue { name } => {
            let scoped_name = caller.scoped_queue(&name);
            if !is_super {
                if !caller.owns_queue(&scoped_name) {
                    return Err("FORBIDDEN: Cannot purge queue for another tenant".to_string());
                }
                let acls = sm.acls().read().await;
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
                    return Err("FORBIDDEN: Cannot replay DLQ across tenants".to_string());
                }
                let acls = sm.acls().read().await;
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
            let eff_tenant = if !is_super && tenant_id == "*" && caller.tenant_id != "*" {
                caller.tenant_id.clone()
            } else {
                tenant_id
            };
            if !is_super {
                let acls = sm.acls().read().await;
                if !acls.can_manage_identity(
                    &caller.tenant_id,
                    &caller.roles,
                    &eff_tenant,
                    &role,
                    &permissions,
                ) {
                    return Err(
                        "FORBIDDEN: Insufficient permissions to manage ACL for target tenant/role"
                            .to_string(),
                    );
                }
            }
            Ok(AdminRequest::SetAcl {
                tenant_id: eff_tenant,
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
                let acls = sm.acls().read().await;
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
                    return Err("FORBIDDEN: tenant:admin permission required".to_string());
                }
            }
            Ok(AdminRequest::DeleteTenantAcl { tenant_id })
        }
        AdminRequest::CreateApiKey {
            name,
            tenant_id,
            role,
            permissions,
        } => {
            let eff_tenant = if !is_super && tenant_id == "*" && caller.tenant_id != "*" {
                caller.tenant_id.clone()
            } else {
                tenant_id
            };
            if !is_super {
                let acls = sm.acls().read().await;
                if !acls.can_manage_identity(
                    &caller.tenant_id,
                    &caller.roles,
                    &eff_tenant,
                    &role,
                    &permissions,
                ) {
                    return Err(
                        "FORBIDDEN: Insufficient permissions to create API key for target tenant/role"
                            .to_string(),
                    );
                }
            }
            Ok(AdminRequest::CreateApiKey {
                name,
                tenant_id: eff_tenant,
                role,
                permissions,
            })
        }
        AdminRequest::RevokeApiKey {
            id_or_name,
            tenant_id,
        } => {
            let eff_tenant = if is_super {
                tenant_id
            } else {
                if let Some(ref req_t) = tenant_id
                    && req_t != &caller.tenant_id
                {
                    return Err("FORBIDDEN: Cannot revoke API key for another tenant".to_string());
                }
                let acls = sm.acls().read().await;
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
                Some(caller.tenant_id.clone())
            };
            Ok(AdminRequest::RevokeApiKey {
                id_or_name,
                tenant_id: eff_tenant,
            })
        }
        AdminRequest::CreateUser {
            name,
            password,
            tenant_id,
            role,
            permissions,
        } => {
            let eff_tenant = if !is_super && tenant_id == "*" && caller.tenant_id != "*" {
                caller.tenant_id.clone()
            } else {
                tenant_id
            };
            if !is_super {
                let acls = sm.acls().read().await;
                if !acls.can_manage_identity(
                    &caller.tenant_id,
                    &caller.roles,
                    &eff_tenant,
                    &role,
                    &permissions,
                ) {
                    return Err(
                        "FORBIDDEN: Insufficient permissions to create user for target tenant/role"
                            .to_string(),
                    );
                }
            }
            Ok(AdminRequest::CreateUser {
                name,
                password,
                tenant_id: eff_tenant,
                role,
                permissions,
            })
        }
        AdminRequest::RemoveUser { name, tenant_id } => {
            let eff_tenant = if is_super {
                tenant_id
            } else {
                if let Some(ref req_t) = tenant_id
                    && req_t != &caller.tenant_id
                {
                    return Err("FORBIDDEN: Cannot remove user from another tenant".to_string());
                }
                let acls = sm.acls().read().await;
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
                Some(caller.tenant_id.clone())
            };
            Ok(AdminRequest::RemoveUser {
                name,
                tenant_id: eff_tenant,
            })
        }
        AdminRequest::ClusterStatus => {
            if !is_super {
                let acls = sm.acls().read().await;
                if !acls.is_authorized_tenant(
                    &caller.tenant_id,
                    &caller.roles,
                    Permission::StateRead,
                    "*",
                ) {
                    return Err("FORBIDDEN: state:read permission required".to_string());
                }
            }
            Ok(AdminRequest::ClusterStatus)
        }
        other => {
            if !is_super {
                return Err("FORBIDDEN: SuperAdmin permission required".to_string());
            }
            Ok(other)
        }
    }
}

async fn write_unauthorized(socket: &mut TcpStream, msg: &str) {
    let body = format!("{msg}\n");
    let resp = format!(
        "HTTP/1.1 401 Unauthorized\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body.len(),
        body
    );
    let _ = socket.write_all(resp.as_bytes()).await;
}

async fn write_forbidden(socket: &mut TcpStream, msg: &str) {
    let body = format!("{msg}\n");
    let resp = format!(
        "HTTP/1.1 403 Forbidden\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body.len(),
        body
    );
    let _ = socket.write_all(resp.as_bytes()).await;
}

async fn write_json_ok(socket: &mut TcpStream, json_bytes: &[u8]) {
    let resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nAccess-Control-Allow-Origin: *\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        json_bytes.len()
    );
    let _ = socket.write_all(resp.as_bytes()).await;
    let _ = socket.write_all(json_bytes).await;
}

async fn reply_admin(
    socket: &mut TcpStream,
    raft: &Raft<MeshTypeConfig>,
    req: crate::admin::AdminRequest,
) {
    let (code, resp_bytes) = match crate::admin::handle_admin_request(raft, req).await {
        Ok(res) => ("200 OK", json::to_vec(&res).unwrap_or_default()),
        Err(err) => (
            "400 Bad Request",
            json::to_vec(&json::json!({ "status": "error", "message": err })).unwrap_or_default(),
        ),
    };

    let resp = format!(
        "HTTP/1.1 {}\r\nContent-Type: application/json\r\nAccess-Control-Allow-Origin: *\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        code,
        resp_bytes.len()
    );
    let _ = socket.write_all(resp.as_bytes()).await;
    let _ = socket.write_all(&resp_bytes).await;
}

pub const DASHBOARD_HTML: &str = r#"<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8"/>
  <meta name="viewport" content="width=device-width, initial-scale=1.0"/>
  <title>Axon Cluster & Queue Dashboard</title>
  <style>
    :root {
      --bg: #0b0f19;
      --card-bg: #111827;
      --border: #1f2937;
      --text: #f3f4f6;
      --text-muted: #9ca3af;
      --accent: #6366f1;
      --accent-hover: #4f46e5;
      --success: #10b981;
      --warning: #f59e0b;
      --danger: #ef4444;
      --cyan: #06b6d4;
    }
    * { box-sizing: border-box; margin: 0; padding: 0; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; }
    body { background-color: var(--bg); color: var(--text); padding: 24px; min-height: 100vh; }
    .header { display: flex; justify-content: space-between; align-items: center; border-bottom: 1px solid var(--border); padding-bottom: 16px; margin-bottom: 24px; }
    .logo { display: flex; align-items: center; gap: 12px; font-size: 20px; font-weight: 700; color: #fff; }
    .logo-badge { background: linear-gradient(135deg, var(--accent), var(--cyan)); color: #fff; padding: 4px 10px; border-radius: 6px; font-size: 13px; font-weight: 600; }
    .header-actions { display: flex; gap: 12px; align-items: center; }
    .btn { background-color: var(--accent); color: #fff; border: none; padding: 8px 14px; border-radius: 6px; font-weight: 600; cursor: pointer; transition: background 0.15s; font-size: 13px; }
    .btn:hover { background-color: var(--accent-hover); }
    .btn-danger { background-color: var(--danger); }
    .btn-danger:hover { background-color: #dc2626; }
    .btn-secondary { background-color: #374151; }
    .btn-secondary:hover { background-color: #4b5563; }
    .grid-kpi { display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 16px; margin-bottom: 24px; }
    .kpi-card { background-color: var(--card-bg); border: 1px solid var(--border); border-radius: 8px; padding: 16px; }
    .kpi-title { font-size: 12px; font-weight: 600; text-transform: uppercase; color: var(--text-muted); margin-bottom: 6px; }
    .kpi-val { font-size: 24px; font-weight: 700; color: #fff; }
    .kpi-sub { font-size: 12px; color: var(--text-muted); margin-top: 4px; }
    .section { background-color: var(--card-bg); border: 1px solid var(--border); border-radius: 8px; padding: 20px; margin-bottom: 24px; }
    .section-title { font-size: 16px; font-weight: 600; margin-bottom: 14px; display: flex; justify-content: space-between; align-items: center; }
    
    /* 360 Shard Grid */
    .shard-heatmap { display: grid; grid-template-columns: repeat(36, 1fr); gap: 3px; max-height: 240px; overflow-y: auto; padding: 8px; background: #070a10; border-radius: 6px; }
    .shard-cell { height: 16px; border-radius: 2px; cursor: pointer; transition: transform 0.1s; position: relative; }
    .shard-cell:hover { transform: scale(1.3); z-index: 10; outline: 1px solid #fff; }
    .shard-legend { display: flex; gap: 16px; flex-wrap: wrap; margin-top: 12px; font-size: 12px; }
    .legend-item { display: flex; align-items: center; gap: 6px; }
    .legend-box { width: 12px; height: 12px; border-radius: 2px; }
    
    /* Table */
    table { width: 100%; border-collapse: collapse; font-size: 13px; }
    th { text-align: left; padding: 10px 12px; border-bottom: 1px solid var(--border); color: var(--text-muted); font-weight: 600; }
    td { padding: 10px 12px; border-bottom: 1px solid var(--border); }
    .badge { display: inline-block; padding: 2px 8px; border-radius: 4px; font-size: 11px; font-weight: 600; }
    .badge-stream { background: rgba(99, 102, 241, 0.2); color: #818cf8; border: 1px solid rgba(99, 102, 241, 0.4); }
    .badge-work { background: rgba(6, 182, 212, 0.2); color: #22d3ee; border: 1px solid rgba(6, 182, 212, 0.4); }
    .badge-pubsub { background: rgba(16, 185, 129, 0.2); color: #34d399; border: 1px solid rgba(16, 185, 129, 0.4); }
    
    /* Forms */
    .form-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(280px, 1fr)); gap: 16px; }
    .action-box { background: #070a10; border: 1px solid var(--border); border-radius: 6px; padding: 14px; }
    .action-box h4 { font-size: 14px; font-weight: 600; margin-bottom: 10px; color: #fff; }
    .form-group { margin-bottom: 10px; }
    .form-group label { display: block; font-size: 11px; font-weight: 600; color: var(--text-muted); margin-bottom: 4px; }
    .form-group input { width: 100%; padding: 6px 10px; background: #111827; border: 1px solid var(--border); border-radius: 4px; color: #fff; font-size: 13px; }
    
    /* Toast */
    #toast { position: fixed; bottom: 20px; right: 20px; background: #1f2937; border: 1px solid var(--accent); color: #fff; padding: 12px 18px; border-radius: 6px; display: none; font-size: 13px; z-index: 100; box-shadow: 0 4px 12px rgba(0,0,0,0.5); }
  </style>
</head>
<body>
  <div class="header">
    <div class="logo">
      <span>⚡ AXON</span>
      <span class="logo-badge">Universal Message Queue</span>
    </div>
    <div class="header-actions">
      <span id="clusterHealth" style="font-size: 13px; font-weight: 600; color: var(--success);">● Active & Healthy</span>
      <button class="btn btn-secondary" onclick="refreshData()">↻ Refresh</button>
    </div>
  </div>

  <div class="grid-kpi">
    <div class="kpi-card">
      <div class="kpi-title">Cluster Leader</div>
      <div class="kpi-val" id="leaderNode">Node 1</div>
      <div class="kpi-sub" id="membershipList">Voters: [1, 2, 3]</div>
    </div>
    <div class="kpi-card">
      <div class="kpi-title">Cluster Shards</div>
      <div class="kpi-val" id="shardCount">360 Shards</div>
      <div class="kpi-sub">Multi-Raft Consensus</div>
    </div>
    <div class="kpi-card">
      <div class="kpi-title">Stream Architecture</div>
      <div class="kpi-val">12 Partitions</div>
      <div class="kpi-sub">CRC32 Key Hashing</div>
    </div>
    <div class="kpi-card">
      <div class="kpi-title">Total Active Queues</div>
      <div class="kpi-val" id="queueCount">0</div>
      <div class="kpi-sub" id="totalMessages">0 total buffered messages</div>
    </div>
  </div>

  <!-- 360 Shards Heatmap -->
  <div class="section">
    <div class="section-title">
      <span>360-Shard Multi-Raft Cluster Heatmap</span>
      <span style="font-size: 12px; color: var(--text-muted);">Divisible across 1, 2, 3, 4, 5, 6, 8, 9, 10, 12 nodes</span>
    </div>
    <div class="shard-heatmap" id="shardHeatmap"></div>
    <div class="shard-legend" id="shardLegend"></div>
  </div>

  <!-- Active Queues Table -->
  <div class="section">
    <div class="section-title">Active Queues & Streams</div>
    <table>
      <thead>
        <tr>
          <th>Name</th>
          <th>Type</th>
          <th>Partitions</th>
          <th>Buffered Messages</th>
          <th>Dead Letter Queue</th>
          <th>Overflow Policy</th>
          <th>Actions</th>
        </tr>
      </thead>
      <tbody id="queuesTableBody">
        <tr><td colspan="7" style="text-align: center; color: var(--text-muted); padding: 18px;">Loading queues...</td></tr>
      </tbody>
    </table>
  </div>

  <!-- DLQ & Cluster Elasticity Controls -->
  <div class="section">
    <div class="section-title">Operational Controls: DLQ & Elasticity</div>
    <div class="form-grid">
      <!-- Replay DLQ Form -->
      <div class="action-box">
        <h4>⚡ Replay Dead Letter Queue (DLQ)</h4>
        <div class="form-group">
          <label>Source DLQ Name</label>
          <input type="text" id="replayDlqSource" placeholder="e.g. orders.dlq"/>
        </div>
        <div class="form-group">
          <label>Target Queue Name</label>
          <input type="text" id="replayDlqTarget" placeholder="e.g. orders.process"/>
        </div>
        <div class="form-group">
          <label>Max Limit</label>
          <input type="number" id="replayDlqLimit" value="1000"/>
        </div>
        <button class="btn" style="width: 100%;" onclick="submitReplayDlq()">Replay Messages</button>
      </div>

      <!-- Purge Queue Form -->
      <div class="action-box">
        <h4>🗑️ Purge Queue</h4>
        <div class="form-group">
          <label>Queue Name to Purge</label>
          <input type="text" id="purgeQueueName" placeholder="e.g. scratch.temp"/>
        </div>
        <button class="btn btn-danger" style="width: 100%; margin-top: 18px;" onclick="submitPurgeQueue()">Purge Entire Queue</button>
      </div>

      <!-- Live Cluster Join/Leave -->
      <div class="action-box">
        <h4>🌐 Dynamic Cluster Elasticity</h4>
        <div class="form-group">
          <label>Node ID</label>
          <input type="number" id="elasticNodeId" placeholder="e.g. 4"/>
        </div>
        <div class="form-group">
          <label>Node Address (for Add)</label>
          <input type="text" id="elasticNodeAddr" placeholder="127.0.0.1:8904"/>
        </div>
        <div style="display: flex; gap: 8px; margin-top: 12px;">
          <button class="btn" style="flex: 1;" onclick="submitAddNode()">Join Node</button>
          <button class="btn btn-secondary" style="flex: 1;" onclick="submitRemoveNode()">Evict Node</button>
        </div>
      </div>
    </div>
  </div>

  <div id="toast"></div>

  <script>
    const COLORS = [
      '#6366f1', '#06b6d4', '#10b981', '#f59e0b',
      '#ec4899', '#8b5cf6', '#14b8a6', '#f97316'
    ];

    function showToast(msg, isError = false) {
      const t = document.getElementById('toast');
      t.innerText = msg;
      t.style.borderColor = isError ? 'var(--danger)' : 'var(--accent)';
      t.style.display = 'block';
      setTimeout(() => { t.style.display = 'none'; }, 3500);
    }

    async function refreshData() {
      try {
        const [clusterRes, queuesRes] = await Promise.all([
          fetch('/api/cluster').then(r => r.json()),
          fetch('/api/queues').then(r => r.json())
        ]);
        renderCluster(clusterRes);
        renderQueues(queuesRes);
      } catch (e) {
        console.error('Error fetching dashboard data:', e);
      }
    }

    function renderCluster(data) {
      const info = data.cluster_info || {};
      const leader = info.leader !== undefined ? `Node ${info.leader}` : 'Electing...';
      document.getElementById('leaderNode').innerText = leader;
      
      const membership = info.membership || [];
      document.getElementById('membershipList').innerText = `Nodes: [${membership.join(', ')}]`;
      
      const totalShards = info.total_shards || 360;
      document.getElementById('shardCount').innerText = `${totalShards} Shards`;
      
      const shards = info.shards || [];
      const heatmap = document.getElementById('shardHeatmap');
      heatmap.innerHTML = '';
      
      // Node color mapping
      const nodeColorMap = {};
      membership.forEach((nid, idx) => {
        nodeColorMap[nid] = COLORS[idx % COLORS.length];
      });

      // Render 360 shard cells
      shards.forEach(s => {
        const cell = document.createElement('div');
        cell.className = 'shard-cell';
        const color = nodeColorMap[s.primary_node] || '#4b5563';
        cell.style.backgroundColor = color;
        cell.title = `Shard #${s.shard_id} -> Primary: Node ${s.primary_node} (Replicas: [${s.replicas.join(',')}])`;
        heatmap.appendChild(cell);
      });

      // Render Legend
      const legend = document.getElementById('shardLegend');
      legend.innerHTML = '';
      membership.forEach(nid => {
        const count = shards.filter(s => s.primary_node === nid).length;
        const pct = ((count / totalShards) * 100).toFixed(1);
        const item = document.createElement('div');
        item.className = 'legend-item';
        item.innerHTML = `<div class="legend-box" style="background-color: ${nodeColorMap[nid]};"></div><span>Node ${nid}: ${count} shards (${pct}%)</span>`;
        legend.appendChild(item);
      });
    }

    function renderQueues(queues) {
      document.getElementById('queueCount').innerText = queues.length;
      let totalMsgs = 0;
      const tbody = document.getElementById('queuesTableBody');
      tbody.innerHTML = '';

      if (queues.length === 0) {
        tbody.innerHTML = '<tr><td colspan="7" style="text-align: center; color: var(--text-muted); padding: 18px;">No active queues registered yet.</td></tr>';
        document.getElementById('totalMessages').innerText = '0 total buffered messages';
        return;
      }

      queues.forEach(q => {
        totalMsgs += q.messages || 0;
        const tr = document.createElement('tr');
        
        let typeBadge = '';
        if (q.type === 'stream') {
          typeBadge = '<span class="badge badge-stream">Stream</span>';
        } else if (q.type === 'work_queue') {
          typeBadge = '<span class="badge badge-work">Work Queue</span>';
        } else {
          typeBadge = '<span class="badge badge-pubsub">PubSub</span>';
        }

        const partitionsText = q.partitions ? `${q.partitions} Partitions` : '—';
        const dlqText = q.dlq ? `<span style="color: var(--danger); font-weight: 600;">${q.dlq}</span>` : '—';

        tr.innerHTML = `
          <td style="font-weight: 600; color: #fff;">${q.name}</td>
          <td>${typeBadge}</td>
          <td>${partitionsText}</td>
          <td>${q.messages}</td>
          <td>${dlqText}</td>
          <td><code>${q.overflow}</code></td>
          <td>
            <button class="btn btn-secondary" style="padding: 4px 8px; font-size: 11px;" onclick="promptPurge('${q.name}')">Purge</button>
            ${q.dlq || q.name.includes('dlq') ? `<button class="btn" style="padding: 4px 8px; font-size: 11px; margin-left: 4px;" onclick="promptReplay('${q.name}')">Replay</button>` : ''}
          </td>
        `;
        tbody.appendChild(tr);
      });

      document.getElementById('totalMessages').innerText = `${totalMsgs} total buffered messages`;
    }

    function promptPurge(qName) {
      document.getElementById('purgeQueueName').value = qName;
      window.scrollTo({ top: document.body.scrollHeight, behavior: 'smooth' });
    }

    function promptReplay(qName) {
      document.getElementById('replayDlqSource').value = qName;
      window.scrollTo({ top: document.body.scrollHeight, behavior: 'smooth' });
    }

    async function submitReplayDlq() {
      const dlq_name = document.getElementById('replayDlqSource').value.trim();
      const target_queue = document.getElementById('replayDlqTarget').value.trim();
      const limit = parseInt(document.getElementById('replayDlqLimit').value, 10) || 1000;
      if (!dlq_name || !target_queue) {
        showToast('Please specify both DLQ source and target queue', true);
        return;
      }
      try {
        const res = await fetch('/admin/dlq/replay', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ dlq_name, target_queue, limit })
        }).then(r => r.json());
        showToast(res.message || 'DLQ Replayed successfully');
        refreshData();
      } catch (e) {
        showToast('Error replaying DLQ', true);
      }
    }

    async function submitPurgeQueue() {
      const name = document.getElementById('purgeQueueName').value.trim();
      if (!name) {
        showToast('Please specify queue name to purge', true);
        return;
      }
      if (!confirm(`Are you sure you want to purge queue ${name}?`)) return;
      try {
        const res = await fetch('/admin/dlq/purge', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ name })
        }).then(r => r.json());
        showToast(res.message || 'Queue purged successfully');
        refreshData();
      } catch (e) {
        showToast('Error purging queue', true);
      }
    }

    async function submitAddNode() {
      const node_id = parseInt(document.getElementById('elasticNodeId').value, 10);
      const addr = document.getElementById('elasticNodeAddr').value.trim();
      if (!node_id || !addr) {
        showToast('Please enter both Node ID and Address', true);
        return;
      }
      try {
        const res = await fetch('/admin/nodes/add', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ node_id, addr })
        }).then(r => r.json());
        showToast(res.message || `Node ${node_id} added`);
        refreshData();
      } catch (e) {
        showToast('Error adding node', true);
      }
    }

    async function submitRemoveNode() {
      const node_id = parseInt(document.getElementById('elasticNodeId').value, 10);
      if (!node_id) {
        showToast('Please enter Node ID to remove', true);
        return;
      }
      try {
        const res = await fetch('/admin/nodes/remove', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ node_id })
        }).then(r => r.json());
        showToast(res.message || `Node ${node_id} removed`);
        refreshData();
      } catch (e) {
        showToast('Error removing node', true);
      }
    }

    // Auto-refresh every 2.5s
    refreshData();
    setInterval(refreshData, 2500);
  </script>
</body>
</html>"#;
