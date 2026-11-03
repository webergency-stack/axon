use openraft::Raft;
use std::net::SocketAddr;
use std::time::Instant;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use axon_mesh::state_machine::AxonStateMachine;
use axon_mesh::types::MeshTypeConfig;

pub struct HttpServer {
    listen_addr: String,
    raft: Raft<MeshTypeConfig>,
    state_machine: AxonStateMachine,
    start_time: Instant,
    is_draining: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl HttpServer {
    pub fn new(
        listen_addr: String,
        raft: Raft<MeshTypeConfig>,
        state_machine: AxonStateMachine,
        is_draining: std::sync::Arc<std::sync::atomic::AtomicBool>,
    ) -> Self {
        Self {
            listen_addr,
            raft,
            state_machine,
            start_time: Instant::now(),
            is_draining,
        }
    }

    pub async fn run(
        self,
    ) -> Result<(SocketAddr, tokio::task::JoinHandle<()>), Box<dyn std::error::Error + Send + Sync>>
    {
        let listener = TcpListener::bind(&self.listen_addr).await?;
        let local_addr = listener.local_addr()?;
        tracing::info!(
            "HTTP Metrics & Dashboard server listening on http://{}",
            local_addr
        );

        let raft = self.raft.clone();
        let sm = self.state_machine.clone();
        let start_time = self.start_time;
        let is_draining = self.is_draining.clone();

        let handle = tokio::spawn(async move {
            loop {
                let (mut socket, _) = match listener.accept().await {
                    Ok(res) => res,
                    Err(_) => break,
                };

                let raft = raft.clone();
                let sm = sm.clone();
                let is_draining = is_draining.clone();

                tokio::spawn(async move {
                    let mut buf = Vec::with_capacity(4096);
                    let mut temp = [0u8; 2048];
                    let mut header_end = None;
                    let mut content_length = 0;

                    loop {
                        let n = match socket.read(&mut temp).await {
                            Ok(n) if n > 0 => n,
                            _ => break,
                        };
                        buf.extend_from_slice(&temp[..n]);

                        if header_end.is_none()
                            && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                        {
                            header_end = Some(pos + 4);
                            let header_str = std::str::from_utf8(&buf[..pos]).unwrap_or_default();
                            for line in header_str.lines() {
                                if let Some(val) =
                                    line.to_ascii_lowercase().strip_prefix("content-length:")
                                {
                                    content_length = val.trim().parse::<usize>().unwrap_or(0);
                                }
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
                    let path = parts.next().unwrap_or("/");
                    let body = &buf[h_end..h_end + content_length];

                    if method == "OPTIONS" {
                        let resp = b"HTTP/1.1 204 No Content\r\nAccess-Control-Allow-Origin: *\r\nAccess-Control-Allow-Methods: GET, POST, OPTIONS\r\nAccess-Control-Allow-Headers: Content-Type\r\nConnection: close\r\n\r\n";
                        let _ = socket.write_all(resp).await;
                        return;
                    }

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
                        ("GET" | "POST", "/admin/drain") => {
                            is_draining.store(true, std::sync::atomic::Ordering::SeqCst);
                            let _ = socket
                                .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 17\r\nConnection: close\r\n\r\nDRAINING_STARTED\n")
                                .await;
                        }
                        ("GET", "/metrics") => {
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
                            let res = crate::admin::handle_admin_request(
                                &raft,
                                crate::admin::AdminRequest::ClusterStatus,
                            )
                            .await;
                            let json_bytes =
                                serde_json::to_vec(&res.unwrap_or(crate::admin::AdminResponse {
                                    status: "error".to_string(),
                                    message: Some("Cluster status error".to_string()),
                                    cluster_info: None,
                                }))
                                .unwrap_or_default();

                            let resp = format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nAccess-Control-Allow-Origin: *\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                json_bytes.len()
                            );
                            let _ = socket.write_all(resp.as_bytes()).await;
                            let _ = socket.write_all(&json_bytes).await;
                        }
                        ("GET", "/api/queues") => {
                            let router = sm.router().read().await;
                            let mut queues = Vec::new();
                            for q_name in router.queue_names() {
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
                                    queues.push(serde_json::json!({
                                        "name": q_name,
                                        "type": q_type,
                                        "messages": msg_count,
                                        "partitions": partitions,
                                        "dlq": cfg.dlq,
                                        "overflow": format!("{:?}", cfg.overflow_policy),
                                    }));
                                }
                            }
                            let json_bytes = serde_json::to_vec(&queues).unwrap_or_default();
                            let resp = format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nAccess-Control-Allow-Origin: *\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                json_bytes.len()
                            );
                            let _ = socket.write_all(resp.as_bytes()).await;
                            let _ = socket.write_all(&json_bytes).await;
                        }
                        ("POST", "/admin/dlq/replay") => {
                            let parsed: serde_json::Value =
                                serde_json::from_slice(body).unwrap_or_default();
                            let dlq_name = parsed["dlq_name"].as_str().unwrap_or("").to_string();
                            let target_queue =
                                parsed["target_queue"].as_str().unwrap_or("").to_string();
                            let limit = parsed["limit"].as_u64().map(|n| n as usize);

                            let admin_req = crate::admin::AdminRequest::ReplayDlq {
                                dlq_name,
                                target_queue,
                                limit,
                            };
                            let (code, resp_bytes) = match crate::admin::handle_admin_request(
                                &raft, admin_req,
                            )
                            .await
                            {
                                Ok(res) => ("200 OK", serde_json::to_vec(&res).unwrap_or_default()),
                                Err(err) => (
                                    "400 Bad Request",
                                    serde_json::to_vec(
                                        &serde_json::json!({ "status": "error", "message": err }),
                                    )
                                    .unwrap_or_default(),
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
                        ("POST", "/admin/dlq/purge") => {
                            let parsed: serde_json::Value =
                                serde_json::from_slice(body).unwrap_or_default();
                            let name = parsed["name"]
                                .as_str()
                                .or_else(|| parsed["queue"].as_str())
                                .unwrap_or("")
                                .to_string();

                            let admin_req = crate::admin::AdminRequest::PurgeQueue { name };
                            let (code, resp_bytes) = match crate::admin::handle_admin_request(
                                &raft, admin_req,
                            )
                            .await
                            {
                                Ok(res) => ("200 OK", serde_json::to_vec(&res).unwrap_or_default()),
                                Err(err) => (
                                    "400 Bad Request",
                                    serde_json::to_vec(
                                        &serde_json::json!({ "status": "error", "message": err }),
                                    )
                                    .unwrap_or_default(),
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
                        ("POST", "/admin/nodes/add") => {
                            let parsed: serde_json::Value =
                                serde_json::from_slice(body).unwrap_or_default();
                            let node_id = parsed["node_id"].as_u64().unwrap_or(0);
                            let addr = parsed["addr"].as_str().unwrap_or("").to_string();

                            let admin_req = crate::admin::AdminRequest::AddNode { node_id, addr };
                            let (code, resp_bytes) = match crate::admin::handle_admin_request(
                                &raft, admin_req,
                            )
                            .await
                            {
                                Ok(res) => ("200 OK", serde_json::to_vec(&res).unwrap_or_default()),
                                Err(err) => (
                                    "400 Bad Request",
                                    serde_json::to_vec(
                                        &serde_json::json!({ "status": "error", "message": err }),
                                    )
                                    .unwrap_or_default(),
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
                        ("POST", "/admin/nodes/remove") => {
                            let parsed: serde_json::Value =
                                serde_json::from_slice(body).unwrap_or_default();
                            let node_id = parsed["node_id"].as_u64().unwrap_or(0);

                            let admin_req = crate::admin::AdminRequest::RemoveNode { node_id };
                            let (code, resp_bytes) = match crate::admin::handle_admin_request(
                                &raft, admin_req,
                            )
                            .await
                            {
                                Ok(res) => ("200 OK", serde_json::to_vec(&res).unwrap_or_default()),
                                Err(err) => (
                                    "400 Bad Request",
                                    serde_json::to_vec(
                                        &serde_json::json!({ "status": "error", "message": err }),
                                    )
                                    .unwrap_or_default(),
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
