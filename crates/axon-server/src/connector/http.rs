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
}

impl HttpServer {
    pub fn new(
        listen_addr: String,
        raft: Raft<MeshTypeConfig>,
        state_machine: AxonStateMachine,
    ) -> Self {
        Self {
            listen_addr,
            raft,
            state_machine,
            start_time: Instant::now(),
        }
    }

    pub async fn run(
        self,
    ) -> Result<(SocketAddr, tokio::task::JoinHandle<()>), Box<dyn std::error::Error + Send + Sync>>
    {
        let listener = TcpListener::bind(&self.listen_addr).await?;
        let local_addr = listener.local_addr()?;
        tracing::info!(
            "HTTP Metrics & Health server listening on http://{}",
            local_addr
        );

        let raft = self.raft.clone();
        let sm = self.state_machine.clone();
        let start_time = self.start_time;

        let handle = tokio::spawn(async move {
            loop {
                let (mut socket, _) = match listener.accept().await {
                    Ok(res) => res,
                    Err(_) => break,
                };

                let raft = raft.clone();
                let sm = sm.clone();

                tokio::spawn(async move {
                    let mut buf = [0u8; 2048];
                    let n = match socket.read(&mut buf).await {
                        Ok(n) if n > 0 => n,
                        _ => return,
                    };

                    let req_str = String::from_utf8_lossy(&buf[..n]);
                    let path = req_str
                        .lines()
                        .next()
                        .and_then(|line| line.split_whitespace().nth(1))
                        .unwrap_or("/");

                    let response = match path {
                        "/healthz" | "/livez" => {
                            "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 3\r\nConnection: close\r\n\r\nOK\n".to_string()
                        }
                        "/readyz" => {
                            let metrics = raft.metrics().borrow().clone();
                            if metrics.current_leader.is_some() {
                                "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 6\r\nConnection: close\r\n\r\nREADY\n".to_string()
                            } else {
                                "HTTP/1.1 503 Service Unavailable\r\nContent-Type: text/plain\r\nContent-Length: 18\r\nConnection: close\r\n\r\nNO_LEADER_ELECTED\n".to_string()
                            }
                        }
                        "/metrics" => {
                            let uptime = start_time.elapsed().as_secs();
                            let raft_metrics = raft.metrics().borrow().clone();
                            let node_id = raft_metrics.id;
                            let term = raft_metrics.current_term;
                            let leader = raft_metrics.current_leader.unwrap_or(0);
                            let is_leader = if leader == node_id { 1 } else { 0 };

                            let mut lines = Vec::new();
                            lines.push("# HELP axon_uptime_seconds Total runtime seconds".to_string());
                            lines.push("# TYPE axon_uptime_seconds counter".to_string());
                            lines.push(format!("axon_uptime_seconds {}", uptime));

                            lines.push("# HELP axon_raft_node_id Node ID of this broker".to_string());
                            lines.push("# TYPE axon_raft_node_id gauge".to_string());
                            lines.push(format!("axon_raft_node_id {}", node_id));

                            lines.push("# HELP axon_raft_current_term Current Raft election term".to_string());
                            lines.push("# TYPE axon_raft_current_term gauge".to_string());
                            lines.push(format!("axon_raft_current_term {}", term));

                            lines.push("# HELP axon_raft_is_leader Whether this node is cluster leader (1 or 0)".to_string());
                            lines.push("# TYPE axon_raft_is_leader gauge".to_string());
                            lines.push(format!("axon_raft_is_leader {}", is_leader));

                            // Queue message depths
                            let router = sm.router().read().await;
                            lines.push("# HELP axon_queue_messages Number of messages stored in queue".to_string());
                            lines.push("# TYPE axon_queue_messages gauge".to_string());
                            for q_name in router.queue_names() {
                                if let Some(q_inst) = router.get_queue(q_name) {
                                    let msg_count = match q_inst {
                                        axon_engine::QueueInstance::PubSub { message_count, .. } => *message_count,
                                        axon_engine::QueueInstance::SingleConsumer { processor, .. } => processor.total_messages(),
                                        axon_engine::QueueInstance::MultiConsumer { processor, .. } => processor.len(),
                                    };
                                    lines.push(format!("axon_queue_messages{{queue=\"{}\"}} {}", q_name, msg_count));
                                }
                            }
                            drop(router);

                            lines.push("".to_string());
                            let body = lines.join("\n");
                            format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: text/plain; version=0.0.4\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                body.len(),
                                body
                            )
                        }
                        _ => {
                            "HTTP/1.1 404 Not Found\r\nContent-Type: text/plain\r\nContent-Length: 10\r\nConnection: close\r\n\r\nNot Found\n".to_string()
                        }
                    };

                    let _ = socket.write_all(response.as_bytes()).await;
                });
            }
        });

        Ok((local_addr, handle))
    }
}
