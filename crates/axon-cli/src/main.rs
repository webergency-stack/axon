use bytes::Bytes;
use clap::{Args, Parser, Subcommand};
use futures_util::{SinkExt, StreamExt};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_util::codec::Framed;

use axon_protocol::{AxonFrame, AxonFrameCodec, StandardFrame, StandardOpcode};

#[derive(Parser)]
#[command(
    name = "axon",
    version = "0.1.0",
    about = "Axon Universal Message Queue CLI"
)]
struct Cli {
    #[arg(short, long, default_value = "127.0.0.1:8884")]
    server: String,

    #[arg(long, default_value = "127.0.0.1:8886")]
    http_server: String,

    #[arg(short, long, default_value = "dev-admin-token-12345")]
    token: String,

    #[arg(long)]
    tenant: Option<String>,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Show cluster status and Raft leadership
    Status,

    /// Query HTTP /healthz and /readyz probes
    Health,

    /// Query Prometheus /metrics endpoint
    Metrics,

    /// Manage queues (create, list, delete)
    Queue {
        #[command(subcommand)]
        action: QueueCommands,
    },

    /// Multi-tenant quotas and ACL administration
    Tenant {
        #[command(subcommand)]
        action: TenantCommands,
    },

    /// IoT Pub/Sub operations
    Pubsub {
        #[command(subcommand)]
        action: PubsubCommands,
    },

    /// Work queue operations (delayed tasks, leases, ACK/NACK, DAG flows, recurring)
    WorkQueue {
        #[command(subcommand)]
        action: WorkQueueCommands,
    },

    /// Kafka-style Multi-Consumer Stream operations (append, fetch, commit)
    Stream {
        #[command(subcommand)]
        action: StreamCommands,
    },

    /// Dead-Letter Queue (DLQ) operations
    Dlq {
        #[command(subcommand)]
        action: DlqCommands,
    },
}

#[derive(Subcommand)]
enum QueueCommands {
    /// List all provisioned queues
    List,
    /// Create a new queue
    Create(CreateQueueArgs),
    /// Delete a queue
    Delete { name: String },
}

#[derive(Args)]
struct CreateQueueArgs {
    name: String,
    #[arg(long, default_value = "pubsub")]
    queue_type: String,
    #[arg(long, default_value = "100000")]
    max_messages: usize,
    #[arg(long)]
    dlq: Option<String>,
    #[arg(long, default_value = "drop-oldest")]
    overflow_policy: String,
    #[arg(long)]
    partitions: Option<usize>,
}

#[derive(Subcommand)]
enum TenantCommands {
    /// Set quotas for a tenant
    SetQuota {
        tenant: String,
        #[arg(long)]
        max_queues: Option<usize>,
        #[arg(long)]
        max_connections: Option<usize>,
        #[arg(long)]
        max_rate: Option<u64>,
    },
    /// Set an ACL rule for a tenant
    SetAcl {
        tenant: String,
        role: String,
        permissions: Vec<String>,
        #[arg(long, default_value = "*")]
        pattern: String,
    },
    /// Delete all ACL rules for a tenant
    DeleteAcl { tenant: String },
}

#[derive(Subcommand)]
enum PubsubCommands {
    /// Publish a message to a topic
    Pub {
        queue: String,
        topic: String,
        payload: String,
        #[arg(long)]
        retain: bool,
    },
    /// Subscribe to a topic pattern and stream messages
    Sub {
        queue: String,
        pattern: String,
        #[arg(long, default_value = "5")]
        count: usize,
    },
}

#[derive(Subcommand)]
enum WorkQueueCommands {
    /// Publish a task to a work queue
    Pub {
        queue: String,
        payload: String,
        #[arg(long)]
        delay_ms: Option<u64>,
        #[arg(long)]
        job_id: Option<String>,
        #[arg(long)]
        priority: Option<u8>,
        #[arg(long)]
        repeat_every_ms: Option<u64>,
        #[arg(long, value_delimiter = ',')]
        depends_on: Vec<String>,
    },
    /// Claim a task from a work queue
    Claim {
        queue: String,
        #[arg(long)]
        auto_ack: bool,
        #[arg(long)]
        nack_backoff_ms: Option<u64>,
    },
}

#[derive(Subcommand)]
enum StreamCommands {
    /// Append a record to a stream
    Append {
        queue: String,
        payload: String,
        #[arg(long)]
        key: Option<String>,
    },
    /// Fetch records from a stream consumer group
    Fetch {
        queue: String,
        group: String,
        #[arg(long, default_value = "10")]
        limit: usize,
        #[arg(long, default_value = "0")]
        start_offset: u64,
    },
    /// Commit an offset for a stream consumer group
    Commit {
        queue: String,
        group: String,
        offset: u64,
    },
}

#[derive(Subcommand)]
enum DlqCommands {
    /// Inspect dead-lettered messages in a DLQ
    Inspect { queue: String },
    /// Replay messages from a DLQ back into a target queue
    Replay {
        dlq_queue: String,
        target_queue: String,
    },
}

struct SimpleClient {
    framed: Framed<TcpStream, AxonFrameCodec>,
    next_id: u32,
}

impl SimpleClient {
    async fn connect(
        addr: &str,
        token: &str,
        tenant: Option<&str>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let stream = TcpStream::connect(addr).await?;
        let mut framed = Framed::new(stream, AxonFrameCodec::new(1048576));

        // Send AUTH frame
        let mut auth_json = serde_json::json!({
            "token": token,
            "subject": "axon-cli"
        });
        if let Some(t) = tenant {
            auth_json["tenant_id"] = serde_json::Value::String(t.to_string());
        }

        let auth_frame = StandardFrame::new(
            StandardOpcode::Auth,
            1,
            Bytes::from(serde_json::to_vec(&auth_json)?),
        );
        framed.send(AxonFrame::Standard(auth_frame)).await?;

        // Await AUTH_OK
        let resp = framed
            .next()
            .await
            .ok_or("Connection closed during auth")??;
        match resp {
            AxonFrame::Standard(f) if f.opcode == StandardOpcode::AuthOk => {
                Ok(Self { framed, next_id: 2 })
            }
            AxonFrame::Standard(f) if f.opcode == StandardOpcode::Error => {
                Err(format!("Auth failed: {}", String::from_utf8_lossy(&f.payload)).into())
            }
            _ => Err("Unexpected auth response".into()),
        }
    }

    async fn request(
        &mut self,
        opcode: StandardOpcode,
        payload: Vec<u8>,
    ) -> Result<StandardFrame, Box<dyn std::error::Error>> {
        let id = self.next_id;
        self.next_id += 1;

        let frame = StandardFrame::new(opcode, id, Bytes::from(payload));
        self.framed.send(AxonFrame::Standard(frame)).await?;

        while let Some(resp) = self.framed.next().await {
            match resp? {
                AxonFrame::Standard(f) if f.correlation_id == id => return Ok(f),
                AxonFrame::Standard(f)
                    if f.opcode == StandardOpcode::Error && f.correlation_id == id =>
                {
                    return Err(
                        format!("Server error: {}", String::from_utf8_lossy(&f.payload)).into(),
                    );
                }
                _ => {}
            }
        }

        Err("Connection closed before response received".into())
    }
}

async fn query_http(addr: &str, path: &str) -> Result<String, Box<dyn std::error::Error>> {
    let mut stream = TcpStream::connect(addr).await?;
    let req = format!(
        "GET {} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        path
    );
    stream.write_all(req.as_bytes()).await?;
    let mut resp = String::new();
    stream.read_to_string(&mut resp).await?;
    if let Some((_, body)) = resp.split_once("\r\n\r\n") {
        Ok(body.to_string())
    } else {
        Ok(resp)
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();

    match cli.command {
        Commands::Health => {
            println!("Probing Axon broker at http://{}...", cli.http_server);
            match query_http(&cli.http_server, "/healthz").await {
                Ok(b) => println!("  /healthz : {}", b.trim()),
                Err(e) => println!("  /healthz : FAILED ({})", e),
            }
            match query_http(&cli.http_server, "/readyz").await {
                Ok(b) => println!("  /readyz  : {}", b.trim()),
                Err(e) => println!("  /readyz  : FAILED ({})", e),
            }
            return Ok(());
        }

        Commands::Metrics => {
            println!(
                "Fetching Prometheus metrics from http://{}/metrics...",
                cli.http_server
            );
            let metrics = query_http(&cli.http_server, "/metrics").await?;
            println!("{}", metrics);
            return Ok(());
        }

        _ => {}
    }

    let mut client = SimpleClient::connect(&cli.server, &cli.token, cli.tenant.as_deref()).await?;

    match cli.command {
        Commands::Health | Commands::Metrics => unreachable!(),

        Commands::Status => {
            let req = serde_json::to_vec(&serde_json::json!({ "action": "cluster_status" }))?;
            let resp = client.request(StandardOpcode::Admin, req).await?;
            let status: serde_json::Value = serde_json::from_slice(&resp.payload)?;
            println!("--- Axon Cluster Status ---");
            println!("{}", serde_json::to_string_pretty(&status)?);
        }

        Commands::Queue { action } => match action {
            QueueCommands::List => {
                let req = serde_json::to_vec(&serde_json::json!({ "action": "cluster_status" }))?;
                let resp = client.request(StandardOpcode::Admin, req).await?;
                let status: serde_json::Value = serde_json::from_slice(&resp.payload)?;
                println!("--- Queues ---");
                if let Some(queues) = status.get("queues") {
                    println!("{}", serde_json::to_string_pretty(queues)?);
                } else {
                    println!("(No queue details in status payload)");
                }
            }
            QueueCommands::Create(args) => {
                let req = serde_json::to_vec(&serde_json::json!({
                    "action": "create_queue",
                    "name": args.name,
                    "queue_type": args.queue_type,
                    "max_messages": args.max_messages,
                    "overflow_policy": args.overflow_policy,
                    "dlq": args.dlq,
                    "partitions": args.partitions
                }))?;
                let resp = client.request(StandardOpcode::Admin, req).await?;
                println!("Queue created: {}", String::from_utf8_lossy(&resp.payload));
            }
            QueueCommands::Delete { name } => {
                let req = serde_json::to_vec(&serde_json::json!({
                    "action": "delete_queue",
                    "name": name
                }))?;
                let resp = client.request(StandardOpcode::Admin, req).await?;
                println!("Queue deleted: {}", String::from_utf8_lossy(&resp.payload));
            }
        },

        Commands::Tenant { action } => match action {
            TenantCommands::SetQuota {
                tenant,
                max_queues,
                max_connections,
                max_rate,
            } => {
                let req = serde_json::to_vec(&serde_json::json!({
                    "action": "set_tenant_quotas",
                    "tenant_id": tenant,
                    "quotas": {
                        "max_queues": max_queues.unwrap_or(1000),
                        "max_storage_bytes": 1073741824,
                        "max_publish_rate_bytes_per_sec": max_rate.unwrap_or(10485760),
                        "max_connections": max_connections.unwrap_or(100),
                        "max_inflight_leases": 500
                    }
                }))?;
                let resp = client.request(StandardOpcode::Admin, req).await?;
                println!(
                    "Tenant quotas updated: {}",
                    String::from_utf8_lossy(&resp.payload)
                );
            }
            TenantCommands::SetAcl {
                tenant,
                role,
                permissions,
                pattern,
            } => {
                let req = serde_json::to_vec(&serde_json::json!({
                    "action": "set_acl",
                    "tenant_id": tenant,
                    "role": role,
                    "permissions": permissions,
                    "pattern": pattern
                }))?;
                let resp = client.request(StandardOpcode::Admin, req).await?;
                println!(
                    "Tenant ACL updated: {}",
                    String::from_utf8_lossy(&resp.payload)
                );
            }
            TenantCommands::DeleteAcl { tenant } => {
                let req = serde_json::to_vec(&serde_json::json!({
                    "action": "delete_tenant_acl",
                    "tenant_id": tenant
                }))?;
                let resp = client.request(StandardOpcode::Admin, req).await?;
                println!(
                    "Tenant ACL deleted: {}",
                    String::from_utf8_lossy(&resp.payload)
                );
            }
        },

        Commands::Pubsub { action } => match action {
            PubsubCommands::Pub {
                queue,
                topic,
                payload,
                retain,
            } => {
                let req = serde_json::to_vec(&serde_json::json!({
                    "queue": queue,
                    "topic": topic,
                    "payload": payload,
                    "retain": retain
                }))?;
                let resp = client.request(StandardOpcode::Publish, req).await?;
                println!("Published: {}", String::from_utf8_lossy(&resp.payload));
            }
            PubsubCommands::Sub {
                queue,
                pattern,
                count,
            } => {
                let req = serde_json::to_vec(&serde_json::json!({
                    "queue": queue,
                    "pattern": pattern
                }))?;
                let _ = client.request(StandardOpcode::Subscribe, req).await?;
                println!(
                    "Subscribed to {}:{}, waiting for messages...",
                    queue, pattern
                );

                let mut received = 0;
                while received < count {
                    if let Some(msg) = client.framed.next().await
                        && let AxonFrame::Standard(f) = msg?
                        && f.opcode == StandardOpcode::Deliver
                    {
                        received += 1;
                        println!(
                            "[Message #{}] Payload: {}",
                            received,
                            String::from_utf8_lossy(&f.payload)
                        );
                    }
                }
            }
        },

        Commands::WorkQueue { action } => match action {
            WorkQueueCommands::Pub {
                queue,
                payload,
                delay_ms,
                job_id,
                priority,
                repeat_every_ms,
                depends_on,
            } => {
                let mut map = serde_json::json!({
                    "queue": queue,
                    "payload": payload,
                    "delay_ms": delay_ms,
                    "job_id": job_id,
                    "priority": priority,
                });
                if let Some(every) = repeat_every_ms {
                    map["repeat_every_ms"] = serde_json::Value::from(every);
                }
                if !depends_on.is_empty() {
                    map["depends_on"] = serde_json::Value::from(depends_on);
                }

                let req = serde_json::to_vec(&map)?;
                let resp = client.request(StandardOpcode::Publish, req).await?;
                println!("Task enqueued: {}", String::from_utf8_lossy(&resp.payload));
            }
            WorkQueueCommands::Claim {
                queue,
                auto_ack,
                nack_backoff_ms,
            } => {
                let req = serde_json::to_vec(&serde_json::json!({
                    "queue": queue,
                    "pattern": ""
                }))?;
                let _ = client.request(StandardOpcode::Subscribe, req).await?;

                println!("Waiting to claim a task from {}...", queue);
                tokio::select! {
                    msg = client.framed.next() => {
                        if let Some(Ok(AxonFrame::Standard(f))) = msg
                            && f.opcode == StandardOpcode::Deliver
                            && f.payload.len() >= 10
                        {
                            let q_len = u16::from_be_bytes([f.payload[0], f.payload[1]]) as usize;
                            let m_start = 2 + q_len;
                            if f.payload.len() >= m_start + 8 {
                                let msg_id = u64::from_be_bytes(f.payload[m_start..m_start+8].try_into().unwrap());
                                let body = &f.payload[m_start+8..];
                                println!("Claimed Job #{}: {}", msg_id, String::from_utf8_lossy(body));

                                if auto_ack {
                                    let ack_req = serde_json::to_vec(&serde_json::json!({
                                        "queue": queue,
                                        "message_id": msg_id
                                    }))?;
                                    let _ = client.request(StandardOpcode::Ack, ack_req).await?;
                                    println!("ACKed Job #{}", msg_id);
                                } else if let Some(backoff) = nack_backoff_ms {
                                    let nack_req = serde_json::to_vec(&serde_json::json!({
                                        "queue": queue,
                                        "message_id": msg_id,
                                        "backoff_ms": backoff
                                    }))?;
                                    let _ = client.request(StandardOpcode::Nack, nack_req).await?;
                                    println!("NACKed Job #{} with backoff {}ms", msg_id, backoff);
                                }
                            }
                        }
                    }
                    _ = tokio::time::sleep(Duration::from_secs(3)) => {
                        println!("No task claimed (queue empty or lease unavailable).");
                    }
                }
            }
        },

        Commands::Stream { action } => match action {
            StreamCommands::Append {
                queue,
                payload,
                key,
            } => {
                let req = serde_json::to_vec(&serde_json::json!({
                    "queue": queue,
                    "payload": payload,
                    "key": key
                }))?;
                let resp = client.request(StandardOpcode::Publish, req).await?;
                println!(
                    "Appended to stream: {}",
                    String::from_utf8_lossy(&resp.payload)
                );
            }
            StreamCommands::Fetch {
                queue,
                group,
                limit,
                start_offset,
            } => {
                let req = serde_json::to_vec(&serde_json::json!({
                    "queue": queue,
                    "group_id": group,
                    "offset": start_offset,
                    "max_count": limit
                }))?;
                let resp = client.request(StandardOpcode::FetchOffset, req).await?;
                println!("Stream Records: {}", String::from_utf8_lossy(&resp.payload));
            }
            StreamCommands::Commit {
                queue,
                group,
                offset,
            } => {
                let req = serde_json::to_vec(&serde_json::json!({
                    "queue": queue,
                    "group_id": group,
                    "offset": offset
                }))?;
                let resp = client.request(StandardOpcode::CommitOffset, req).await?;
                println!(
                    "Committed offset: {}",
                    String::from_utf8_lossy(&resp.payload)
                );
            }
        },

        Commands::Dlq { action } => match action {
            DlqCommands::Inspect { queue } => {
                let req = serde_json::to_vec(&serde_json::json!({
                    "queue": queue,
                    "pattern": ""
                }))?;
                let _ = client.request(StandardOpcode::Subscribe, req).await?;
                println!("Inspecting DLQ {}...", queue);
                tokio::select! {
                    msg = client.framed.next() => {
                        if let Some(Ok(AxonFrame::Standard(f))) = msg
                            && f.opcode == StandardOpcode::Deliver
                        {
                            println!("DLQ Entry: {}", String::from_utf8_lossy(&f.payload));
                        }
                    }
                    _ = tokio::time::sleep(Duration::from_millis(500)) => {
                        println!("DLQ is clear (no dead letters waiting).");
                    }
                }
            }
            DlqCommands::Replay {
                dlq_queue,
                target_queue,
            } => {
                println!(
                    "Replaying messages from {} to {}...",
                    dlq_queue, target_queue
                );
                let sub_req = serde_json::to_vec(&serde_json::json!({
                    "queue": dlq_queue,
                    "pattern": ""
                }))?;
                let _ = client.request(StandardOpcode::Subscribe, sub_req).await?;

                let mut replayed = 0;
                while let Ok(Some(Ok(AxonFrame::Standard(f)))) =
                    tokio::time::timeout(Duration::from_millis(800), client.framed.next()).await
                {
                    if f.opcode == StandardOpcode::Deliver && f.payload.len() >= 10 {
                        let q_len = u16::from_be_bytes([f.payload[0], f.payload[1]]) as usize;
                        let m_start = 2 + q_len;
                        if f.payload.len() >= m_start + 8 {
                            let msg_id = u64::from_be_bytes(
                                f.payload[m_start..m_start + 8].try_into().unwrap(),
                            );
                            let body = &f.payload[m_start + 8..];

                            let pub_req = serde_json::to_vec(&serde_json::json!({
                                "queue": target_queue,
                                "payload": String::from_utf8_lossy(body)
                            }))?;
                            let _ = client.request(StandardOpcode::Publish, pub_req).await?;

                            let ack_req = serde_json::to_vec(&serde_json::json!({
                                "queue": dlq_queue,
                                "message_id": msg_id
                            }))?;
                            let _ = client.request(StandardOpcode::Ack, ack_req).await?;
                            replayed += 1;
                        }
                    }
                }
                println!(
                    "Successfully replayed {} messages from {} to {}",
                    replayed, dlq_queue, target_queue
                );
            }
        },
    }

    Ok(())
}
