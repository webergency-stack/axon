pub mod tui;

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;
use webergency_stack_core::cli::{
    ArgSpec, AsciiTable, CliApp, CommandSpec, FlagSpec, KeyValueList, OutputFormat, TableAlign,
    TableColumn,
};
use webergency_stack_core::codec::{ConfigValue, json as json_codec, yaml as yaml_codec};
use webergency_stack_core::json;
use webergency_stack_core::net::http::{ControlPlaneClient, extract_error_message};
use webergency_stack_core::net::tls::TlsClientConfig;
use webergency_stack_core::security::crypto::x509::RootCertStore;

pub const MAGIC: u16 = 0xA801;
pub const PROTOCOL_VERSION: u8 = 0x01;
pub const STANDARD_HEADER_LEN: usize = 16;
pub const FLAG_INTEGRITY_CRC32: u16 = 0x0020;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum StandardOpcode {
    Handshake = 0x08,
    HandshakeOk = 0x09,
    Auth = 0x10,
    AuthOk = 0x11,
    Disconnect = 0x12,
    Publish = 0x20,
    PubAck = 0x21,
    Subscribe = 0x30,
    Deliver = 0x31,
    SubAck = 0x32,
    Ack = 0x40,
    Nack = 0x41,
    CmdAck = 0x42,
    JobProgress = 0x43,
    FetchOffset = 0x50,
    CommitOffset = 0x51,
    FetchResp = 0x52,
    Admin = 0x60,
    AdminOk = 0x61,
    Error = 0x7F,
}

impl StandardOpcode {
    pub fn from_u8(val: u8) -> Option<Self> {
        match val {
            0x08 => Some(Self::Handshake),
            0x09 => Some(Self::HandshakeOk),
            0x10 => Some(Self::Auth),
            0x11 => Some(Self::AuthOk),
            0x12 => Some(Self::Disconnect),
            0x20 => Some(Self::Publish),
            0x21 => Some(Self::PubAck),
            0x30 => Some(Self::Subscribe),
            0x31 => Some(Self::Deliver),
            0x32 => Some(Self::SubAck),
            0x40 => Some(Self::Ack),
            0x41 => Some(Self::Nack),
            0x42 => Some(Self::CmdAck),
            0x43 => Some(Self::JobProgress),
            0x50 => Some(Self::FetchOffset),
            0x51 => Some(Self::CommitOffset),
            0x52 => Some(Self::FetchResp),
            0x60 => Some(Self::Admin),
            0x61 => Some(Self::AdminOk),
            0x7F => Some(Self::Error),
            _ => None,
        }
    }

    pub fn as_u8(self) -> u8 {
        self as u8
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StandardFrame {
    pub opcode: StandardOpcode,
    pub flags: u16,
    pub correlation_id: u32,
    pub payload: Vec<u8>,
}

pub struct SimpleClient {
    stream: TcpStream,
    next_id: u32,
}

impl SimpleClient {
    pub fn connect(
        addr: &str,
        token: &str,
        tenant: Option<&str>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let sock_addr = addr
            .to_socket_addrs()?
            .next()
            .ok_or("Failed to resolve broker TCP address")?;
        let stream = TcpStream::connect_timeout(&sock_addr, Duration::from_secs(3))?;
        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
        let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));

        let mut client = Self { stream, next_id: 2 };

        let mut auth_json = json!({
            "token": token,
            "subject": "axon-cli"
        });
        if let Some(t) = tenant {
            auth_json["tenant_id"] = ConfigValue::String(t.to_string());
        }

        client.write_frame(StandardOpcode::Auth, 1, &json_codec::to_vec(&auth_json))?;

        let resp = client.read_frame()?;
        match resp.opcode {
            StandardOpcode::AuthOk => Ok(client),
            StandardOpcode::Error => {
                Err(format!("Auth failed: {}", String::from_utf8_lossy(&resp.payload)).into())
            }
            _ => Err("Unexpected auth response".into()),
        }
    }

    pub fn write_frame(
        &mut self,
        opcode: StandardOpcode,
        correlation_id: u32,
        payload: &[u8],
    ) -> Result<(), Box<dyn std::error::Error>> {
        let mut header = [0u8; STANDARD_HEADER_LEN];
        header[0..2].copy_from_slice(&MAGIC.to_be_bytes());
        header[2] = PROTOCOL_VERSION;
        header[3] = opcode.as_u8();
        header[4..6].copy_from_slice(&0u16.to_be_bytes());
        header[6..10].copy_from_slice(&correlation_id.to_be_bytes());
        header[10..14].copy_from_slice(&(payload.len() as u32).to_be_bytes());

        let header_crc =
            (webergency_stack_core::codec::crc32::crc32(&header[0..14]) & 0xFFFF) as u16;
        header[14..16].copy_from_slice(&header_crc.to_be_bytes());

        self.stream.write_all(&header)?;
        self.stream.write_all(payload)?;
        self.stream.flush()?;
        Ok(())
    }

    pub fn read_frame(&mut self) -> Result<StandardFrame, Box<dyn std::error::Error>> {
        loop {
            let mut first = [0u8; 1];
            self.stream.read_exact(&mut first)?;

            // 2-byte compact frame (PING/PONG): high bit is 0
            if (first[0] & 0x80) == 0 {
                let mut second = [0u8; 1];
                self.stream.read_exact(&mut second)?;
                continue;
            }

            let mut header = [0u8; STANDARD_HEADER_LEN];
            header[0] = first[0];
            self.stream
                .read_exact(&mut header[1..STANDARD_HEADER_LEN])?;

            let magic = u16::from_be_bytes([header[0], header[1]]);
            if magic != MAGIC {
                return Err(format!("Invalid frame magic: 0x{:04X}", magic).into());
            }

            let version = header[2];
            if version != PROTOCOL_VERSION {
                return Err(format!("Unsupported protocol version: {}", version).into());
            }

            let opcode = StandardOpcode::from_u8(header[3])
                .ok_or_else(|| format!("Unknown frame opcode: 0x{:02X}", header[3]))?;
            let flags = u16::from_be_bytes([header[4], header[5]]);
            let correlation_id = u32::from_be_bytes([header[6], header[7], header[8], header[9]]);
            let payload_len =
                u32::from_be_bytes([header[10], header[11], header[12], header[13]]) as usize;
            let expected_crc = u16::from_be_bytes([header[14], header[15]]);
            let computed_crc =
                (webergency_stack_core::codec::crc32::crc32(&header[0..14]) & 0xFFFF) as u16;

            if expected_crc != computed_crc {
                return Err("Frame header CRC32 mismatch".into());
            }

            let mut raw_payload = vec![0u8; payload_len];
            if payload_len > 0 {
                self.stream.read_exact(&mut raw_payload)?;
            }

            let payload = if (flags & FLAG_INTEGRITY_CRC32) != 0 {
                if raw_payload.len() < 4 {
                    return Err("Truncated CRC32 payload".into());
                }
                let data_len = raw_payload.len() - 4;
                let expected_p_crc = u32::from_be_bytes([
                    raw_payload[data_len],
                    raw_payload[data_len + 1],
                    raw_payload[data_len + 2],
                    raw_payload[data_len + 3],
                ]);
                let computed_p_crc =
                    webergency_stack_core::codec::crc32::crc32(&raw_payload[..data_len]);
                if expected_p_crc != computed_p_crc {
                    return Err("Frame payload CRC32 mismatch".into());
                }
                raw_payload.truncate(data_len);
                raw_payload
            } else {
                raw_payload
            };

            return Ok(StandardFrame {
                opcode,
                flags,
                correlation_id,
                payload,
            });
        }
    }

    pub fn read_frame_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<StandardFrame, Box<dyn std::error::Error>> {
        let _ = self.stream.set_read_timeout(Some(timeout));
        let res = self.read_frame();
        let _ = self.stream.set_read_timeout(Some(Duration::from_secs(5)));
        res
    }

    pub fn request(
        &mut self,
        opcode: StandardOpcode,
        payload: Vec<u8>,
    ) -> Result<StandardFrame, Box<dyn std::error::Error>> {
        let id = self.next_id;
        self.next_id += 1;

        self.write_frame(opcode, id, &payload)?;

        loop {
            let f = self.read_frame()?;
            if f.correlation_id == id {
                if f.opcode == StandardOpcode::Error {
                    return Err(
                        format!("Server error: {}", String::from_utf8_lossy(&f.payload)).into(),
                    );
                }
                return Ok(f);
            }
        }
    }
}

pub fn normalize_http_base_url(addr: &str) -> String {
    let trimmed = addr.trim().trim_end_matches('/');
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        trimmed.to_string()
    } else {
        format!("http://{trimmed}")
    }
}

pub fn build_control_plane_client(
    http_server: &str,
    token: Option<&str>,
    tenant: Option<&str>,
    tls_insecure: bool,
    ca_cert_path: Option<&str>,
) -> ControlPlaneClient {
    let base_url = normalize_http_base_url(http_server);
    let clean_tok = token.map(str::trim).filter(|t| !t.is_empty());
    let mut client =
        ControlPlaneClient::new(&base_url, clean_tok).with_timeout(Duration::from_secs(5));
    if let Some(tok) = clean_tok {
        client = client.with_header("X-Axon-Admin-Token", tok);
    }
    if let Some(t) = tenant.map(str::trim).filter(|t| !t.is_empty()) {
        client = client.with_header("X-Axon-Tenant", t);
    }
    let env_insecure = std::env::var("AXON_TLS_INSECURE")
        .ok()
        .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
    if tls_insecure || env_insecure {
        client = client.with_insecure_tls(true);
    } else if let Some(ca_path) = ca_cert_path
        .map(str::to_string)
        .or_else(|| std::env::var("AXON_CA_CERT").ok())
        .filter(|p| !p.trim().is_empty())
        && let Ok(pem) = std::fs::read_to_string(ca_path.trim())
    {
        let mut roots = RootCertStore::new();
        if roots.add_pem_bundle(&pem).is_ok() {
            client = client.with_tls_config(TlsClientConfig::with_root_store(roots));
        }
    }
    client
}

pub fn build_cli_app() -> CliApp {
    CliApp::new(
        "axon",
        "Axon CLI",
        env!("CARGO_PKG_VERSION"),
        "Universal Message Queue, Pub/Sub, Stream & Event Mesh CLI",
    )
    .with_tui_mode(true)
    .with_config_ext("toml")
    .with_global_flag(FlagSpec::value(
        Some('s'),
        "server",
        "ADDR",
        "Broker low-bandwidth TCP address [default: 127.0.0.1:8884]",
    ))
    .with_global_flag(FlagSpec::value(
        None,
        "http-server",
        "ADDR",
        "Broker HTTP management address [default: 127.0.0.1:8886]",
    ))
    .with_global_flag(FlagSpec::value(
        Some('t'),
        "token",
        "TOKEN",
        "Authentication token [default: dev-admin-token-12345]",
    ))
    .with_global_flag(FlagSpec::value(
        None,
        "tenant",
        "TENANT_ID",
        "Tenant ID for multi-tenant isolation",
    ))
    .with_global_flag(FlagSpec::boolean(
        None,
        "insecure",
        "Skip TLS certificate verification for HTTPS control plane",
    ))
    .with_global_flag(FlagSpec::value(
        None,
        "ca-cert",
        "PATH",
        "Custom CA certificate PEM path for HTTPS control plane",
    ))
    .with_global_flag(FlagSpec::boolean(
        None,
        "system",
        "Force system-wide service and paths",
    ))
    .with_global_flag(FlagSpec::boolean(
        None,
        "user",
        "Force user-mode service and paths",
    ))
    .with_global_flag(FlagSpec::boolean(
        None,
        "json",
        "Emit machine-readable JSON output",
    ))
    .with_global_flag(FlagSpec::boolean(
        None,
        "yaml",
        "Emit machine-readable YAML output",
    ))
    .with_global_flag(FlagSpec::value(
        None,
        "format",
        "FMT",
        "Output format (table, json, yaml, quiet)",
    ))
    .with_global_flag(FlagSpec::boolean(
        Some('q'),
        "quiet",
        "Minimal machine-friendly output",
    ))
    .with_command(
        CommandSpec::new(
            "install",
            "Install Axon daemon service, directories & default config",
        )
        .with_category("Lifecycle & System Commands")
        .with_flag(FlagSpec::value(
            None,
            "bin",
            "PATH",
            "Custom daemon binary path",
        ))
        .with_flag(FlagSpec::value(
            Some('c'),
            "config",
            "PATH",
            "Custom config file path",
        ))
        .with_flag(FlagSpec::value(
            None,
            "data-dir",
            "DIR",
            "Custom data directory",
        ))
        .with_flag(FlagSpec::boolean(
            None,
            "start",
            "Start service immediately after installation",
        )),
    )
    .with_command(
        CommandSpec::new(
            "service",
            "Manage Axon daemon (start, stop, restart, status, logs)",
        )
        .with_category("Lifecycle & System Commands")
        .with_arg(ArgSpec::optional(
            "action",
            "Action: start, stop, restart, status, logs",
        ))
        .with_flag(FlagSpec::value(
            None,
            "bin",
            "PATH",
            "Custom daemon binary path",
        ))
        .with_flag(FlagSpec::value(
            Some('c'),
            "config",
            "PATH",
            "Custom config file path",
        ))
        .with_flag(FlagSpec::value(
            Some('n'),
            "lines",
            "N",
            "Number of log lines to tail",
        )),
    )
    .with_command(
        CommandSpec::new(
            "backup",
            "Create, list, verify, or prune broker state backups",
        )
        .with_category("Lifecycle & System Commands")
        .with_arg(ArgSpec::optional(
            "action",
            "Action: create, list, verify, prune",
        ))
        .with_arg(ArgSpec::optional("archive", "Archive path for verify"))
        .with_flag(FlagSpec::boolean(Some('l'), "list", "List backup archives"))
        .with_flag(FlagSpec::value(
            None,
            "backup-dir",
            "DIR",
            "Custom backup directory",
        ))
        .with_flag(FlagSpec::value(
            None,
            "data-dir",
            "DIR",
            "Custom data directory",
        ))
        .with_flag(FlagSpec::value(
            None,
            "passphrase",
            "PASS",
            "Passphrase for portable secrets encryption",
        ))
        .with_flag(FlagSpec::value(
            Some('f'),
            "file",
            "PATH",
            "Archive file to verify",
        ))
        .with_flag(FlagSpec::value(
            None,
            "keep",
            "N",
            "Number of recent backups to retain when pruning",
        )),
    )
    .with_command(
        CommandSpec::new("backups", "List managed broker backup archives")
            .with_category("Lifecycle & System Commands")
            .with_flag(FlagSpec::value(
                None,
                "backup-dir",
                "DIR",
                "Custom backup directory",
            )),
    )
    .with_command(
        CommandSpec::new("restore", "Restore broker state from a backup archive")
            .with_category("Lifecycle & System Commands")
            .with_arg(ArgSpec::required("archive", "Backup archive path"))
            .with_flag(FlagSpec::value(
                None,
                "data-dir",
                "DIR",
                "Target data directory",
            ))
            .with_flag(FlagSpec::value(
                None,
                "passphrase",
                "PASS",
                "Passphrase for encrypted secrets",
            )),
    )
    .with_command(
        CommandSpec::new(
            "uninstall",
            "Stop and uninstall Axon daemon service (--purge to delete data)",
        )
        .with_category("Lifecycle & System Commands")
        .with_flag(FlagSpec::value(
            None,
            "bin",
            "PATH",
            "Custom daemon binary path",
        ))
        .with_flag(FlagSpec::value(
            Some('c'),
            "config",
            "PATH",
            "Custom config file path",
        ))
        .with_flag(FlagSpec::boolean(
            None,
            "purge",
            "Remove data, config, log, and runtime directories",
        )),
    )
    .with_command(
        CommandSpec::new("status", "Show cluster status and Raft leadership")
            .with_category("Broker & Messaging Commands"),
    )
    .with_command(
        CommandSpec::new("health", "Query HTTP /healthz and /readyz probes")
            .with_category("Broker & Messaging Commands"),
    )
    .with_command(
        CommandSpec::new("metrics", "Query Prometheus /metrics endpoint")
            .with_category("Broker & Messaging Commands"),
    )
    .with_command(
        CommandSpec::new("queue", "Manage queues (list, create, delete)")
            .with_category("Broker & Messaging Commands")
            .with_arg(ArgSpec::optional("action", "Action: list, create, delete"))
            .with_arg(ArgSpec::optional("name", "Queue name"))
            .with_flag(FlagSpec::value(
                None,
                "queue-type",
                "TYPE",
                "Queue type (pubsub, work_queue, multi_consumer)",
            ))
            .with_flag(FlagSpec::value(
                None,
                "max-messages",
                "N",
                "Maximum messages in queue",
            ))
            .with_flag(FlagSpec::value(
                None,
                "overflow-policy",
                "POLICY",
                "Overflow policy (drop-oldest, reject)",
            ))
            .with_flag(FlagSpec::value(
                None,
                "dlq",
                "QUEUE",
                "Dead-letter queue name",
            ))
            .with_flag(FlagSpec::value(
                None,
                "partitions",
                "N",
                "Number of stream partitions",
            )),
    )
    .with_command(
        CommandSpec::new("tenant", "Multi-tenant quotas and ACL administration")
            .with_category("Broker & Messaging Commands")
            .with_arg(ArgSpec::optional(
                "action",
                "Action: list, list-acl, set-quota, set-acl, delete-acl",
            ))
            .with_arg(ArgSpec::optional("tenant", "Target tenant ID"))
            .with_arg(ArgSpec::optional("role", "Target role for set-acl"))
            .with_flag(FlagSpec::value(None, "max-queues", "N", "Max queues quota"))
            .with_flag(FlagSpec::value(
                None,
                "max-connections",
                "N",
                "Max concurrent connections quota",
            ))
            .with_flag(FlagSpec::value(
                None,
                "max-rate",
                "BPS",
                "Max publish rate (bytes/sec)",
            ))
            .with_flag(FlagSpec::value(
                None,
                "pattern",
                "GLOB",
                "Topic/queue pattern for ACL rule",
            )),
    )
    .with_command(
        CommandSpec::new("apikey", "Manage scoped API keys (create, list, revoke)")
            .with_category("Broker & Messaging Commands")
            .with_aliases(["api-key"])
            .with_arg(ArgSpec::optional("action", "Action: list, create, revoke"))
            .with_arg(ArgSpec::optional("name", "Key name or ID"))
            .with_flag(FlagSpec::value(None, "name", "NAME", "Key name"))
            .with_flag(FlagSpec::value(None, "id", "ID", "Key ID to revoke"))
            .with_flag(FlagSpec::value(None, "role", "ROLE", "Key role"))
            .with_flag(FlagSpec::value(
                None,
                "permissions",
                "PERMS",
                "Comma-separated permissions",
            )),
    )
    .with_command(
        CommandSpec::new("user", "Manage tenant & super users (create, list, remove)")
            .with_category("Broker & Messaging Commands")
            .with_aliases(["users"])
            .with_arg(ArgSpec::optional("action", "Action: list, create, remove"))
            .with_arg(ArgSpec::optional("username", "Username"))
            .with_arg(ArgSpec::optional("password", "Password (for create)"))
            .with_flag(FlagSpec::value(None, "name", "USER", "Username"))
            .with_flag(FlagSpec::value(None, "username", "USER", "Username"))
            .with_flag(FlagSpec::value(None, "password", "PASS", "User password"))
            .with_flag(FlagSpec::value(None, "role", "ROLE", "User role"))
            .with_flag(FlagSpec::value(
                None,
                "permissions",
                "PERMS",
                "Comma-separated permissions",
            )),
    )
    .with_command(
        CommandSpec::new("pubsub", "IoT Pub/Sub operations (pub, sub)")
            .with_category("Broker & Messaging Commands")
            .with_arg(ArgSpec::optional("action", "Action: pub, sub"))
            .with_arg(ArgSpec::optional("queue", "Queue name"))
            .with_arg(ArgSpec::optional("topic", "Topic or subscription pattern"))
            .with_arg(ArgSpec::optional("payload", "Message payload"))
            .with_flag(FlagSpec::boolean(None, "retain", "Retain message on topic"))
            .with_flag(FlagSpec::value(
                None,
                "count",
                "N",
                "Number of messages to receive before exiting",
            )),
    )
    .with_command(
        CommandSpec::new("work-queue", "Work queue operations (pub, claim)")
            .with_category("Broker & Messaging Commands")
            .with_aliases(["work_queue", "workqueue"])
            .with_arg(ArgSpec::optional("action", "Action: pub, claim"))
            .with_arg(ArgSpec::optional("queue", "Queue name"))
            .with_arg(ArgSpec::optional("payload", "Job payload"))
            .with_flag(FlagSpec::value(
                None,
                "delay-ms",
                "MS",
                "Initial delivery delay (ms)",
            ))
            .with_flag(FlagSpec::value(
                None,
                "job-id",
                "ID",
                "Deduplication job ID",
            ))
            .with_flag(FlagSpec::value(
                None,
                "priority",
                "PRI",
                "Job priority (0-255)",
            ))
            .with_flag(FlagSpec::value(
                None,
                "repeat-every-ms",
                "MS",
                "Recurring schedule interval (ms)",
            ))
            .with_flag(FlagSpec::value(
                None,
                "depends-on",
                "IDS",
                "Comma-separated parent job IDs",
            ))
            .with_flag(FlagSpec::boolean(
                None,
                "auto-ack",
                "Automatically ACK claimed job",
            ))
            .with_flag(FlagSpec::value(
                None,
                "nack-backoff-ms",
                "MS",
                "NACK claimed job with backoff (ms)",
            )),
    )
    .with_command(
        CommandSpec::new("stream", "Multi-consumer streams (append, fetch, commit)")
            .with_category("Broker & Messaging Commands")
            .with_arg(ArgSpec::optional("action", "Action: append, fetch, commit"))
            .with_arg(ArgSpec::optional("queue", "Stream queue name"))
            .with_arg(ArgSpec::optional(
                "target",
                "Payload (append) or consumer group (fetch/commit)",
            ))
            .with_arg(ArgSpec::optional("offset", "Offset to commit"))
            .with_flag(FlagSpec::value(None, "key", "KEY", "Partition routing key"))
            .with_flag(FlagSpec::value(
                None,
                "limit",
                "N",
                "Maximum records to fetch",
            ))
            .with_flag(FlagSpec::value(
                None,
                "start-offset",
                "OFFSET",
                "Starting offset for fetch",
            )),
    )
    .with_command(
        CommandSpec::new(
            "dlq",
            "Dead-letter queue operations (inspect, replay, purge)",
        )
        .with_category("Broker & Messaging Commands")
        .with_arg(ArgSpec::optional(
            "action",
            "Action: inspect, replay, purge",
        ))
        .with_arg(ArgSpec::optional("dlq_queue", "DLQ queue name"))
        .with_arg(ArgSpec::optional(
            "target_queue",
            "Destination queue for replay",
        )),
    )
    .with_command(
        CommandSpec::new("drain", "Trigger graceful node drain via /admin/drain")
            .with_category("Lifecycle & System Commands"),
    )
    .with_command(
        CommandSpec::new("bench", "Benchmark throughput and latency load test")
            .with_category("Broker & Messaging Commands")
            .with_flag(FlagSpec::value(
                None,
                "queue",
                "QUEUE",
                "Target benchmark queue",
            ))
            .with_flag(FlagSpec::value(None, "count", "N", "Number of messages"))
            .with_flag(FlagSpec::value(
                None,
                "size",
                "BYTES",
                "Payload size in bytes",
            )),
    )
    .with_standard_admin_commands()
}

fn format_scalar_value(v: &ConfigValue) -> String {
    match v {
        ConfigValue::Null => "-".to_string(),
        ConfigValue::Bool(b) => b.to_string(),
        ConfigValue::Integer(n) => n.to_string(),
        ConfigValue::Float(f) => f.to_string(),
        ConfigValue::String(s) => s.clone(),
        ConfigValue::Array(arr) => {
            let items: Vec<String> = arr.iter().map(format_scalar_value).collect();
            items.join(", ")
        }
        ConfigValue::Object(_) => json_codec::to_string(v),
    }
}

fn print_config_value_formatted(
    cv: &ConfigValue,
    out_fmt: OutputFormat,
    quiet_field: Option<&str>,
) {
    match out_fmt {
        OutputFormat::Yaml => {
            print!("{}", yaml_codec::to_yaml_string(cv));
        }
        OutputFormat::Quiet => match cv {
            ConfigValue::Array(items) => {
                for item in items {
                    if let Some(field) = quiet_field
                        && let Some(s) = item[field].as_str()
                    {
                        println!("{}", s);
                    } else if let Some(s) = item.as_str() {
                        println!("{}", s);
                    }
                }
            }
            ConfigValue::Object(map) => {
                if let Some(field) = quiet_field
                    && let Some(val) = map.get(field)
                    && let Some(s) = val.as_str()
                {
                    println!("{}", s);
                }
            }
            ConfigValue::String(s) => println!("{}", s),
            _ => println!("{}", json_codec::to_string(cv)),
        },
        _ => {
            println!("{}", json_codec::to_string_pretty(cv));
        }
    }
}

fn print_kv_section(title: &str, kv: &KeyValueList) {
    println!("--- {} ---", title);
    for line in kv.render() {
        println!("  {}", line);
    }
}

fn print_value_with_format(title: &str, cv: &ConfigValue, out_fmt: OutputFormat) {
    if out_fmt != OutputFormat::Table {
        print_config_value_formatted(cv, out_fmt, Some("name"));
        return;
    }

    match cv {
        ConfigValue::Array(arr) => {
            if arr.is_empty() {
                println!("{}: (none)", title);
                return;
            }
            if let Some(ConfigValue::Object(first)) = arr.first() {
                let cols: Vec<String> = first.keys().cloned().collect();
                let table_cols: Vec<TableColumn> = cols
                    .iter()
                    .map(|c| TableColumn::new(c.to_uppercase()))
                    .collect();
                let mut table = AsciiTable::new(table_cols);
                for item in arr {
                    if let ConfigValue::Object(obj) = item {
                        let row: Vec<String> = cols
                            .iter()
                            .map(|k| obj.get(k).map(format_scalar_value).unwrap_or_default())
                            .collect();
                        table.add_row(row);
                    }
                }
                for line in table.render() {
                    println!("{}", line);
                }
            } else {
                for item in arr {
                    println!("{}", format_scalar_value(item));
                }
            }
        }
        ConfigValue::Object(map) => {
            if map.len() == 1
                && let Some((_, ConfigValue::Array(_))) = map.iter().next()
            {
                let (_, inner) = map.iter().next().unwrap();
                print_value_with_format(title, inner, out_fmt);
                return;
            }
            let mut kv = KeyValueList::new();
            for (k, val) in map {
                kv.add(k.clone(), format_scalar_value(val));
            }
            print_kv_section(title, &kv);
        }
        _ => {
            println!("{}", format_scalar_value(cv));
        }
    }
}

fn build_axon_service_spec(
    system_mode: bool,
    custom_bin: Option<std::path::PathBuf>,
    custom_config: Option<std::path::PathBuf>,
) -> (
    webergency_stack_core::sys::paths::AppPaths,
    std::path::PathBuf,
    webergency_stack_core::sys::service::ServiceSpec,
) {
    use webergency_stack_core::sys::paths::AppPaths;
    use webergency_stack_core::sys::service::{ServiceManager, ServiceSpec};

    let paths = AppPaths::for_app_with_mode("axon", system_mode);
    let config_path = custom_config.unwrap_or_else(|| paths.config_file("toml"));
    let bin_path =
        custom_bin.unwrap_or_else(|| ServiceManager::resolve_daemon_binary("axon-server"));

    let mut spec = ServiceSpec::for_app(
        "axon",
        "axon",
        "Axon Universal Message Queue & Event Mesh",
        bin_path,
    )
    .with_args(["--config", &config_path.to_string_lossy()])
    .with_env("AXON_CONFIG", config_path.to_string_lossy())
    .with_system_mode(system_mode);

    spec.working_dir = Some(paths.data_dir.clone());
    spec.stdout_log = Some(paths.log_file("axon"));
    spec.stderr_log = Some(paths.log_file("axon.err"));
    spec.pid_file = Some(paths.pid_file("axon"));

    (paths, config_path, spec)
}

fn default_axon_toml(data_dir: &std::path::Path) -> String {
    format!(
        r#"# Axon Universal Message Queue & Event Mesh Configuration
node_id = 1
data_dir = "{}"
auto_migrate = true

[cluster]
secret = "axon-shared-cluster-secret-key-32b"
listen_addr = "127.0.0.1:9001"
peers = []

[connectors.high_throughput]
enabled = true
listen_addr = "127.0.0.1:8883"
max_frame_size = 16777216

[connectors.low_bandwidth]
enabled = true
listen_addr = "127.0.0.1:8884"
max_frame_size = 1048576

[connectors.websocket]
enabled = true
listen_addr = "127.0.0.1:8885"
max_frame_size = 1048576

[connectors.mqtt]
enabled = true
listen_addr = "127.0.0.1:1883"
default_queue = "mqtt.events"
max_frame_size = 1048576

[connectors.http]
enabled = true
listen_addr = "127.0.0.1:8886"
admin_token = "dev-admin-token-12345"

[[auth.providers]]
type = "api_token"
tokens = [
    {{ token = "dev-admin-token-12345", role = "admin", subject = "operator-admin", tenant_id = "*" }},
]

[[acls]]
tenant_id = "*"
role = "admin"
permissions = ["admin", "publish", "consume"]
pattern = "*"
"#,
        data_dir.to_string_lossy()
    )
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let app = build_cli_app();
    let args = app.parse_args(std::env::args());

    if args.get_bool_flag(&["version", "V", "v"]) || args.subcommand() == Some("version") {
        println!("axon {}", env!("CARGO_PKG_VERSION"));
        return Ok(());
    }

    if args.subcommand() == Some("help") {
        if let Some(target) = args.positional(0)
            && let Some(sub_help) = app.render_subcommand_help(target)
        {
            print!("{}", sub_help);
        } else {
            print!("{}", app.render_general_help());
        }
        return Ok(());
    }

    if args.get_bool_flag(&["help", "h"]) {
        if let Some(sub) = args.subcommand()
            && let Some(sub_help) = app.render_subcommand_help(sub)
        {
            print!("{}", sub_help);
        } else {
            print!("{}", app.render_general_help());
        }
        return Ok(());
    }

    let server = args
        .get_flag(&["server", "s"])
        .unwrap_or("127.0.0.1:8884")
        .to_string();
    let http_server = args
        .get_flag(&["http-server", "http_server"])
        .unwrap_or("127.0.0.1:8886")
        .to_string();
    let token = args
        .get_flag(&["token", "t"])
        .unwrap_or("dev-admin-token-12345")
        .to_string();
    let tenant = args.get_flag_string(&["tenant"]);
    let tls_insecure = args.get_bool_flag(&["insecure"]);
    let ca_cert = args.get_flag_string(&["ca-cert", "ca_cert"]);

    if args.subcommand().is_none() {
        let (mut tui_app, rx) = tui::AxonTuiApp::spawn(server, http_server, token, tenant);
        webergency_stack_core::cli::tui::run_tui_app(&mut tui_app, Some(rx))?;
        return Ok(());
    }

    if let Err(err) = app.validate_args(&args) {
        eprintln!("Error: {}", err);
        std::process::exit(2);
    }

    match app.try_handle_standard_command(&args) {
        Ok(true) => return Ok(()),
        Ok(false) => {}
        Err(err) => {
            eprintln!("Error: {}", err);
            std::process::exit(1);
        }
    }

    let out_fmt = args.output_format();
    let cmd = args.subcommand().unwrap_or_default();

    let system_mode = if args.get_bool_flag(&["system"]) {
        true
    } else if args.get_bool_flag(&["user"]) {
        false
    } else {
        webergency_stack_core::sys::paths::is_root_user()
    };

    match cmd {
        "install" => {
            use webergency_stack_core::sys::service::ServiceManager;

            let custom_bin = args.get_flag(&["bin"]).map(std::path::PathBuf::from);
            let custom_cfg = args
                .get_flag(&["config", "c"])
                .map(std::path::PathBuf::from);
            let (mut paths, config_path, mut spec) =
                build_axon_service_spec(system_mode, custom_bin, custom_cfg);
            if let Some(custom_data) = args.get_flag(&["data-dir", "data_dir"]) {
                paths.data_dir = std::path::PathBuf::from(custom_data);
                spec.working_dir = Some(paths.data_dir.clone());
            }

            paths.ensure_dirs()?;
            if let Some(parent) = config_path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            if !config_path.exists() {
                std::fs::write(&config_path, default_axon_toml(&paths.data_dir))?;
                println!("Created default configuration: {}", config_path.display());
            } else {
                println!("Using existing configuration: {}", config_path.display());
            }

            let unit_path = ServiceManager::install(&spec)?;
            let mut kv = KeyValueList::new();
            kv.add("Unit file", unit_path.display().to_string());
            kv.add("Data directory", paths.data_dir.display().to_string());
            kv.add("Log directory", paths.log_dir.display().to_string());
            kv.add("Daemon binary", spec.exec_path.display().to_string());
            print_kv_section(
                &format!(
                    "Installed Axon service ({:?})",
                    ServiceManager::detect_backend()
                ),
                &kv,
            );

            if args.get_bool_flag(&["start"]) {
                ServiceManager::start(&spec)?;
                println!("Axon service started.");
            } else {
                println!("Run 'axon service start' to start the broker daemon.");
            }
            return Ok(());
        }

        "service" => {
            use webergency_stack_core::sys::service::ServiceManager;

            let action = args.positional(0).unwrap_or("status");
            let custom_bin = args.get_flag(&["bin"]).map(std::path::PathBuf::from);
            let custom_cfg = args
                .get_flag(&["config", "c"])
                .map(std::path::PathBuf::from);
            let (paths, _config_path, spec) =
                build_axon_service_spec(system_mode, custom_bin, custom_cfg);

            match action {
                "start" => {
                    paths.ensure_dirs()?;
                    ServiceManager::start(&spec)?;
                    println!("Axon service started.");
                }
                "stop" => {
                    ServiceManager::stop(&spec)?;
                    println!("Axon service stopped.");
                }
                "restart" => {
                    paths.ensure_dirs()?;
                    ServiceManager::restart(&spec)?;
                    println!("Axon service restarted.");
                }
                "status" => {
                    let st = ServiceManager::status(&spec)?;
                    if out_fmt != OutputFormat::Table {
                        let mut m = BTreeMap::new();
                        m.insert("name".to_string(), ConfigValue::String(st.name));
                        m.insert(
                            "backend".to_string(),
                            ConfigValue::String(format!("{:?}", st.backend)),
                        );
                        m.insert("enabled".to_string(), ConfigValue::Bool(st.enabled));
                        m.insert(
                            "state".to_string(),
                            ConfigValue::String(format!("{:?}", st.state)),
                        );
                        m.insert(
                            "pid".to_string(),
                            st.pid
                                .map(|p| ConfigValue::Integer(p as i64))
                                .unwrap_or(ConfigValue::Null),
                        );
                        m.insert(
                            "unit_path".to_string(),
                            ConfigValue::String(st.unit_path.to_string_lossy().to_string()),
                        );
                        m.insert(
                            "data_dir".to_string(),
                            ConfigValue::String(paths.data_dir.to_string_lossy().to_string()),
                        );
                        print_config_value_formatted(
                            &ConfigValue::Object(m),
                            out_fmt,
                            Some("state"),
                        );
                    } else {
                        let mut kv = KeyValueList::new();
                        kv.add("Service Name", st.name);
                        kv.add("Backend", format!("{:?}", st.backend));
                        kv.add("Enabled", st.enabled.to_string());
                        kv.add("State", format!("{:?}", st.state));
                        kv.add(
                            "PID",
                            st.pid
                                .map(|p| p.to_string())
                                .unwrap_or_else(|| "-".to_string()),
                        );
                        kv.add("Unit File", st.unit_path.display().to_string());
                        kv.add("Data Dir", paths.data_dir.display().to_string());
                        kv.add("Logs", paths.log_file("axon").display().to_string());
                        print_kv_section("Axon Daemon Service Status", &kv);
                    }
                }
                "logs" => {
                    let lines = args
                        .get_usize("lines")
                        .or_else(|| args.get_usize("n"))
                        .unwrap_or(100);
                    let log_file = paths.log_file("axon");
                    if !log_file.exists() {
                        println!("No log file found at {}", log_file.display());
                    } else {
                        let tail = webergency_stack_core::obs::read_last_lines_filtered(
                            &log_file, lines, None,
                        )?;
                        for line in tail {
                            println!("{}", line);
                        }
                    }
                }
                other => {
                    eprintln!(
                        "Unknown service action: '{}'. Expected: start, stop, restart, status, logs",
                        other
                    );
                }
            }
            return Ok(());
        }

        "backups" => {
            use webergency_stack_core::storage::backup::BackupManager;
            use webergency_stack_core::sys::paths::AppPaths;

            let paths = AppPaths::for_app_with_mode("axon", system_mode);
            let backups_dir = args
                .get_flag(&["backup-dir", "backup_dir"])
                .map(std::path::PathBuf::from)
                .unwrap_or_else(|| paths.data_dir.join("backups"));
            let mgr = BackupManager::new("axon", &backups_dir);
            let list = mgr.list_backups()?;
            if out_fmt != OutputFormat::Table {
                let items: Vec<ConfigValue> = list
                    .iter()
                    .map(|b| {
                        let mut m = BTreeMap::new();
                        m.insert(
                            "filename".to_string(),
                            ConfigValue::String(b.filename.clone()),
                        );
                        m.insert(
                            "target".to_string(),
                            ConfigValue::String(
                                b.manifest
                                    .as_ref()
                                    .map(|mf| mf.target_id.clone())
                                    .unwrap_or_else(|| "axon-node".to_string()),
                            ),
                        );
                        m.insert(
                            "size_bytes".to_string(),
                            ConfigValue::Integer(b.size_bytes as i64),
                        );
                        m.insert(
                            "encrypted".to_string(),
                            ConfigValue::Bool(
                                b.manifest
                                    .as_ref()
                                    .map(|mf| mf.has_portable_secrets)
                                    .unwrap_or(false),
                            ),
                        );
                        m.insert(
                            "path".to_string(),
                            ConfigValue::String(b.path.to_string_lossy().to_string()),
                        );
                        ConfigValue::Object(m)
                    })
                    .collect();
                print_config_value_formatted(&ConfigValue::Array(items), out_fmt, Some("filename"));
            } else if list.is_empty() {
                println!("No backups found in {}", backups_dir.display());
            } else {
                let mut table = AsciiTable::new(vec![
                    TableColumn::new("FILENAME").min_width(40),
                    TableColumn::new("TARGET").min_width(14),
                    TableColumn::new("SIZE (B)").align(TableAlign::Right),
                    TableColumn::new("ENCRYPTED"),
                    TableColumn::new("PATH"),
                ]);
                for b in list {
                    let target = b
                        .manifest
                        .as_ref()
                        .map(|m| m.target_id.as_str())
                        .unwrap_or("axon-node");
                    let encrypted = b
                        .manifest
                        .as_ref()
                        .map(|m| m.has_portable_secrets)
                        .unwrap_or(false);
                    table.add_row(vec![
                        b.filename,
                        target.to_string(),
                        b.size_bytes.to_string(),
                        if encrypted { "yes" } else { "no" }.to_string(),
                        b.path.display().to_string(),
                    ]);
                }
                for line in table.render() {
                    println!("{}", line);
                }
            }
            return Ok(());
        }

        "backup" => {
            use webergency_stack_core::storage::backup::BackupManager;
            use webergency_stack_core::sys::paths::AppPaths;

            let paths = AppPaths::for_app_with_mode("axon", system_mode);
            let backups_dir = args
                .get_flag(&["backup-dir", "backup_dir"])
                .map(std::path::PathBuf::from)
                .unwrap_or_else(|| paths.data_dir.join("backups"));
            let data_dir = args
                .get_flag(&["data-dir", "data_dir"])
                .map(std::path::PathBuf::from)
                .unwrap_or_else(|| paths.data_dir.clone());
            let passphrase = args.get_flag(&["passphrase"]);
            let mgr = BackupManager::new("axon", &backups_dir);

            let sub = if args.get_bool_flag(&["list", "l"]) {
                "list"
            } else {
                args.positional(0).unwrap_or("create")
            };

            match sub {
                "list" => {
                    let list = mgr.list_backups()?;
                    if out_fmt != OutputFormat::Table {
                        let items: Vec<ConfigValue> = list
                            .iter()
                            .map(|b| {
                                let mut m = BTreeMap::new();
                                m.insert(
                                    "filename".to_string(),
                                    ConfigValue::String(b.filename.clone()),
                                );
                                m.insert(
                                    "size_bytes".to_string(),
                                    ConfigValue::Integer(b.size_bytes as i64),
                                );
                                m.insert(
                                    "encrypted".to_string(),
                                    ConfigValue::Bool(
                                        b.manifest
                                            .as_ref()
                                            .map(|mf| mf.has_portable_secrets)
                                            .unwrap_or(false),
                                    ),
                                );
                                m.insert(
                                    "path".to_string(),
                                    ConfigValue::String(b.path.to_string_lossy().to_string()),
                                );
                                ConfigValue::Object(m)
                            })
                            .collect();
                        print_config_value_formatted(
                            &ConfigValue::Array(items),
                            out_fmt,
                            Some("filename"),
                        );
                    } else if list.is_empty() {
                        println!("No backups found in {}", backups_dir.display());
                    } else {
                        let mut table = AsciiTable::new(vec![
                            TableColumn::new("FILENAME").min_width(40),
                            TableColumn::new("SIZE (B)").align(TableAlign::Right),
                            TableColumn::new("ENCRYPTED"),
                            TableColumn::new("PATH"),
                        ]);
                        for b in list {
                            let encrypted = b
                                .manifest
                                .as_ref()
                                .map(|m| m.has_portable_secrets)
                                .unwrap_or(false);
                            table.add_row(vec![
                                b.filename,
                                b.size_bytes.to_string(),
                                if encrypted { "yes" } else { "no" }.to_string(),
                                b.path.display().to_string(),
                            ]);
                        }
                        for line in table.render() {
                            println!("{}", line);
                        }
                    }
                }
                "verify" => {
                    let archive = args
                        .positional(1)
                        .or_else(|| args.get_flag(&["file", "f"]))
                        .ok_or("Usage: axon backup verify <archive_path>")?;
                    let manifest = BackupManager::verify_backup(std::path::Path::new(archive))?;
                    let mut kv = KeyValueList::new();
                    kv.add("App", manifest.app_name);
                    kv.add("Target ID", manifest.target_id);
                    kv.add("Version", manifest.app_version);
                    kv.add("Created At", manifest.created_at.to_string());
                    kv.add("Encrypted", manifest.has_portable_secrets.to_string());
                    print_kv_section("Backup Verified Successfully", &kv);
                }
                "prune" => {
                    let keep = args.get_usize("keep").unwrap_or(5);
                    let removed = mgr.prune_backups(keep)?;
                    println!(
                        "Pruned {} old backup archive(s) (kept latest {}).",
                        removed, keep
                    );
                }
                _ => {
                    if !data_dir.exists() {
                        std::fs::create_dir_all(&data_dir)?;
                    }
                    let mut meta = BTreeMap::new();
                    meta.insert(
                        "data_dir".to_string(),
                        ConfigValue::String(data_dir.to_string_lossy().to_string()),
                    );
                    let portable = passphrase.map(|p| (&b"axon-portable-secrets"[..], p));
                    let archive_path = mgr.create_backup(
                        "axon-node",
                        env!("CARGO_PKG_VERSION"),
                        &data_dir,
                        ConfigValue::Object(meta),
                        portable,
                    )?;
                    let size_bytes = std::fs::metadata(&archive_path)
                        .map(|m| m.len())
                        .unwrap_or(0);
                    let mut kv = KeyValueList::new();
                    kv.add("Archive", archive_path.display().to_string());
                    kv.add("Size", format!("{} bytes", size_bytes));
                    kv.add("Encrypted", passphrase.is_some().to_string());
                    print_kv_section("Backup Created Successfully", &kv);
                }
            }
            return Ok(());
        }

        "restore" => {
            use webergency_stack_core::storage::backup::BackupManager;
            use webergency_stack_core::sys::paths::AppPaths;

            let archive = args.positional(0).ok_or(
                "Usage: axon restore <archive_path> [--data-dir <dir>] [--passphrase <pwd>]",
            )?;
            let paths = AppPaths::for_app_with_mode("axon", system_mode);
            let data_dir = args
                .get_flag(&["data-dir", "data_dir"])
                .map(std::path::PathBuf::from)
                .unwrap_or_else(|| paths.data_dir.clone());
            let passphrase = args.get_flag(&["passphrase"]);

            let (manifest, _) = BackupManager::restore_backup(
                std::path::Path::new(archive),
                &data_dir,
                passphrase,
            )?;
            println!(
                "Restored Axon backup '{}' (created at {}) into {}",
                manifest.target_id,
                manifest.created_at,
                data_dir.display()
            );
            return Ok(());
        }

        "uninstall" => {
            use webergency_stack_core::sys::service::ServiceManager;

            let custom_bin = args.get_flag(&["bin"]).map(std::path::PathBuf::from);
            let custom_cfg = args
                .get_flag(&["config", "c"])
                .map(std::path::PathBuf::from);
            let (paths, _config_path, spec) =
                build_axon_service_spec(system_mode, custom_bin, custom_cfg);

            ServiceManager::uninstall(&spec)?;
            println!("Uninstalled Axon daemon service.");

            if args.get_bool_flag(&["purge"]) {
                for dir in [
                    &paths.data_dir,
                    &paths.config_dir,
                    &paths.log_dir,
                    &paths.run_dir,
                ] {
                    if dir.exists() {
                        let _ = std::fs::remove_dir_all(dir);
                        println!("Purged directory: {}", dir.display());
                    }
                }
            }
            return Ok(());
        }

        "health" => {
            let probe_cp = build_control_plane_client(
                &http_server,
                None,
                None,
                tls_insecure,
                ca_cert.as_deref(),
            );
            let healthz = match probe_cp.request_raw("GET", "/healthz", None) {
                Ok(r) => String::from_utf8_lossy(&r.body).trim().to_string(),
                Err(e) => format!("FAILED ({e})"),
            };
            let readyz = match probe_cp.request_raw("GET", "/readyz", None) {
                Ok(r) => String::from_utf8_lossy(&r.body).trim().to_string(),
                Err(e) => format!("FAILED ({e})"),
            };
            if out_fmt != OutputFormat::Table {
                let mut m = BTreeMap::new();
                m.insert("http_server".to_string(), ConfigValue::String(http_server));
                m.insert("healthz".to_string(), ConfigValue::String(healthz));
                m.insert("readyz".to_string(), ConfigValue::String(readyz));
                print_config_value_formatted(&ConfigValue::Object(m), out_fmt, Some("healthz"));
            } else {
                let mut kv = KeyValueList::new();
                kv.add("/healthz", healthz);
                kv.add("/readyz", readyz);
                print_kv_section(
                    &format!(
                        "Axon Broker Probes ({})",
                        normalize_http_base_url(&http_server)
                    ),
                    &kv,
                );
            }
            return Ok(());
        }

        "metrics" => {
            let cp = build_control_plane_client(
                &http_server,
                Some(&token),
                tenant.as_deref(),
                tls_insecure,
                ca_cert.as_deref(),
            );
            if out_fmt == OutputFormat::Table {
                println!(
                    "Fetching Prometheus metrics from {}/metrics...",
                    cp.base_url()
                );
            }
            let metrics = cp.get_text("/metrics")?;
            println!("{}", metrics);
            return Ok(());
        }

        "drain" => {
            let cp = build_control_plane_client(
                &http_server,
                Some(&token),
                tenant.as_deref(),
                tls_insecure,
                ca_cert.as_deref(),
            );
            let resp = cp.request_raw("POST", "/admin/drain", None)?;
            if !resp.is_success() {
                return Err(extract_error_message(&resp).into());
            }
            let status_txt = String::from_utf8_lossy(&resp.body).trim().to_string();
            if out_fmt != OutputFormat::Table {
                let mut m = BTreeMap::new();
                m.insert("status".to_string(), ConfigValue::String(status_txt));
                print_config_value_formatted(&ConfigValue::Object(m), out_fmt, Some("status"));
            } else {
                println!("{status_txt}");
            }
            return Ok(());
        }

        _ => {}
    }

    let cp = build_control_plane_client(
        &http_server,
        Some(&token),
        tenant.as_deref(),
        tls_insecure,
        ca_cert.as_deref(),
    );

    match cmd {
        "status" => {
            let status: ConfigValue = match cp.get_json("/api/cluster") {
                Ok(v) => v,
                Err(_) => {
                    let mut client = SimpleClient::connect(&server, &token, tenant.as_deref())?;
                    let req = json_codec::to_vec(&json!({ "action": "cluster_status" }));
                    let resp = client.request(StandardOpcode::Admin, req)?;
                    json_codec::from_slice(&resp.payload)?
                }
            };
            print_value_with_format("Axon Cluster Status", &status, out_fmt);
            return Ok(());
        }

        "queue" => {
            let action = args.positional(0).unwrap_or("list");
            match action {
                "list" => match cp.get_json::<ConfigValue>("/api/queues") {
                    Ok(v) => print_value_with_format("Queues", &v, out_fmt),
                    Err(_) => {
                        let mut client = SimpleClient::connect(&server, &token, tenant.as_deref())?;
                        let req = json_codec::to_vec(&json!({ "action": "cluster_status" }));
                        let resp = client.request(StandardOpcode::Admin, req)?;
                        let status: ConfigValue = json_codec::from_slice(&resp.payload)?;
                        print_value_with_format("Queues (via cluster status)", &status, out_fmt);
                    }
                },
                "create" => {
                    let name = args.positional(1).unwrap_or("default.queue");
                    let queue_type = args
                        .get_flag(&["queue-type", "queue_type"])
                        .unwrap_or("pubsub");
                    let max_messages = args
                        .get_usize("max-messages")
                        .or_else(|| args.get_usize("max_messages"))
                        .unwrap_or(100000);
                    let overflow_policy = args
                        .get_flag(&["overflow-policy", "overflow_policy"])
                        .unwrap_or("drop-oldest");
                    let dlq = args.get_flag_string(&["dlq"]);
                    let partitions = args.get_usize("partitions");

                    let mut req_val = json!({
                        "action": "create_queue",
                        "name": name,
                        "queue_type": queue_type,
                        "max_messages": max_messages as i64,
                        "overflow_policy": overflow_policy
                    });
                    if let Some(d) = dlq {
                        req_val["dlq"] = ConfigValue::String(d);
                    }
                    if let Some(p) = partitions {
                        req_val["partitions"] = ConfigValue::Integer(p as i64);
                    }
                    match cp.post_json::<ConfigValue, ConfigValue>("/api/queues", &req_val) {
                        Ok(res) => println!("Queue created: {}", json_codec::to_string(&res)),
                        Err(_) => {
                            let mut client =
                                SimpleClient::connect(&server, &token, tenant.as_deref())?;
                            let resp = client
                                .request(StandardOpcode::Admin, json_codec::to_vec(&req_val))?;
                            println!("Queue created: {}", String::from_utf8_lossy(&resp.payload));
                        }
                    }
                }
                "delete" => {
                    let name = args.positional(1).unwrap_or_default();
                    let body = json!({ "name": name });
                    match cp.delete_json_with_body::<ConfigValue, ConfigValue>("/api/queues", &body)
                    {
                        Ok(res) => println!("Queue deleted: {}", json_codec::to_string(&res)),
                        Err(_) => {
                            let mut client =
                                SimpleClient::connect(&server, &token, tenant.as_deref())?;
                            let req = json_codec::to_vec(&json!({
                                "action": "delete_queue",
                                "name": name
                            }));
                            let resp = client.request(StandardOpcode::Admin, req)?;
                            println!("Queue deleted: {}", String::from_utf8_lossy(&resp.payload));
                        }
                    }
                }
                "purge" => {
                    let name = args.positional(1).unwrap_or_default();
                    let body = json!({ "name": name });
                    match cp.post_json::<ConfigValue, ConfigValue>("/admin/dlq/purge", &body) {
                        Ok(res) => println!("Queue purged: {}", json_codec::to_string(&res)),
                        Err(_) => {
                            let mut client =
                                SimpleClient::connect(&server, &token, tenant.as_deref())?;
                            let req = json_codec::to_vec(&json!({
                                "action": "purge_queue",
                                "name": name
                            }));
                            let resp = client.request(StandardOpcode::Admin, req)?;
                            println!("Queue purged: {}", String::from_utf8_lossy(&resp.payload));
                        }
                    }
                }
                other => {
                    eprintln!(
                        "Unknown queue action: {other}. Expected: list, create, delete, purge"
                    );
                }
            }
            return Ok(());
        }

        "tenant" => {
            let action = args.positional(0).unwrap_or("list");
            match action {
                "list" => {
                    let v: ConfigValue = cp.get_json("/api/tenants")?;
                    print_value_with_format("Tenants & Quotas", &v, out_fmt);
                }
                "list-acl" | "list_acl" | "listacl" => {
                    let v: ConfigValue = cp.get_json("/api/roles")?;
                    print_value_with_format("ACL Rules & Roles", &v, out_fmt);
                }
                "set-quota" | "set_quota" => {
                    let tenant_name = args.positional(1).unwrap_or("default");
                    let max_queues = args
                        .get_usize("max-queues")
                        .or_else(|| args.get_usize("max_queues"));
                    let max_connections = args
                        .get_usize("max-connections")
                        .or_else(|| args.get_usize("max_connections"));
                    let max_rate = args
                        .get_u64("max-rate")
                        .or_else(|| args.get_u64("max_rate"));

                    let req_val = json!({
                        "action": "set_tenant_quotas",
                        "tenant_id": tenant_name,
                        "quotas": {
                            "max_queues": max_queues.unwrap_or(1000) as i64,
                            "max_storage_bytes": 1_073_741_824i64,
                            "max_publish_rate_bytes_per_sec": max_rate.unwrap_or(10_485_760) as i64,
                            "max_connections": max_connections.unwrap_or(100) as i64,
                            "max_inflight_leases": 500i64
                        }
                    });
                    match cp.post_json::<ConfigValue, ConfigValue>("/api/tenants", &req_val) {
                        Ok(res) => {
                            println!("Tenant quotas updated: {}", json_codec::to_string(&res))
                        }
                        Err(_) => {
                            let mut client =
                                SimpleClient::connect(&server, &token, tenant.as_deref())?;
                            let resp = client
                                .request(StandardOpcode::Admin, json_codec::to_vec(&req_val))?;
                            println!(
                                "Tenant quotas updated: {}",
                                String::from_utf8_lossy(&resp.payload)
                            );
                        }
                    }
                }
                "set-acl" | "set_acl" => {
                    let tenant_name = args.positional(1).unwrap_or("default");
                    let role = args.positional(2).unwrap_or("guest");
                    let permissions: Vec<String> = if args.positionals.len() > 3 {
                        args.positionals[3..].to_vec()
                    } else {
                        vec!["consume".to_string()]
                    };
                    let pattern = args.get_flag(&["pattern"]).unwrap_or("*");

                    let req_val = json!({
                        "action": "set_acl",
                        "tenant_id": tenant_name,
                        "role": role,
                        "permissions": permissions,
                        "pattern": pattern
                    });
                    match cp.post_json::<ConfigValue, ConfigValue>("/api/roles", &req_val) {
                        Ok(res) => println!("Tenant ACL updated: {}", json_codec::to_string(&res)),
                        Err(_) => {
                            let mut client =
                                SimpleClient::connect(&server, &token, tenant.as_deref())?;
                            let resp = client
                                .request(StandardOpcode::Admin, json_codec::to_vec(&req_val))?;
                            println!(
                                "Tenant ACL updated: {}",
                                String::from_utf8_lossy(&resp.payload)
                            );
                        }
                    }
                }
                "delete-acl" | "delete_acl" => {
                    let tenant_name = args.positional(1).unwrap_or("default");
                    let req_val = json!({
                        "action": "delete_tenant_acl",
                        "tenant_id": tenant_name
                    });
                    match cp
                        .delete_json_with_body::<ConfigValue, ConfigValue>("/api/roles", &req_val)
                    {
                        Ok(res) => println!("Tenant ACL deleted: {}", json_codec::to_string(&res)),
                        Err(_) => {
                            let mut client =
                                SimpleClient::connect(&server, &token, tenant.as_deref())?;
                            let resp = client
                                .request(StandardOpcode::Admin, json_codec::to_vec(&req_val))?;
                            println!(
                                "Tenant ACL deleted: {}",
                                String::from_utf8_lossy(&resp.payload)
                            );
                        }
                    }
                }
                other => {
                    eprintln!("Unknown tenant action: {other}");
                }
            }
            return Ok(());
        }

        "apikey" | "api-key" => {
            let action = args.positional(0).unwrap_or("list");
            match action {
                "list" => {
                    let v: ConfigValue = cp.get_json("/api/apikeys")?;
                    print_value_with_format("API Keys", &v, out_fmt);
                }
                "create" => {
                    let name = args
                        .positional(1)
                        .or_else(|| args.get_flag(&["name"]))
                        .ok_or("Usage: axon apikey create <name> [--tenant <t>] [--role <r>] [--permissions p1,p2]")?;
                    let target_tenant = tenant.clone().unwrap_or_else(|| "default".to_string());
                    let role = args.get_flag(&["role"]).unwrap_or("readonly");
                    let permissions: Vec<String> = args
                        .get_flag(&["permissions", "perms"])
                        .map(|s| {
                            s.split(',')
                                .map(|p| p.trim().to_string())
                                .filter(|p| !p.is_empty())
                                .collect()
                        })
                        .unwrap_or_default();

                    let req_val = json!({
                        "action": "create_api_key",
                        "name": name,
                        "tenant_id": target_tenant,
                        "role": role,
                        "permissions": permissions
                    });
                    let v: ConfigValue = match cp.post_json("/api/apikeys", &req_val) {
                        Ok(res) => res,
                        Err(_) => {
                            let mut client =
                                SimpleClient::connect(&server, &token, tenant.as_deref())?;
                            let resp = client
                                .request(StandardOpcode::Admin, json_codec::to_vec(&req_val))?;
                            json_codec::from_slice(&resp.payload)?
                        }
                    };
                    print_value_with_format("Created API Key", &v, out_fmt);
                }
                "revoke" | "delete" | "remove" => {
                    let id_or_name = args
                        .positional(1)
                        .or_else(|| args.get_flag(&["id", "name"]))
                        .ok_or("Usage: axon apikey revoke <id_or_name>")?;
                    let mut req_val = json!({
                        "action": "revoke_api_key",
                        "id_or_name": id_or_name
                    });
                    if let Some(ref t) = tenant {
                        req_val["tenant_id"] = ConfigValue::String(t.clone());
                    }
                    match cp
                        .delete_json_with_body::<ConfigValue, ConfigValue>("/api/apikeys", &req_val)
                    {
                        Ok(res) => println!("API key revoked: {}", json_codec::to_string(&res)),
                        Err(_) => {
                            let mut client =
                                SimpleClient::connect(&server, &token, tenant.as_deref())?;
                            let resp = client
                                .request(StandardOpcode::Admin, json_codec::to_vec(&req_val))?;
                            println!(
                                "API key revoked: {}",
                                String::from_utf8_lossy(&resp.payload)
                            );
                        }
                    }
                }
                other => {
                    eprintln!("Unknown apikey action: {other}. Expected: list, create, revoke");
                }
            }
            return Ok(());
        }

        "user" | "users" => {
            let action = args.positional(0).unwrap_or("list");
            match action {
                "list" => {
                    let v: ConfigValue = cp.get_json("/api/users")?;
                    print_value_with_format("Users", &v, out_fmt);
                }
                "create" => {
                    let name = args
                        .positional(1)
                        .or_else(|| args.get_flag(&["name", "username"]))
                        .ok_or("Usage: axon user create <username> <password> [--tenant <t>] [--role <r>] [--permissions p1,p2]")?;
                    let password = args
                        .positional(2)
                        .or_else(|| args.get_flag(&["password"]))
                        .ok_or("Usage: axon user create <username> <password> [--tenant <t>] [--role <r>] [--permissions p1,p2]")?;
                    let target_tenant = tenant.clone().unwrap_or_else(|| "default".to_string());
                    let role = args.get_flag(&["role"]).unwrap_or("readonly");
                    let permissions: Vec<String> = args
                        .get_flag(&["permissions", "perms"])
                        .map(|s| {
                            s.split(',')
                                .map(|p| p.trim().to_string())
                                .filter(|p| !p.is_empty())
                                .collect()
                        })
                        .unwrap_or_default();

                    let req_val = json!({
                        "action": "create_user",
                        "name": name,
                        "password": password,
                        "tenant_id": target_tenant,
                        "role": role,
                        "permissions": permissions
                    });
                    match cp.post_json::<ConfigValue, ConfigValue>("/api/users", &req_val) {
                        Ok(res) => println!("User created: {}", json_codec::to_string(&res)),
                        Err(_) => {
                            let mut client =
                                SimpleClient::connect(&server, &token, tenant.as_deref())?;
                            let resp = client
                                .request(StandardOpcode::Admin, json_codec::to_vec(&req_val))?;
                            println!("User created: {}", String::from_utf8_lossy(&resp.payload));
                        }
                    }
                }
                "remove" | "delete" => {
                    let name = args
                        .positional(1)
                        .or_else(|| args.get_flag(&["name", "username"]))
                        .ok_or("Usage: axon user remove <username>")?;
                    let mut req_val = json!({
                        "action": "remove_user",
                        "name": name
                    });
                    if let Some(ref t) = tenant {
                        req_val["tenant_id"] = ConfigValue::String(t.clone());
                    }
                    match cp
                        .delete_json_with_body::<ConfigValue, ConfigValue>("/api/users", &req_val)
                    {
                        Ok(res) => println!("User removed: {}", json_codec::to_string(&res)),
                        Err(_) => {
                            let mut client =
                                SimpleClient::connect(&server, &token, tenant.as_deref())?;
                            let resp = client
                                .request(StandardOpcode::Admin, json_codec::to_vec(&req_val))?;
                            println!("User removed: {}", String::from_utf8_lossy(&resp.payload));
                        }
                    }
                }
                other => {
                    eprintln!("Unknown user action: {other}. Expected: list, create, remove");
                }
            }
            return Ok(());
        }

        _ => {}
    }

    let mut client = SimpleClient::connect(&server, &token, tenant.as_deref())?;

    match cmd {
        "install" | "service" | "backup" | "backups" | "restore" | "uninstall" | "health"
        | "metrics" | "drain" | "status" | "queue" | "tenant" | "apikey" | "api-key" | "user"
        | "users" => unreachable!(),

        "pubsub" => {
            let action = args.positional(0).unwrap_or("pub");
            match action {
                "pub" => {
                    let queue = args.positional(1).unwrap_or("default");
                    let topic = args.positional(2).unwrap_or("events");
                    let payload = args.positional(3).unwrap_or("");
                    let retain = args.get_bool("retain");

                    let req = json_codec::to_vec(&json!({
                        "queue": queue,
                        "topic": topic,
                        "payload": payload,
                        "retain": retain
                    }));
                    let resp = client.request(StandardOpcode::Publish, req)?;
                    println!("Published: {}", String::from_utf8_lossy(&resp.payload));
                }
                "sub" => {
                    let queue = args.positional(1).unwrap_or("default");
                    let pattern = args.positional(2).unwrap_or("#");
                    let count = args.get_usize("count").unwrap_or(5);

                    let req = json_codec::to_vec(&json!({
                        "queue": queue,
                        "pattern": pattern
                    }));
                    let _ = client.request(StandardOpcode::Subscribe, req)?;
                    println!(
                        "Subscribed to {}:{}, waiting for messages...",
                        queue, pattern
                    );

                    let mut received = 0;
                    while received < count {
                        let f = client.read_frame()?;
                        if f.opcode == StandardOpcode::Deliver {
                            received += 1;
                            println!(
                                "[Message #{}] Payload: {}",
                                received,
                                String::from_utf8_lossy(&f.payload)
                            );
                        }
                    }
                }
                other => eprintln!("Unknown pubsub action: {other}. Expected: pub, sub"),
            }
        }

        "work-queue" | "work_queue" | "workqueue" => {
            let action = args.positional(0).unwrap_or("pub");
            match action {
                "pub" => {
                    let queue = args.positional(1).unwrap_or("jobs");
                    let payload = args.positional(2).unwrap_or("");
                    let delay_ms = args
                        .get_u64("delay-ms")
                        .or_else(|| args.get_u64("delay_ms"));
                    let job_id = args.get_flag_string(&["job-id", "job_id"]);
                    let priority = args.get_u64("priority").map(|p| p as u8);
                    let repeat_every_ms = args
                        .get_u64("repeat-every-ms")
                        .or_else(|| args.get_u64("repeat_every_ms"));
                    let depends_on: Vec<String> = args
                        .get_flag(&["depends-on", "depends_on"])
                        .map(|s| {
                            s.split(',')
                                .map(|x| x.trim().to_string())
                                .filter(|x| !x.is_empty())
                                .collect()
                        })
                        .unwrap_or_default();

                    let mut map = json!({
                        "queue": queue,
                        "payload": payload
                    });
                    if let Some(d) = delay_ms {
                        map["delay_ms"] = ConfigValue::Integer(d as i64);
                    }
                    if let Some(jid) = job_id {
                        map["job_id"] = ConfigValue::String(jid);
                    }
                    if let Some(pri) = priority {
                        map["priority"] = ConfigValue::Integer(pri as i64);
                    }
                    if let Some(every) = repeat_every_ms {
                        map["repeat_every_ms"] = ConfigValue::Integer(every as i64);
                    }
                    if !depends_on.is_empty() {
                        map["depends_on"] = ConfigValue::Array(
                            depends_on.into_iter().map(ConfigValue::String).collect(),
                        );
                    }

                    let req = json_codec::to_vec(&map);
                    let resp = client.request(StandardOpcode::Publish, req)?;
                    println!("Task enqueued: {}", String::from_utf8_lossy(&resp.payload));
                }
                "claim" => {
                    let queue = args.positional(1).unwrap_or("jobs");
                    let auto_ack = args.get_bool_flag(&["auto-ack", "auto_ack"]);
                    let nack_backoff_ms = args
                        .get_u64("nack-backoff-ms")
                        .or_else(|| args.get_u64("nack_backoff_ms"));

                    let req = json_codec::to_vec(&json!({
                        "queue": queue,
                        "pattern": ""
                    }));
                    let _ = client.request(StandardOpcode::Subscribe, req)?;

                    println!("Waiting to claim a task from {}...", queue);
                    match client.read_frame_timeout(Duration::from_secs(3)) {
                        Ok(f) if f.opcode == StandardOpcode::Deliver && f.payload.len() >= 10 => {
                            let q_len = u16::from_be_bytes([f.payload[0], f.payload[1]]) as usize;
                            let m_start = 2 + q_len;
                            if f.payload.len() >= m_start + 8 {
                                let msg_id = u64::from_be_bytes(
                                    f.payload[m_start..m_start + 8].try_into().unwrap(),
                                );
                                let body = &f.payload[m_start + 8..];
                                println!(
                                    "Claimed Job #{}: {}",
                                    msg_id,
                                    String::from_utf8_lossy(body)
                                );

                                if auto_ack {
                                    let ack_req = json_codec::to_vec(&json!({
                                        "queue": queue,
                                        "message_id": msg_id as i64
                                    }));
                                    let _ = client.request(StandardOpcode::Ack, ack_req)?;
                                    println!("ACKed Job #{}", msg_id);
                                } else if let Some(backoff) = nack_backoff_ms {
                                    let nack_req = json_codec::to_vec(&json!({
                                        "queue": queue,
                                        "message_id": msg_id as i64,
                                        "backoff_ms": backoff as i64
                                    }));
                                    let _ = client.request(StandardOpcode::Nack, nack_req)?;
                                    println!("NACKed Job #{} with backoff {}ms", msg_id, backoff);
                                }
                            }
                        }
                        _ => {
                            println!("No task claimed (queue empty or lease unavailable).");
                        }
                    }
                }
                other => eprintln!("Unknown work-queue action: {other}"),
            }
        }

        "stream" => {
            let action = args.positional(0).unwrap_or("append");
            match action {
                "append" => {
                    let queue = args.positional(1).unwrap_or("stream");
                    let payload = args.positional(2).unwrap_or("");
                    let key = args.get_flag_string(&["key"]);

                    let mut req_val = json!({
                        "queue": queue,
                        "payload": payload
                    });
                    if let Some(k) = key {
                        req_val["key"] = ConfigValue::String(k);
                    }
                    let resp =
                        client.request(StandardOpcode::Publish, json_codec::to_vec(&req_val))?;
                    println!(
                        "Appended to stream: {}",
                        String::from_utf8_lossy(&resp.payload)
                    );
                }
                "fetch" => {
                    let queue = args.positional(1).unwrap_or("stream");
                    let group = args.positional(2).unwrap_or("default");
                    let limit = args.get_usize("limit").unwrap_or(10);
                    let start_offset = args
                        .get_u64("start-offset")
                        .or_else(|| args.get_u64("start_offset"))
                        .unwrap_or(0);

                    let req = json_codec::to_vec(&json!({
                        "queue": queue,
                        "group_id": group,
                        "offset": start_offset as i64,
                        "max_count": limit as i64
                    }));
                    let resp = client.request(StandardOpcode::FetchOffset, req)?;
                    if let Ok(v) = json_codec::from_slice::<ConfigValue>(&resp.payload) {
                        print_value_with_format("Stream Records", &v, out_fmt);
                    } else {
                        println!("Stream Records: {}", String::from_utf8_lossy(&resp.payload));
                    }
                }
                "commit" => {
                    let queue = args.positional(1).unwrap_or("stream");
                    let group = args.positional(2).unwrap_or("default");
                    let offset: u64 = args.positional(3).and_then(|s| s.parse().ok()).unwrap_or(0);

                    let req = json_codec::to_vec(&json!({
                        "queue": queue,
                        "group_id": group,
                        "offset": offset as i64
                    }));
                    let resp = client.request(StandardOpcode::CommitOffset, req)?;
                    println!(
                        "Committed offset: {}",
                        String::from_utf8_lossy(&resp.payload)
                    );
                }
                other => eprintln!("Unknown stream action: {other}"),
            }
        }

        "dlq" => {
            let action = args.positional(0).unwrap_or("inspect");
            match action {
                "inspect" => {
                    let queue = args.positional(1).unwrap_or("dlq");
                    let req = json_codec::to_vec(&json!({
                        "queue": queue,
                        "pattern": ""
                    }));
                    let _ = client.request(StandardOpcode::Subscribe, req)?;
                    println!("Inspecting DLQ {}...", queue);
                    match client.read_frame_timeout(Duration::from_millis(500)) {
                        Ok(f) if f.opcode == StandardOpcode::Deliver => {
                            println!("DLQ Entry: {}", String::from_utf8_lossy(&f.payload));
                        }
                        _ => {
                            println!("DLQ is clear (no dead letters waiting).");
                        }
                    }
                }
                "replay" => {
                    let dlq_queue = args.positional(1).unwrap_or("dlq");
                    let target_queue = args.positional(2).unwrap_or("jobs");
                    let body = json!({
                        "dlq_name": dlq_queue,
                        "target_queue": target_queue
                    });
                    if let Ok(res) =
                        cp.post_json::<ConfigValue, ConfigValue>("/admin/dlq/replay", &body)
                    {
                        println!("DLQ replay: {}", json_codec::to_string(&res));
                    } else {
                        println!(
                            "Replaying messages from {} to {}...",
                            dlq_queue, target_queue
                        );
                        let sub_req = json_codec::to_vec(&json!({
                            "queue": dlq_queue,
                            "pattern": ""
                        }));
                        let _ = client.request(StandardOpcode::Subscribe, sub_req)?;

                        let mut replayed = 0;
                        while let Ok(f) = client.read_frame_timeout(Duration::from_millis(800)) {
                            if f.opcode == StandardOpcode::Deliver && f.payload.len() >= 10 {
                                let q_len =
                                    u16::from_be_bytes([f.payload[0], f.payload[1]]) as usize;
                                let m_start = 2 + q_len;
                                if f.payload.len() >= m_start + 8 {
                                    let msg_id = u64::from_be_bytes(
                                        f.payload[m_start..m_start + 8].try_into().unwrap(),
                                    );
                                    let msg_body = &f.payload[m_start + 8..];

                                    let pub_req = json_codec::to_vec(&json!({
                                        "queue": target_queue,
                                        "payload": String::from_utf8_lossy(msg_body).to_string()
                                    }));
                                    let _ = client.request(StandardOpcode::Publish, pub_req)?;

                                    let ack_req = json_codec::to_vec(&json!({
                                        "queue": dlq_queue,
                                        "message_id": msg_id as i64
                                    }));
                                    let _ = client.request(StandardOpcode::Ack, ack_req)?;
                                    replayed += 1;
                                }
                            } else {
                                break;
                            }
                        }
                        println!(
                            "Successfully replayed {} messages from {} to {}",
                            replayed, dlq_queue, target_queue
                        );
                    }
                }
                "purge" => {
                    let dlq_queue = args.positional(1).unwrap_or("dlq");
                    let body = json!({ "name": dlq_queue });
                    match cp.post_json::<ConfigValue, ConfigValue>("/admin/dlq/purge", &body) {
                        Ok(res) => println!("DLQ purged: {}", json_codec::to_string(&res)),
                        Err(_) => {
                            let req = json_codec::to_vec(&json!({
                                "action": "purge_queue",
                                "name": dlq_queue
                            }));
                            let resp = client.request(StandardOpcode::Admin, req)?;
                            println!("DLQ purged: {}", String::from_utf8_lossy(&resp.payload));
                        }
                    }
                }
                other => eprintln!("Unknown dlq action: {other}. Expected: inspect, replay, purge"),
            }
        }

        "bench" => {
            let queue = args.get_flag(&["queue"]).unwrap_or("bench.stream");
            let count = args.get_usize("count").unwrap_or(5000);
            let size = args.get_usize("size").unwrap_or(256);

            if out_fmt == OutputFormat::Table {
                let mut header_kv = KeyValueList::new();
                header_kv.add("Target Server", server.clone());
                header_kv.add("Target Queue", queue);
                header_kv.add("Message Count", count.to_string());
                header_kv.add("Payload Size", format!("{} bytes", size));
                print_kv_section("Axon Performance & Throughput Benchmark", &header_kv);
                println!();
            }

            let create_payload = json_codec::to_vec(&json!({
                "action": "create_queue",
                "name": queue,
                "queue_type": "multi_consumer",
                "max_messages": (count * 2) as i64
            }));
            let _ = client.request(StandardOpcode::Admin, create_payload);

            let payload_str = "x".repeat(size);
            let start = std::time::Instant::now();

            for i in 1..=count {
                let pub_json = json_codec::to_vec(&json!({
                    "queue": queue,
                    "payload": payload_str.clone()
                }));
                let _ = client.request(StandardOpcode::Publish, pub_json)?;
                if out_fmt == OutputFormat::Table && (i % 1000 == 0 || i == count) {
                    print!("\r--> Progress: {} / {} messages...", i, count);
                    let _ = std::io::stdout().flush();
                }
            }

            let elapsed = start.elapsed();
            let total_secs = elapsed.as_secs_f64();
            let msgs_per_sec = count as f64 / total_secs;
            let mb_per_sec = (count * size) as f64 / (total_secs * 1_048_576.0);
            let avg_latency_ms = (total_secs / count as f64) * 1000.0;

            if out_fmt != OutputFormat::Table {
                let mut m = BTreeMap::new();
                m.insert(
                    "total_messages".to_string(),
                    ConfigValue::Integer(count as i64),
                );
                m.insert("elapsed_secs".to_string(), ConfigValue::Float(total_secs));
                m.insert("msgs_per_sec".to_string(), ConfigValue::Float(msgs_per_sec));
                m.insert("mb_per_sec".to_string(), ConfigValue::Float(mb_per_sec));
                m.insert(
                    "avg_latency_ms".to_string(),
                    ConfigValue::Float(avg_latency_ms),
                );
                m.insert(
                    "status".to_string(),
                    ConfigValue::String("SUCCESS".to_string()),
                );
                print_config_value_formatted(&ConfigValue::Object(m), out_fmt, Some("status"));
            } else {
                println!();
                println!();
                let mut res_kv = KeyValueList::new();
                res_kv.add("Total Messages", count.to_string());
                res_kv.add("Total Elapsed Time", format!("{:.3}s", total_secs));
                res_kv.add("Throughput", format!("{:.0} msgs/sec", msgs_per_sec));
                res_kv.add("Bandwidth", format!("{:.2} MB/sec", mb_per_sec));
                res_kv.add("Avg Latency", format!("{:.3} ms/msg", avg_latency_ms));
                res_kv.add("Status", "SUCCESS");
                print_kv_section("Benchmark Results", &res_kv);
            }
        }

        unknown => {
            eprintln!("Unknown command: '{unknown}'. Run 'axon --help' for usage.");
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_axon_cli_app_help_and_completions() {
        let app = build_cli_app();
        let general = app.render_general_help();
        assert!(general.contains("Axon CLI"));
        assert!(general.contains("Lifecycle & System Commands:"));
        assert!(general.contains("Broker & Messaging Commands:"));
        assert!(general.contains("completions"));
        assert!(general.contains("Launch interactive terminal UI (TUI)"));

        let sub = app
            .render_subcommand_help("work-queue")
            .expect("work-queue help");
        assert!(sub.contains("--delay-ms"));
        assert!(sub.contains("--auto-ack"));

        let zsh = app.generate_completions(webergency_stack_core::cli::Shell::Zsh);
        assert!(zsh.contains("#compdef axon"));
    }
}
