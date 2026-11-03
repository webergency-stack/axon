use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerConfig {
    pub node_id: u64,
    #[serde(default = "default_data_dir")]
    pub data_dir: String,
    pub cluster: ClusterConfig,
    pub connectors: ConnectorsConfig,
    #[serde(default)]
    pub auth: AuthConfig,
    #[serde(default)]
    pub acls: Vec<AclConfig>,
    #[serde(default)]
    pub queues: Vec<QueueConfigEntry>,
    #[serde(default)]
    pub tenants: Vec<TenantEntryConfig>,
}

fn default_data_dir() -> String {
    "./data".to_string()
}

pub const DEFAULT_CLUSTER_SHARDS: usize = 360;

fn default_cluster_shards() -> usize {
    DEFAULT_CLUSTER_SHARDS
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterConfig {
    pub secret: String,
    #[serde(default)]
    pub peers: Vec<PeerConfig>,
    pub listen_addr: String,
    #[serde(default = "default_cluster_shards")]
    pub shards: usize,
}

impl Default for ClusterConfig {
    fn default() -> Self {
        Self {
            secret: String::new(),
            peers: Vec::new(),
            listen_addr: String::new(),
            shards: DEFAULT_CLUSTER_SHARDS,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerConfig {
    pub node_id: u64,
    pub addr: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ConnectorsConfig {
    pub high_throughput: Option<HighThroughputConfig>,
    pub low_bandwidth: Option<LowBandwidthConfig>,
    pub websocket: Option<WebSocketConfig>,
    pub http: Option<HttpMetricsConfig>,
    #[serde(default)]
    pub tls: Option<TlsConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HttpMetricsConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_http_listen_addr")]
    pub listen_addr: String,
}

fn default_http_listen_addr() -> String {
    "127.0.0.1:8886".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct TlsConfig {
    #[serde(default)]
    pub enabled: bool,
    pub cert_path: String,
    pub key_path: String,
    pub ca_cert_path: Option<String>,
    #[serde(default)]
    pub require_client_cert: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebSocketConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_ws_listen_addr")]
    pub listen_addr: String,
    #[serde(default = "default_lb_max_frame")]
    pub max_frame_size: usize,
    #[serde(default)]
    pub tls: Option<TlsConfig>,
}

fn default_ws_listen_addr() -> String {
    "127.0.0.1:8885".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HighThroughputConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    pub listen_addr: String,
    #[serde(default = "default_ht_max_frame")]
    pub max_frame_size: usize,
    #[serde(default = "default_true")]
    pub batch_enabled: bool,
    #[serde(default = "default_true")]
    pub pipelining_enabled: bool,
    #[serde(default = "default_auth_timeout")]
    pub auth_timeout_ms: u64,
    #[serde(default)]
    pub tls: Option<TlsConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LowBandwidthConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    pub listen_addr: String,
    #[serde(default = "default_lb_max_frame")]
    pub max_frame_size: usize,
    #[serde(default = "default_true")]
    pub tcp_nodelay: bool,
    #[serde(default = "default_heartbeat_interval")]
    pub heartbeat_interval_ms: u64,
    #[serde(default = "default_heartbeat_timeout")]
    pub heartbeat_timeout_ms: u64,
    #[serde(default = "default_grace_period")]
    pub default_grace_period_ms: u64,
    #[serde(default = "default_auth_timeout")]
    pub auth_timeout_ms: u64,
    #[serde(default)]
    pub tls: Option<TlsConfig>,
}

fn default_true() -> bool {
    true
}

fn default_ht_max_frame() -> usize {
    1024 * 1024
}

fn default_lb_max_frame() -> usize {
    65536
}

fn default_heartbeat_interval() -> u64 {
    5000
}

fn default_heartbeat_timeout() -> u64 {
    15000
}

fn default_grace_period() -> u64 {
    60000
}

fn default_auth_timeout() -> u64 {
    5000
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct AuthConfig {
    #[serde(default)]
    pub providers: Vec<AuthProviderConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthProviderConfig {
    #[serde(rename = "type")]
    pub provider_type: String,
    pub tokens: Option<Vec<TokenEntryConfig>>,
    pub algorithm: Option<String>,
    pub secret: Option<String>,
    pub issuer: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TokenEntryConfig {
    pub token: String,
    pub role: String,
    pub subject: String,
    #[serde(default)]
    pub tenant_id: Option<String>,
    #[serde(default)]
    pub roles: Option<Vec<String>>,
}

impl TokenEntryConfig {
    pub fn new(
        token: impl Into<String>,
        role: impl Into<String>,
        subject: impl Into<String>,
    ) -> Self {
        Self {
            token: token.into(),
            role: role.into(),
            subject: subject.into(),
            tenant_id: None,
            roles: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AclConfig {
    #[serde(default)]
    pub tenant_id: Option<String>,
    pub role: String,
    pub permissions: Vec<String>,
    pub pattern: String,
}

impl AclConfig {
    pub fn new(
        role: impl Into<String>,
        permissions: Vec<String>,
        pattern: impl Into<String>,
    ) -> Self {
        Self {
            tenant_id: None,
            role: role.into(),
            permissions,
            pattern: pattern.into(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TenantEntryConfig {
    pub name: String,
    #[serde(default)]
    pub max_queues: Option<usize>,
    #[serde(default)]
    pub max_storage_bytes: Option<usize>,
    #[serde(default)]
    pub max_publish_rate_bytes_per_sec: Option<u64>,
    #[serde(default)]
    pub max_connections: Option<usize>,
    #[serde(default)]
    pub max_inflight_leases: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueueConfigEntry {
    pub name: String,
    pub queue_type: String,
    #[serde(default = "default_storage_tier")]
    pub storage_tier: String,
    #[serde(default = "default_max_messages")]
    pub max_messages: usize,
    #[serde(default = "default_max_bytes")]
    pub max_bytes: usize,
    #[serde(default = "default_overflow_policy")]
    pub overflow_policy: String,
    pub lease_timeout_ms: Option<u64>,
    pub max_retries: Option<u32>,
    pub dlq: Option<String>,
    pub retention_hours: Option<u64>,
    pub ack_mode: Option<String>,
}

fn default_storage_tier() -> String {
    "memory".to_string()
}

fn default_max_messages() -> usize {
    50000
}

fn default_max_bytes() -> usize {
    64 * 1024 * 1024
}

fn default_overflow_policy() -> String {
    "reject-publish".to_string()
}

impl ServerConfig {
    pub fn from_file<P: AsRef<Path>>(path: P) -> Result<Self, Box<dyn std::error::Error>> {
        let content = std::fs::read_to_string(path)?;
        let config: Self = toml::from_str(&content)?;
        Ok(config)
    }
}
