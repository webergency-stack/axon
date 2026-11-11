use std::collections::BTreeMap;
use std::path::Path;
use webergency_stack_core::codec::{ConfigValue, FromJson, ToJson};
use webergency_stack_core::error::CodecError;

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub node_id: u64,
    pub data_dir: String,
    pub cluster: ClusterConfig,
    pub connectors: ConnectorsConfig,
    pub auth: AuthConfig,
    pub acls: Vec<AclConfig>,
    pub queues: Vec<QueueConfigEntry>,
    pub tenants: Vec<TenantEntryConfig>,
    pub auto_migrate: bool,
}

fn default_data_dir() -> String {
    "./data".to_string()
}

pub const DEFAULT_CLUSTER_SHARDS: usize = 360;

fn default_cluster_shards() -> usize {
    DEFAULT_CLUSTER_SHARDS
}

#[derive(Debug, Clone)]
pub struct ClusterConfig {
    pub secret: String,
    pub peers: Vec<PeerConfig>,
    pub listen_addr: String,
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

#[derive(Debug, Clone)]
pub struct PeerConfig {
    pub node_id: u64,
    pub addr: String,
}

#[derive(Debug, Clone, Default)]
pub struct ConnectorsConfig {
    pub high_throughput: Option<HighThroughputConfig>,
    pub low_bandwidth: Option<LowBandwidthConfig>,
    pub websocket: Option<WebSocketConfig>,
    pub mqtt: Option<MqttConfig>,
    pub http: Option<HttpMetricsConfig>,
    pub tls: Option<TlsConfig>,
}

#[derive(Debug, Clone)]
pub struct MqttConfig {
    pub enabled: bool,
    pub listen_addr: String,
    pub default_queue: String,
    pub max_frame_size: usize,
    pub tls: Option<TlsConfig>,
}

fn default_mqtt_listen_addr() -> String {
    "127.0.0.1:1883".to_string()
}

fn default_mqtt_queue() -> String {
    "mqtt".to_string()
}

#[derive(Debug, Clone)]
pub struct HttpMetricsConfig {
    pub enabled: bool,
    pub listen_addr: String,
    pub admin_token: Option<String>,
    pub tls: Option<TlsConfig>,
}

fn default_http_listen_addr() -> String {
    "127.0.0.1:8886".to_string()
}

#[derive(Debug, Clone, Default)]
pub struct TlsConfig {
    pub enabled: bool,
    pub cert_path: String,
    pub key_path: String,
    pub ca_cert_path: Option<String>,
    pub require_client_cert: bool,
}

impl TlsConfig {
    pub fn build_acceptor(
        &self,
    ) -> Result<
        webergency_stack_core::net::tls::TlsAcceptor,
        Box<dyn std::error::Error + Send + Sync>,
    > {
        use std::io;
        use std::sync::Arc;
        use webergency_stack_core::net::tls::{TlsAcceptor, TlsServerConfig};
        use webergency_stack_core::security::crypto::x509::{
            RootCertStore, X509Certificate, parse_pkcs8_ed25519_pem,
        };

        let cert_pem = std::fs::read_to_string(&self.cert_path)?;
        let certs = X509Certificate::from_pem_bundle(&cert_pem)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        if certs.is_empty() {
            return Err("No certificates found in certificate file".into());
        }
        let cert_chain_der: Vec<Vec<u8>> = certs.into_iter().map(|c| c.raw_der).collect();

        let key_pem = std::fs::read_to_string(&self.key_path)?;
        let keypair = parse_pkcs8_ed25519_pem(&key_pem)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

        let mut server_config = TlsServerConfig::new(cert_chain_der, keypair);

        if self.require_client_cert {
            let ca_path = self
                .ca_cert_path
                .as_ref()
                .ok_or("require_client_cert is true but ca_cert_path is not provided")?;
            let ca_pem = std::fs::read_to_string(ca_path)?;
            let mut root_store = RootCertStore::new();
            root_store
                .add_pem_bundle(&ca_pem)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            server_config = server_config.with_client_auth(Arc::new(root_store), true);
        } else if let Some(ref ca_path) = self.ca_cert_path {
            let ca_pem = std::fs::read_to_string(ca_path)?;
            let mut root_store = RootCertStore::new();
            root_store
                .add_pem_bundle(&ca_pem)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            server_config = server_config.with_client_auth(Arc::new(root_store), false);
        }

        Ok(TlsAcceptor::new(server_config))
    }
}

#[derive(Debug, Clone)]
pub struct WebSocketConfig {
    pub enabled: bool,
    pub listen_addr: String,
    pub max_frame_size: usize,
    pub tls: Option<TlsConfig>,
}

fn default_ws_listen_addr() -> String {
    "127.0.0.1:8885".to_string()
}

#[derive(Debug, Clone)]
pub struct HighThroughputConfig {
    pub enabled: bool,
    pub listen_addr: String,
    pub max_frame_size: usize,
    pub batch_enabled: bool,
    pub pipelining_enabled: bool,
    pub auth_timeout_ms: u64,
    pub tls: Option<TlsConfig>,
}

#[derive(Debug, Clone)]
pub struct LowBandwidthConfig {
    pub enabled: bool,
    pub listen_addr: String,
    pub max_frame_size: usize,
    pub tcp_nodelay: bool,
    pub heartbeat_interval_ms: u64,
    pub heartbeat_timeout_ms: u64,
    pub default_grace_period_ms: u64,
    pub auth_timeout_ms: u64,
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

#[derive(Debug, Clone, Default)]
pub struct AuthConfig {
    pub providers: Vec<AuthProviderConfig>,
}

#[derive(Debug, Clone)]
pub struct AuthProviderConfig {
    pub provider_type: String,
    pub tokens: Option<Vec<TokenEntryConfig>>,
    pub algorithm: Option<String>,
    pub secret: Option<String>,
    pub issuer: Option<String>,
}

#[derive(Debug, Clone)]
pub struct TokenEntryConfig {
    pub token: String,
    pub role: String,
    pub subject: String,
    pub tenant_id: Option<String>,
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

#[derive(Debug, Clone)]
pub struct AclConfig {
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

#[derive(Debug, Clone)]
pub struct TenantEntryConfig {
    pub name: String,
    pub max_queues: Option<usize>,
    pub max_storage_bytes: Option<usize>,
    pub max_publish_rate_bytes_per_sec: Option<u64>,
    pub max_connections: Option<usize>,
    pub max_inflight_leases: Option<usize>,
}

#[derive(Debug, Clone)]
pub struct QueueConfigEntry {
    pub name: String,
    pub queue_type: String,
    pub storage_tier: String,
    pub max_messages: usize,
    pub max_bytes: usize,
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

impl ToJson for PeerConfig {
    fn to_json(&self) -> ConfigValue {
        let mut map = BTreeMap::new();
        map.insert("node_id".to_string(), self.node_id.to_json());
        map.insert("addr".to_string(), self.addr.to_json());
        ConfigValue::Object(map)
    }
}

impl FromJson for PeerConfig {
    fn from_json(val: &ConfigValue) -> Result<Self, CodecError> {
        let obj = val
            .as_object()
            .ok_or_else(|| CodecError::message("Expected object for PeerConfig"))?;
        Ok(Self {
            node_id: obj
                .get("node_id")
                .ok_or_else(|| CodecError::message("Missing node_id"))
                .and_then(u64::from_json)?,
            addr: obj
                .get("addr")
                .ok_or_else(|| CodecError::message("Missing addr"))
                .and_then(String::from_json)?,
        })
    }
}

impl ToJson for ClusterConfig {
    fn to_json(&self) -> ConfigValue {
        let mut map = BTreeMap::new();
        map.insert("secret".to_string(), self.secret.to_json());
        map.insert("peers".to_string(), self.peers.to_json());
        map.insert("listen_addr".to_string(), self.listen_addr.to_json());
        map.insert("shards".to_string(), self.shards.to_json());
        ConfigValue::Object(map)
    }
}

impl FromJson for ClusterConfig {
    fn from_json(val: &ConfigValue) -> Result<Self, CodecError> {
        let obj = val
            .as_object()
            .ok_or_else(|| CodecError::message("Expected object for ClusterConfig"))?;
        Ok(Self {
            secret: obj
                .get("secret")
                .ok_or_else(|| CodecError::message("Missing cluster.secret"))
                .and_then(String::from_json)?,
            peers: match obj.get("peers") {
                Some(v) if !v.is_null() => Vec::<PeerConfig>::from_json(v)?,
                _ => Vec::new(),
            },
            listen_addr: obj
                .get("listen_addr")
                .ok_or_else(|| CodecError::message("Missing cluster.listen_addr"))
                .and_then(String::from_json)?,
            shards: match obj.get("shards") {
                Some(v) if !v.is_null() => usize::from_json(v)?,
                _ => default_cluster_shards(),
            },
        })
    }
}

impl ToJson for TlsConfig {
    fn to_json(&self) -> ConfigValue {
        let mut map = BTreeMap::new();
        map.insert("enabled".to_string(), self.enabled.to_json());
        map.insert("cert_path".to_string(), self.cert_path.to_json());
        map.insert("key_path".to_string(), self.key_path.to_json());
        map.insert("ca_cert_path".to_string(), self.ca_cert_path.to_json());
        map.insert(
            "require_client_cert".to_string(),
            self.require_client_cert.to_json(),
        );
        ConfigValue::Object(map)
    }
}

impl FromJson for TlsConfig {
    fn from_json(val: &ConfigValue) -> Result<Self, CodecError> {
        let obj = val
            .as_object()
            .ok_or_else(|| CodecError::message("Expected object for TlsConfig"))?;
        Ok(Self {
            enabled: match obj.get("enabled") {
                Some(v) if !v.is_null() => bool::from_json(v)?,
                _ => false,
            },
            cert_path: match obj.get("cert_path") {
                Some(v) if !v.is_null() => String::from_json(v)?,
                _ => String::new(),
            },
            key_path: match obj.get("key_path") {
                Some(v) if !v.is_null() => String::from_json(v)?,
                _ => String::new(),
            },
            ca_cert_path: match obj.get("ca_cert_path") {
                Some(v) => Option::<String>::from_json(v)?,
                None => None,
            },
            require_client_cert: match obj.get("require_client_cert") {
                Some(v) if !v.is_null() => bool::from_json(v)?,
                _ => false,
            },
        })
    }
}

impl ToJson for MqttConfig {
    fn to_json(&self) -> ConfigValue {
        let mut map = BTreeMap::new();
        map.insert("enabled".to_string(), self.enabled.to_json());
        map.insert("listen_addr".to_string(), self.listen_addr.to_json());
        map.insert("default_queue".to_string(), self.default_queue.to_json());
        map.insert("max_frame_size".to_string(), self.max_frame_size.to_json());
        map.insert("tls".to_string(), self.tls.to_json());
        ConfigValue::Object(map)
    }
}

impl FromJson for MqttConfig {
    fn from_json(val: &ConfigValue) -> Result<Self, CodecError> {
        let obj = val
            .as_object()
            .ok_or_else(|| CodecError::message("Expected object for MqttConfig"))?;
        Ok(Self {
            enabled: match obj.get("enabled") {
                Some(v) if !v.is_null() => bool::from_json(v)?,
                _ => default_true(),
            },
            listen_addr: match obj.get("listen_addr") {
                Some(v) if !v.is_null() => String::from_json(v)?,
                _ => default_mqtt_listen_addr(),
            },
            default_queue: match obj.get("default_queue") {
                Some(v) if !v.is_null() => String::from_json(v)?,
                _ => default_mqtt_queue(),
            },
            max_frame_size: match obj.get("max_frame_size") {
                Some(v) if !v.is_null() => usize::from_json(v)?,
                _ => default_lb_max_frame(),
            },
            tls: match obj.get("tls") {
                Some(v) => Option::<TlsConfig>::from_json(v)?,
                None => None,
            },
        })
    }
}

impl ToJson for HttpMetricsConfig {
    fn to_json(&self) -> ConfigValue {
        let mut map = BTreeMap::new();
        map.insert("enabled".to_string(), self.enabled.to_json());
        map.insert("listen_addr".to_string(), self.listen_addr.to_json());
        map.insert("admin_token".to_string(), self.admin_token.to_json());
        map.insert("tls".to_string(), self.tls.to_json());
        ConfigValue::Object(map)
    }
}

impl FromJson for HttpMetricsConfig {
    fn from_json(val: &ConfigValue) -> Result<Self, CodecError> {
        let obj = val
            .as_object()
            .ok_or_else(|| CodecError::message("Expected object for HttpMetricsConfig"))?;
        Ok(Self {
            enabled: match obj.get("enabled") {
                Some(v) if !v.is_null() => bool::from_json(v)?,
                _ => default_true(),
            },
            listen_addr: match obj.get("listen_addr") {
                Some(v) if !v.is_null() => String::from_json(v)?,
                _ => default_http_listen_addr(),
            },
            admin_token: match obj.get("admin_token") {
                Some(v) => Option::<String>::from_json(v)?,
                None => None,
            },
            tls: match obj.get("tls") {
                Some(v) => Option::<TlsConfig>::from_json(v)?,
                None => None,
            },
        })
    }
}

impl ToJson for WebSocketConfig {
    fn to_json(&self) -> ConfigValue {
        let mut map = BTreeMap::new();
        map.insert("enabled".to_string(), self.enabled.to_json());
        map.insert("listen_addr".to_string(), self.listen_addr.to_json());
        map.insert("max_frame_size".to_string(), self.max_frame_size.to_json());
        map.insert("tls".to_string(), self.tls.to_json());
        ConfigValue::Object(map)
    }
}

impl FromJson for WebSocketConfig {
    fn from_json(val: &ConfigValue) -> Result<Self, CodecError> {
        let obj = val
            .as_object()
            .ok_or_else(|| CodecError::message("Expected object for WebSocketConfig"))?;
        Ok(Self {
            enabled: match obj.get("enabled") {
                Some(v) if !v.is_null() => bool::from_json(v)?,
                _ => default_true(),
            },
            listen_addr: match obj.get("listen_addr") {
                Some(v) if !v.is_null() => String::from_json(v)?,
                _ => default_ws_listen_addr(),
            },
            max_frame_size: match obj.get("max_frame_size") {
                Some(v) if !v.is_null() => usize::from_json(v)?,
                _ => default_lb_max_frame(),
            },
            tls: match obj.get("tls") {
                Some(v) => Option::<TlsConfig>::from_json(v)?,
                None => None,
            },
        })
    }
}

impl ToJson for HighThroughputConfig {
    fn to_json(&self) -> ConfigValue {
        let mut map = BTreeMap::new();
        map.insert("enabled".to_string(), self.enabled.to_json());
        map.insert("listen_addr".to_string(), self.listen_addr.to_json());
        map.insert("max_frame_size".to_string(), self.max_frame_size.to_json());
        map.insert("batch_enabled".to_string(), self.batch_enabled.to_json());
        map.insert(
            "pipelining_enabled".to_string(),
            self.pipelining_enabled.to_json(),
        );
        map.insert(
            "auth_timeout_ms".to_string(),
            self.auth_timeout_ms.to_json(),
        );
        map.insert("tls".to_string(), self.tls.to_json());
        ConfigValue::Object(map)
    }
}

impl FromJson for HighThroughputConfig {
    fn from_json(val: &ConfigValue) -> Result<Self, CodecError> {
        let obj = val
            .as_object()
            .ok_or_else(|| CodecError::message("Expected object for HighThroughputConfig"))?;
        Ok(Self {
            enabled: match obj.get("enabled") {
                Some(v) if !v.is_null() => bool::from_json(v)?,
                _ => default_true(),
            },
            listen_addr: obj
                .get("listen_addr")
                .ok_or_else(|| CodecError::message("Missing high_throughput.listen_addr"))
                .and_then(String::from_json)?,
            max_frame_size: match obj.get("max_frame_size") {
                Some(v) if !v.is_null() => usize::from_json(v)?,
                _ => default_ht_max_frame(),
            },
            batch_enabled: match obj.get("batch_enabled") {
                Some(v) if !v.is_null() => bool::from_json(v)?,
                _ => default_true(),
            },
            pipelining_enabled: match obj.get("pipelining_enabled") {
                Some(v) if !v.is_null() => bool::from_json(v)?,
                _ => default_true(),
            },
            auth_timeout_ms: match obj.get("auth_timeout_ms") {
                Some(v) if !v.is_null() => u64::from_json(v)?,
                _ => default_auth_timeout(),
            },
            tls: match obj.get("tls") {
                Some(v) => Option::<TlsConfig>::from_json(v)?,
                None => None,
            },
        })
    }
}

impl ToJson for LowBandwidthConfig {
    fn to_json(&self) -> ConfigValue {
        let mut map = BTreeMap::new();
        map.insert("enabled".to_string(), self.enabled.to_json());
        map.insert("listen_addr".to_string(), self.listen_addr.to_json());
        map.insert("max_frame_size".to_string(), self.max_frame_size.to_json());
        map.insert("tcp_nodelay".to_string(), self.tcp_nodelay.to_json());
        map.insert(
            "heartbeat_interval_ms".to_string(),
            self.heartbeat_interval_ms.to_json(),
        );
        map.insert(
            "heartbeat_timeout_ms".to_string(),
            self.heartbeat_timeout_ms.to_json(),
        );
        map.insert(
            "default_grace_period_ms".to_string(),
            self.default_grace_period_ms.to_json(),
        );
        map.insert(
            "auth_timeout_ms".to_string(),
            self.auth_timeout_ms.to_json(),
        );
        map.insert("tls".to_string(), self.tls.to_json());
        ConfigValue::Object(map)
    }
}

impl FromJson for LowBandwidthConfig {
    fn from_json(val: &ConfigValue) -> Result<Self, CodecError> {
        let obj = val
            .as_object()
            .ok_or_else(|| CodecError::message("Expected object for LowBandwidthConfig"))?;
        Ok(Self {
            enabled: match obj.get("enabled") {
                Some(v) if !v.is_null() => bool::from_json(v)?,
                _ => default_true(),
            },
            listen_addr: obj
                .get("listen_addr")
                .ok_or_else(|| CodecError::message("Missing low_bandwidth.listen_addr"))
                .and_then(String::from_json)?,
            max_frame_size: match obj.get("max_frame_size") {
                Some(v) if !v.is_null() => usize::from_json(v)?,
                _ => default_lb_max_frame(),
            },
            tcp_nodelay: match obj.get("tcp_nodelay") {
                Some(v) if !v.is_null() => bool::from_json(v)?,
                _ => default_true(),
            },
            heartbeat_interval_ms: match obj.get("heartbeat_interval_ms") {
                Some(v) if !v.is_null() => u64::from_json(v)?,
                _ => default_heartbeat_interval(),
            },
            heartbeat_timeout_ms: match obj.get("heartbeat_timeout_ms") {
                Some(v) if !v.is_null() => u64::from_json(v)?,
                _ => default_heartbeat_timeout(),
            },
            default_grace_period_ms: match obj.get("default_grace_period_ms") {
                Some(v) if !v.is_null() => u64::from_json(v)?,
                _ => default_grace_period(),
            },
            auth_timeout_ms: match obj.get("auth_timeout_ms") {
                Some(v) if !v.is_null() => u64::from_json(v)?,
                _ => default_auth_timeout(),
            },
            tls: match obj.get("tls") {
                Some(v) => Option::<TlsConfig>::from_json(v)?,
                None => None,
            },
        })
    }
}

impl ToJson for ConnectorsConfig {
    fn to_json(&self) -> ConfigValue {
        let mut map = BTreeMap::new();
        map.insert(
            "high_throughput".to_string(),
            self.high_throughput.to_json(),
        );
        map.insert("low_bandwidth".to_string(), self.low_bandwidth.to_json());
        map.insert("websocket".to_string(), self.websocket.to_json());
        map.insert("mqtt".to_string(), self.mqtt.to_json());
        map.insert("http".to_string(), self.http.to_json());
        map.insert("tls".to_string(), self.tls.to_json());
        ConfigValue::Object(map)
    }
}

impl FromJson for ConnectorsConfig {
    fn from_json(val: &ConfigValue) -> Result<Self, CodecError> {
        let obj = val
            .as_object()
            .ok_or_else(|| CodecError::message("Expected object for ConnectorsConfig"))?;
        Ok(Self {
            high_throughput: match obj.get("high_throughput") {
                Some(v) => Option::<HighThroughputConfig>::from_json(v)?,
                None => None,
            },
            low_bandwidth: match obj.get("low_bandwidth") {
                Some(v) => Option::<LowBandwidthConfig>::from_json(v)?,
                None => None,
            },
            websocket: match obj.get("websocket") {
                Some(v) => Option::<WebSocketConfig>::from_json(v)?,
                None => None,
            },
            mqtt: match obj.get("mqtt") {
                Some(v) => Option::<MqttConfig>::from_json(v)?,
                None => None,
            },
            http: match obj.get("http") {
                Some(v) => Option::<HttpMetricsConfig>::from_json(v)?,
                None => None,
            },
            tls: match obj.get("tls") {
                Some(v) => Option::<TlsConfig>::from_json(v)?,
                None => None,
            },
        })
    }
}

impl ToJson for TokenEntryConfig {
    fn to_json(&self) -> ConfigValue {
        let mut map = BTreeMap::new();
        map.insert("token".to_string(), self.token.to_json());
        map.insert("role".to_string(), self.role.to_json());
        map.insert("subject".to_string(), self.subject.to_json());
        map.insert("tenant_id".to_string(), self.tenant_id.to_json());
        map.insert("roles".to_string(), self.roles.to_json());
        ConfigValue::Object(map)
    }
}

impl FromJson for TokenEntryConfig {
    fn from_json(val: &ConfigValue) -> Result<Self, CodecError> {
        let obj = val
            .as_object()
            .ok_or_else(|| CodecError::message("Expected object for TokenEntryConfig"))?;
        Ok(Self {
            token: obj
                .get("token")
                .ok_or_else(|| CodecError::message("Missing token"))
                .and_then(String::from_json)?,
            role: obj
                .get("role")
                .ok_or_else(|| CodecError::message("Missing role"))
                .and_then(String::from_json)?,
            subject: obj
                .get("subject")
                .ok_or_else(|| CodecError::message("Missing subject"))
                .and_then(String::from_json)?,
            tenant_id: match obj.get("tenant_id") {
                Some(v) => Option::<String>::from_json(v)?,
                None => None,
            },
            roles: match obj.get("roles") {
                Some(v) => Option::<Vec<String>>::from_json(v)?,
                None => None,
            },
        })
    }
}

impl ToJson for AuthProviderConfig {
    fn to_json(&self) -> ConfigValue {
        let mut map = BTreeMap::new();
        map.insert("type".to_string(), self.provider_type.to_json());
        map.insert("tokens".to_string(), self.tokens.to_json());
        map.insert("algorithm".to_string(), self.algorithm.to_json());
        map.insert("secret".to_string(), self.secret.to_json());
        map.insert("issuer".to_string(), self.issuer.to_json());
        ConfigValue::Object(map)
    }
}

impl FromJson for AuthProviderConfig {
    fn from_json(val: &ConfigValue) -> Result<Self, CodecError> {
        let obj = val
            .as_object()
            .ok_or_else(|| CodecError::message("Expected object for AuthProviderConfig"))?;
        let provider_type = match obj.get("type").or_else(|| obj.get("provider_type")) {
            Some(v) => String::from_json(v)?,
            None => return Err(CodecError::message("Missing type on AuthProviderConfig")),
        };
        Ok(Self {
            provider_type,
            tokens: match obj.get("tokens") {
                Some(v) => Option::<Vec<TokenEntryConfig>>::from_json(v)?,
                None => None,
            },
            algorithm: match obj.get("algorithm") {
                Some(v) => Option::<String>::from_json(v)?,
                None => None,
            },
            secret: match obj.get("secret") {
                Some(v) => Option::<String>::from_json(v)?,
                None => None,
            },
            issuer: match obj.get("issuer") {
                Some(v) => Option::<String>::from_json(v)?,
                None => None,
            },
        })
    }
}

impl ToJson for AuthConfig {
    fn to_json(&self) -> ConfigValue {
        let mut map = BTreeMap::new();
        map.insert("providers".to_string(), self.providers.to_json());
        ConfigValue::Object(map)
    }
}

impl FromJson for AuthConfig {
    fn from_json(val: &ConfigValue) -> Result<Self, CodecError> {
        let obj = val
            .as_object()
            .ok_or_else(|| CodecError::message("Expected object for AuthConfig"))?;
        Ok(Self {
            providers: match obj.get("providers") {
                Some(v) if !v.is_null() => Vec::<AuthProviderConfig>::from_json(v)?,
                _ => Vec::new(),
            },
        })
    }
}

impl ToJson for AclConfig {
    fn to_json(&self) -> ConfigValue {
        let mut map = BTreeMap::new();
        map.insert("tenant_id".to_string(), self.tenant_id.to_json());
        map.insert("role".to_string(), self.role.to_json());
        map.insert("permissions".to_string(), self.permissions.to_json());
        map.insert("pattern".to_string(), self.pattern.to_json());
        ConfigValue::Object(map)
    }
}

impl FromJson for AclConfig {
    fn from_json(val: &ConfigValue) -> Result<Self, CodecError> {
        let obj = val
            .as_object()
            .ok_or_else(|| CodecError::message("Expected object for AclConfig"))?;
        Ok(Self {
            tenant_id: match obj.get("tenant_id") {
                Some(v) => Option::<String>::from_json(v)?,
                None => None,
            },
            role: obj
                .get("role")
                .ok_or_else(|| CodecError::message("Missing role in AclConfig"))
                .and_then(String::from_json)?,
            permissions: obj
                .get("permissions")
                .ok_or_else(|| CodecError::message("Missing permissions in AclConfig"))
                .and_then(Vec::<String>::from_json)?,
            pattern: obj
                .get("pattern")
                .ok_or_else(|| CodecError::message("Missing pattern in AclConfig"))
                .and_then(String::from_json)?,
        })
    }
}

impl ToJson for TenantEntryConfig {
    fn to_json(&self) -> ConfigValue {
        let mut map = BTreeMap::new();
        map.insert("name".to_string(), self.name.to_json());
        map.insert("max_queues".to_string(), self.max_queues.to_json());
        map.insert(
            "max_storage_bytes".to_string(),
            self.max_storage_bytes.to_json(),
        );
        map.insert(
            "max_publish_rate_bytes_per_sec".to_string(),
            self.max_publish_rate_bytes_per_sec.to_json(),
        );
        map.insert(
            "max_connections".to_string(),
            self.max_connections.to_json(),
        );
        map.insert(
            "max_inflight_leases".to_string(),
            self.max_inflight_leases.to_json(),
        );
        ConfigValue::Object(map)
    }
}

impl FromJson for TenantEntryConfig {
    fn from_json(val: &ConfigValue) -> Result<Self, CodecError> {
        let obj = val
            .as_object()
            .ok_or_else(|| CodecError::message("Expected object for TenantEntryConfig"))?;
        Ok(Self {
            name: obj
                .get("name")
                .ok_or_else(|| CodecError::message("Missing name in TenantEntryConfig"))
                .and_then(String::from_json)?,
            max_queues: match obj.get("max_queues") {
                Some(v) => Option::<usize>::from_json(v)?,
                None => None,
            },
            max_storage_bytes: match obj.get("max_storage_bytes") {
                Some(v) => Option::<usize>::from_json(v)?,
                None => None,
            },
            max_publish_rate_bytes_per_sec: match obj.get("max_publish_rate_bytes_per_sec") {
                Some(v) => Option::<u64>::from_json(v)?,
                None => None,
            },
            max_connections: match obj.get("max_connections") {
                Some(v) => Option::<usize>::from_json(v)?,
                None => None,
            },
            max_inflight_leases: match obj.get("max_inflight_leases") {
                Some(v) => Option::<usize>::from_json(v)?,
                None => None,
            },
        })
    }
}

impl ToJson for QueueConfigEntry {
    fn to_json(&self) -> ConfigValue {
        let mut map = BTreeMap::new();
        map.insert("name".to_string(), self.name.to_json());
        map.insert("queue_type".to_string(), self.queue_type.to_json());
        map.insert("storage_tier".to_string(), self.storage_tier.to_json());
        map.insert("max_messages".to_string(), self.max_messages.to_json());
        map.insert("max_bytes".to_string(), self.max_bytes.to_json());
        map.insert(
            "overflow_policy".to_string(),
            self.overflow_policy.to_json(),
        );
        map.insert(
            "lease_timeout_ms".to_string(),
            self.lease_timeout_ms.to_json(),
        );
        map.insert("max_retries".to_string(), self.max_retries.to_json());
        map.insert("dlq".to_string(), self.dlq.to_json());
        map.insert(
            "retention_hours".to_string(),
            self.retention_hours.to_json(),
        );
        map.insert("ack_mode".to_string(), self.ack_mode.to_json());
        ConfigValue::Object(map)
    }
}

impl FromJson for QueueConfigEntry {
    fn from_json(val: &ConfigValue) -> Result<Self, CodecError> {
        let obj = val
            .as_object()
            .ok_or_else(|| CodecError::message("Expected object for QueueConfigEntry"))?;
        Ok(Self {
            name: obj
                .get("name")
                .ok_or_else(|| CodecError::message("Missing name in QueueConfigEntry"))
                .and_then(String::from_json)?,
            queue_type: obj
                .get("queue_type")
                .ok_or_else(|| CodecError::message("Missing queue_type in QueueConfigEntry"))
                .and_then(String::from_json)?,
            storage_tier: match obj.get("storage_tier") {
                Some(v) if !v.is_null() => String::from_json(v)?,
                _ => default_storage_tier(),
            },
            max_messages: match obj.get("max_messages") {
                Some(v) if !v.is_null() => usize::from_json(v)?,
                _ => default_max_messages(),
            },
            max_bytes: match obj.get("max_bytes") {
                Some(v) if !v.is_null() => usize::from_json(v)?,
                _ => default_max_bytes(),
            },
            overflow_policy: match obj.get("overflow_policy") {
                Some(v) if !v.is_null() => String::from_json(v)?,
                _ => default_overflow_policy(),
            },
            lease_timeout_ms: match obj.get("lease_timeout_ms") {
                Some(v) => Option::<u64>::from_json(v)?,
                None => None,
            },
            max_retries: match obj.get("max_retries") {
                Some(v) => Option::<u32>::from_json(v)?,
                None => None,
            },
            dlq: match obj.get("dlq") {
                Some(v) => Option::<String>::from_json(v)?,
                None => None,
            },
            retention_hours: match obj.get("retention_hours") {
                Some(v) => Option::<u64>::from_json(v)?,
                None => None,
            },
            ack_mode: match obj.get("ack_mode") {
                Some(v) => Option::<String>::from_json(v)?,
                None => None,
            },
        })
    }
}

impl ToJson for ServerConfig {
    fn to_json(&self) -> ConfigValue {
        let mut map = BTreeMap::new();
        map.insert("node_id".to_string(), self.node_id.to_json());
        map.insert("data_dir".to_string(), self.data_dir.to_json());
        map.insert("cluster".to_string(), self.cluster.to_json());
        map.insert("connectors".to_string(), self.connectors.to_json());
        map.insert("auth".to_string(), self.auth.to_json());
        map.insert("acls".to_string(), self.acls.to_json());
        map.insert("queues".to_string(), self.queues.to_json());
        map.insert("tenants".to_string(), self.tenants.to_json());
        map.insert("auto_migrate".to_string(), self.auto_migrate.to_json());
        ConfigValue::Object(map)
    }
}

impl FromJson for ServerConfig {
    fn from_json(val: &ConfigValue) -> Result<Self, CodecError> {
        let obj = val
            .as_object()
            .ok_or_else(|| CodecError::message("Expected object for ServerConfig"))?;
        Ok(Self {
            node_id: obj
                .get("node_id")
                .ok_or_else(|| CodecError::message("Missing node_id in ServerConfig"))
                .and_then(u64::from_json)?,
            data_dir: match obj.get("data_dir") {
                Some(v) if !v.is_null() => String::from_json(v)?,
                _ => default_data_dir(),
            },
            cluster: match obj.get("cluster") {
                Some(v) if !v.is_null() => ClusterConfig::from_json(v)?,
                _ => ClusterConfig::default(),
            },
            connectors: match obj.get("connectors") {
                Some(v) if !v.is_null() => ConnectorsConfig::from_json(v)?,
                _ => ConnectorsConfig::default(),
            },
            auth: match obj.get("auth") {
                Some(v) if !v.is_null() => AuthConfig::from_json(v)?,
                _ => AuthConfig::default(),
            },
            acls: match obj.get("acls") {
                Some(v) if !v.is_null() => Vec::<AclConfig>::from_json(v)?,
                _ => Vec::new(),
            },
            queues: match obj.get("queues") {
                Some(v) if !v.is_null() => Vec::<QueueConfigEntry>::from_json(v)?,
                _ => Vec::new(),
            },
            tenants: match obj.get("tenants") {
                Some(v) if !v.is_null() => Vec::<TenantEntryConfig>::from_json(v)?,
                _ => Vec::new(),
            },
            auto_migrate: match obj.get("auto_migrate") {
                Some(v) if !v.is_null() => bool::from_json(v)?,
                _ => default_true(),
            },
        })
    }
}

impl ServerConfig {
    pub fn from_file<P: AsRef<Path>>(path: P) -> Result<Self, Box<dyn std::error::Error>> {
        let content = std::fs::read_to_string(path)?;
        let val = webergency_stack_core::codec::toml::parse_toml(&content)
            .map_err(|e| format!("Failed to parse TOML configuration: {e}"))?;
        let config = Self::from_json(&val)?;
        Ok(config)
    }
}
