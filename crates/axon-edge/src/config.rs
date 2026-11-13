use std::collections::HashMap;
use std::io;
use std::sync::Arc;

use axon_protocol::codec::DEFAULT_MAX_FRAME_SIZE;
use webergency_stack_core::net::tls::{TlsAcceptor, TlsServerConfig};
use webergency_stack_core::security::crypto::x509::{
    RootCertStore, X509Certificate, parse_pkcs8_ed25519_pem,
};

#[derive(Debug, Clone)]
pub enum UpstreamAuth {
    None,
    Token(String),
    ApiKey(String),
}

#[derive(Debug, Clone, Default)]
pub struct EdgeTlsConfig {
    pub cert_path: String,
    pub key_path: String,
    pub ca_cert_path: Option<String>,
    pub require_client_cert: bool,
}

impl EdgeTlsConfig {
    pub fn build_acceptor(&self) -> Result<TlsAcceptor, Box<dyn std::error::Error + Send + Sync>> {
        let cert_pem = std::fs::read_to_string(&self.cert_path)?;
        let certs = X509Certificate::from_pem_bundle(&cert_pem)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        if certs.is_empty() {
            return Err("No certificates found in edge TLS certificate file".into());
        }
        let cert_chain_der: Vec<Vec<u8>> = certs.into_iter().map(|c| c.raw_der).collect();

        let key_pem = std::fs::read_to_string(&self.key_path)?;
        let keypair = parse_pkcs8_ed25519_pem(&key_pem)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

        let mut server_config = TlsServerConfig::new(cert_chain_der, keypair);

        if self.require_client_cert && self.ca_cert_path.is_none() {
            return Err("require_client_cert is true but ca_cert_path is not provided".into());
        }
        if let Some(ref ca_path) = self.ca_cert_path {
            let ca_pem = std::fs::read_to_string(ca_path)?;
            let mut root_store = RootCertStore::new();
            root_store
                .add_pem_bundle(&ca_pem)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            server_config =
                server_config.with_client_auth(Arc::new(root_store), self.require_client_cert);
        }

        Ok(TlsAcceptor::new(server_config))
    }
}

#[derive(Debug, Clone)]
pub struct EdgeConfig {
    pub edge_id: String,
    pub listen_addr: String,
    pub upstream_addr: String,
    pub upstream_auth: UpstreamAuth,
    pub reconnect_interval_ms: u64,
    pub max_offline_queue: usize,
    pub max_frame_size: usize,
    pub sniff_timeout_ms: u64,
    pub mqtt_default_queue: String,
    pub allow_anonymous: bool,
    pub static_tokens: HashMap<String, String>,
    pub tls: Option<EdgeTlsConfig>,
}

impl Default for EdgeConfig {
    fn default() -> Self {
        Self {
            edge_id: "edge-1".to_string(),
            listen_addr: "0.0.0.0:443".to_string(),
            upstream_addr: "127.0.0.1:8883".to_string(),
            upstream_auth: UpstreamAuth::None,
            reconnect_interval_ms: 500,
            max_offline_queue: 10_000,
            max_frame_size: DEFAULT_MAX_FRAME_SIZE,
            sniff_timeout_ms: 5_000,
            mqtt_default_queue: "mqtt".to_string(),
            allow_anonymous: true,
            static_tokens: HashMap::new(),
            tls: None,
        }
    }
}

impl EdgeConfig {
    pub fn from_env() -> Self {
        let mut cfg = Self::default();
        if let Ok(v) = std::env::var("AXON_EDGE_ID")
            && !v.is_empty()
        {
            cfg.edge_id = v;
        }
        if let Ok(v) = std::env::var("AXON_EDGE_LISTEN")
            && !v.is_empty()
        {
            cfg.listen_addr = v;
        }
        if let Ok(v) = std::env::var("AXON_EDGE_UPSTREAM")
            && !v.is_empty()
        {
            cfg.upstream_addr = v;
        }
        if let Ok(v) = std::env::var("AXON_EDGE_UPSTREAM_API_KEY")
            && !v.is_empty()
        {
            cfg.upstream_auth = UpstreamAuth::ApiKey(v);
        } else if let Ok(v) = std::env::var("AXON_EDGE_UPSTREAM_TOKEN")
            && !v.is_empty()
        {
            cfg.upstream_auth = UpstreamAuth::Token(v);
        }
        if let Ok(v) = std::env::var("AXON_EDGE_RECONNECT_MS")
            && let Ok(ms) = v.parse::<u64>()
        {
            cfg.reconnect_interval_ms = ms.max(50);
        }
        if let Ok(v) = std::env::var("AXON_EDGE_MAX_OFFLINE_QUEUE")
            && let Ok(cap) = v.parse::<usize>()
        {
            cfg.max_offline_queue = cap.max(1);
        }
        if let Ok(v) = std::env::var("AXON_EDGE_SNIFF_TIMEOUT_MS")
            && let Ok(ms) = v.parse::<u64>()
        {
            cfg.sniff_timeout_ms = ms.max(100);
        }
        if let Ok(v) = std::env::var("AXON_EDGE_MQTT_DEFAULT_QUEUE")
            && !v.is_empty()
        {
            cfg.mqtt_default_queue = v;
        }
        if let Ok(v) = std::env::var("AXON_EDGE_ALLOW_ANONYMOUS") {
            cfg.allow_anonymous = v == "1" || v.eq_ignore_ascii_case("true");
        }
        if let Ok(v) = std::env::var("AXON_EDGE_CLIENT_TOKEN")
            && !v.is_empty()
        {
            cfg.static_tokens.insert(v, "edge-client".to_string());
            cfg.allow_anonymous = false;
        }
        if let (Ok(cert_path), Ok(key_path)) = (
            std::env::var("AXON_EDGE_TLS_CERT"),
            std::env::var("AXON_EDGE_TLS_KEY"),
        ) && !cert_path.is_empty()
            && !key_path.is_empty()
        {
            let ca_cert_path = std::env::var("AXON_EDGE_TLS_CA")
                .ok()
                .filter(|s| !s.is_empty());
            let require_client_cert = std::env::var("AXON_EDGE_TLS_REQUIRE_CLIENT_CERT")
                .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
                .unwrap_or(false);
            cfg.tls = Some(EdgeTlsConfig {
                cert_path,
                key_path,
                ca_cert_path,
                require_client_cert,
            });
        }
        cfg
    }
}
