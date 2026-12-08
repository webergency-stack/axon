use std::collections::HashMap;
use std::io;
use std::path::Path;
use std::sync::Arc;

use axon_protocol::codec::DEFAULT_MAX_FRAME_SIZE;
use webergency_stack_core::codec::toml::parse_toml;
use webergency_stack_core::error::SecurityError;
use webergency_stack_core::net::tls::{TlsAcceptor, TlsIdentityKey, TlsServerConfig};
use webergency_stack_core::security::auth::AegisVerifier;
use webergency_stack_core::security::crypto::x509::{
    RootCertStore, X509Certificate, parse_pkcs8_mldsa65_pem, parse_pkcs8_p384_pem,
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
        let keypair: TlsIdentityKey = match parse_pkcs8_mldsa65_pem(&key_pem) {
            Ok(kp) => kp.into(),
            Err(_) => parse_pkcs8_p384_pem(&key_pem)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?
                .into(),
        };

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
    pub upstream_addrs: Vec<String>,
    pub upstream_auth: UpstreamAuth,
    pub reconnect_interval_ms: u64,
    pub max_offline_queue: usize,
    pub max_frame_size: usize,
    pub sniff_timeout_ms: u64,
    pub mqtt_default_queue: String,
    pub allow_anonymous: bool,
    pub static_tokens: HashMap<String, String>,
    pub aegis_verifier: Arc<AegisVerifier>,
    pub tls: Option<EdgeTlsConfig>,
}

impl Default for EdgeConfig {
    fn default() -> Self {
        Self {
            edge_id: "edge-1".to_string(),
            listen_addr: "0.0.0.0:443".to_string(),
            upstream_addr: "127.0.0.1:8883".to_string(),
            upstream_addrs: Vec::new(),
            upstream_auth: UpstreamAuth::None,
            reconnect_interval_ms: 500,
            max_offline_queue: 10_000,
            max_frame_size: DEFAULT_MAX_FRAME_SIZE,
            sniff_timeout_ms: 5_000,
            mqtt_default_queue: "mqtt".to_string(),
            allow_anonymous: true,
            static_tokens: HashMap::new(),
            aegis_verifier: Arc::new(AegisVerifier::new()),
            tls: None,
        }
    }
}

impl EdgeConfig {
    pub fn effective_upstream_addrs(&self) -> Vec<String> {
        if !self.upstream_addrs.is_empty() {
            return self
                .upstream_addrs
                .iter()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();
        }
        let addrs: Vec<String> = self
            .upstream_addr
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        if addrs.is_empty() {
            vec!["127.0.0.1:8883".to_string()]
        } else {
            addrs
        }
    }

    pub fn register_aegis_root_key_hex(
        &self,
        key_id: impl Into<String>,
        pubkey_hex: &str,
    ) -> Result<(), SecurityError> {
        self.aegis_verifier
            .register_root_key_hex(key_id, pubkey_hex)
    }

    pub fn register_aegis_root_key_base64url(
        &self,
        key_id: impl Into<String>,
        pubkey_b64url: &str,
    ) -> Result<(), SecurityError> {
        self.aegis_verifier
            .register_root_key_base64url(key_id, pubkey_b64url)
    }

    pub fn register_aegis_root_key_encoded(
        &self,
        key_id: impl Into<String>,
        pubkey_encoded: &str,
    ) -> Result<(), SecurityError> {
        self.aegis_verifier
            .register_root_key_encoded(key_id, pubkey_encoded)
    }

    pub fn from_env() -> Self {
        let mut cfg = Self::default();
        cfg.apply_env_overrides();
        cfg
    }

    pub fn from_file<P: AsRef<Path>>(
        path: P,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let content = std::fs::read_to_string(path)?;
        let cfg = Self::from_toml_str(&content)?;
        Ok(cfg)
    }

    pub fn from_toml_str(toml_str: &str) -> Result<Self, String> {
        let val = parse_toml(toml_str).map_err(|e| format!("Invalid edge TOML config: {e}"))?;
        let obj = val
            .as_object()
            .ok_or_else(|| "Edge config root must be a TOML table".to_string())?;

        let mut cfg = Self::default();
        if let Some(v) = obj.get("edge_id").and_then(|v| v.as_str()) {
            cfg.edge_id = v.to_string();
        }
        if let Some(v) = obj.get("listen_addr").and_then(|v| v.as_str()) {
            cfg.listen_addr = v.to_string();
        }
        if let Some(v) = obj.get("upstream_addr").and_then(|v| v.as_str()) {
            cfg.upstream_addr = v.to_string();
        }
        if let Some(arr) = obj.get("upstream_addrs").and_then(|v| v.as_array()) {
            let list: Vec<String> = arr
                .iter()
                .filter_map(|v| v.as_str().map(str::trim))
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect();
            if !list.is_empty() {
                cfg.upstream_addr = list[0].clone();
                cfg.upstream_addrs = list;
            }
        }
        if let Some(v) = obj.get("upstream_api_key").and_then(|v| v.as_str())
            && !v.is_empty()
        {
            cfg.upstream_auth = UpstreamAuth::ApiKey(v.to_string());
        } else if let Some(v) = obj.get("upstream_token").and_then(|v| v.as_str())
            && !v.is_empty()
        {
            cfg.upstream_auth = UpstreamAuth::Token(v.to_string());
        }
        if let Some(ms) = obj.get("reconnect_interval_ms").and_then(|v| v.as_u64()) {
            cfg.reconnect_interval_ms = ms.max(50);
        }
        if let Some(cap) = obj.get("max_offline_queue").and_then(|v| v.as_u64()) {
            cfg.max_offline_queue = (cap as usize).max(1);
        }
        if let Some(sz) = obj.get("max_frame_size").and_then(|v| v.as_u64()) {
            cfg.max_frame_size = (sz as usize).max(1024);
        }
        if let Some(ms) = obj.get("sniff_timeout_ms").and_then(|v| v.as_u64()) {
            cfg.sniff_timeout_ms = ms.max(100);
        }
        if let Some(q) = obj.get("mqtt_default_queue").and_then(|v| v.as_str())
            && !q.is_empty()
        {
            cfg.mqtt_default_queue = q.to_string();
        }
        if let Some(allow) = obj.get("allow_anonymous").and_then(|v| v.as_bool()) {
            cfg.allow_anonymous = allow;
        }
        let explicit_anon = obj.get("allow_anonymous").and_then(|v| v.as_bool());

        if let Some(tls_obj) = obj.get("tls").and_then(|v| v.as_object()) {
            let enabled = tls_obj
                .get("enabled")
                .and_then(|v| v.as_bool())
                .unwrap_or(true);
            if enabled
                && let (Some(cert), Some(key)) = (
                    tls_obj.get("cert_path").and_then(|v| v.as_str()),
                    tls_obj.get("key_path").and_then(|v| v.as_str()),
                )
            {
                let ca_cert_path = tls_obj
                    .get("ca_cert_path")
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.is_empty())
                    .map(str::to_string);
                let require_client_cert = tls_obj
                    .get("require_client_cert")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);
                cfg.tls = Some(EdgeTlsConfig {
                    cert_path: cert.to_string(),
                    key_path: key.to_string(),
                    ca_cert_path,
                    require_client_cert,
                });
            }
        }

        if let Some(auth_obj) = obj.get("auth").and_then(|v| v.as_object()) {
            if let Some(prefix) = auth_obj.get("aegis_prefix").and_then(|v| v.as_str())
                && !prefix.is_empty()
            {
                let verifier = AegisVerifier::for_prefix(prefix)
                    .map_err(|e| format!("Invalid auth.aegis_prefix '{prefix}': {e}"))?;
                cfg.aegis_verifier = Arc::new(verifier);
            }
            if let Some(allow) = auth_obj.get("allow_anonymous").and_then(|v| v.as_bool()) {
                cfg.allow_anonymous = allow;
            }
            if let Some(toks) = auth_obj.get("static_tokens").and_then(|v| v.as_object()) {
                for (tok, subj_val) in toks {
                    if let Some(subj) = subj_val.as_str() {
                        cfg.static_tokens.insert(tok.clone(), subj.to_string());
                    }
                }
                if explicit_anon.is_none() && auth_obj.get("allow_anonymous").is_none() {
                    cfg.allow_anonymous = false;
                }
            }
            if let Some(keys) = auth_obj.get("aegis_root_keys").and_then(|v| v.as_object()) {
                for (kid, pk_val) in keys {
                    if let Some(pk_str) = pk_val.as_str() {
                        cfg.register_aegis_root_key_encoded(kid, pk_str)
                            .map_err(|e| format!("Invalid Aegis root key '{kid}': {e}"))?;
                    }
                }
                if explicit_anon.is_none()
                    && auth_obj.get("allow_anonymous").is_none()
                    && !keys.is_empty()
                {
                    cfg.allow_anonymous = false;
                }
            }
        }

        Ok(cfg)
    }

    pub fn apply_env_overrides(&mut self) {
        if let Err(e) = self.try_apply_env_overrides() {
            axon_protocol::log::error!("{}", e);
        }
    }

    pub fn try_apply_env_overrides(&mut self) -> Result<(), String> {
        if let Ok(v) = std::env::var("AXON_EDGE_ID")
            && !v.is_empty()
        {
            self.edge_id = v;
        }
        if let Ok(v) = std::env::var("AXON_EDGE_LISTEN")
            && !v.is_empty()
        {
            self.listen_addr = v;
        }
        if let Ok(v) = std::env::var("AXON_EDGE_UPSTREAM")
            && !v.is_empty()
        {
            let list: Vec<String> = v
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();
            if !list.is_empty() {
                self.upstream_addr = list[0].clone();
                if list.len() > 1 {
                    self.upstream_addrs = list;
                } else {
                    self.upstream_addrs.clear();
                }
            }
        }
        if let Ok(v) = std::env::var("AXON_EDGE_UPSTREAM_API_KEY")
            && !v.is_empty()
        {
            self.upstream_auth = UpstreamAuth::ApiKey(v);
        } else if let Ok(v) = std::env::var("AXON_EDGE_UPSTREAM_TOKEN")
            && !v.is_empty()
        {
            self.upstream_auth = UpstreamAuth::Token(v);
        }
        if let Ok(v) = std::env::var("AXON_EDGE_RECONNECT_MS")
            && let Ok(ms) = v.parse::<u64>()
        {
            self.reconnect_interval_ms = ms.max(50);
        }
        if let Ok(v) = std::env::var("AXON_EDGE_MAX_OFFLINE_QUEUE")
            && let Ok(cap) = v.parse::<usize>()
        {
            self.max_offline_queue = cap.max(1);
        }
        if let Ok(v) = std::env::var("AXON_EDGE_SNIFF_TIMEOUT_MS")
            && let Ok(ms) = v.parse::<u64>()
        {
            self.sniff_timeout_ms = ms.max(100);
        }
        if let Ok(v) = std::env::var("AXON_EDGE_MQTT_DEFAULT_QUEUE")
            && !v.is_empty()
        {
            self.mqtt_default_queue = v;
        }
        let env_explicit_anon = std::env::var("AXON_EDGE_ALLOW_ANONYMOUS").ok();
        if let Some(ref v) = env_explicit_anon {
            self.allow_anonymous = v == "1" || v.eq_ignore_ascii_case("true");
        }
        if let Ok(v) = std::env::var("AXON_EDGE_CLIENT_TOKEN")
            && !v.is_empty()
        {
            self.static_tokens.insert(v, "edge-client".to_string());
            if env_explicit_anon.is_none() {
                self.allow_anonymous = false;
            }
        }
        if let Ok(v) = std::env::var("AXON_EDGE_AEGIS_PREFIX")
            && !v.is_empty()
        {
            let verifier = self
                .aegis_verifier
                .with_expected_prefix(&v)
                .map_err(|e| format!("Invalid AXON_EDGE_AEGIS_PREFIX '{}': {}", v, e))?;
            self.aegis_verifier = Arc::new(verifier);
        }
        if let Ok(v) = std::env::var("AXON_EDGE_AEGIS_ROOT_KEYS")
            && !v.is_empty()
        {
            for entry in v.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                let (kid, pk_str) = match entry.split_once(':') {
                    Some((k, pk)) => (k.trim(), pk.trim()),
                    None => ("root", entry),
                };
                self.register_aegis_root_key_encoded(kid, pk_str)
                    .map_err(|e| {
                        format!("Invalid AXON_EDGE_AEGIS_ROOT_KEYS entry '{}': {}", kid, e)
                    })?;
            }
            if env_explicit_anon.is_none() {
                self.allow_anonymous = false;
            }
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
            self.tls = Some(EdgeTlsConfig {
                cert_path,
                key_path,
                ca_cert_path,
                require_client_cert,
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use webergency_stack_core::security::auth::{AegisBlock, AegisToken};
    use webergency_stack_core::security::crypto::ed25519::Ed25519Keypair;

    static ENV_LOCK: Mutex<()> = Mutex::new(());

    struct EnvVarGuard {
        key: &'static str,
        prev: Option<String>,
    }

    impl EnvVarGuard {
        fn set(key: &'static str, value: Option<&str>) -> Self {
            let prev = std::env::var(key).ok();
            unsafe {
                match value {
                    Some(v) => std::env::set_var(key, v),
                    None => std::env::remove_var(key),
                }
            }
            Self { key, prev }
        }
    }

    impl Drop for EnvVarGuard {
        fn drop(&mut self) {
            unsafe {
                match &self.prev {
                    Some(v) => std::env::set_var(self.key, v),
                    None => std::env::remove_var(self.key),
                }
            }
        }
    }

    #[test]
    fn test_edge_config_toml_root_keys_and_env_overrides() {
        let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _prefix_guard = EnvVarGuard::set("AXON_EDGE_AEGIS_PREFIX", Some("svc2"));
        let _keys_guard = EnvVarGuard::set("AXON_EDGE_AEGIS_ROOT_KEYS", None);

        let kp = Ed25519Keypair::generate().unwrap();
        let kp_b64 = Ed25519Keypair::generate().unwrap();
        let kp_hex = Ed25519Keypair::generate().unwrap();
        let toml = format!(
            "[auth]\nallow_anonymous = false\n\n[auth.aegis_root_keys]\nroot = \"{}\"\n",
            kp.public_key_base64url()
        );
        let mut cfg = EdgeConfig::from_toml_str(&toml).unwrap();
        cfg.try_apply_env_overrides().unwrap();

        let tok_custom = AegisToken::create_with_options(
            "svc2",
            "root",
            &kp,
            AegisBlock::builder().build().unwrap(),
            true,
        )
        .unwrap()
        .encode()
        .unwrap();
        assert!(cfg.aegis_verifier.matches_prefix(&tok_custom));
        assert!(cfg.aegis_verifier.verify(&tok_custom).is_ok());

        let tok_default = AegisToken::create_with_options(
            "aegis",
            "root",
            &kp,
            AegisBlock::builder().build().unwrap(),
            true,
        )
        .unwrap()
        .encode()
        .unwrap();
        assert!(cfg.aegis_verifier.verify(&tok_default).is_err());

        // AXON_EDGE_AEGIS_ROOT_KEYS accepts both 43-char base64url and 64-char hex keys
        {
            let _ok_prefix = EnvVarGuard::set("AXON_EDGE_AEGIS_PREFIX", None);
            let _mixed_keys = EnvVarGuard::set(
                "AXON_EDGE_AEGIS_ROOT_KEYS",
                Some(&format!(
                    "k_b64:{},k_hex:{}",
                    kp_b64.public_key_base64url(),
                    kp_hex.public_key_hex()
                )),
            );
            let mut mixed_cfg = EdgeConfig::default();
            mixed_cfg.try_apply_env_overrides().unwrap();
            let tok_b64 = AegisToken::create_with_options(
                "aegis",
                "k_b64",
                &kp_b64,
                AegisBlock::builder().build().unwrap(),
                true,
            )
            .unwrap()
            .encode()
            .unwrap();
            let tok_hex = AegisToken::create_with_options(
                "aegis",
                "k_hex",
                &kp_hex,
                AegisBlock::builder().build().unwrap(),
                true,
            )
            .unwrap()
            .encode()
            .unwrap();
            assert!(mixed_cfg.aegis_verifier.verify(&tok_b64).is_ok());
            assert!(mixed_cfg.aegis_verifier.verify(&tok_hex).is_ok());
        }

        // Invalid prefix returns Err
        {
            let _bad_prefix = EnvVarGuard::set("AXON_EDGE_AEGIS_PREFIX", Some("bad_prefix"));
            assert!(cfg.try_apply_env_overrides().is_err());
        }

        // Invalid encoded key in AXON_EDGE_AEGIS_ROOT_KEYS returns Err
        {
            let _ok_prefix = EnvVarGuard::set("AXON_EDGE_AEGIS_PREFIX", None);
            let _bad_keys = EnvVarGuard::set("AXON_EDGE_AEGIS_ROOT_KEYS", Some("root:not-valid"));
            assert!(cfg.try_apply_env_overrides().is_err());
        }
    }
}
