use std::collections::HashMap;
use std::fmt;
use std::time::Instant;
use webergency_stack_core::codec::{ConfigValue as Value, FromJson, ToJson};
use webergency_stack_core::error::CodecError;
use webergency_stack_core::json;

#[derive(Debug, PartialEq, Eq)]
pub enum QuotaError {
    ConnectionLimitExceeded {
        tenant: String,
        max: usize,
    },
    RateLimitExceeded {
        tenant: String,
        max_bytes_per_sec: u64,
    },
    StorageQuotaExceeded {
        tenant: String,
        max_bytes: usize,
    },
    QueueLimitReached {
        tenant: String,
        max: usize,
    },
}

impl fmt::Display for QuotaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ConnectionLimitExceeded { tenant, max } => write!(
                f,
                "Tenant '{tenant}' connection limit exceeded (max: {max})"
            ),
            Self::RateLimitExceeded {
                tenant,
                max_bytes_per_sec,
            } => write!(
                f,
                "Tenant '{tenant}' publish rate limit exceeded (max: {max_bytes_per_sec} B/s)"
            ),
            Self::StorageQuotaExceeded { tenant, max_bytes } => write!(
                f,
                "Tenant '{tenant}' storage quota exceeded (max: {max_bytes} B)"
            ),
            Self::QueueLimitReached { tenant, max } => write!(
                f,
                "Tenant '{tenant}' maximum queue limit reached (max: {max})"
            ),
        }
    }
}

impl std::error::Error for QuotaError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TenantQuotas {
    pub max_queues: usize,
    pub max_storage_bytes: usize,
    pub max_publish_rate_bytes_per_sec: u64,
    pub max_connections: usize,
    pub max_inflight_leases: usize,
}

impl ToJson for TenantQuotas {
    fn to_json(&self) -> Value {
        json!({
            "max_queues": self.max_queues,
            "max_storage_bytes": self.max_storage_bytes,
            "max_publish_rate_bytes_per_sec": self.max_publish_rate_bytes_per_sec,
            "max_connections": self.max_connections,
            "max_inflight_leases": self.max_inflight_leases,
        })
    }
}

impl FromJson for TenantQuotas {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        Ok(Self {
            max_queues: val.get_as_or("max_queues", default_max_queues()),
            max_storage_bytes: val.get_as_or("max_storage_bytes", default_max_storage_bytes()),
            max_publish_rate_bytes_per_sec: val
                .get_as_or("max_publish_rate_bytes_per_sec", default_max_rate()),
            max_connections: val.get_as_or("max_connections", default_max_connections()),
            max_inflight_leases: val.get_as_or("max_inflight_leases", default_max_inflight()),
        })
    }
}

fn default_max_queues() -> usize {
    1000
}
fn default_max_storage_bytes() -> usize {
    10 * 1024 * 1024 * 1024 // 10 GB
}
fn default_max_rate() -> u64 {
    50 * 1024 * 1024 // 50 MB/s
}
fn default_max_connections() -> usize {
    1000
}
fn default_max_inflight() -> usize {
    10000
}

impl Default for TenantQuotas {
    fn default() -> Self {
        Self {
            max_queues: default_max_queues(),
            max_storage_bytes: default_max_storage_bytes(),
            max_publish_rate_bytes_per_sec: default_max_rate(),
            max_connections: default_max_connections(),
            max_inflight_leases: default_max_inflight(),
        }
    }
}

#[derive(Debug)]
struct TokenBucket {
    capacity: f64,
    tokens: f64,
    refill_rate: f64,
    last_update: Instant,
}

impl TokenBucket {
    fn new(rate_per_sec: f64) -> Self {
        Self {
            capacity: rate_per_sec,
            tokens: rate_per_sec,
            refill_rate: rate_per_sec,
            last_update: Instant::now(),
        }
    }

    fn try_consume(&mut self, amount: f64) -> bool {
        let now = Instant::now();
        let elapsed = now.duration_since(self.last_update).as_secs_f64();
        self.last_update = now;
        self.tokens = (self.tokens + elapsed * self.refill_rate).min(self.capacity);

        if self.tokens >= amount {
            self.tokens -= amount;
            true
        } else {
            false
        }
    }
}

#[derive(Debug)]
pub struct QuotaManager {
    quotas: HashMap<String, TenantQuotas>,
    default_quotas: TenantQuotas,
    buckets: HashMap<String, TokenBucket>,
    active_connections: HashMap<String, usize>,
    storage_usage: HashMap<String, usize>,
}

impl Default for QuotaManager {
    fn default() -> Self {
        Self::new()
    }
}

impl QuotaManager {
    pub fn new() -> Self {
        Self {
            quotas: HashMap::new(),
            default_quotas: TenantQuotas::default(),
            buckets: HashMap::new(),
            active_connections: HashMap::new(),
            storage_usage: HashMap::new(),
        }
    }

    pub fn set_tenant_quotas(&mut self, tenant_id: &str, quotas: TenantQuotas) {
        let rate = quotas.max_publish_rate_bytes_per_sec as f64;
        self.buckets
            .insert(tenant_id.to_string(), TokenBucket::new(rate));
        self.quotas.insert(tenant_id.to_string(), quotas);
    }

    pub fn get_tenant_quotas(&self, tenant_id: &str) -> TenantQuotas {
        self.quotas
            .get(tenant_id)
            .cloned()
            .unwrap_or_else(|| self.default_quotas.clone())
    }

    pub fn check_connection_limit(&self, tenant_id: &str) -> Result<(), QuotaError> {
        if tenant_id == "*" {
            return Ok(());
        }
        let q = self.get_tenant_quotas(tenant_id);
        let active = self.active_connections.get(tenant_id).copied().unwrap_or(0);
        if active >= q.max_connections {
            return Err(QuotaError::ConnectionLimitExceeded {
                tenant: tenant_id.to_string(),
                max: q.max_connections,
            });
        }
        Ok(())
    }

    pub fn record_connection_opened(&mut self, tenant_id: &str) {
        *self
            .active_connections
            .entry(tenant_id.to_string())
            .or_insert(0) += 1;
    }

    pub fn record_connection_closed(&mut self, tenant_id: &str) {
        if let Some(c) = self.active_connections.get_mut(tenant_id) {
            *c = c.saturating_sub(1);
        }
    }

    pub fn check_publish_rate(
        &mut self,
        tenant_id: &str,
        bytes_len: usize,
    ) -> Result<(), QuotaError> {
        if tenant_id == "*" {
            return Ok(());
        }
        let q = self.get_tenant_quotas(tenant_id);
        let bucket = self
            .buckets
            .entry(tenant_id.to_string())
            .or_insert_with(|| TokenBucket::new(q.max_publish_rate_bytes_per_sec as f64));

        if !bucket.try_consume(bytes_len as f64) {
            return Err(QuotaError::RateLimitExceeded {
                tenant: tenant_id.to_string(),
                max_bytes_per_sec: q.max_publish_rate_bytes_per_sec,
            });
        }
        Ok(())
    }

    pub fn check_storage_quota(
        &self,
        tenant_id: &str,
        additional_bytes: usize,
    ) -> Result<(), QuotaError> {
        if tenant_id == "*" {
            return Ok(());
        }
        let q = self.get_tenant_quotas(tenant_id);
        let current = self.storage_usage.get(tenant_id).copied().unwrap_or(0);
        if current + additional_bytes > q.max_storage_bytes {
            return Err(QuotaError::StorageQuotaExceeded {
                tenant: tenant_id.to_string(),
                max_bytes: q.max_storage_bytes,
            });
        }
        Ok(())
    }

    pub fn record_storage_delta(&mut self, tenant_id: &str, bytes: i64) {
        let entry = self.storage_usage.entry(tenant_id.to_string()).or_insert(0);
        if bytes >= 0 {
            *entry = entry.saturating_add(bytes as usize);
        } else {
            *entry = entry.saturating_sub((-bytes) as usize);
        }
    }

    pub fn check_queue_limit(
        &self,
        tenant_id: &str,
        current_queue_count: usize,
    ) -> Result<(), QuotaError> {
        if tenant_id == "*" {
            return Ok(());
        }
        let q = self.get_tenant_quotas(tenant_id);
        if current_queue_count >= q.max_queues {
            return Err(QuotaError::QueueLimitReached {
                tenant: tenant_id.to_string(),
                max: q.max_queues,
            });
        }
        Ok(())
    }

    pub fn export_snapshot(&self) -> QuotaSnapshot {
        QuotaSnapshot {
            quotas: self
                .quotas
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
            storage_usage: self
                .storage_usage
                .iter()
                .map(|(k, &v)| (k.clone(), v))
                .collect(),
        }
    }

    pub fn import_snapshot(&mut self, snap: QuotaSnapshot) {
        self.quotas = snap.quotas.into_iter().collect();
        self.storage_usage = snap.storage_usage.into_iter().collect();
    }
}

#[derive(Debug, Clone)]
pub struct QuotaSnapshot {
    pub quotas: Vec<(String, TenantQuotas)>,
    pub storage_usage: Vec<(String, usize)>,
}

impl ToJson for QuotaSnapshot {
    fn to_json(&self) -> Value {
        let quotas_arr: Vec<Value> = self.quotas.iter().map(|(k, v)| json!([k, v])).collect();
        let storage_arr: Vec<Value> = self
            .storage_usage
            .iter()
            .map(|(k, v)| json!([k, v]))
            .collect();
        json!({
            "quotas": Value::Array(quotas_arr),
            "storage_usage": Value::Array(storage_arr),
        })
    }
}

impl FromJson for QuotaSnapshot {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        let mut quotas = Vec::new();
        if let Some(Value::Array(arr)) = val.get("quotas") {
            for item in arr {
                let Value::Array(pair) = item else {
                    return Err(CodecError::message("expected [k, v] in quotas"));
                };
                if pair.len() != 2 {
                    return Err(CodecError::message("expected [k, v] of len 2 in quotas"));
                }
                quotas.push((
                    String::from_json(&pair[0])?,
                    TenantQuotas::from_json(&pair[1])?,
                ));
            }
        }
        let mut storage_usage = Vec::new();
        if let Some(Value::Array(arr)) = val.get("storage_usage") {
            for item in arr {
                let Value::Array(pair) = item else {
                    return Err(CodecError::message("expected [k, v] in storage_usage"));
                };
                if pair.len() != 2 {
                    return Err(CodecError::message(
                        "expected [k, v] of len 2 in storage_usage",
                    ));
                }
                storage_usage.push((String::from_json(&pair[0])?, usize::from_json(&pair[1])?));
            }
        }
        Ok(Self {
            quotas,
            storage_usage,
        })
    }
}
