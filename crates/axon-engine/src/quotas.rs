use std::collections::HashMap;
use std::time::Instant;
use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum QuotaError {
    #[error("Tenant '{tenant}' connection limit exceeded (max: {max})")]
    ConnectionLimitExceeded { tenant: String, max: usize },
    #[error("Tenant '{tenant}' publish rate limit exceeded (max: {max_bytes_per_sec} B/s)")]
    RateLimitExceeded {
        tenant: String,
        max_bytes_per_sec: u64,
    },
    #[error("Tenant '{tenant}' storage quota exceeded (max: {max_bytes} B)")]
    StorageQuotaExceeded { tenant: String, max_bytes: usize },
    #[error("Tenant '{tenant}' maximum queue limit reached (max: {max})")]
    QueueLimitReached { tenant: String, max: usize },
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TenantQuotas {
    #[serde(default = "default_max_queues")]
    pub max_queues: usize,
    #[serde(default = "default_max_storage_bytes")]
    pub max_storage_bytes: usize,
    #[serde(default = "default_max_rate")]
    pub max_publish_rate_bytes_per_sec: u64,
    #[serde(default = "default_max_connections")]
    pub max_connections: usize,
    #[serde(default = "default_max_inflight")]
    pub max_inflight_leases: usize,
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

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct QuotaSnapshot {
    pub quotas: Vec<(String, TenantQuotas)>,
    pub storage_usage: Vec<(String, usize)>,
}
