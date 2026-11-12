use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Instant;
use webergency_stack_core::codec::{ConfigValue as Value, FromJson, ToJson};
use webergency_stack_core::error::CodecError;
use webergency_stack_core::json;

const TOKEN_SCALE: u64 = 1_000; // millibytes for lossless sub-millisecond integer CAS refills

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
struct TenantQuotaSlot {
    explicit_quotas: AtomicBool,
    max_queues: AtomicUsize,
    max_storage_bytes: AtomicUsize,
    max_publish_rate_bytes_per_sec: AtomicU64,
    max_connections: AtomicUsize,
    max_inflight_leases: AtomicUsize,
    tokens_scaled: AtomicU64,
    last_refill_ns: AtomicU64,
    storage_bytes: AtomicI64,
    active_conns: AtomicUsize,
}

impl TenantQuotaSlot {
    fn new(quotas: &TenantQuotas, now_ns: u64, explicit: bool) -> Self {
        let cap_scaled = quotas
            .max_publish_rate_bytes_per_sec
            .saturating_mul(TOKEN_SCALE);
        Self {
            explicit_quotas: AtomicBool::new(explicit),
            max_queues: AtomicUsize::new(quotas.max_queues),
            max_storage_bytes: AtomicUsize::new(quotas.max_storage_bytes),
            max_publish_rate_bytes_per_sec: AtomicU64::new(quotas.max_publish_rate_bytes_per_sec),
            max_connections: AtomicUsize::new(quotas.max_connections),
            max_inflight_leases: AtomicUsize::new(quotas.max_inflight_leases),
            tokens_scaled: AtomicU64::new(cap_scaled),
            last_refill_ns: AtomicU64::new(now_ns),
            storage_bytes: AtomicI64::new(0),
            active_conns: AtomicUsize::new(0),
        }
    }

    fn update_quotas(&self, quotas: &TenantQuotas, now_ns: u64, reset_bucket: bool) {
        self.explicit_quotas.store(true, Ordering::Release);
        self.max_queues.store(quotas.max_queues, Ordering::Release);
        self.max_storage_bytes
            .store(quotas.max_storage_bytes, Ordering::Release);
        self.max_publish_rate_bytes_per_sec
            .store(quotas.max_publish_rate_bytes_per_sec, Ordering::Release);
        self.max_connections
            .store(quotas.max_connections, Ordering::Release);
        self.max_inflight_leases
            .store(quotas.max_inflight_leases, Ordering::Release);
        if reset_bucket {
            let cap_scaled = quotas
                .max_publish_rate_bytes_per_sec
                .saturating_mul(TOKEN_SCALE);
            self.tokens_scaled.store(cap_scaled, Ordering::Release);
            self.last_refill_ns.store(now_ns, Ordering::Release);
        }
    }

    fn snapshot_quotas(&self) -> TenantQuotas {
        TenantQuotas {
            max_queues: self.max_queues.load(Ordering::Acquire),
            max_storage_bytes: self.max_storage_bytes.load(Ordering::Acquire),
            max_publish_rate_bytes_per_sec: self
                .max_publish_rate_bytes_per_sec
                .load(Ordering::Acquire),
            max_connections: self.max_connections.load(Ordering::Acquire),
            max_inflight_leases: self.max_inflight_leases.load(Ordering::Acquire),
        }
    }

    #[inline]
    fn try_consume_bytes(&self, bytes_len: usize, now_ns: u64) -> Result<(), u64> {
        let rate = self.max_publish_rate_bytes_per_sec.load(Ordering::Relaxed);
        let cap_scaled = rate.saturating_mul(TOKEN_SCALE);
        let need_scaled = (bytes_len as u64).saturating_mul(TOKEN_SCALE);

        if need_scaled > cap_scaled {
            return Err(rate);
        }

        // 1. Refill token bucket via CAS on `last_refill_ns` when elapsed time produces >= 1 millibyte
        let prev_ns = self.last_refill_ns.load(Ordering::Relaxed);
        if now_ns > prev_ns {
            let elapsed_ns = now_ns - prev_ns;
            let added = ((elapsed_ns as u128)
                .saturating_mul(rate as u128)
                .saturating_mul(TOKEN_SCALE as u128))
                / 1_000_000_000u128;
            if added > 0
                && self
                    .last_refill_ns
                    .compare_exchange(prev_ns, now_ns, Ordering::AcqRel, Ordering::Relaxed)
                    .is_ok()
            {
                let add_u64 = (added as u64).min(cap_scaled);
                let mut cur = self.tokens_scaled.load(Ordering::Relaxed);
                loop {
                    let next = cur.saturating_add(add_u64).min(cap_scaled);
                    if next == cur {
                        break;
                    }
                    match self.tokens_scaled.compare_exchange_weak(
                        cur,
                        next,
                        Ordering::AcqRel,
                        Ordering::Relaxed,
                    ) {
                        Ok(_) => break,
                        Err(actual) => cur = actual,
                    }
                }
            }
        }

        // 2. Deduct `need_scaled` via lock-free CAS loop
        let mut cur = self.tokens_scaled.load(Ordering::Relaxed);
        loop {
            if cur < need_scaled {
                return Err(rate);
            }
            match self.tokens_scaled.compare_exchange_weak(
                cur,
                cur - need_scaled,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Ok(()),
                Err(actual) => cur = actual,
            }
        }
    }

    #[inline]
    fn add_storage_delta(&self, delta: i64) {
        if delta >= 0 {
            let mut cur = self.storage_bytes.load(Ordering::Relaxed);
            loop {
                let next = cur.saturating_add(delta);
                match self.storage_bytes.compare_exchange_weak(
                    cur,
                    next,
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => break,
                    Err(actual) => cur = actual,
                }
            }
        } else {
            let mut cur = self.storage_bytes.load(Ordering::Relaxed);
            loop {
                let next = cur.saturating_add(delta).max(0);
                match self.storage_bytes.compare_exchange_weak(
                    cur,
                    next,
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => break,
                    Err(actual) => cur = actual,
                }
            }
        }
    }

    #[inline]
    fn current_storage_bytes(&self) -> usize {
        self.storage_bytes.load(Ordering::Relaxed).max(0) as usize
    }
}

/// Lock-free multi-tenant quota & rate-limit manager.
/// Pre-allocates `"default"` tenant slot for zero-lock single-tenant hot paths,
/// and uses atomic CAS token buckets / counters inside each tenant slot.
#[derive(Debug)]
pub struct QuotaManager {
    epoch: Instant,
    default_quotas: TenantQuotas,
    default_slot: Arc<TenantQuotaSlot>,
    tenants: RwLock<HashMap<String, Arc<TenantQuotaSlot>>>,
}

impl Default for QuotaManager {
    fn default() -> Self {
        Self::new()
    }
}

impl QuotaManager {
    pub fn new() -> Self {
        let epoch = Instant::now();
        let default_quotas = TenantQuotas::default();
        let default_slot = Arc::new(TenantQuotaSlot::new(&default_quotas, 0, false));
        Self {
            epoch,
            default_quotas,
            default_slot,
            tenants: RwLock::new(HashMap::new()),
        }
    }

    #[inline]
    fn now_ns(&self) -> u64 {
        self.epoch.elapsed().as_nanos() as u64
    }

    #[inline]
    fn get_or_create_slot(&self, tenant_id: &str) -> Arc<TenantQuotaSlot> {
        if tenant_id == "default" {
            return Arc::clone(&self.default_slot);
        }
        if let Some(slot) = self.tenants.read().unwrap().get(tenant_id) {
            return Arc::clone(slot);
        }
        let mut map = self.tenants.write().unwrap();
        Arc::clone(map.entry(tenant_id.to_string()).or_insert_with(|| {
            Arc::new(TenantQuotaSlot::new(
                &self.default_quotas,
                self.now_ns(),
                false,
            ))
        }))
    }

    #[inline]
    fn lookup_slot(&self, tenant_id: &str) -> Option<Arc<TenantQuotaSlot>> {
        if tenant_id == "default" {
            return Some(Arc::clone(&self.default_slot));
        }
        self.tenants.read().unwrap().get(tenant_id).cloned()
    }

    pub fn set_tenant_quotas(&mut self, tenant_id: &str, quotas: TenantQuotas) {
        self.set_tenant_quotas_concurrent(tenant_id, quotas);
    }

    pub fn set_tenant_quotas_concurrent(&self, tenant_id: &str, quotas: TenantQuotas) {
        let now_ns = self.now_ns();
        if tenant_id == "default" {
            self.default_slot.update_quotas(&quotas, now_ns, true);
            return;
        }
        let mut map = self.tenants.write().unwrap();
        if let Some(existing) = map.get(tenant_id) {
            existing.update_quotas(&quotas, now_ns, true);
        } else {
            map.insert(
                tenant_id.to_string(),
                Arc::new(TenantQuotaSlot::new(&quotas, now_ns, true)),
            );
        }
    }

    pub fn get_tenant_quotas(&self, tenant_id: &str) -> TenantQuotas {
        if tenant_id == "default" {
            return if self.default_slot.explicit_quotas.load(Ordering::Acquire) {
                self.default_slot.snapshot_quotas()
            } else {
                self.default_quotas.clone()
            };
        }
        if let Some(slot) = self.tenants.read().unwrap().get(tenant_id)
            && slot.explicit_quotas.load(Ordering::Acquire)
        {
            return slot.snapshot_quotas();
        }
        self.default_quotas.clone()
    }

    #[inline]
    pub fn check_connection_limit(&self, tenant_id: &str) -> Result<(), QuotaError> {
        if tenant_id == "*" {
            return Ok(());
        }
        if tenant_id == "default" {
            let max = self.default_slot.max_connections.load(Ordering::Relaxed);
            let active = self.default_slot.active_conns.load(Ordering::Relaxed);
            if active >= max {
                return Err(QuotaError::ConnectionLimitExceeded {
                    tenant: tenant_id.to_string(),
                    max,
                });
            }
            return Ok(());
        }
        if let Some(slot) = self.lookup_slot(tenant_id) {
            let max = slot.max_connections.load(Ordering::Relaxed);
            let active = slot.active_conns.load(Ordering::Relaxed);
            if active >= max {
                return Err(QuotaError::ConnectionLimitExceeded {
                    tenant: tenant_id.to_string(),
                    max,
                });
            }
        }
        Ok(())
    }

    #[inline]
    pub fn record_connection_opened(&self, tenant_id: &str) {
        if tenant_id == "default" {
            self.default_slot
                .active_conns
                .fetch_add(1, Ordering::AcqRel);
            return;
        }
        let slot = self.get_or_create_slot(tenant_id);
        slot.active_conns.fetch_add(1, Ordering::AcqRel);
    }

    #[inline]
    pub fn record_connection_closed(&self, tenant_id: &str) {
        let dec = |counter: &AtomicUsize| {
            let mut cur = counter.load(Ordering::Relaxed);
            loop {
                if cur == 0 {
                    break;
                }
                match counter.compare_exchange_weak(
                    cur,
                    cur - 1,
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => break,
                    Err(actual) => cur = actual,
                }
            }
        };
        if tenant_id == "default" {
            dec(&self.default_slot.active_conns);
            return;
        }
        if let Some(slot) = self.lookup_slot(tenant_id) {
            dec(&slot.active_conns);
        }
    }

    #[inline]
    pub fn check_publish_rate(&self, tenant_id: &str, bytes_len: usize) -> Result<(), QuotaError> {
        if tenant_id == "*" {
            return Ok(());
        }
        let now_ns = self.now_ns();
        if tenant_id == "default" {
            return self
                .default_slot
                .try_consume_bytes(bytes_len, now_ns)
                .map_err(|max_bytes_per_sec| QuotaError::RateLimitExceeded {
                    tenant: tenant_id.to_string(),
                    max_bytes_per_sec,
                });
        }
        let slot = self.get_or_create_slot(tenant_id);
        slot.try_consume_bytes(bytes_len, now_ns)
            .map_err(|max_bytes_per_sec| QuotaError::RateLimitExceeded {
                tenant: tenant_id.to_string(),
                max_bytes_per_sec,
            })
    }

    #[inline]
    pub fn check_storage_quota(
        &self,
        tenant_id: &str,
        additional_bytes: usize,
    ) -> Result<(), QuotaError> {
        if tenant_id == "*" {
            return Ok(());
        }
        if tenant_id == "default" {
            let max_bytes = self.default_slot.max_storage_bytes.load(Ordering::Relaxed);
            let current = self.default_slot.current_storage_bytes();
            if current.saturating_add(additional_bytes) > max_bytes {
                return Err(QuotaError::StorageQuotaExceeded {
                    tenant: tenant_id.to_string(),
                    max_bytes,
                });
            }
            return Ok(());
        }
        if let Some(slot) = self.lookup_slot(tenant_id) {
            let max_bytes = slot.max_storage_bytes.load(Ordering::Relaxed);
            let current = slot.current_storage_bytes();
            if current.saturating_add(additional_bytes) > max_bytes {
                return Err(QuotaError::StorageQuotaExceeded {
                    tenant: tenant_id.to_string(),
                    max_bytes,
                });
            }
        } else if additional_bytes > self.default_quotas.max_storage_bytes {
            return Err(QuotaError::StorageQuotaExceeded {
                tenant: tenant_id.to_string(),
                max_bytes: self.default_quotas.max_storage_bytes,
            });
        }
        Ok(())
    }

    #[inline]
    pub fn record_storage_delta(&self, tenant_id: &str, bytes: i64) {
        if tenant_id == "default" {
            self.default_slot.add_storage_delta(bytes);
            return;
        }
        let slot = self.get_or_create_slot(tenant_id);
        slot.add_storage_delta(bytes);
    }

    #[inline]
    pub fn check_queue_limit(
        &self,
        tenant_id: &str,
        current_queue_count: usize,
    ) -> Result<(), QuotaError> {
        if tenant_id == "*" {
            return Ok(());
        }
        let max = if tenant_id == "default" {
            self.default_slot.max_queues.load(Ordering::Relaxed)
        } else if let Some(slot) = self.lookup_slot(tenant_id) {
            slot.max_queues.load(Ordering::Relaxed)
        } else {
            self.default_quotas.max_queues
        };

        if current_queue_count >= max {
            return Err(QuotaError::QueueLimitReached {
                tenant: tenant_id.to_string(),
                max,
            });
        }
        Ok(())
    }

    pub fn export_snapshot(&self) -> QuotaSnapshot {
        let mut quotas = Vec::new();
        let mut storage_usage = Vec::new();

        if self.default_slot.explicit_quotas.load(Ordering::Acquire) {
            quotas.push(("default".to_string(), self.default_slot.snapshot_quotas()));
        }
        let default_storage = self.default_slot.current_storage_bytes();
        if default_storage > 0 {
            storage_usage.push(("default".to_string(), default_storage));
        }

        let map = self.tenants.read().unwrap();
        for (k, slot) in map.iter() {
            if slot.explicit_quotas.load(Ordering::Acquire) {
                quotas.push((k.clone(), slot.snapshot_quotas()));
            }
            let used = slot.current_storage_bytes();
            if used > 0 || slot.explicit_quotas.load(Ordering::Acquire) {
                storage_usage.push((k.clone(), used));
            }
        }

        QuotaSnapshot {
            quotas,
            storage_usage,
        }
    }

    pub fn import_snapshot(&mut self, snap: QuotaSnapshot) {
        let now_ns = self.now_ns();
        self.default_slot
            .explicit_quotas
            .store(false, Ordering::Release);
        self.default_slot
            .update_quotas(&self.default_quotas, now_ns, true);
        self.default_slot
            .explicit_quotas
            .store(false, Ordering::Release);
        self.default_slot.storage_bytes.store(0, Ordering::Release);

        let mut new_map: HashMap<String, Arc<TenantQuotaSlot>> = HashMap::new();
        for (tenant, q) in snap.quotas {
            if tenant == "default" {
                self.default_slot.update_quotas(&q, now_ns, true);
            } else {
                new_map.insert(tenant, Arc::new(TenantQuotaSlot::new(&q, now_ns, true)));
            }
        }
        for (tenant, used) in snap.storage_usage {
            if tenant == "default" {
                self.default_slot
                    .storage_bytes
                    .store(used as i64, Ordering::Release);
            } else {
                let slot = new_map.entry(tenant).or_insert_with(|| {
                    Arc::new(TenantQuotaSlot::new(&self.default_quotas, now_ns, false))
                });
                slot.storage_bytes.store(used as i64, Ordering::Release);
            }
        }
        *self.tenants.write().unwrap() = new_map;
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
