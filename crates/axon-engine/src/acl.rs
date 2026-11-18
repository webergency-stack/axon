use std::borrow::Cow;
use std::sync::Arc;
use webergency_stack_core::codec::{ConfigValue as Value, FromJson, ToJson};
use webergency_stack_core::error::{CodecError, SecurityError};
use webergency_stack_core::json;
use webergency_stack_core::security::auth::{
    AegisVerifier, ApiKeyEnvironment, ApiKeyService, ApiKeyStore, Effect, PolicyRule, PublicApiKey,
    VerifiedAegisToken,
};
use webergency_stack_core::security::crypto::{Sha256, constant_time_eq, to_hex};

use crate::auth::{AuthIdentity, identity_from_aegis};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Permission {
    MetricsRead,
    StateRead,
    Publish,
    Consume,
    Acknowledge,
    QueueCreate,
    QueueDelete,
    QueuePurge,
    DlqInspect,
    DlqReplay,
    UserManage,
    TenantAdmin,
    SuperRead,
    Admin,
}

impl ToJson for Permission {
    fn to_json(&self) -> Value {
        let name = match self {
            Self::MetricsRead => "MetricsRead",
            Self::StateRead => "StateRead",
            Self::Publish => "Publish",
            Self::Consume => "Consume",
            Self::Acknowledge => "Acknowledge",
            Self::QueueCreate => "QueueCreate",
            Self::QueueDelete => "QueueDelete",
            Self::QueuePurge => "QueuePurge",
            Self::DlqInspect => "DlqInspect",
            Self::DlqReplay => "DlqReplay",
            Self::UserManage => "UserManage",
            Self::TenantAdmin => "TenantAdmin",
            Self::SuperRead => "SuperRead",
            Self::Admin => "Admin",
        };
        Value::String(name.to_string())
    }
}

impl FromJson for Permission {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        let s = String::from_json(val)?;
        match s.as_str() {
            "MetricsRead" => Ok(Self::MetricsRead),
            "StateRead" => Ok(Self::StateRead),
            "Publish" => Ok(Self::Publish),
            "Consume" => Ok(Self::Consume),
            "Acknowledge" => Ok(Self::Acknowledge),
            "QueueCreate" => Ok(Self::QueueCreate),
            "QueueDelete" => Ok(Self::QueueDelete),
            "QueuePurge" => Ok(Self::QueuePurge),
            "DlqInspect" => Ok(Self::DlqInspect),
            "DlqReplay" => Ok(Self::DlqReplay),
            "UserManage" => Ok(Self::UserManage),
            "TenantAdmin" => Ok(Self::TenantAdmin),
            "SuperRead" => Ok(Self::SuperRead),
            "Admin" => Ok(Self::Admin),
            other => Self::from_str_name(other)
                .ok_or_else(|| CodecError::message(format!("Unknown Permission: {other}"))),
        }
    }
}

impl Permission {
    pub fn from_str_name(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "metrics_read" | "metrics-read" | "metrics:read" | "metricsread" | "metrics" => {
                Some(Self::MetricsRead)
            }
            "state_read" | "state-read" | "state:read" | "stateread" | "read" | "readonly" => {
                Some(Self::StateRead)
            }
            "publish" | "pub" => Some(Self::Publish),
            "consume" | "sub" | "subscribe" => Some(Self::Consume),
            "acknowledge" | "ack" => Some(Self::Acknowledge),
            "queue_create" | "queue-create" | "queue:create" | "create_queue" | "queuecreate"
            | "topic_create" | "topic-create" | "topic:create" | "create_topic" | "topiccreate" => {
                Some(Self::QueueCreate)
            }
            "queue_delete" | "queue-delete" | "queue:delete" | "delete_queue" | "queuedelete"
            | "topic_delete" | "topic-delete" | "topic:delete" | "delete_topic" | "topicdelete" => {
                Some(Self::QueueDelete)
            }
            "queue_purge" | "queue-purge" | "queue:purge" | "purge_queue" | "queuepurge"
            | "topic_purge" | "topic:purge" => Some(Self::QueuePurge),
            "dlq_inspect" | "dlq-inspect" | "dlq:inspect" | "dlqinspect" => Some(Self::DlqInspect),
            "dlq_replay" | "dlq-replay" | "dlq:replay" | "dlqreplay" | "dlq:manage"
            | "dlq_manage" => Some(Self::DlqReplay),
            "user_manage" | "user-manage" | "user:manage" | "usermanage" | "user_manager" => {
                Some(Self::UserManage)
            }
            "tenant_admin" | "tenant-admin" | "tenant:admin" | "tenantadmin" => {
                Some(Self::TenantAdmin)
            }
            "super_read" | "super-read" | "super:read" | "superread" | "super_reader"
            | "superreader" => Some(Self::SuperRead),
            "admin" | "super_admin" | "super-admin" | "super:admin" | "superadmin" | "*" => {
                Some(Self::Admin)
            }
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::MetricsRead => "metrics:read",
            Self::StateRead => "state:read",
            Self::Publish => "publish",
            Self::Consume => "consume",
            Self::Acknowledge => "acknowledge",
            Self::QueueCreate => "topic:create",
            Self::QueueDelete => "topic:delete",
            Self::QueuePurge => "queue:purge",
            Self::DlqInspect => "dlq:inspect",
            Self::DlqReplay => "dlq:replay",
            Self::UserManage => "user:manage",
            Self::TenantAdmin => "tenant:admin",
            Self::SuperRead => "super:read",
            Self::Admin => "super:admin",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AxonApiKeyEntry {
    pub id: String,
    pub name: String,
    pub tenant_id: String,
    pub role: String,
    pub permissions: Vec<Permission>,
    pub token_hash: String,
    pub public_key: Option<String>,
    pub service: Option<String>,
    pub environment: Option<String>,
    pub created_at_ms: u64,
}

impl ToJson for AxonApiKeyEntry {
    fn to_json(&self) -> Value {
        json!({
            "id": self.id,
            "name": self.name,
            "tenant_id": self.tenant_id,
            "role": self.role,
            "permissions": self.permissions,
            "token_hash": self.token_hash,
            "public_key": self.public_key,
            "service": self.service,
            "environment": self.environment,
            "created_at_ms": self.created_at_ms,
        })
    }
}

impl FromJson for AxonApiKeyEntry {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        Ok(Self {
            id: val.get_as("id")?,
            name: val.get_as("name")?,
            tenant_id: val.get_as("tenant_id")?,
            role: val.get_as("role")?,
            permissions: val.get_or_default("permissions"),
            token_hash: val.get_as_or("token_hash", String::new()),
            public_key: val.get_as_opt("public_key")?,
            service: val.get_as_opt("service")?,
            environment: val.get_as_opt("environment")?,
            created_at_ms: val.get_or_default("created_at_ms"),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AxonUserEntry {
    pub name: String,
    pub tenant_id: String,
    pub role: String,
    pub permissions: Vec<Permission>,
    pub password_hash: String,
    pub created_at_ms: u64,
}

impl ToJson for AxonUserEntry {
    fn to_json(&self) -> Value {
        json!({
            "name": self.name,
            "tenant_id": self.tenant_id,
            "role": self.role,
            "permissions": self.permissions,
            "password_hash": self.password_hash,
            "created_at_ms": self.created_at_ms,
        })
    }
}

impl FromJson for AxonUserEntry {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        Ok(Self {
            name: val.get_as("name")?,
            tenant_id: val.get_as("tenant_id")?,
            role: val.get_as("role")?,
            permissions: val.get_or_default("permissions"),
            password_hash: val.get_as("password_hash")?,
            created_at_ms: val.get_or_default("created_at_ms"),
        })
    }
}

pub fn permission_to_aegis_action(perm: Permission) -> &'static str {
    match perm {
        Permission::MetricsRead => "metrics:read",
        Permission::StateRead => "state:read",
        Permission::Publish => "publish",
        Permission::Consume => "subscribe",
        Permission::Acknowledge => "ack",
        Permission::QueueCreate => "queue:create",
        Permission::QueueDelete => "queue:delete",
        Permission::QueuePurge => "queue:purge",
        Permission::DlqInspect => "dlq:inspect",
        Permission::DlqReplay => "dlq:replay",
        Permission::UserManage => "user:manage",
        Permission::TenantAdmin => "tenant:admin",
        Permission::SuperRead => "super:read",
        Permission::Admin => "super:admin",
    }
}

fn normalize_mqtt_filter_cow(filter: &str) -> Option<Cow<'_, str>> {
    if filter.is_empty() {
        return None;
    }
    if !filter.contains("//")
        && !filter.starts_with('/')
        && !filter.ends_with('/')
        && !filter.contains('#')
        && !filter.contains('+')
    {
        return Some(Cow::Borrowed(filter));
    }
    let segs: Vec<&str> = filter.split('/').collect();
    if segs.iter().any(|s| s.is_empty()) {
        return None;
    }
    let mut out = Vec::with_capacity(segs.len());
    for (idx, seg) in segs.iter().enumerate() {
        if *seg == "#" {
            if idx + 1 != segs.len() {
                return None;
            }
            out.push("**");
        } else if *seg == "+" {
            out.push("*");
        } else if seg.contains('#') || seg.contains('+') {
            return None;
        } else {
            out.push(*seg);
        }
    }
    Some(Cow::Owned(out.join("/")))
}

/// Validates and translates MQTT `+`/`#` wildcards into canonical Aegis `*`/`**` segments.
pub fn normalize_mqtt_filter_to_aegis(filter: &str) -> Option<String> {
    normalize_mqtt_filter_cow(filter).map(Cow::into_owned)
}

/// Returns true if an Aegis queue target crosses tenant boundaries for `tenant_id`.
pub fn is_cross_tenant_aegis_queue(tenant_id: &str, queue: &str) -> bool {
    let raw = queue.strip_prefix("queue:").unwrap_or(queue);
    if tenant_id == "*" || raw == "*" {
        return false;
    }
    if tenant_id == "default" {
        if let Some((prefix, _)) = raw.split_once('/') {
            return prefix != "default";
        }
        return false;
    }
    match raw.split_once('/') {
        Some((prefix, rest)) => prefix != tenant_id || rest.is_empty(),
        None => true,
    }
}

/// Builds canonical Aegis resource candidate names (`topic:`/`queue:`) for a queue and optional topic.
pub fn build_aegis_resource_candidates(queue: &str, topic: Option<&str>) -> Option<Vec<String>> {
    if let Some(t) = topic.filter(|s| !s.is_empty()) {
        let raw_topic = t.strip_prefix("topic:").unwrap_or(t);
        let raw_queue = queue.strip_prefix("queue:").unwrap_or(queue);
        let norm_t = normalize_mqtt_filter_cow(raw_topic)?;
        let norm_q = normalize_mqtt_filter_cow(raw_queue)?;
        Some(vec![
            format!("topic:{}/{}", norm_q, norm_t),
            format!("topic:{}", norm_t),
        ])
    } else {
        let raw_queue = queue.strip_prefix("queue:").unwrap_or(queue);
        let norm_q = normalize_mqtt_filter_cow(raw_queue)?;
        Some(vec![format!("queue:{}", norm_q)])
    }
}

pub fn hash_secret_hex(secret: &str) -> String {
    to_hex(&Sha256::digest(secret.as_bytes()))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AclRule {
    pub tenant_id: String,
    pub role: String,
    pub permissions: Vec<Permission>,
    pub pattern: String,
}

fn default_all_tenants() -> String {
    "*".to_string()
}

impl ToJson for AclRule {
    fn to_json(&self) -> Value {
        json!({
            "tenant_id": self.tenant_id,
            "role": self.role,
            "permissions": self.permissions,
            "pattern": self.pattern,
        })
    }
}

impl FromJson for AclRule {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        Ok(Self {
            tenant_id: val.get_as_or("tenant_id", default_all_tenants()),
            role: val.get_as("role")?,
            permissions: val.get_as("permissions")?,
            pattern: val.get_as("pattern")?,
        })
    }
}

impl AclRule {
    pub fn new(
        role: impl Into<String>,
        permissions: Vec<Permission>,
        pattern: impl Into<String>,
    ) -> Self {
        Self {
            tenant_id: "*".into(),
            role: role.into(),
            permissions,
            pattern: pattern.into(),
        }
    }

    pub fn new_tenant(
        tenant_id: impl Into<String>,
        role: impl Into<String>,
        permissions: Vec<Permission>,
        pattern: impl Into<String>,
    ) -> Self {
        Self {
            tenant_id: tenant_id.into(),
            role: role.into(),
            permissions,
            pattern: pattern.into(),
        }
    }
}

#[derive(Debug)]
pub struct AclEngine {
    rules: Vec<AclRule>,
    api_keys: Vec<AxonApiKeyEntry>,
    users: Vec<AxonUserEntry>,
    acl_epoch: u64,
    key_store: ApiKeyStore,
    aegis_verifier: Arc<AegisVerifier>,
}

impl Default for AclEngine {
    fn default() -> Self {
        Self {
            rules: Vec::new(),
            api_keys: Vec::new(),
            users: Vec::new(),
            acl_epoch: 0,
            key_store: ApiKeyStore::for_service(ApiKeyService::Axon),
            aegis_verifier: Arc::new(AegisVerifier::new()),
        }
    }
}

impl AclEngine {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn set_aegis_verifier(&mut self, verifier: Arc<AegisVerifier>) {
        self.aegis_verifier = verifier;
    }

    pub fn aegis_verifier(&self) -> &Arc<AegisVerifier> {
        &self.aegis_verifier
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

    pub fn revoke_aegis_token(&self, token_id: impl Into<String>, expires_at_ms: Option<u64>) {
        self.aegis_verifier.revoke_token(token_id, expires_at_ms);
    }

    fn sync_entry_to_store(&self, entry: &AxonApiKeyEntry) {
        if let Some(ref pk_hex) = entry.public_key {
            let svc = entry
                .service
                .as_deref()
                .and_then(ApiKeyService::parse)
                .unwrap_or(ApiKeyService::Axon);
            let env = entry
                .environment
                .as_deref()
                .and_then(ApiKeyEnvironment::parse)
                .unwrap_or(ApiKeyEnvironment::Live);
            if let Ok(pub_entry) =
                PublicApiKey::from_public_key_hex(&entry.id, svc, env, pk_hex, entry.created_at_ms)
            {
                self.key_store.insert(pub_entry);
            }
        }
    }

    fn identity_from_key_entry(key: &AxonApiKeyEntry) -> AuthIdentity {
        let mut roles = vec![key.role.clone()];
        for p in &key.permissions {
            roles.push(p.as_str().to_string());
        }
        AuthIdentity {
            subject: format!("apikey:{}", key.name),
            tenant_id: key.tenant_id.clone(),
            role: key.role.clone(),
            roles,
            aegis: None,
        }
    }

    pub fn acl_epoch(&self) -> u64 {
        self.acl_epoch
    }

    pub fn rules(&self) -> &[AclRule] {
        &self.rules
    }

    pub fn add_rule(&mut self, rule: AclRule) {
        self.rules.push(rule);
        self.acl_epoch += 1;
    }

    pub fn remove_rules_for_role(&mut self, role: &str) -> usize {
        let prev_len = self.rules.len();
        self.rules.retain(|r| r.role != role);
        let removed = prev_len - self.rules.len();
        if removed > 0 {
            self.acl_epoch += 1;
        }
        removed
    }

    pub fn remove_rules_for_tenant(&mut self, tenant_id: &str) -> usize {
        let prev_len = self.rules.len();
        self.rules.retain(|r| r.tenant_id != tenant_id);
        let removed = prev_len - self.rules.len();
        if removed > 0 {
            self.acl_epoch += 1;
        }
        removed
    }

    pub fn upsert_api_key(&mut self, entry: AxonApiKeyEntry) {
        self.api_keys.retain(|k| {
            let keep =
                k.id != entry.id && !(k.name == entry.name && k.tenant_id == entry.tenant_id);
            if !keep {
                let _ = self.key_store.remove(&k.id);
            }
            keep
        });
        self.sync_entry_to_store(&entry);
        self.api_keys.push(entry);
        self.acl_epoch += 1;
    }

    pub fn revoke_api_key(&mut self, id_or_name: &str, tenant_filter: Option<&str>) -> bool {
        let prev = self.api_keys.len();
        self.api_keys.retain(|k| {
            let matches_id = k.id == id_or_name || k.name == id_or_name;
            let matches_tenant = tenant_filter.is_none_or(|tf| tf == "*" || k.tenant_id == tf);
            let remove = matches_id && matches_tenant;
            if remove {
                let _ = self.key_store.remove(&k.id);
            }
            !remove
        });
        let changed = self.api_keys.len() != prev;
        if changed {
            self.acl_epoch += 1;
        }
        changed
    }

    pub fn list_api_keys(&self, tenant_filter: Option<&str>) -> Vec<AxonApiKeyEntry> {
        self.api_keys
            .iter()
            .filter(|k| tenant_filter.is_none_or(|tf| tf == "*" || k.tenant_id == tf))
            .cloned()
            .collect()
    }

    pub fn upsert_user(&mut self, user: AxonUserEntry) {
        self.users
            .retain(|u| !(u.name == user.name && u.tenant_id == user.tenant_id));
        self.users.push(user);
        self.acl_epoch += 1;
    }

    pub fn remove_user(&mut self, name: &str, tenant_filter: Option<&str>) -> bool {
        let prev = self.users.len();
        self.users.retain(|u| {
            let matches_name = u.name == name;
            let matches_tenant = tenant_filter.is_none_or(|tf| tf == "*" || u.tenant_id == tf);
            !(matches_name && matches_tenant)
        });
        let changed = self.users.len() != prev;
        if changed {
            self.acl_epoch += 1;
        }
        changed
    }

    pub fn list_users(&self, tenant_filter: Option<&str>) -> Vec<AxonUserEntry> {
        self.users
            .iter()
            .filter(|u| tenant_filter.is_none_or(|tf| tf == "*" || u.tenant_id == tf))
            .cloned()
            .collect()
    }

    /// Authenticate an Ed25519 signed API key challenge (validating key, timestamp, signature, and nonce replay).
    pub fn authenticate_signature(
        &self,
        key_id: &str,
        timestamp_ms: u64,
        nonce: &str,
        signature_hex: &str,
        now_ms: u64,
    ) -> Result<AuthIdentity, SecurityError> {
        let pub_key = self.key_store.validate_challenge_at(
            key_id,
            timestamp_ms,
            nonce,
            signature_hex,
            now_ms,
        )?;
        let entry = self
            .api_keys
            .iter()
            .find(|k| k.id == pub_key.key_id)
            .ok_or(SecurityError::AuthenticationFailed)?;
        Ok(Self::identity_from_key_entry(entry))
    }

    /// Authenticate a dynamic API key (`sk_<env>_axon_<id>_<seed>`, `<prefix>_...`, or legacy hashed token) or dynamic user (`username:password` or `password` with `subject_hint`).
    pub fn authenticate_dynamic(
        &self,
        token: &str,
        subject_hint: Option<&str>,
    ) -> Option<AuthIdentity> {
        if !token.starts_with("sk_") && self.aegis_verifier.matches_prefix(token) {
            return self
                .aegis_verifier
                .verify(token)
                .ok()
                .map(identity_from_aegis);
        }

        if token.starts_with("sk_") {
            if let Ok(pub_key) = self.key_store.validate_raw_key(token)
                && let Some(key) = self.api_keys.iter().find(|k| k.id == pub_key.key_id)
            {
                return Some(Self::identity_from_key_entry(key));
            }
            return None;
        }

        let token_hash = hash_secret_hex(token);
        for key in &self.api_keys {
            if !key.token_hash.is_empty()
                && constant_time_eq(key.token_hash.as_bytes(), token_hash.as_bytes())
            {
                return Some(Self::identity_from_key_entry(key));
            }
        }

        // Check `username:password` format or `subject_hint` + `password`
        if let Some((uname, pwd)) = token.split_once(':') {
            let pwd_hash = hash_secret_hex(pwd);
            for user in &self.users {
                if user.name == uname
                    && constant_time_eq(user.password_hash.as_bytes(), pwd_hash.as_bytes())
                {
                    let mut roles = vec![user.role.clone()];
                    for p in &user.permissions {
                        roles.push(p.as_str().to_string());
                    }
                    return Some(AuthIdentity {
                        subject: user.name.clone(),
                        tenant_id: user.tenant_id.clone(),
                        role: user.role.clone(),
                        roles,
                        aegis: None,
                    });
                }
            }
        }

        if let Some(subj) = subject_hint {
            for user in &self.users {
                if user.name == subj
                    && constant_time_eq(user.password_hash.as_bytes(), token_hash.as_bytes())
                {
                    let mut roles = vec![user.role.clone()];
                    for p in &user.permissions {
                        roles.push(p.as_str().to_string());
                    }
                    return Some(AuthIdentity {
                        subject: user.name.clone(),
                        tenant_id: user.tenant_id.clone(),
                        role: user.role.clone(),
                        roles,
                        aegis: None,
                    });
                }
            }
        }

        None
    }

    fn is_target_identity_allowed(
        target_role: &str,
        target_perms: &[String],
        allow_tenant_admin: bool,
    ) -> bool {
        // Cannot grant super_admin or super_reader
        let lower_role = target_role.trim().to_ascii_lowercase();
        if matches!(
            lower_role.as_str(),
            "admin"
                | "super_admin"
                | "super-admin"
                | "super:admin"
                | "superadmin"
                | "super_reader"
                | "super-reader"
                | "super_read"
                | "super-read"
                | "super:read"
                | "superread"
        ) {
            return false;
        }

        for p in target_perms {
            if let Some(parsed) = Permission::from_str_name(p)
                && matches!(parsed, Permission::Admin | Permission::SuperRead)
            {
                return false;
            }
        }

        // A user_manager who is not tenant_admin cannot grant tenant_admin
        if !allow_tenant_admin {
            if matches!(
                lower_role.as_str(),
                "tenant_admin" | "tenant-admin" | "tenant:admin" | "tenantadmin"
            ) {
                return false;
            }
            for p in target_perms {
                if Permission::from_str_name(p) == Some(Permission::TenantAdmin) {
                    return false;
                }
            }
        }

        true
    }

    /// Privilege-escalation guard for creating/updating/deleting users, API keys, and ACLs.
    pub fn can_manage_identity(
        &self,
        caller_tenant: &str,
        caller_roles: &[String],
        target_tenant: &str,
        target_role: &str,
        target_perms: &[String],
    ) -> bool {
        if Self::has_super_admin_role(caller_roles) {
            return true;
        }

        // Caller must have UserManage or TenantAdmin within their own tenant
        let can_manage =
            self.is_authorized_tenant(caller_tenant, caller_roles, Permission::UserManage, "*")
                || self.is_authorized_tenant(
                    caller_tenant,
                    caller_roles,
                    Permission::TenantAdmin,
                    "*",
                );
        if !can_manage {
            return false;
        }

        // Single-tenant manager cannot manage "*" or another tenant
        if caller_tenant == "*" || target_tenant == "*" || target_tenant != caller_tenant {
            return false;
        }

        let is_tenant_admin =
            self.is_authorized_tenant(caller_tenant, caller_roles, Permission::TenantAdmin, "*");
        Self::is_target_identity_allowed(target_role, target_perms, is_tenant_admin)
    }

    /// Privilege-escalation guard for identity/ACL mutations when an Aegis token may be active.
    #[allow(clippy::too_many_arguments)]
    pub fn can_manage_identity_with_aegis(
        &self,
        caller_tenant: &str,
        caller_roles: &[String],
        aegis: Option<&VerifiedAegisToken>,
        target_tenant: &str,
        target_role: &str,
        target_perms: &[String],
        require_tenant_admin: bool,
        now_ms: u64,
    ) -> bool {
        let Some(tok) = aegis else {
            if Self::has_super_admin_role(caller_roles) {
                return true;
            }
            if require_tenant_admin
                && !self.is_authorized_tenant(
                    caller_tenant,
                    caller_roles,
                    Permission::TenantAdmin,
                    "*",
                )
            {
                return false;
            }
            return self.can_manage_identity(
                caller_tenant,
                caller_roles,
                target_tenant,
                target_role,
                target_perms,
            );
        };

        if caller_tenant == "*"
            && self.authorize_with_aegis(
                caller_tenant,
                caller_roles,
                Some(tok),
                Permission::Admin,
                "*",
                None,
                now_ms,
            )
        {
            return true;
        }

        if target_tenant == "*" || (caller_tenant != "*" && target_tenant != caller_tenant) {
            return false;
        }

        let has_tenant_admin = self.authorize_with_aegis(
            caller_tenant,
            caller_roles,
            Some(tok),
            Permission::TenantAdmin,
            "*",
            None,
            now_ms,
        );
        let allowed = has_tenant_admin
            || (!require_tenant_admin
                && self.authorize_with_aegis(
                    caller_tenant,
                    caller_roles,
                    Some(tok),
                    Permission::UserManage,
                    "*",
                    None,
                    now_ms,
                ));
        if !allowed {
            return false;
        }

        Self::is_target_identity_allowed(target_role, target_perms, has_tenant_admin)
    }

    pub fn has_super_admin_role(roles: &[String]) -> bool {
        roles.iter().any(|r| {
            matches!(
                r.trim().to_ascii_lowercase().as_str(),
                "admin" | "super_admin" | "super-admin" | "super:admin" | "superadmin"
            )
        })
    }

    pub fn has_super_read_role(roles: &[String]) -> bool {
        Self::has_super_admin_role(roles)
            || roles.iter().any(|r| {
                matches!(
                    r.trim().to_ascii_lowercase().as_str(),
                    "super_reader"
                        | "super-reader"
                        | "super_read"
                        | "super-read"
                        | "super:read"
                        | "superread"
                )
            })
    }

    pub fn export_snapshot(&self) -> AclSnapshot {
        AclSnapshot {
            rules: self.rules.clone(),
            api_keys: self.api_keys.clone(),
            users: self.users.clone(),
            acl_epoch: self.acl_epoch,
        }
    }

    pub fn import_snapshot(&mut self, snap: AclSnapshot) {
        self.rules = snap.rules;
        self.api_keys = snap.api_keys;
        self.users = snap.users;
        self.acl_epoch = snap.acl_epoch;
        self.key_store.clear_keys();
        for key in &self.api_keys {
            self.sync_entry_to_store(key);
        }
    }

    #[allow(dead_code)]
    fn is_cross_tenant_target(&self, tenant_id: &str, target: &str) -> bool {
        if tenant_id != "*"
            && let Some((target_tenant, _)) = target.split_once('/')
            && target_tenant != tenant_id
            && target_tenant != "default"
            && (self.rules.iter().any(|r| r.tenant_id == target_tenant)
                || self.api_keys.iter().any(|k| k.tenant_id == target_tenant)
                || self.users.iter().any(|u| u.tenant_id == target_tenant))
        {
            return true;
        }
        false
    }

    /// Multi-tenant authorization check with optional verified Aegis token attenuation enforcement.
    pub fn authorize_with_aegis(
        &self,
        tenant_id: &str,
        roles: &[String],
        aegis: Option<&VerifiedAegisToken>,
        perm: Permission,
        queue: &str,
        topic: Option<&str>,
        now_ms: u64,
    ) -> bool {
        self.authorize_any_with_aegis(tenant_id, roles, aegis, &[perm], queue, topic, now_ms)
    }

    /// Evaluates one or more candidate permissions against tenant RBAC/ACL state and an Aegis chain.
    pub fn authorize_any_with_aegis(
        &self,
        tenant_id: &str,
        roles: &[String],
        aegis: Option<&VerifiedAegisToken>,
        perms: &[Permission],
        queue: &str,
        topic: Option<&str>,
        now_ms: u64,
    ) -> bool {
        let check_tenant = |perm: Permission| -> bool {
            if let Some(t) = topic.filter(|s| !s.is_empty()) {
                self.is_authorized_tenant(tenant_id, roles, perm, &format!("{}/{}", queue, t))
                    || self.is_authorized_tenant(tenant_id, roles, perm, queue)
                    || self.is_authorized_tenant(tenant_id, roles, perm, t)
            } else {
                self.is_authorized_tenant(tenant_id, roles, perm, queue)
            }
        };

        let Some(tok) = aegis else {
            return perms.iter().any(|&p| check_tenant(p));
        };

        if is_cross_tenant_aegis_queue(tenant_id, queue) {
            return false;
        }
        if !self.aegis_verifier.is_verified_token_active(tok, now_ms) {
            return false;
        }

        let candidates: Vec<String> = if topic.is_none_or(|s| s.is_empty()) && queue == "*" {
            vec!["**".to_string()]
        } else {
            let Some(built) = build_aegis_resource_candidates(queue, topic) else {
                return false;
            };
            built
        };

        let mut candidate_refs: [(&str, &str); 3] = [("axon", ""); 3];
        let count = candidates.len().min(3);
        for i in 0..count {
            candidate_refs[i] = ("axon", candidates[i].as_str());
        }
        let target_slice = &candidate_refs[..count];

        let inline_rules = tok.has_inline_block0_rules();
        for &perm in perms {
            if perm == Permission::Admin && tenant_id != "*" {
                continue;
            }
            let action = permission_to_aegis_action(perm);
            if inline_rules {
                if tok.can_any(target_slice, action, None) {
                    return true;
                }
            } else if check_tenant(perm) {
                let base_rule = PolicyRule {
                    effect: Effect::Allow,
                    domain: "axon".to_string(),
                    resource: "**".to_string(),
                    actions: vec![action.to_string()],
                };
                if tok.can_any(target_slice, action, Some(std::slice::from_ref(&base_rule))) {
                    return true;
                }
            }
        }
        false
    }

    /// Legacy single-role check (assumes global/wildcard tenant)
    pub fn is_authorized(&self, role: &str, perm: Permission, target: &str) -> bool {
        self.is_authorized_tenant("*", &[role.to_string()], perm, target)
    }

    /// Multi-tenant role & permission authorization check
    pub fn is_authorized_tenant(
        &self,
        tenant_id: &str,
        roles: &[String],
        perm: Permission,
        target: &str,
    ) -> bool {
        // 1. SuperAdmin bypass
        if Self::has_super_admin_role(roles) {
            return true;
        }

        // 2. SuperRead: read-only access across all tenants
        if Self::has_super_read_role(roles)
            && matches!(
                perm,
                Permission::MetricsRead
                    | Permission::StateRead
                    | Permission::DlqInspect
                    | Permission::SuperRead
            )
        {
            return true;
        }

        // 3. Cross-tenant access guard:
        // If target explicitly qualifies another known tenant (<other>/<queue>),
        // reject access unless caller is wildcard "*" or super role.
        if self.is_cross_tenant_target(tenant_id, target) {
            return false;
        }

        // 4. Built-in role & direct permission evaluation (scoped to caller's tenant)
        for r in roles {
            if Self::role_grants_builtin_permission(r, perm) {
                return true;
            }
        }

        // 5. Evaluate explicit ACL rules
        let stripped_target = target
            .strip_prefix(tenant_id)
            .and_then(|s| s.strip_prefix('/'))
            .unwrap_or(target);

        for rule in &self.rules {
            let tenant_matches = rule.tenant_id == "*" || rule.tenant_id == tenant_id;
            if !tenant_matches {
                continue;
            }

            let role_matches = rule.role == "*" || roles.iter().any(|r| r == &rule.role);
            if !role_matches {
                continue;
            }

            let perm_matches = rule.permissions.contains(&perm)
                || rule.permissions.contains(&Permission::Admin)
                || (!matches!(perm, Permission::Admin | Permission::SuperRead)
                    && rule.permissions.contains(&Permission::TenantAdmin));

            if !perm_matches {
                continue;
            }

            if matches_acl_pattern(&rule.pattern, target)
                || (stripped_target != target
                    && matches_acl_pattern(&rule.pattern, stripped_target))
            {
                return true;
            }
        }

        false
    }

    fn role_grants_builtin_permission(role_or_perm: &str, requested: Permission) -> bool {
        let lower = role_or_perm.trim().to_ascii_lowercase();
        match lower.as_str() {
            "tenant_admin" | "tenant-admin" | "tenant:admin" | "tenantadmin" => {
                !matches!(requested, Permission::Admin | Permission::SuperRead)
            }
            "user_manager" | "user-manager" | "user:manage" | "user_manage" | "usermanage" => {
                matches!(
                    requested,
                    Permission::UserManage | Permission::StateRead | Permission::MetricsRead
                )
            }
            "topic_creator" | "topic-creator" | "queue_creator" | "queue-creator"
            | "topic:create" | "topic_create" | "queue:create" | "queue_create" => {
                matches!(
                    requested,
                    Permission::QueueCreate | Permission::StateRead | Permission::MetricsRead
                )
            }
            "topic_deleter" | "topic-deleter" | "queue_deleter" | "queue-deleter"
            | "topic:delete" | "topic_delete" | "queue:delete" | "queue_delete" => {
                matches!(
                    requested,
                    Permission::QueueDelete
                        | Permission::QueuePurge
                        | Permission::StateRead
                        | Permission::MetricsRead
                )
            }
            "metrics_viewer" | "metrics-viewer" | "metrics:read" | "metrics_read" | "metrics" => {
                matches!(requested, Permission::MetricsRead)
            }
            "readonly" | "viewer" | "reader" | "state:read" | "state_read" => {
                matches!(
                    requested,
                    Permission::MetricsRead | Permission::StateRead | Permission::DlqInspect
                )
            }
            _ => {
                if let Some(parsed) = Permission::from_str_name(&lower) {
                    parsed == requested
                } else {
                    false
                }
            }
        }
    }
}

pub fn matches_acl_pattern(pattern: &str, target: &str) -> bool {
    if pattern == "*" || pattern == target {
        return true;
    }

    let mut p_iter = pattern.split(['/', '.']).peekable();
    let mut t_iter = target.split(['/', '.']);

    loop {
        match p_iter.next() {
            None => return t_iter.next().is_none(),
            Some("#" | "**") => return true,
            Some("*") if p_iter.peek().is_none() => return true,
            Some(p) => match t_iter.next() {
                Some(t) if p == "+" || p == "*" || p == t => continue,
                _ => return false,
            },
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct AclSnapshot {
    pub rules: Vec<AclRule>,
    pub api_keys: Vec<AxonApiKeyEntry>,
    pub users: Vec<AxonUserEntry>,
    pub acl_epoch: u64,
}

impl ToJson for AclSnapshot {
    fn to_json(&self) -> Value {
        json!({
            "rules": self.rules,
            "api_keys": self.api_keys,
            "users": self.users,
            "acl_epoch": self.acl_epoch,
        })
    }
}

impl FromJson for AclSnapshot {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        Ok(Self {
            rules: val.get_as("rules")?,
            api_keys: val.get_or_default("api_keys"),
            users: val.get_or_default("users"),
            acl_epoch: val.get_as("acl_epoch")?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};
    use webergency_stack_core::security::auth::{AegisBlock, AegisToken, ClaimValue};
    use webergency_stack_core::security::crypto::ed25519::Ed25519Keypair;

    fn now_ms() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64
    }

    fn sign_and_verify(
        verifier: &AegisVerifier,
        kp: &Ed25519Keypair,
        block: AegisBlock,
        now: u64,
    ) -> VerifiedAegisToken {
        let tok = AegisToken::create("root", kp, block)
            .unwrap()
            .seal()
            .unwrap()
            .encode()
            .unwrap();
        verifier.verify_at(&tok, now).unwrap()
    }

    #[test]
    fn test_normalize_mqtt_and_strict_topic_queue_candidates() {
        assert_eq!(normalize_mqtt_filter_to_aegis(""), None);
        assert_eq!(normalize_mqtt_filter_to_aegis("a//b"), None);
        assert_eq!(normalize_mqtt_filter_to_aegis("/a"), None);
        assert_eq!(normalize_mqtt_filter_to_aegis("a/#/b"), None);
        assert_eq!(normalize_mqtt_filter_to_aegis("a+"), None);
        assert_eq!(
            normalize_mqtt_filter_to_aegis("sensors/+/temp/#").as_deref(),
            Some("sensors/*/temp/**")
        );

        assert_eq!(
            build_aegis_resource_candidates("acme/events", Some("user/+/alert/#")).unwrap(),
            vec![
                "topic:acme/events/user/*/alert/**".to_string(),
                "topic:user/*/alert/**".to_string(),
            ]
        );
        assert_eq!(
            build_aegis_resource_candidates("acme/jobs", None).unwrap(),
            vec!["queue:acme/jobs".to_string()]
        );
        assert_eq!(
            build_aegis_resource_candidates("acme/jobs", Some("")).unwrap(),
            vec!["queue:acme/jobs".to_string()]
        );
    }

    #[test]
    fn test_is_cross_tenant_aegis_queue() {
        assert!(!is_cross_tenant_aegis_queue("*", "acme/jobs"));
        assert!(!is_cross_tenant_aegis_queue("acme", "*"));
        assert!(!is_cross_tenant_aegis_queue("acme", "acme/jobs"));
        assert!(!is_cross_tenant_aegis_queue("acme", "queue:acme/jobs"));
        assert!(is_cross_tenant_aegis_queue("acme", "jobs"));
        assert!(is_cross_tenant_aegis_queue("acme", "default/jobs"));
        assert!(is_cross_tenant_aegis_queue("acme", "other/jobs"));
        assert!(is_cross_tenant_aegis_queue("acme", "acme/"));

        assert!(!is_cross_tenant_aegis_queue("default", "jobs"));
        assert!(!is_cross_tenant_aegis_queue("default", "default/jobs"));
        assert!(is_cross_tenant_aegis_queue("default", "acme/jobs"));
    }

    #[test]
    fn test_authorize_any_with_aegis_inline_base_rule_and_admin_guard() {
        let kp = Ed25519Keypair::generate().unwrap();
        let now = now_ms();
        let mut acls = AclEngine::new();
        acls.add_rule(AclRule::new_tenant(
            "acme",
            "worker",
            vec![Permission::Publish, Permission::Consume],
            "acme/**",
        ));
        acls.aegis_verifier()
            .register_root_key_hex("root", &kp.public_key_hex())
            .unwrap();

        // Non-inline token relies on base RBAC rule narrowed to queue:acme/jobs.
        let root_no_rules = AegisToken::create(
            "root",
            &kp,
            AegisBlock::builder()
                .claim("sub", ClaimValue::String("w1".into()))
                .claim("tenant", ClaimValue::String("acme".into()))
                .claim("roles", ClaimValue::StringList(vec!["worker".into()]))
                .exp_ms(now + 60_000)
                .build()
                .unwrap(),
        )
        .unwrap();
        let child_q = AegisBlock::builder()
            .allow("axon", "queue:acme/jobs", ["publish"])
            .build()
            .unwrap();
        let narrowed = acls
            .aegis_verifier()
            .verify_at(
                &root_no_rules
                    .narrow(child_q)
                    .unwrap()
                    .seal()
                    .unwrap()
                    .encode()
                    .unwrap(),
                now,
            )
            .unwrap();
        assert!(acls.authorize_with_aegis(
            "acme",
            &["worker".into()],
            Some(&narrowed),
            Permission::Publish,
            "acme/jobs",
            None,
            now,
        ));
        assert!(!acls.authorize_with_aegis(
            "acme",
            &["worker".into()],
            Some(&narrowed),
            Permission::Consume,
            "acme/jobs",
            None,
            now,
        ));
        assert!(!acls.authorize_with_aegis(
            "acme",
            &["worker".into()],
            Some(&narrowed),
            Permission::Publish,
            "other/jobs",
            None,
            now,
        ));

        // Permission::Admin maps to "super:admin" and is blocked when tenant_id != "*".
        assert_eq!(permission_to_aegis_action(Permission::Admin), "super:admin");
        let tenant_star = sign_and_verify(
            acls.aegis_verifier(),
            &kp,
            AegisBlock::builder()
                .claim("tenant", ClaimValue::String("acme".into()))
                .exp_ms(now + 60_000)
                .allow("axon", "**", ["*"])
                .build()
                .unwrap(),
            now,
        );
        assert!(!acls.authorize_with_aegis(
            "acme",
            &[],
            Some(&tenant_star),
            Permission::Admin,
            "*",
            None,
            now,
        ));

        let global_super = sign_and_verify(
            acls.aegis_verifier(),
            &kp,
            AegisBlock::builder()
                .claim("tenant", ClaimValue::String("*".into()))
                .exp_ms(now + 60_000)
                .allow("axon", "**", ["super:admin"])
                .build()
                .unwrap(),
            now,
        );
        assert!(acls.authorize_with_aegis(
            "*",
            &[],
            Some(&global_super),
            Permission::Admin,
            "*",
            None,
            now,
        ));
    }

    #[test]
    fn test_can_manage_identity_with_aegis_containment() {
        let kp = Ed25519Keypair::generate().unwrap();
        let now = now_ms();
        let acls = AclEngine::new();
        acls.aegis_verifier()
            .register_root_key_hex("root", &kp.public_key_hex())
            .unwrap();

        // Attenuated user:manage token carrying Block 0 super_admin role cannot escalate
        let user_mgr = sign_and_verify(
            acls.aegis_verifier(),
            &kp,
            AegisBlock::builder()
                .claim("tenant", ClaimValue::String("acme".into()))
                .claim("roles", ClaimValue::StringList(vec!["super_admin".into()]))
                .exp_ms(now + 60_000)
                .allow("axon", "**", ["user:manage"])
                .build()
                .unwrap(),
            now,
        );
        assert!(!acls.can_manage_identity_with_aegis(
            "acme",
            &["super_admin".into()],
            Some(&user_mgr),
            "acme",
            "super_admin",
            &[],
            false,
            now,
        ));
        assert!(!acls.can_manage_identity_with_aegis(
            "acme",
            &["super_admin".into()],
            Some(&user_mgr),
            "acme",
            "tenant_admin",
            &[],
            false,
            now,
        ));
        assert!(!acls.can_manage_identity_with_aegis(
            "acme",
            &["super_admin".into()],
            Some(&user_mgr),
            "acme",
            "worker",
            &[],
            true,
            now,
        ));
        assert!(acls.can_manage_identity_with_aegis(
            "acme",
            &["super_admin".into()],
            Some(&user_mgr),
            "acme",
            "worker",
            &["Publish".into()],
            false,
            now,
        ));

        // Roleless inline-rule tenant:admin token works within own tenant
        let roleless_ta = sign_and_verify(
            acls.aegis_verifier(),
            &kp,
            AegisBlock::builder()
                .claim("tenant", ClaimValue::String("acme".into()))
                .exp_ms(now + 60_000)
                .allow("axon", "**", ["tenant:admin"])
                .build()
                .unwrap(),
            now,
        );
        assert!(acls.can_manage_identity_with_aegis(
            "acme",
            &[],
            Some(&roleless_ta),
            "acme",
            "tenant_admin",
            &[],
            true,
            now,
        ));
        assert!(!acls.can_manage_identity_with_aegis(
            "acme",
            &[],
            Some(&roleless_ta),
            "other",
            "worker",
            &[],
            false,
            now,
        ));

        // Wildcard tenant:admin Aegis operator can manage specific tenant "acme", not "*" or super_admin
        let wildcard_ta = sign_and_verify(
            acls.aegis_verifier(),
            &kp,
            AegisBlock::builder()
                .claim("tenant", ClaimValue::String("*".into()))
                .exp_ms(now + 60_000)
                .allow("axon", "**", ["tenant:admin"])
                .build()
                .unwrap(),
            now,
        );
        assert!(acls.can_manage_identity_with_aegis(
            "*",
            &[],
            Some(&wildcard_ta),
            "acme",
            "worker",
            &[],
            true,
            now,
        ));
        assert!(!acls.can_manage_identity_with_aegis(
            "*",
            &[],
            Some(&wildcard_ta),
            "*",
            "worker",
            &[],
            false,
            now,
        ));
        assert!(!acls.can_manage_identity_with_aegis(
            "*",
            &[],
            Some(&wildcard_ta),
            "acme",
            "super_admin",
            &[],
            false,
            now,
        ));
    }
}
