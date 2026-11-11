use webergency_stack_core::codec::{ConfigValue as Value, FromJson, ToJson};
use webergency_stack_core::error::CodecError;
use webergency_stack_core::json;
use webergency_stack_core::security::crypto::{Sha256, constant_time_eq, to_hex};

use crate::auth::AuthIdentity;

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
            token_hash: val.get_as("token_hash")?,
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

#[derive(Debug, Default)]
pub struct AclEngine {
    rules: Vec<AclRule>,
    api_keys: Vec<AxonApiKeyEntry>,
    users: Vec<AxonUserEntry>,
    acl_epoch: u64,
}

impl AclEngine {
    pub fn new() -> Self {
        Self::default()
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
            k.id != entry.id && !(k.name == entry.name && k.tenant_id == entry.tenant_id)
        });
        self.api_keys.push(entry);
        self.acl_epoch += 1;
    }

    pub fn revoke_api_key(&mut self, id_or_name: &str, tenant_filter: Option<&str>) -> bool {
        let prev = self.api_keys.len();
        self.api_keys.retain(|k| {
            let matches_id = k.id == id_or_name || k.name == id_or_name;
            let matches_tenant = tenant_filter.is_none_or(|tf| tf == "*" || k.tenant_id == tf);
            !(matches_id && matches_tenant)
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

    /// Authenticate a dynamic API key (`wbg_ak_<id>_<secret>`) or dynamic user (`username:password` or `password` with `subject_hint`).
    pub fn authenticate_dynamic(
        &self,
        token: &str,
        subject_hint: Option<&str>,
    ) -> Option<AuthIdentity> {
        let token_hash = hash_secret_hex(token);
        for key in &self.api_keys {
            if constant_time_eq(key.token_hash.as_bytes(), token_hash.as_bytes()) {
                let mut roles = vec![key.role.clone()];
                for p in &key.permissions {
                    roles.push(p.as_str().to_string());
                }
                return Some(AuthIdentity {
                    subject: format!("apikey:{}", key.name),
                    tenant_id: key.tenant_id.clone(),
                    role: key.role.clone(),
                    roles,
                });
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
                    });
                }
            }
        }

        None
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
        let is_tenant_admin =
            self.is_authorized_tenant(caller_tenant, caller_roles, Permission::TenantAdmin, "*");
        if !is_tenant_admin {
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
        if tenant_id != "*"
            && let Some((target_tenant, _)) = target.split_once('/')
            && target_tenant != tenant_id
            && target_tenant != "default"
            && (self.rules.iter().any(|r| r.tenant_id == target_tenant)
                || self.api_keys.iter().any(|k| k.tenant_id == target_tenant)
                || self.users.iter().any(|u| u.tenant_id == target_tenant))
        {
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
