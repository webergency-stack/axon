use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Permission {
    Publish,
    Consume,
    Acknowledge,
    QueueCreate,
    QueueDelete,
    QueuePurge,
    DlqInspect,
    DlqReplay,
    TenantAdmin,
    Admin,
}

impl Permission {
    pub fn from_str_name(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "publish" => Some(Self::Publish),
            "consume" => Some(Self::Consume),
            "acknowledge" | "ack" => Some(Self::Acknowledge),
            "queue_create" | "queue-create" | "create_queue" | "queuecreate" => {
                Some(Self::QueueCreate)
            }
            "queue_delete" | "queue-delete" | "delete_queue" | "queuedelete" => {
                Some(Self::QueueDelete)
            }
            "queue_purge" | "queue-purge" | "purge_queue" | "queuepurge" => Some(Self::QueuePurge),
            "dlq_inspect" | "dlq-inspect" | "dlqinspect" => Some(Self::DlqInspect),
            "dlq_replay" | "dlq-replay" | "dlqreplay" => Some(Self::DlqReplay),
            "tenant_admin" | "tenant-admin" | "tenantadmin" => Some(Self::TenantAdmin),
            "admin" | "*" => Some(Self::Admin),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AclRule {
    #[serde(default = "default_all_tenants")]
    pub tenant_id: String,
    pub role: String,
    pub permissions: Vec<Permission>,
    pub pattern: String,
}

fn default_all_tenants() -> String {
    "*".to_string()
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
    acl_epoch: u64,
}

impl AclEngine {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn acl_epoch(&self) -> u64 {
        self.acl_epoch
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

    pub fn export_snapshot(&self) -> AclSnapshot {
        AclSnapshot {
            rules: self.rules.clone(),
            acl_epoch: self.acl_epoch,
        }
    }

    pub fn import_snapshot(&mut self, snap: AclSnapshot) {
        self.rules = snap.rules;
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
        if roles.iter().any(|r| r == "admin" || r == "SuperAdmin") {
            return true;
        }

        // Cross-tenant access guard: if target explicitly qualifies another known tenant (<other>/<queue>),
        // reject access unless caller is wildcard "*" or superadmin
        if tenant_id != "*"
            && let Some((target_tenant, _)) = target.split_once('/')
            && target_tenant != tenant_id
            && target_tenant != "default"
            && self.rules.iter().any(|r| r.tenant_id == target_tenant)
        {
            return false;
        }

        // 2. Evaluate ACL rules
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
                || (perm != Permission::Admin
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AclSnapshot {
    pub rules: Vec<AclRule>,
    pub acl_epoch: u64,
}
