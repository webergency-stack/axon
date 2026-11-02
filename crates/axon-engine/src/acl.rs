#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Permission {
    Publish,
    Consume,
    Admin,
}

#[derive(Debug, Clone)]
pub struct AclRule {
    pub role: String,
    pub permissions: Vec<Permission>,
    pub pattern: String,
}

impl AclRule {
    pub fn new(
        role: impl Into<String>,
        permissions: Vec<Permission>,
        pattern: impl Into<String>,
    ) -> Self {
        Self {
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

    pub fn is_authorized(&self, role: &str, perm: Permission, target: &str) -> bool {
        for rule in &self.rules {
            if (rule.role == role || rule.role == "*")
                && (rule.permissions.contains(&perm)
                    || rule.permissions.contains(&Permission::Admin))
                && matches_acl_pattern(&rule.pattern, target)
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

    // Normalize separators (support both '/' and '.')
    let normalized_pattern = pattern.replace('.', "/");
    let normalized_target = target.replace('.', "/");

    let p_segs: Vec<&str> = normalized_pattern.split('/').collect();
    let t_segs: Vec<&str> = normalized_target.split('/').collect();

    fn match_segs(p: &[&str], t: &[&str]) -> bool {
        if p.is_empty() {
            return t.is_empty();
        }
        if p[0] == "#" || p[0] == "**" || (p.len() == 1 && p[0] == "*") {
            return true;
        }
        if t.is_empty() {
            return false;
        }
        if p[0] == "+" || p[0] == "*" || p[0] == t[0] {
            return match_segs(&p[1..], &t[1..]);
        }
        false
    }

    match_segs(&p_segs, &t_segs)
}
