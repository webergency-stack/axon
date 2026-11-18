use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use webergency_stack_core::codec::crc32::crc32;
use webergency_stack_core::codec::{ConfigValue as Value, FromJson, ToJson};
use webergency_stack_core::error::{CodecError, SecurityError};
use webergency_stack_core::json;
use webergency_stack_core::security::auth::jwt::decode_hs256;
use webergency_stack_core::security::auth::{AegisVerifier, ClaimValue, VerifiedAegisToken};

#[derive(Debug, PartialEq, Eq)]
pub enum AuthError {
    InvalidToken,
    TokenExpired,
    Jwt(String),
}

impl fmt::Display for AuthError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidToken => write!(f, "Invalid token"),
            Self::TokenExpired => write!(f, "Token expired"),
            Self::Jwt(msg) => write!(f, "JWT error: {msg}"),
        }
    }
}

impl std::error::Error for AuthError {}

#[derive(Debug, Clone, PartialEq)]
pub struct AuthIdentity {
    pub subject: String,
    pub role: String,
    pub tenant_id: String,
    pub roles: Vec<String>,
    pub aegis: Option<VerifiedAegisToken>,
}

impl ToJson for AuthIdentity {
    fn to_json(&self) -> Value {
        json!({
            "subject": self.subject,
            "role": self.role,
            "tenant_id": self.tenant_id,
            "roles": self.roles,
        })
    }
}

impl FromJson for AuthIdentity {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        Ok(Self {
            subject: val.get_as("subject")?,
            role: val.get_as("role")?,
            tenant_id: val.get_as_or("tenant_id", default_tenant_id()),
            roles: val.get_or_default("roles"),
            aegis: None,
        })
    }
}

pub fn default_tenant_id() -> String {
    "default".to_string()
}

impl AuthIdentity {
    pub fn new(subject: impl Into<String>, role: impl Into<String>) -> Self {
        let r = role.into();
        Self {
            subject: subject.into(),
            role: r.clone(),
            tenant_id: default_tenant_id(),
            roles: vec![r],
            aegis: None,
        }
    }

    pub fn new_tenant(
        tenant_id: impl Into<String>,
        subject: impl Into<String>,
        roles: Vec<String>,
    ) -> Self {
        let primary_role = roles.first().cloned().unwrap_or_else(|| "anon".to_string());
        Self {
            subject: subject.into(),
            role: primary_role,
            tenant_id: tenant_id.into(),
            roles,
            aegis: None,
        }
    }

    pub fn get_roles(&self) -> Vec<String> {
        if !self.roles.is_empty() {
            self.roles.clone()
        } else {
            vec![self.role.clone()]
        }
    }
}

#[derive(Debug, Clone)]
pub struct Claims {
    pub sub: String,
    pub role: Option<String>,
    pub roles: Option<Vec<String>>,
    pub tenant_id: Option<String>,
    pub exp: Option<usize>,
    pub iss: Option<String>,
}

impl ToJson for Claims {
    fn to_json(&self) -> Value {
        json!({
            "sub": self.sub,
            "role": self.role,
            "roles": self.roles,
            "tenant_id": self.tenant_id,
            "exp": self.exp,
            "iss": self.iss,
        })
    }
}

impl FromJson for Claims {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        Ok(Self {
            sub: val.get_as("sub")?,
            role: val.get_as_opt("role")?,
            roles: val.get_as_opt("roles")?,
            tenant_id: val.get_as_opt("tenant_id")?,
            exp: val.get_as_opt("exp")?,
            iss: val.get_as_opt("iss")?,
        })
    }
}

#[derive(Debug, Clone)]
pub enum JwtAlgorithm {
    Hs256(Vec<u8>),
}

/// Extracts an identity strictly from Block 0 claims so child blocks cannot inject identity fields.
pub fn identity_from_aegis(verified: VerifiedAegisToken) -> AuthIdentity {
    let block0 = verified.block0_claims();
    let subject = block0
        .get("sub")
        .and_then(|v| v.as_str())
        .map(str::to_string)
        .unwrap_or_else(|| "aegis".to_string());
    let tenant_id = block0
        .get("tenant")
        .and_then(|v| v.as_str())
        .map(str::to_string)
        .unwrap_or_else(default_tenant_id);
    let mut roles = if block0.get("roles").is_some() {
        match verified.claims().get("roles") {
            Some(ClaimValue::StringList(list)) => list.clone(),
            Some(ClaimValue::String(single)) => vec![single.clone()],
            _ => Vec::new(),
        }
    } else {
        Vec::new()
    };
    roles.retain(|r| !r.is_empty());
    let role = roles
        .first()
        .cloned()
        .unwrap_or_else(|| "aegis".to_string());
    AuthIdentity {
        subject,
        role,
        tenant_id,
        roles,
        aegis: Some(verified),
    }
}

#[derive(Debug)]
pub struct AuthProvider {
    /// Maps SHA-256 hex digest of static token -> AuthIdentity
    static_tokens: HashMap<String, AuthIdentity>,
    jwt_secret: Option<Vec<u8>>,
    aegis_verifier: Arc<AegisVerifier>,
}

impl Default for AuthProvider {
    fn default() -> Self {
        Self {
            static_tokens: HashMap::new(),
            jwt_secret: None,
            aegis_verifier: Arc::new(AegisVerifier::new()),
        }
    }
}

impl AuthProvider {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_aegis_verifier(mut self, verifier: Arc<AegisVerifier>) -> Self {
        self.aegis_verifier = verifier;
        self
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

    pub fn add_static_token(&mut self, token: &str, identity: AuthIdentity) {
        let digest = hex::encode(crc32(token.as_bytes()).to_be_bytes()); // or sha256
        self.static_tokens.insert(digest, identity);
    }

    pub fn set_jwt_secret(&mut self, secret: &[u8]) {
        self.jwt_secret = Some(secret.to_vec());
    }

    pub fn authenticate_token(&self, token: &str) -> Result<AuthIdentity, AuthError> {
        if !token.starts_with("sk_") && self.aegis_verifier.matches_prefix(token) {
            return match self.aegis_verifier.verify(token) {
                Ok(verified) => Ok(identity_from_aegis(verified)),
                Err(SecurityError::TokenExpired) => Err(AuthError::TokenExpired),
                Err(_) => Err(AuthError::InvalidToken),
            };
        }
        let digest = hex::encode(crc32(token.as_bytes()).to_be_bytes());
        if let Some(id) = self.static_tokens.get(&digest) {
            return Ok(id.clone());
        }
        Err(AuthError::InvalidToken)
    }

    pub fn authenticate_jwt(&self, token: &str) -> Result<AuthIdentity, AuthError> {
        let secret = self.jwt_secret.as_ref().ok_or(AuthError::InvalidToken)?;

        let payload_str = decode_hs256(token, secret).map_err(|e| AuthError::Jwt(e.to_string()))?;

        let claims: Claims = webergency_stack_core::codec::json::from_str(&payload_str)
            .map_err(|e| AuthError::Jwt(format!("Invalid JSON payload: {}", e)))?;

        if let Some(exp) = claims.exp {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs() as usize)
                .unwrap_or(0);
            if exp < now {
                return Err(AuthError::Jwt("Token expired".to_string()));
            }
        }

        let tenant_id = claims.tenant_id.unwrap_or_else(default_tenant_id);
        let roles = claims
            .roles
            .unwrap_or_else(|| claims.role.clone().map(|r| vec![r]).unwrap_or_default());
        let primary_role = roles
            .first()
            .cloned()
            .or(claims.role)
            .unwrap_or_else(|| "anon".to_string());

        Ok(AuthIdentity {
            subject: claims.sub,
            role: primary_role,
            tenant_id,
            roles,
            aegis: None,
        })
    }
}

mod hex {
    pub fn encode(bytes: impl AsRef<[u8]>) -> String {
        bytes
            .as_ref()
            .iter()
            .map(|b| format!("{:02x}", b))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};
    use webergency_stack_core::security::auth::{AegisBlock, AegisToken};
    use webergency_stack_core::security::crypto::ed25519::Ed25519Keypair;

    fn now_ms() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64
    }

    #[test]
    fn test_identity_from_aegis_block0_binding_and_child_role_attenuation() {
        let kp = Ed25519Keypair::generate().unwrap();
        let verifier = AegisVerifier::new();
        verifier
            .register_root_key_hex("root", &kp.public_key_hex())
            .unwrap();
        let exp = now_ms() + 60_000;

        // 1. Block 0 defines sub, tenant, roles; child narrows roles -> narrowed roles honored,
        //    and sub/tenant remain bound to Block 0.
        let b0 = AegisBlock::builder()
            .claim("sub", ClaimValue::String("alice".into()))
            .claim("tenant", ClaimValue::String("acme".into()))
            .claim(
                "roles",
                ClaimValue::StringList(vec!["tenant_admin".into(), "reader".into()]),
            )
            .exp_ms(exp)
            .build()
            .unwrap();
        let root_tok = AegisToken::create("root", &kp, b0).unwrap();

        let widen_tenant = AegisBlock::builder()
            .claim("tenant", ClaimValue::String("*".into()))
            .build()
            .unwrap();
        assert!(root_tok.clone().narrow(widen_tenant).is_err());

        let narrow_roles = AegisBlock::builder()
            .claim("roles", ClaimValue::StringList(vec!["reader".into()]))
            .build()
            .unwrap();
        let encoded = root_tok.narrow(narrow_roles).unwrap().encode().unwrap();
        let verified = verifier.verify_at(&encoded, exp - 1_000).unwrap();
        let id = identity_from_aegis(verified);
        assert_eq!(id.subject, "alice");
        assert_eq!(id.tenant_id, "acme");
        assert_eq!(id.roles, vec!["reader".to_string()]);
        assert_eq!(id.role, "reader");

        // 2. When Block 0 omits roles/sub/tenant, a child block injecting them cannot elevate identity.
        let bare_b0 = AegisBlock::builder().exp_ms(exp).build().unwrap();
        let bare_root = AegisToken::create("root", &kp, bare_b0).unwrap();
        let child_inject = AegisBlock::builder()
            .claim("sub", ClaimValue::String("forged-sub".into()))
            .claim("tenant", ClaimValue::String("other".into()))
            .claim("roles", ClaimValue::StringList(vec!["super_admin".into()]))
            .build()
            .unwrap();
        let injected_enc = bare_root.narrow(child_inject).unwrap().encode().unwrap();
        let injected_verified = verifier.verify_at(&injected_enc, exp - 1_000).unwrap();
        let injected_id = identity_from_aegis(injected_verified);
        assert_eq!(injected_id.subject, "aegis");
        assert_eq!(injected_id.tenant_id, "default");
        assert!(injected_id.roles.is_empty());
        assert_eq!(injected_id.role, "aegis");
    }

    #[test]
    fn test_auth_provider_aegis_valid_expired_and_invalid_mapping() {
        let kp = Ed25519Keypair::generate().unwrap();
        let provider = AuthProvider::new();
        provider
            .register_aegis_root_key_hex("root", &kp.public_key_hex())
            .unwrap();

        let now = now_ms();
        let valid_tok_obj = AegisToken::create_with_options(
            "aegis",
            "root",
            &kp,
            AegisBlock::builder()
                .claim("sub", ClaimValue::String("svc".into()))
                .claim("tenant", ClaimValue::String("acme".into()))
                .exp_ms(now + 120_000)
                .build()
                .unwrap(),
            true,
        )
        .unwrap();
        let valid_chain = valid_tok_obj.chain();
        let valid_tok = valid_tok_obj.encode().unwrap();

        let id = provider.authenticate_token(&valid_tok).unwrap();
        assert_eq!(id.subject, "svc");
        assert_eq!(id.tenant_id, "acme");
        assert!(id.aegis.is_some());

        // Expired well beyond clock skew
        let expired_tok = AegisToken::create_with_options(
            "aegis",
            "root",
            &kp,
            AegisBlock::builder()
                .claim("sub", ClaimValue::String("svc".into()))
                .exp_ms(1_000)
                .build()
                .unwrap(),
            true,
        )
        .unwrap()
        .encode()
        .unwrap();
        assert_eq!(
            provider.authenticate_token(&expired_tok),
            Err(AuthError::TokenExpired)
        );

        // Tampered token maps to InvalidToken
        let mut tampered = valid_tok.clone();
        let replacement = if tampered.ends_with('a') { 'b' } else { 'a' };
        tampered.pop();
        tampered.push(replacement);
        assert_eq!(
            provider.authenticate_token(&tampered),
            Err(AuthError::InvalidToken)
        );

        // Revoked token maps to InvalidToken (including parent chain prefix on narrowed children)
        let open_parent = AegisToken::create_with_options(
            "aegis",
            "root",
            &kp,
            AegisBlock::builder()
                .claim("sub", ClaimValue::String("svc".into()))
                .claim("tenant", ClaimValue::String("acme".into()))
                .exp_ms(now + 120_000)
                .build()
                .unwrap(),
            false,
        )
        .unwrap();
        let parent_chain = open_parent.chain();
        let child_tok = open_parent
            .narrow(AegisBlock::builder().build().unwrap())
            .unwrap()
            .encode()
            .unwrap();
        provider.revoke_aegis_token(&parent_chain, Some(now + 120_000));
        assert!(provider.authenticate_token(&valid_tok).is_ok());
        assert_eq!(
            provider.authenticate_token(&child_tok),
            Err(AuthError::InvalidToken)
        );
        provider.revoke_aegis_token(&valid_chain, Some(now + 120_000));
        assert_eq!(
            provider.authenticate_token(&valid_tok),
            Err(AuthError::InvalidToken)
        );
    }
}
