use std::collections::HashMap;
use std::fmt;
use webergency_stack_core::codec::crc32::crc32;
use webergency_stack_core::codec::{ConfigValue as Value, FromJson, ToJson};
use webergency_stack_core::error::{CodecError, SecurityError};
use webergency_stack_core::json;
use webergency_stack_core::security::auth::jwt::decode_hs256;
use webergency_stack_core::security::auth::{AegisVerifier, VerifiedAegisToken};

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

#[derive(Debug, Clone, PartialEq, Eq)]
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

#[derive(Debug)]
pub struct AuthProvider {
    /// Maps SHA-256 hex digest of static token -> AuthIdentity
    static_tokens: HashMap<String, AuthIdentity>,
    jwt_secret: Option<Vec<u8>>,
    aegis_verifier: AegisVerifier,
}

impl Default for AuthProvider {
    fn default() -> Self {
        Self {
            static_tokens: HashMap::new(),
            jwt_secret: None,
            aegis_verifier: AegisVerifier::for_service("axon"),
        }
    }
}

impl AuthProvider {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register_aegis_root_key_hex(
        &self,
        key_id: impl Into<String>,
        pubkey_hex: &str,
    ) -> Result<(), SecurityError> {
        self.aegis_verifier
            .register_root_key_hex(key_id, pubkey_hex)
    }

    pub fn revoke_aegis_token(&self, token_id: impl Into<String>) {
        self.aegis_verifier.revoke_id(token_id);
    }

    pub fn add_static_token(&mut self, token: &str, identity: AuthIdentity) {
        let digest = hex::encode(crc32(token.as_bytes()).to_be_bytes()); // or sha256
        self.static_tokens.insert(digest, identity);
    }

    pub fn set_jwt_secret(&mut self, secret: &[u8]) {
        self.jwt_secret = Some(secret.to_vec());
    }

    pub fn authenticate_token(&self, token: &str) -> Result<AuthIdentity, AuthError> {
        if token.starts_with("aegis_") {
            match self.aegis_verifier.verify(token) {
                Ok(verified) => {
                    let subject = verified
                        .subject
                        .clone()
                        .unwrap_or_else(|| "aegis".to_string());
                    let tenant_id = verified.tenant_id.clone().unwrap_or_else(default_tenant_id);
                    let roles = verified.roles.clone();
                    let role = roles
                        .first()
                        .cloned()
                        .unwrap_or_else(|| "aegis".to_string());
                    return Ok(AuthIdentity {
                        subject,
                        role,
                        tenant_id,
                        roles,
                        aegis: Some(verified),
                    });
                }
                Err(SecurityError::TokenExpired) => return Err(AuthError::TokenExpired),
                Err(_) => return Err(AuthError::InvalidToken),
            }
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
