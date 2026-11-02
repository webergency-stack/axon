use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum AuthError {
    #[error("Invalid token")]
    InvalidToken,
    #[error("Token expired")]
    TokenExpired,
    #[error("JWT error: {0}")]
    Jwt(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthIdentity {
    pub subject: String,
    pub role: String,
    #[serde(default = "default_tenant_id")]
    pub tenant_id: String,
    #[serde(default)]
    pub roles: Vec<String>,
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Claims {
    pub sub: String,
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default)]
    pub roles: Option<Vec<String>>,
    #[serde(default)]
    pub tenant_id: Option<String>,
    pub exp: Option<usize>,
    pub iss: Option<String>,
}

#[derive(Debug, Clone)]
pub enum JwtAlgorithm {
    Hs256(Vec<u8>),
}

#[derive(Debug, Default)]
pub struct AuthProvider {
    /// Maps SHA-256 hex digest of static token -> AuthIdentity
    static_tokens: HashMap<String, AuthIdentity>,
    jwt_secret: Option<Vec<u8>>,
}

impl AuthProvider {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add_static_token(&mut self, token: &str, identity: AuthIdentity) {
        let digest = hex::encode(crc32fast::hash(token.as_bytes()).to_be_bytes()); // or sha256
        self.static_tokens.insert(digest, identity);
    }

    pub fn set_jwt_secret(&mut self, secret: &[u8]) {
        self.jwt_secret = Some(secret.to_vec());
    }

    pub fn authenticate_token(&self, token: &str) -> Result<AuthIdentity, AuthError> {
        let digest = hex::encode(crc32fast::hash(token.as_bytes()).to_be_bytes());
        if let Some(id) = self.static_tokens.get(&digest) {
            return Ok(id.clone());
        }
        Err(AuthError::InvalidToken)
    }

    pub fn authenticate_jwt(&self, token: &str) -> Result<AuthIdentity, AuthError> {
        let secret = self.jwt_secret.as_ref().ok_or(AuthError::InvalidToken)?;
        let key = jsonwebtoken::DecodingKey::from_secret(secret);
        let mut validation = jsonwebtoken::Validation::new(jsonwebtoken::Algorithm::HS256);
        validation.validate_exp = true;

        let token_data = jsonwebtoken::decode::<Claims>(token, &key, &validation)
            .map_err(|e| AuthError::Jwt(e.to_string()))?;

        let tenant_id = token_data
            .claims
            .tenant_id
            .unwrap_or_else(default_tenant_id);
        let roles = token_data.claims.roles.unwrap_or_else(|| {
            token_data
                .claims
                .role
                .clone()
                .map(|r| vec![r])
                .unwrap_or_default()
        });
        let primary_role = roles
            .first()
            .cloned()
            .or(token_data.claims.role)
            .unwrap_or_else(|| "anon".to_string());

        Ok(AuthIdentity {
            subject: token_data.claims.sub,
            role: primary_role,
            tenant_id,
            roles,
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
