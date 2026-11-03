use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet, VecDeque};
use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum SessionError {
    #[error("Session not found: {0}")]
    NotFound(String),
    #[error("Invalid resume token")]
    InvalidResumeToken,
    #[error("Session expired")]
    SessionExpired,
    #[error("Session epoch fencing conflict: expected > {expected}, got {received}")]
    EpochFenced { expected: u64, received: u64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SessionState {
    Connected,
    DisconnectedInGrace,
    Terminated,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Session {
    pub session_id: String,
    pub resume_token_hash: [u8; 16],
    pub session_epoch: u64,
    pub state: SessionState,
    pub grace_ms: u64,
    pub grace_deadline_ms: u64,
    pub subscriptions: HashSet<String>,
    pub missed_messages: VecDeque<Bytes>,
    pub max_missed_messages: usize,
    pub missed_overflow: bool,
    pub acl_epoch: u64,
}

#[derive(Debug, Default)]
pub struct SessionRegistry {
    sessions: HashMap<String, Session>,
}

impl SessionRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register_session(
        &mut self,
        session_id: &str,
        requested_grace_ms: u64,
        max_grace_ms: u64,
    ) -> (String, u64) {
        let grace_ms = requested_grace_ms.min(max_grace_ms);
        let raw_token = format!(
            "{}-token-{:016x}",
            session_id,
            crc32fast::hash(session_id.as_bytes()) as u64 ^ 0xDEADBEEF
        );
        let token_hash = hash_token(&raw_token);

        let session = Session {
            session_id: session_id.to_string(),
            resume_token_hash: token_hash,
            session_epoch: 1,
            state: SessionState::Connected,
            grace_ms,
            grace_deadline_ms: 0,
            subscriptions: HashSet::new(),
            missed_messages: VecDeque::new(),
            max_missed_messages: 1000,
            missed_overflow: false,
            acl_epoch: 0,
        };

        self.sessions.insert(session_id.to_string(), session);
        (raw_token, 1)
    }

    pub fn disconnect_session(
        &mut self,
        session_id: &str,
        now_ms: u64,
    ) -> Result<(), SessionError> {
        let session = self
            .sessions
            .get_mut(session_id)
            .ok_or_else(|| SessionError::NotFound(session_id.to_string()))?;

        session.state = SessionState::DisconnectedInGrace;
        session.grace_deadline_ms = now_ms + session.grace_ms;
        Ok(())
    }

    pub fn resume_session(
        &mut self,
        session_id: &str,
        resume_token: &str,
        now_ms: u64,
    ) -> Result<(Vec<Bytes>, bool, String, u64), SessionError> {
        let session = self
            .sessions
            .get_mut(session_id)
            .ok_or_else(|| SessionError::NotFound(session_id.to_string()))?;

        if session.state == SessionState::Terminated {
            return Err(SessionError::SessionExpired);
        }

        if session.state == SessionState::DisconnectedInGrace && now_ms > session.grace_deadline_ms
        {
            session.state = SessionState::Terminated;
            session.missed_messages.clear();
            return Err(SessionError::SessionExpired);
        }

        let input_hash = hash_token(resume_token);
        if session.resume_token_hash != input_hash {
            return Err(SessionError::InvalidResumeToken);
        }

        // Epoch increments on every resume to fence prior nodes/connections
        session.session_epoch += 1;
        session.state = SessionState::Connected;

        // Rotate resume token
        let new_token = format!(
            "{}-token-{:016x}",
            session_id,
            now_ms ^ session.session_epoch
        );
        session.resume_token_hash = hash_token(&new_token);

        let missed: Vec<Bytes> = session.missed_messages.drain(..).collect();
        let overflow = session.missed_overflow;
        session.missed_overflow = false;

        Ok((missed, overflow, new_token, session.session_epoch))
    }

    pub fn expire_sessions(&mut self, now_ms: u64) -> Vec<String> {
        let mut expired = Vec::new();
        for (id, session) in &mut self.sessions {
            if session.state == SessionState::DisconnectedInGrace
                && now_ms > session.grace_deadline_ms
            {
                session.state = SessionState::Terminated;
                session.missed_messages.clear();
                expired.push(id.clone());
            }
        }
        expired
    }

    pub fn buffer_missed_message(&mut self, session_id: &str, payload: Bytes) -> bool {
        if let Some(session) = self.sessions.get_mut(session_id)
            && session.state == SessionState::DisconnectedInGrace
        {
            if session.missed_messages.len() >= session.max_missed_messages {
                session.missed_messages.pop_front();
                session.missed_overflow = true;
            }
            session.missed_messages.push_back(payload);
            return true;
        }
        false
    }

    pub fn add_subscription(&mut self, session_id: &str, pattern: &str) -> bool {
        if let Some(session) = self.sessions.get_mut(session_id) {
            session.subscriptions.insert(pattern.to_string());
            true
        } else {
            false
        }
    }

    pub fn remove_subscription(&mut self, session_id: &str, pattern: &str) -> bool {
        if let Some(session) = self.sessions.get_mut(session_id) {
            session.subscriptions.remove(pattern)
        } else {
            false
        }
    }

    pub fn get_session(&self, session_id: &str) -> Option<&Session> {
        self.sessions.get(session_id)
    }

    pub fn export_snapshot(&self) -> SessionRegistrySnapshot {
        SessionRegistrySnapshot {
            sessions: self.sessions.values().cloned().collect(),
        }
    }

    pub fn import_snapshot(&mut self, snap: SessionRegistrySnapshot) {
        self.sessions.clear();
        for session in snap.sessions {
            self.sessions.insert(session.session_id.clone(), session);
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionRegistrySnapshot {
    pub sessions: Vec<Session>,
}

fn hash_token(token: &str) -> [u8; 16] {
    let hash1 = crc32fast::hash(token.as_bytes());
    let hash2 = crc32fast::hash(&hash1.to_be_bytes());
    let hash3 = crc32fast::hash(&hash2.to_be_bytes());
    let hash4 = crc32fast::hash(&hash3.to_be_bytes());

    let mut res = [0u8; 16];
    res[0..4].copy_from_slice(&hash1.to_be_bytes());
    res[4..8].copy_from_slice(&hash2.to_be_bytes());
    res[8..12].copy_from_slice(&hash3.to_be_bytes());
    res[12..16].copy_from_slice(&hash4.to_be_bytes());
    res
}
