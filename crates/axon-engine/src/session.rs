use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use webergency_stack_core::codec::{Bytes, ConfigValue as Value, FromJson, ToJson};
use webergency_stack_core::error::CodecError;
use webergency_stack_core::json;

#[derive(Debug, PartialEq, Eq)]
pub enum SessionError {
    NotFound(String),
    InvalidResumeToken,
    SessionExpired,
    EpochFenced { expected: u64, received: u64 },
}

impl fmt::Display for SessionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound(id) => write!(f, "Session not found: {id}"),
            Self::InvalidResumeToken => write!(f, "Invalid resume token"),
            Self::SessionExpired => write!(f, "Session expired"),
            Self::EpochFenced { expected, received } => write!(
                f,
                "Session epoch fencing conflict: expected > {expected}, got {received}"
            ),
        }
    }
}

impl std::error::Error for SessionError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionState {
    Connected,
    DisconnectedInGrace,
    Terminated,
}

impl ToJson for SessionState {
    fn to_json(&self) -> Value {
        let s = match self {
            Self::Connected => "Connected",
            Self::DisconnectedInGrace => "DisconnectedInGrace",
            Self::Terminated => "Terminated",
        };
        Value::String(s.to_string())
    }
}

impl FromJson for SessionState {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        let s = String::from_json(val)?;
        match s.as_str() {
            "Connected" => Ok(Self::Connected),
            "DisconnectedInGrace" => Ok(Self::DisconnectedInGrace),
            "Terminated" => Ok(Self::Terminated),
            other => Err(CodecError::message(format!(
                "Unknown SessionState: {other}"
            ))),
        }
    }
}

#[derive(Debug, Clone)]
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

impl ToJson for Session {
    fn to_json(&self) -> Value {
        let token_vec: Vec<u8> = self.resume_token_hash.to_vec();
        let missed_vec: Vec<Bytes> = self.missed_messages.iter().cloned().collect();
        json!({
            "session_id": self.session_id,
            "resume_token_hash": token_vec,
            "session_epoch": self.session_epoch,
            "state": self.state,
            "grace_ms": self.grace_ms,
            "grace_deadline_ms": self.grace_deadline_ms,
            "subscriptions": self.subscriptions,
            "missed_messages": missed_vec,
            "max_missed_messages": self.max_missed_messages,
            "missed_overflow": self.missed_overflow,
            "acl_epoch": self.acl_epoch,
        })
    }
}

impl FromJson for Session {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        let token_vec: Vec<u8> = val.get_as("resume_token_hash")?;
        if token_vec.len() != 16 {
            return Err(CodecError::message("resume_token_hash must be 16 bytes"));
        }
        let mut resume_token_hash = [0u8; 16];
        resume_token_hash.copy_from_slice(&token_vec);
        let missed_vec: Vec<Bytes> = val.get_as("missed_messages")?;
        Ok(Self {
            session_id: val.get_as("session_id")?,
            resume_token_hash,
            session_epoch: val.get_as("session_epoch")?,
            state: val.get_as("state")?,
            grace_ms: val.get_as("grace_ms")?,
            grace_deadline_ms: val.get_as("grace_deadline_ms")?,
            subscriptions: val.get_as("subscriptions")?,
            missed_messages: missed_vec.into_iter().collect(),
            max_missed_messages: val.get_as("max_missed_messages")?,
            missed_overflow: val.get_as("missed_overflow")?,
            acl_epoch: val.get_as("acl_epoch")?,
        })
    }
}

#[derive(Debug, Default)]
pub struct SessionRegistry {
    sessions: HashMap<String, Session>,
    disconnected_grace_count: AtomicUsize,
}

impl SessionRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    #[inline]
    pub fn has_disconnected_grace_sessions(&self) -> bool {
        self.disconnected_grace_count.load(Ordering::Acquire) > 0
    }

    #[inline]
    pub fn disconnected_grace_count(&self) -> usize {
        self.disconnected_grace_count.load(Ordering::Acquire)
    }

    fn dec_grace_count(&self) {
        let _ = self.disconnected_grace_count.fetch_update(
            Ordering::Release,
            Ordering::Relaxed,
            |cur| Some(cur.saturating_sub(1)),
        );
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
            webergency_stack_core::codec::crc32::crc32(session_id.as_bytes()) as u64 ^ 0xDEADBEEF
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

        if let Some(prev) = self.sessions.insert(session_id.to_string(), session)
            && prev.state == SessionState::DisconnectedInGrace
            && prev.grace_ms > 0
        {
            self.dec_grace_count();
        }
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

        let was_in_grace = session.state == SessionState::DisconnectedInGrace;
        session.state = SessionState::DisconnectedInGrace;
        session.grace_deadline_ms = now_ms + session.grace_ms;
        if !was_in_grace && session.grace_ms > 0 {
            self.disconnected_grace_count
                .fetch_add(1, Ordering::Release);
        }
        Ok(())
    }

    pub fn resume_session(
        &mut self,
        session_id: &str,
        resume_token: &str,
        now_ms: u64,
    ) -> Result<(Vec<Bytes>, bool, String, u64), SessionError> {
        let was_in_grace_with_window = {
            let session = self
                .sessions
                .get(session_id)
                .ok_or_else(|| SessionError::NotFound(session_id.to_string()))?;
            session.state == SessionState::DisconnectedInGrace && session.grace_ms > 0
        };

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
            if was_in_grace_with_window {
                self.dec_grace_count();
            }
            return Err(SessionError::SessionExpired);
        }

        let input_hash = hash_token(resume_token);
        if session.resume_token_hash != input_hash {
            return Err(SessionError::InvalidResumeToken);
        }

        // Epoch increments on every resume to fence prior nodes/connections
        session.session_epoch += 1;
        session.state = SessionState::Connected;
        let epoch = session.session_epoch;

        // Rotate resume token
        let new_token = format!("{}-token-{:016x}", session_id, now_ms ^ epoch);
        session.resume_token_hash = hash_token(&new_token);

        let missed: Vec<Bytes> = session.missed_messages.drain(..).collect();
        let overflow = session.missed_overflow;
        session.missed_overflow = false;

        if was_in_grace_with_window {
            self.dec_grace_count();
        }

        Ok((missed, overflow, new_token, epoch))
    }

    pub fn expire_sessions(&mut self, now_ms: u64) -> Vec<String> {
        let mut expired = Vec::new();
        let mut dec_count = 0usize;
        for (id, session) in &mut self.sessions {
            if session.state == SessionState::DisconnectedInGrace
                && now_ms > session.grace_deadline_ms
            {
                if session.grace_ms > 0 {
                    dec_count += 1;
                }
                session.state = SessionState::Terminated;
                session.missed_messages.clear();
                expired.push(id.clone());
            }
        }
        if dec_count > 0 {
            let _ = self.disconnected_grace_count.fetch_update(
                Ordering::Release,
                Ordering::Relaxed,
                |cur| Some(cur.saturating_sub(dec_count)),
            );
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

    pub fn sessions_iter(&self) -> impl Iterator<Item = (&String, &Session)> {
        self.sessions.iter()
    }

    pub fn export_snapshot(&self) -> SessionRegistrySnapshot {
        SessionRegistrySnapshot {
            sessions: self.sessions.values().cloned().collect(),
        }
    }

    pub fn import_snapshot(&mut self, snap: SessionRegistrySnapshot) {
        self.sessions.clear();
        let mut grace_cnt = 0usize;
        for session in snap.sessions {
            if session.state == SessionState::DisconnectedInGrace && session.grace_ms > 0 {
                grace_cnt += 1;
            }
            self.sessions.insert(session.session_id.clone(), session);
        }
        self.disconnected_grace_count
            .store(grace_cnt, Ordering::Release);
    }
}

#[derive(Debug, Clone)]
pub struct SessionRegistrySnapshot {
    pub sessions: Vec<Session>,
}

impl ToJson for SessionRegistrySnapshot {
    fn to_json(&self) -> Value {
        json!({
            "sessions": self.sessions,
        })
    }
}

impl FromJson for SessionRegistrySnapshot {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        Ok(Self {
            sessions: val.get_as("sessions")?,
        })
    }
}

fn hash_token(token: &str) -> [u8; 16] {
    let hash1 = webergency_stack_core::codec::crc32::crc32(token.as_bytes());
    let hash2 = webergency_stack_core::codec::crc32::crc32(&hash1.to_be_bytes());
    let hash3 = webergency_stack_core::codec::crc32::crc32(&hash2.to_be_bytes());
    let hash4 = webergency_stack_core::codec::crc32::crc32(&hash3.to_be_bytes());

    let mut res = [0u8; 16];
    res[0..4].copy_from_slice(&hash1.to_be_bytes());
    res[4..8].copy_from_slice(&hash2.to_be_bytes());
    res[8..12].copy_from_slice(&hash3.to_be_bytes());
    res[12..16].copy_from_slice(&hash4.to_be_bytes());
    res
}
