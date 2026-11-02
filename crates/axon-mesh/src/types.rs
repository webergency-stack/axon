use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum MeshCommand {
    Publish {
        queue: String,
        topic: String,
        payload: Vec<u8>,
        retain: bool,
    },
    Subscribe {
        queue: String,
        session_id: String,
        pattern: String,
    },
    Unsubscribe {
        queue: String,
        session_id: String,
        pattern: String,
    },
    AcquireLease {
        queue: String,
        consumer_id: String,
        now_ms: u64,
        lease_timeout_ms: u64,
    },
    Ack {
        queue: String,
        message_id: u64,
        consumer_id: String,
    },
    Nack {
        queue: String,
        message_id: u64,
        consumer_id: String,
        max_retries: u32,
    },
    CommitOffset {
        queue: String,
        group_id: String,
        offset: u64,
    },
    RegisterSession {
        session_id: String,
        requested_grace_ms: u64,
        max_grace_ms: u64,
    },
    DisconnectSession {
        session_id: String,
        now_ms: u64,
    },
    ResumeSession {
        session_id: String,
        resume_token: String,
        now_ms: u64,
    },
    ExpireSession {
        now_ms: u64,
    },
    ExpireLease {
        queue: String,
        now_ms: u64,
        max_retries: u32,
    },
    UpsertQueue {
        name: String,
        queue_type: String,
        max_messages: usize,
        max_bytes: usize,
        overflow_policy: String,
        dlq: Option<String>,
    },
    DeleteQueue {
        name: String,
    },
    UpsertAcl {
        role: String,
        permissions: Vec<String>,
        pattern: String,
    },
    DeleteAcl {
        role: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum MeshResponse {
    Ok,
    Published {
        offset: u64,
    },
    LeaseAcquired {
        message_id: u64,
        payload: Vec<u8>,
        attempts: u32,
    },
    NoLeaseAvailable,
    SessionRegistered {
        resume_token: String,
        epoch: u64,
    },
    SessionResumed {
        missed_count: usize,
        missed_messages: Vec<Vec<u8>>,
        overflow: bool,
        epoch: u64,
    },
    Error(String),
}

openraft::declare_raft_types!(
    pub MeshTypeConfig:
        D = MeshCommand,
        R = MeshResponse,
        NodeId = u64,
        Node = openraft::BasicNode,
        Entry = openraft::Entry<MeshTypeConfig>,
        SnapshotData = std::io::Cursor<Vec<u8>>,
        AsyncRuntime = openraft::TokioRuntime
);
