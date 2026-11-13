use axon_protocol::json::{CodecError, FromJson, ToJson, Value, json};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MeshCommand {
    Publish {
        queue: String,
        topic: String,
        payload: Vec<u8>,
        retain: bool,
        deliver_at_ms: Option<u64>,
        job_id: Option<String>,
        priority: Option<u8>,
        partition: Option<usize>,
        repeat_every_ms: Option<u64>,
        now_ms: u64,
    },
    PublishBatch {
        queue: String,
        topic: String,
        payloads: Vec<Vec<u8>>,
        retain: bool,
        deliver_at_ms: Option<u64>,
        now_ms: u64,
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
    RegisterWorkConsumer {
        queue: String,
        consumer_id: String,
        prefetch: u32,
        lease_timeout_ms: u64,
        now_ms: u64,
    },
    UnregisterWorkConsumer {
        queue: String,
        consumer_id: String,
    },
    Ack {
        queue: String,
        message_id: u64,
        consumer_id: String,
    },
    AckWork {
        queue: String,
        message_ids: Vec<u64>,
        consumer_id: String,
        now_ms: u64,
    },
    PromoteDelayed {
        queue: String,
        now_ms: u64,
    },
    Nack {
        queue: String,
        message_id: u64,
        consumer_id: String,
        max_retries: u32,
        backoff_delay_ms: Option<u64>,
        now_ms: u64,
    },
    JobProgress {
        queue: String,
        message_id: u64,
        consumer_id: String,
        progress: u8,
        data: Option<Vec<u8>>,
    },
    CommitOffset {
        queue: String,
        group_id: String,
        offset: u64,
        partition: usize,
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
        partitions: Option<usize>,
    },
    SetQueueStorageTier {
        name: String,
        storage_tier: String,
    },
    DeleteQueue {
        name: String,
    },
    UpsertAcl {
        tenant_id: String,
        role: String,
        permissions: Vec<String>,
        pattern: String,
    },
    DeleteAcl {
        role: String,
    },
    DeleteTenantAcl {
        tenant_id: String,
    },
    UpsertTenantQuotas {
        tenant_id: String,
        quotas: axon_engine::quotas::TenantQuotas,
    },
    ReplayDlq {
        dlq_name: String,
        target_queue: String,
        limit: usize,
    },
    PurgeQueue {
        queue_name: String,
    },
    UpsertApiKey {
        id: String,
        name: String,
        tenant_id: String,
        role: String,
        permissions: Vec<String>,
        token_hash: String,
        public_key: Option<String>,
        service: Option<String>,
        environment: Option<String>,
        created_at_ms: u64,
    },
    RevokeApiKey {
        id_or_name: String,
        tenant_id: Option<String>,
    },
    UpsertUser {
        name: String,
        tenant_id: String,
        role: String,
        permissions: Vec<String>,
        password_hash: String,
        created_at_ms: u64,
    },
    RemoveUser {
        name: String,
        tenant_id: Option<String>,
    },
}

fn default_all_tenants() -> String {
    "*".to_string()
}

impl MeshCommand {
    /// Returns the deterministic shard routing key (queue name or session ID) for this command,
    /// or `None` for cluster-wide commands.
    pub fn routing_key(&self) -> Option<&str> {
        match self {
            Self::Publish { queue, .. }
            | Self::PublishBatch { queue, .. }
            | Self::Subscribe { queue, .. }
            | Self::Unsubscribe { queue, .. }
            | Self::AcquireLease { queue, .. }
            | Self::RegisterWorkConsumer { queue, .. }
            | Self::UnregisterWorkConsumer { queue, .. }
            | Self::Ack { queue, .. }
            | Self::AckWork { queue, .. }
            | Self::PromoteDelayed { queue, .. }
            | Self::Nack { queue, .. }
            | Self::JobProgress { queue, .. }
            | Self::CommitOffset { queue, .. }
            | Self::ExpireLease { queue, .. } => Some(queue.as_str()),
            Self::UpsertQueue { name, .. }
            | Self::SetQueueStorageTier { name, .. }
            | Self::DeleteQueue { name } => Some(name.as_str()),
            Self::PurgeQueue { queue_name } => Some(queue_name.as_str()),
            Self::ReplayDlq { dlq_name, .. } => Some(dlq_name.as_str()),
            Self::RegisterSession { session_id, .. }
            | Self::DisconnectSession { session_id, .. }
            | Self::ResumeSession { session_id, .. } => Some(session_id.as_str()),
            Self::ExpireSession { .. }
            | Self::UpsertAcl { .. }
            | Self::DeleteAcl { .. }
            | Self::DeleteTenantAcl { .. }
            | Self::UpsertTenantQuotas { .. }
            | Self::UpsertApiKey { .. }
            | Self::RevokeApiKey { .. }
            | Self::UpsertUser { .. }
            | Self::RemoveUser { .. } => None,
        }
    }

    /// Returns `true` if this command mutates cluster/session/queue/ACL metadata and therefore
    /// belongs to Group `0` (replayed first on cold restart before sharded data-plane groups).
    pub fn is_control_plane(&self) -> bool {
        match self {
            Self::UpsertQueue { .. }
            | Self::SetQueueStorageTier { .. }
            | Self::DeleteQueue { .. }
            | Self::PurgeQueue { .. }
            | Self::ReplayDlq { .. }
            | Self::Subscribe { .. }
            | Self::Unsubscribe { .. }
            | Self::RegisterSession { .. }
            | Self::DisconnectSession { .. }
            | Self::ResumeSession { .. }
            | Self::ExpireSession { .. }
            | Self::UpsertAcl { .. }
            | Self::DeleteAcl { .. }
            | Self::DeleteTenantAcl { .. }
            | Self::UpsertTenantQuotas { .. }
            | Self::UpsertApiKey { .. }
            | Self::RevokeApiKey { .. }
            | Self::UpsertUser { .. }
            | Self::RemoveUser { .. } => true,
            Self::Publish { .. }
            | Self::PublishBatch { .. }
            | Self::AcquireLease { .. }
            | Self::RegisterWorkConsumer { .. }
            | Self::UnregisterWorkConsumer { .. }
            | Self::Ack { .. }
            | Self::AckWork { .. }
            | Self::PromoteDelayed { .. }
            | Self::Nack { .. }
            | Self::JobProgress { .. }
            | Self::CommitOffset { .. }
            | Self::ExpireLease { .. } => false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MeshResponse {
    Ok,
    Published {
        offset: u64,
        deduplicated: bool,
        partition: usize,
    },
    BatchPublished {
        count: u32,
    },
    LeaseAcquired {
        message_id: u64,
        payload: Vec<u8>,
        attempts: u32,
        priority: u8,
    },
    WorkConsumerRegistered {
        assigned: Vec<axon_engine::AssignedWorkItem>,
    },
    Replayed {
        count: usize,
    },
    Purged {
        count: usize,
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

impl ToJson for MeshCommand {
    fn to_json(&self) -> Value {
        match self {
            Self::Publish {
                queue,
                topic,
                payload,
                retain,
                deliver_at_ms,
                job_id,
                priority,
                partition,
                repeat_every_ms,
                now_ms,
            } => json!({
                "type": "Publish",
                "queue": queue,
                "topic": topic,
                "payload": payload,
                "retain": retain,
                "deliver_at_ms": deliver_at_ms,
                "job_id": job_id,
                "priority": priority,
                "partition": partition,
                "repeat_every_ms": repeat_every_ms,
                "now_ms": now_ms,
            }),
            Self::PublishBatch {
                queue,
                topic,
                payloads,
                retain,
                deliver_at_ms,
                now_ms,
            } => json!({
                "type": "PublishBatch",
                "queue": queue,
                "topic": topic,
                "payloads": payloads,
                "retain": retain,
                "deliver_at_ms": deliver_at_ms,
                "now_ms": now_ms,
            }),
            Self::Subscribe {
                queue,
                session_id,
                pattern,
            } => json!({
                "type": "Subscribe",
                "queue": queue,
                "session_id": session_id,
                "pattern": pattern,
            }),
            Self::Unsubscribe {
                queue,
                session_id,
                pattern,
            } => json!({
                "type": "Unsubscribe",
                "queue": queue,
                "session_id": session_id,
                "pattern": pattern,
            }),
            Self::AcquireLease {
                queue,
                consumer_id,
                now_ms,
                lease_timeout_ms,
            } => json!({
                "type": "AcquireLease",
                "queue": queue,
                "consumer_id": consumer_id,
                "now_ms": now_ms,
                "lease_timeout_ms": lease_timeout_ms,
            }),
            Self::RegisterWorkConsumer {
                queue,
                consumer_id,
                prefetch,
                lease_timeout_ms,
                now_ms,
            } => json!({
                "type": "RegisterWorkConsumer",
                "queue": queue,
                "consumer_id": consumer_id,
                "prefetch": prefetch,
                "lease_timeout_ms": lease_timeout_ms,
                "now_ms": now_ms,
            }),
            Self::UnregisterWorkConsumer { queue, consumer_id } => json!({
                "type": "UnregisterWorkConsumer",
                "queue": queue,
                "consumer_id": consumer_id,
            }),
            Self::Ack {
                queue,
                message_id,
                consumer_id,
            } => json!({
                "type": "Ack",
                "queue": queue,
                "message_id": message_id,
                "consumer_id": consumer_id,
            }),
            Self::AckWork {
                queue,
                message_ids,
                consumer_id,
                now_ms,
            } => json!({
                "type": "AckWork",
                "queue": queue,
                "message_ids": message_ids,
                "consumer_id": consumer_id,
                "now_ms": now_ms,
            }),
            Self::PromoteDelayed { queue, now_ms } => json!({
                "type": "PromoteDelayed",
                "queue": queue,
                "now_ms": now_ms,
            }),
            Self::Nack {
                queue,
                message_id,
                consumer_id,
                max_retries,
                backoff_delay_ms,
                now_ms,
            } => json!({
                "type": "Nack",
                "queue": queue,
                "message_id": message_id,
                "consumer_id": consumer_id,
                "max_retries": max_retries,
                "backoff_delay_ms": backoff_delay_ms,
                "now_ms": now_ms,
            }),
            Self::JobProgress {
                queue,
                message_id,
                consumer_id,
                progress,
                data,
            } => json!({
                "type": "JobProgress",
                "queue": queue,
                "message_id": message_id,
                "consumer_id": consumer_id,
                "progress": progress,
                "data": data,
            }),
            Self::CommitOffset {
                queue,
                group_id,
                offset,
                partition,
            } => json!({
                "type": "CommitOffset",
                "queue": queue,
                "group_id": group_id,
                "offset": offset,
                "partition": partition,
            }),
            Self::RegisterSession {
                session_id,
                requested_grace_ms,
                max_grace_ms,
            } => json!({
                "type": "RegisterSession",
                "session_id": session_id,
                "requested_grace_ms": requested_grace_ms,
                "max_grace_ms": max_grace_ms,
            }),
            Self::DisconnectSession { session_id, now_ms } => json!({
                "type": "DisconnectSession",
                "session_id": session_id,
                "now_ms": now_ms,
            }),
            Self::ResumeSession {
                session_id,
                resume_token,
                now_ms,
            } => json!({
                "type": "ResumeSession",
                "session_id": session_id,
                "resume_token": resume_token,
                "now_ms": now_ms,
            }),
            Self::ExpireSession { now_ms } => json!({
                "type": "ExpireSession",
                "now_ms": now_ms,
            }),
            Self::ExpireLease {
                queue,
                now_ms,
                max_retries,
            } => json!({
                "type": "ExpireLease",
                "queue": queue,
                "now_ms": now_ms,
                "max_retries": max_retries,
            }),
            Self::UpsertQueue {
                name,
                queue_type,
                max_messages,
                max_bytes,
                overflow_policy,
                dlq,
                partitions,
            } => json!({
                "type": "UpsertQueue",
                "name": name,
                "queue_type": queue_type,
                "max_messages": max_messages,
                "max_bytes": max_bytes,
                "overflow_policy": overflow_policy,
                "dlq": dlq,
                "partitions": partitions,
            }),
            Self::SetQueueStorageTier { name, storage_tier } => json!({
                "type": "SetQueueStorageTier",
                "name": name,
                "storage_tier": storage_tier,
            }),
            Self::DeleteQueue { name } => json!({
                "type": "DeleteQueue",
                "name": name,
            }),
            Self::UpsertAcl {
                tenant_id,
                role,
                permissions,
                pattern,
            } => json!({
                "type": "UpsertAcl",
                "tenant_id": tenant_id,
                "role": role,
                "permissions": permissions,
                "pattern": pattern,
            }),
            Self::DeleteAcl { role } => json!({
                "type": "DeleteAcl",
                "role": role,
            }),
            Self::DeleteTenantAcl { tenant_id } => json!({
                "type": "DeleteTenantAcl",
                "tenant_id": tenant_id,
            }),
            Self::UpsertTenantQuotas { tenant_id, quotas } => json!({
                "type": "UpsertTenantQuotas",
                "tenant_id": tenant_id,
                "quotas": quotas,
            }),
            Self::ReplayDlq {
                dlq_name,
                target_queue,
                limit,
            } => json!({
                "type": "ReplayDlq",
                "dlq_name": dlq_name,
                "target_queue": target_queue,
                "limit": limit,
            }),
            Self::PurgeQueue { queue_name } => json!({
                "type": "PurgeQueue",
                "queue_name": queue_name,
            }),
            Self::UpsertApiKey {
                id,
                name,
                tenant_id,
                role,
                permissions,
                token_hash,
                public_key,
                service,
                environment,
                created_at_ms,
            } => json!({
                "type": "UpsertApiKey",
                "id": id,
                "name": name,
                "tenant_id": tenant_id,
                "role": role,
                "permissions": permissions,
                "token_hash": token_hash,
                "public_key": public_key,
                "service": service,
                "environment": environment,
                "created_at_ms": created_at_ms,
            }),
            Self::RevokeApiKey {
                id_or_name,
                tenant_id,
            } => json!({
                "type": "RevokeApiKey",
                "id_or_name": id_or_name,
                "tenant_id": tenant_id,
            }),
            Self::UpsertUser {
                name,
                tenant_id,
                role,
                permissions,
                password_hash,
                created_at_ms,
            } => json!({
                "type": "UpsertUser",
                "name": name,
                "tenant_id": tenant_id,
                "role": role,
                "permissions": permissions,
                "password_hash": password_hash,
                "created_at_ms": created_at_ms,
            }),
            Self::RemoveUser { name, tenant_id } => json!({
                "type": "RemoveUser",
                "name": name,
                "tenant_id": tenant_id,
            }),
        }
    }
}

impl FromJson for MeshCommand {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        let cmd_type: String = val.get_as("type")?;
        match cmd_type.as_str() {
            "Publish" => Ok(Self::Publish {
                queue: val.get_as("queue")?,
                topic: val.get_as("topic")?,
                payload: val.get_as("payload")?,
                retain: val.get_as("retain")?,
                deliver_at_ms: val.get_as_opt("deliver_at_ms")?,
                job_id: val.get_as_opt("job_id")?,
                priority: val.get_as_opt("priority")?,
                partition: val.get_as_opt("partition")?,
                repeat_every_ms: val.get_as_opt("repeat_every_ms")?,
                now_ms: val.get_or_default("now_ms"),
            }),
            "PublishBatch" => Ok(Self::PublishBatch {
                queue: val.get_as("queue")?,
                topic: val.get_as("topic")?,
                payloads: val.get_as("payloads")?,
                retain: val.get_as("retain")?,
                deliver_at_ms: val.get_as_opt("deliver_at_ms")?,
                now_ms: val.get_or_default("now_ms"),
            }),
            "Subscribe" => Ok(Self::Subscribe {
                queue: val.get_as("queue")?,
                session_id: val.get_as("session_id")?,
                pattern: val.get_as("pattern")?,
            }),
            "Unsubscribe" => Ok(Self::Unsubscribe {
                queue: val.get_as("queue")?,
                session_id: val.get_as("session_id")?,
                pattern: val.get_as("pattern")?,
            }),
            "AcquireLease" => Ok(Self::AcquireLease {
                queue: val.get_as("queue")?,
                consumer_id: val.get_as("consumer_id")?,
                now_ms: val.get_as("now_ms")?,
                lease_timeout_ms: val.get_as("lease_timeout_ms")?,
            }),
            "RegisterWorkConsumer" => Ok(Self::RegisterWorkConsumer {
                queue: val.get_as("queue")?,
                consumer_id: val.get_as("consumer_id")?,
                prefetch: val.get_as("prefetch")?,
                lease_timeout_ms: val.get_as("lease_timeout_ms")?,
                now_ms: val.get_or_default("now_ms"),
            }),
            "UnregisterWorkConsumer" => Ok(Self::UnregisterWorkConsumer {
                queue: val.get_as("queue")?,
                consumer_id: val.get_as("consumer_id")?,
            }),
            "Ack" => Ok(Self::Ack {
                queue: val.get_as("queue")?,
                message_id: val.get_as("message_id")?,
                consumer_id: val.get_as("consumer_id")?,
            }),
            "AckWork" => Ok(Self::AckWork {
                queue: val.get_as("queue")?,
                message_ids: val.get_as("message_ids")?,
                consumer_id: val.get_as("consumer_id")?,
                now_ms: val.get_or_default("now_ms"),
            }),
            "PromoteDelayed" => Ok(Self::PromoteDelayed {
                queue: val.get_as("queue")?,
                now_ms: val.get_or_default("now_ms"),
            }),
            "Nack" => Ok(Self::Nack {
                queue: val.get_as("queue")?,
                message_id: val.get_as("message_id")?,
                consumer_id: val.get_as("consumer_id")?,
                max_retries: val.get_as("max_retries")?,
                backoff_delay_ms: val.get_as_opt("backoff_delay_ms")?,
                now_ms: val.get_or_default("now_ms"),
            }),
            "JobProgress" => Ok(Self::JobProgress {
                queue: val.get_as("queue")?,
                message_id: val.get_as("message_id")?,
                consumer_id: val.get_as("consumer_id")?,
                progress: val.get_as("progress")?,
                data: val.get_as_opt("data")?,
            }),
            "CommitOffset" => Ok(Self::CommitOffset {
                queue: val.get_as("queue")?,
                group_id: val.get_as("group_id")?,
                offset: val.get_as("offset")?,
                partition: val.get_or_default("partition"),
            }),
            "RegisterSession" => Ok(Self::RegisterSession {
                session_id: val.get_as("session_id")?,
                requested_grace_ms: val.get_as("requested_grace_ms")?,
                max_grace_ms: val.get_as("max_grace_ms")?,
            }),
            "DisconnectSession" => Ok(Self::DisconnectSession {
                session_id: val.get_as("session_id")?,
                now_ms: val.get_as("now_ms")?,
            }),
            "ResumeSession" => Ok(Self::ResumeSession {
                session_id: val.get_as("session_id")?,
                resume_token: val.get_as("resume_token")?,
                now_ms: val.get_as("now_ms")?,
            }),
            "ExpireSession" => Ok(Self::ExpireSession {
                now_ms: val.get_as("now_ms")?,
            }),
            "ExpireLease" => Ok(Self::ExpireLease {
                queue: val.get_as("queue")?,
                now_ms: val.get_as("now_ms")?,
                max_retries: val.get_as("max_retries")?,
            }),
            "UpsertQueue" => Ok(Self::UpsertQueue {
                name: val.get_as("name")?,
                queue_type: val.get_as("queue_type")?,
                max_messages: val.get_as("max_messages")?,
                max_bytes: val.get_as("max_bytes")?,
                overflow_policy: val.get_as("overflow_policy")?,
                dlq: val.get_as_opt("dlq")?,
                partitions: val.get_as_opt("partitions")?,
            }),
            "SetQueueStorageTier" => Ok(Self::SetQueueStorageTier {
                name: val.get_as("name")?,
                storage_tier: val.get_as("storage_tier")?,
            }),
            "DeleteQueue" => Ok(Self::DeleteQueue {
                name: val.get_as("name")?,
            }),
            "UpsertAcl" => Ok(Self::UpsertAcl {
                tenant_id: val.get_as_or("tenant_id", default_all_tenants()),
                role: val.get_as("role")?,
                permissions: val.get_as("permissions")?,
                pattern: val.get_as("pattern")?,
            }),
            "DeleteAcl" => Ok(Self::DeleteAcl {
                role: val.get_as("role")?,
            }),
            "DeleteTenantAcl" => Ok(Self::DeleteTenantAcl {
                tenant_id: val.get_as("tenant_id")?,
            }),
            "UpsertTenantQuotas" => Ok(Self::UpsertTenantQuotas {
                tenant_id: val.get_as("tenant_id")?,
                quotas: val.get_as("quotas")?,
            }),
            "ReplayDlq" => Ok(Self::ReplayDlq {
                dlq_name: val.get_as("dlq_name")?,
                target_queue: val.get_as("target_queue")?,
                limit: val.get_as("limit")?,
            }),
            "PurgeQueue" => Ok(Self::PurgeQueue {
                queue_name: val.get_as("queue_name")?,
            }),
            "UpsertApiKey" => Ok(Self::UpsertApiKey {
                id: val.get_as("id")?,
                name: val.get_as("name")?,
                tenant_id: val.get_as_or("tenant_id", default_all_tenants()),
                role: val.get_as("role")?,
                permissions: val.get_or_default("permissions"),
                token_hash: val.get_as_or("token_hash", String::new()),
                public_key: val.get_as_opt("public_key")?,
                service: val.get_as_opt("service")?,
                environment: val.get_as_opt("environment")?,
                created_at_ms: val.get_or_default("created_at_ms"),
            }),
            "RevokeApiKey" => Ok(Self::RevokeApiKey {
                id_or_name: val.get_as("id_or_name")?,
                tenant_id: val.get_as_opt("tenant_id")?,
            }),
            "UpsertUser" => Ok(Self::UpsertUser {
                name: val.get_as("name")?,
                tenant_id: val.get_as_or("tenant_id", default_all_tenants()),
                role: val.get_as("role")?,
                permissions: val.get_or_default("permissions"),
                password_hash: val.get_as("password_hash")?,
                created_at_ms: val.get_or_default("created_at_ms"),
            }),
            "RemoveUser" => Ok(Self::RemoveUser {
                name: val.get_as("name")?,
                tenant_id: val.get_as_opt("tenant_id")?,
            }),
            other => Err(CodecError::message(format!(
                "Unknown MeshCommand type: {other}"
            ))),
        }
    }
}

impl ToJson for MeshResponse {
    fn to_json(&self) -> Value {
        match self {
            Self::Ok => json!({ "type": "Ok" }),
            Self::Published {
                offset,
                deduplicated,
                partition,
            } => json!({
                "type": "Published",
                "offset": offset,
                "deduplicated": deduplicated,
                "partition": partition,
            }),
            Self::BatchPublished { count } => json!({
                "type": "BatchPublished",
                "count": count,
            }),
            Self::LeaseAcquired {
                message_id,
                payload,
                attempts,
                priority,
            } => json!({
                "type": "LeaseAcquired",
                "message_id": message_id,
                "payload": payload,
                "attempts": attempts,
                "priority": priority,
            }),
            Self::WorkConsumerRegistered { assigned } => json!({
                "type": "WorkConsumerRegistered",
                "assigned": assigned,
            }),
            Self::Replayed { count } => json!({
                "type": "Replayed",
                "count": count,
            }),
            Self::Purged { count } => json!({
                "type": "Purged",
                "count": count,
            }),
            Self::NoLeaseAvailable => json!({ "type": "NoLeaseAvailable" }),
            Self::SessionRegistered {
                resume_token,
                epoch,
            } => json!({
                "type": "SessionRegistered",
                "resume_token": resume_token,
                "epoch": epoch,
            }),
            Self::SessionResumed {
                missed_count,
                missed_messages,
                overflow,
                epoch,
            } => json!({
                "type": "SessionResumed",
                "missed_count": missed_count,
                "missed_messages": missed_messages,
                "overflow": overflow,
                "epoch": epoch,
            }),
            Self::Error(msg) => json!({
                "type": "Error",
                "error": msg,
            }),
        }
    }
}

impl FromJson for MeshResponse {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        let resp_type: String = val.get_as("type")?;
        match resp_type.as_str() {
            "Ok" => Ok(Self::Ok),
            "Published" => Ok(Self::Published {
                offset: val.get_as("offset")?,
                deduplicated: val.get_or_default("deduplicated"),
                partition: val.get_or_default("partition"),
            }),
            "BatchPublished" => Ok(Self::BatchPublished {
                count: val.get_as("count")?,
            }),
            "LeaseAcquired" => Ok(Self::LeaseAcquired {
                message_id: val.get_as("message_id")?,
                payload: val.get_as("payload")?,
                attempts: val.get_as("attempts")?,
                priority: val.get_or_default("priority"),
            }),
            "WorkConsumerRegistered" => Ok(Self::WorkConsumerRegistered {
                assigned: val.get_or_default("assigned"),
            }),
            "Replayed" => Ok(Self::Replayed {
                count: val.get_as("count")?,
            }),
            "Purged" => Ok(Self::Purged {
                count: val.get_as("count")?,
            }),
            "NoLeaseAvailable" => Ok(Self::NoLeaseAvailable),
            "SessionRegistered" => Ok(Self::SessionRegistered {
                resume_token: val.get_as("resume_token")?,
                epoch: val.get_as("epoch")?,
            }),
            "SessionResumed" => Ok(Self::SessionResumed {
                missed_count: val.get_as("missed_count")?,
                missed_messages: val.get_as("missed_messages")?,
                overflow: val.get_as("overflow")?,
                epoch: val.get_as("epoch")?,
            }),
            "Error" => Ok(Self::Error(val.get_as("error")?)),
            other => Err(CodecError::message(format!(
                "Unknown MeshResponse type: {other}"
            ))),
        }
    }
}

webergency_stack_core::consensus::declare_raft_types!(
    pub MeshTypeConfig:
        Request = MeshCommand,
        Response = MeshResponse,
        NodeId = u64,
        Node = webergency_stack_core::consensus::BasicNode,
        Entry = webergency_stack_core::consensus::Entry<MeshTypeConfig>,
        SnapshotData = std::io::Cursor<Vec<u8>>,
        AsyncRuntime = webergency_stack_core::consensus::CoreRuntime
);
