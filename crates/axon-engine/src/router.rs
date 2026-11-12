use std::collections::HashMap;
use std::fmt;
use std::path::PathBuf;
use std::sync::RwLock;
use std::sync::atomic::{AtomicBool, Ordering};
use webergency_stack_core::codec::{Bytes, ConfigValue as Value, FromJson, ToJson};
use webergency_stack_core::error::CodecError;
use webergency_stack_core::json;

use crate::processor::pubsub::{MatchedSubscribers, OverflowPolicy, PubSubProcessor};
use crate::processor::stream::{MultiConsumerProcessor, StorageTier, StreamRecord, StreamSnapshot};
use crate::processor::work_queue::{
    AssignedWorkItem, LeaseExpiryOutcome, NackOutcome, QueueAssignedWorkItem,
    SingleConsumerProcessor, SingleConsumerSnapshot, SingleConsumerState, WorkItem,
};

pub type LeaseExpiryBatchResult = (Vec<(u64, LeaseExpiryOutcome)>, Vec<QueueAssignedWorkItem>);

fn sanitize_stream_dir_name(queue_name: &str) -> String {
    let mut out = String::with_capacity(queue_name.len());
    for ch in queue_name.chars() {
        if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' || ch == '.' {
            out.push(ch);
        } else {
            out.push('_');
        }
    }
    if out.is_empty() || out == "." || out == ".." {
        "_stream".to_string()
    } else {
        out
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum QueueRouterError {
    QueueNotFound(String),
    QueueAlreadyExists(String),
    CapacityReached {
        max: usize,
    },
    TypeMismatch {
        expected: &'static str,
        found: &'static str,
    },
    Unauthorized(String),
}

impl fmt::Display for QueueRouterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::QueueNotFound(name) => write!(f, "Queue not found: {name}"),
            Self::QueueAlreadyExists(name) => write!(f, "Queue already exists: {name}"),
            Self::CapacityReached { max } => write!(f, "Queue capacity reached: max {max}"),
            Self::TypeMismatch { expected, found } => {
                write!(f, "Queue type mismatch: expected {expected}, found {found}")
            }
            Self::Unauthorized(msg) => write!(f, "Unauthorized: {msg}"),
        }
    }
}

impl std::error::Error for QueueRouterError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueType {
    PubSub,
    SingleConsumer,
    MultiConsumer,
}

impl ToJson for QueueType {
    fn to_json(&self) -> Value {
        let s = match self {
            Self::PubSub => "PubSub",
            Self::SingleConsumer => "SingleConsumer",
            Self::MultiConsumer => "MultiConsumer",
        };
        Value::String(s.to_string())
    }
}

impl FromJson for QueueType {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        let s = String::from_json(val)?;
        match s.as_str() {
            "PubSub" => Ok(Self::PubSub),
            "SingleConsumer" => Ok(Self::SingleConsumer),
            "MultiConsumer" => Ok(Self::MultiConsumer),
            other => Err(CodecError::message(format!("Unknown QueueType: {other}"))),
        }
    }
}

pub const DEFAULT_STREAM_PARTITIONS: usize = crate::processor::stream::DEFAULT_STREAM_PARTITIONS;

fn default_stream_partitions() -> usize {
    DEFAULT_STREAM_PARTITIONS
}

#[derive(Debug, Clone)]
pub struct QueueConfig {
    pub name: String,
    pub queue_type: QueueType,
    pub max_messages: usize,
    pub max_bytes: usize,
    pub overflow_policy: OverflowPolicy,
    pub dlq: Option<String>,
    pub partitions: usize,
}

impl ToJson for QueueConfig {
    fn to_json(&self) -> Value {
        json!({
            "name": self.name,
            "queue_type": self.queue_type,
            "max_messages": self.max_messages,
            "max_bytes": self.max_bytes,
            "overflow_policy": self.overflow_policy,
            "dlq": self.dlq,
            "partitions": self.partitions,
        })
    }
}

impl FromJson for QueueConfig {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        Ok(Self {
            name: val.get_as("name")?,
            queue_type: val.get_as("queue_type")?,
            max_messages: val.get_as("max_messages")?,
            max_bytes: val.get_as("max_bytes")?,
            overflow_policy: val.get_as("overflow_policy")?,
            dlq: val.get_as_opt("dlq")?,
            partitions: val.get_as_or("partitions", default_stream_partitions()),
        })
    }
}

impl QueueConfig {
    pub fn new(name: impl Into<String>, queue_type: QueueType) -> Self {
        Self {
            name: name.into(),
            queue_type,
            max_messages: 100_000,
            max_bytes: 64 * 1024 * 1024,
            overflow_policy: OverflowPolicy::RejectPublish,
            dlq: None,
            partitions: if queue_type == QueueType::MultiConsumer {
                DEFAULT_STREAM_PARTITIONS
            } else {
                1
            },
        }
    }

    pub fn with_capacity(mut self, max_messages: usize, policy: OverflowPolicy) -> Self {
        self.max_messages = max_messages;
        self.overflow_policy = policy;
        self
    }

    pub fn with_dlq(mut self, dlq: impl Into<String>) -> Self {
        self.dlq = Some(dlq.into());
        self
    }

    pub fn with_partitions(mut self, partitions: usize) -> Self {
        self.partitions = partitions.max(1);
        self
    }
}

#[derive(Debug)]
pub enum QueueInstance {
    PubSub {
        config: QueueConfig,
        processor: PubSubProcessor,
        message_count: usize,
    },
    SingleConsumer {
        config: QueueConfig,
        processor: SingleConsumerProcessor,
    },
    MultiConsumer {
        config: QueueConfig,
        processor: MultiConsumerProcessor,
    },
}

impl QueueInstance {
    pub fn queue_type(&self) -> QueueType {
        match self {
            QueueInstance::PubSub { .. } => QueueType::PubSub,
            QueueInstance::SingleConsumer { .. } => QueueType::SingleConsumer,
            QueueInstance::MultiConsumer { .. } => QueueType::MultiConsumer,
        }
    }
}

#[derive(Debug, Default)]
pub struct QueueRouter {
    queues: HashMap<String, QueueInstance>,
    data_dir: RwLock<Option<PathBuf>>,
    raft_managed_streams: AtomicBool,
    replaying: AtomicBool,
}

impl QueueRouter {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_data_dir(data_dir: PathBuf, raft_managed_streams: bool) -> Self {
        Self {
            queues: HashMap::new(),
            data_dir: RwLock::new(Some(data_dir)),
            raft_managed_streams: AtomicBool::new(raft_managed_streams),
            replaying: AtomicBool::new(false),
        }
    }

    pub fn data_dir(&self) -> Option<PathBuf> {
        self.data_dir.read().unwrap().clone()
    }

    /// Sets or updates `<data_dir>` and attaches `SegmentWalStore`s to existing `MultiConsumer` streams.
    pub fn set_data_dir(&self, data_dir: Option<PathBuf>, raft_managed_streams: bool) {
        *self.data_dir.write().unwrap() = data_dir.clone();
        self.raft_managed_streams
            .store(raft_managed_streams, Ordering::Release);
        let replaying = self.replaying.load(Ordering::Acquire);

        for (name, inst) in &self.queues {
            if let QueueInstance::MultiConsumer { processor, .. } = inst {
                let tier = processor.storage_tier();
                let stream_dir = data_dir
                    .as_ref()
                    .map(|d| d.join("streams").join(sanitize_stream_dir_name(name)));
                let _ = processor.configure_storage(
                    stream_dir.as_deref(),
                    tier,
                    raft_managed_streams,
                    replaying,
                );
            }
        }
    }

    /// Toggles cold-restart WAL replay mode; when transitioning `true -> false`, reconciles
    /// `next_offset = next_offset.max(wal.next_offset())` across all stream partitions.
    pub fn set_replaying(&self, replaying: bool) {
        self.replaying.store(replaying, Ordering::Release);
        for inst in self.queues.values() {
            if let QueueInstance::MultiConsumer { processor, .. } = inst {
                processor.set_replaying(replaying);
            }
        }
    }

    pub fn is_replaying(&self) -> bool {
        self.replaying.load(Ordering::Acquire)
    }

    pub fn create_queue(&mut self, config: QueueConfig) -> Result<(), QueueRouterError> {
        if self.queues.contains_key(&config.name) {
            return Err(QueueRouterError::QueueAlreadyExists(config.name));
        }

        // If a companion DLQ is specified, auto-create it if it does not already exist
        if let Some(ref dlq_name) = config.dlq
            && !self.queues.contains_key(dlq_name)
        {
            let dlq_config = QueueConfig::new(dlq_name.clone(), QueueType::SingleConsumer);
            let dlq_inst = QueueInstance::SingleConsumer {
                config: dlq_config,
                processor: SingleConsumerProcessor::new(),
            };
            self.queues.insert(dlq_name.clone(), dlq_inst);
        }

        let instance = match config.queue_type {
            QueueType::PubSub => QueueInstance::PubSub {
                config,
                processor: PubSubProcessor::new(),
                message_count: 0,
            },
            QueueType::SingleConsumer => QueueInstance::SingleConsumer {
                config,
                processor: SingleConsumerProcessor::new(),
            },
            QueueType::MultiConsumer => {
                let processor = MultiConsumerProcessor::with_partitions(config.partitions);
                if let Some(base) = self.data_dir() {
                    let stream_dir = base
                        .join("streams")
                        .join(sanitize_stream_dir_name(&config.name));
                    let _ = processor.configure_storage(
                        Some(&stream_dir),
                        StorageTier::Disk,
                        self.raft_managed_streams.load(Ordering::Acquire),
                        self.replaying.load(Ordering::Acquire),
                    );
                }
                QueueInstance::MultiConsumer { processor, config }
            }
        };

        self.queues.insert(instance.config().name.clone(), instance);
        Ok(())
    }

    pub fn delete_queue(&mut self, name: &str) -> bool {
        self.queues.remove(name).is_some()
    }

    pub fn get_queue(&self, name: &str) -> Option<&QueueInstance> {
        self.queues.get(name)
    }

    pub fn get_queue_mut(&mut self, name: &str) -> Option<&mut QueueInstance> {
        self.queues.get_mut(name)
    }

    pub fn queue_names(&self) -> impl Iterator<Item = &String> {
        self.queues.keys()
    }

    pub fn publish_pubsub(
        &mut self,
        queue_name: &str,
        topic: &str,
        payload: Bytes,
        retain: bool,
    ) -> Result<MatchedSubscribers, QueueRouterError> {
        let queue = self
            .queues
            .get_mut(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::PubSub {
                config,
                processor,
                message_count,
            } => {
                if *message_count >= config.max_messages {
                    match config.overflow_policy {
                        OverflowPolicy::RejectPublish => {
                            return Err(QueueRouterError::CapacityReached {
                                max: config.max_messages,
                            });
                        }
                        OverflowPolicy::DropNewest => {
                            return Ok(MatchedSubscribers::Empty);
                        }
                        OverflowPolicy::DropOldest => {
                            // Evict oldest (decrement count)
                            *message_count = message_count.saturating_sub(1);
                        }
                    }
                }
                *message_count += 1;
                Ok(processor.publish(topic, payload, retain))
            }
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "PubSub",
                found: queue.type_name(),
            }),
        }
    }

    /// Read-only zero-allocation (for exact / single-branch wildcard topics) ephemeral PubSub matcher.
    #[inline]
    pub fn match_pubsub_ephemeral(
        &self,
        queue_name: &str,
        topic: &str,
    ) -> Result<(u64, MatchedSubscribers), QueueRouterError> {
        let queue = self
            .queues
            .get(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::PubSub { processor, .. } => {
                let msg_id = processor.next_ephemeral_id();
                let matched = processor.match_subscribers(topic);
                Ok((msg_id, matched))
            }
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "PubSub",
                found: queue.type_name(),
            }),
        }
    }

    pub fn subscribe_pubsub(
        &mut self,
        queue_name: &str,
        session_id: &str,
        pattern: &str,
    ) -> Result<Vec<(String, Bytes)>, QueueRouterError> {
        let queue = self
            .queues
            .get_mut(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::PubSub { processor, .. } => Ok(processor.subscribe(session_id, pattern)),
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "PubSub",
                found: queue.type_name(),
            }),
        }
    }

    pub fn unsubscribe_pubsub(
        &mut self,
        queue_name: &str,
        session_id: &str,
        pattern: &str,
    ) -> Result<(), QueueRouterError> {
        let queue = self
            .queues
            .get_mut(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::PubSub { processor, .. } => {
                processor.unsubscribe(session_id, pattern);
                Ok(())
            }
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "PubSub",
                found: queue.type_name(),
            }),
        }
    }

    pub fn publish_work_queue(
        &mut self,
        queue_name: &str,
        payload: Bytes,
    ) -> Result<u64, QueueRouterError> {
        self.publish_work_queue_with_options(queue_name, payload, None, None, None, 0)
            .map(|(id, _)| id)
    }

    pub fn publish_work_queue_with_options(
        &mut self,
        queue_name: &str,
        payload: Bytes,
        deliver_at_ms: Option<u64>,
        job_id: Option<String>,
        priority: Option<u8>,
        now_ms: u64,
    ) -> Result<(u64, bool), QueueRouterError> {
        let queue = self
            .queues
            .get_mut(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::SingleConsumer { config, processor } => {
                if processor.total_messages() >= config.max_messages {
                    match config.overflow_policy {
                        OverflowPolicy::RejectPublish => {
                            return Err(QueueRouterError::CapacityReached {
                                max: config.max_messages,
                            });
                        }
                        OverflowPolicy::DropNewest => {
                            return Ok((u64::MAX, false)); // dropped
                        }
                        OverflowPolicy::DropOldest => {
                            if processor.evict_oldest_unleased().is_none() {
                                // All messages are leased, cannot evict unleased entry
                                return Err(QueueRouterError::CapacityReached {
                                    max: config.max_messages,
                                });
                            }
                        }
                    }
                }
                Ok(
                    processor.publish_with_options(
                        payload,
                        deliver_at_ms,
                        job_id,
                        priority,
                        now_ms,
                    ),
                )
            }
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "SingleConsumer",
                found: queue.type_name(),
            }),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn publish_work_queue_advanced(
        &mut self,
        queue_name: &str,
        payload: Bytes,
        deliver_at_ms: Option<u64>,
        job_id: Option<String>,
        priority: Option<u8>,
        repeat_every_ms: Option<u64>,
        depends_on: Vec<String>,
        now_ms: u64,
    ) -> Result<(u64, bool), QueueRouterError> {
        let queue = self
            .queues
            .get_mut(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::SingleConsumer { config, processor } => {
                if processor.total_messages() >= config.max_messages {
                    match config.overflow_policy {
                        OverflowPolicy::RejectPublish => {
                            return Err(QueueRouterError::CapacityReached {
                                max: config.max_messages,
                            });
                        }
                        OverflowPolicy::DropNewest => {
                            return Ok((u64::MAX, false));
                        }
                        OverflowPolicy::DropOldest => {
                            if processor.evict_oldest_unleased().is_none() {
                                return Err(QueueRouterError::CapacityReached {
                                    max: config.max_messages,
                                });
                            }
                        }
                    }
                }
                Ok(processor.publish_advanced(
                    payload,
                    deliver_at_ms,
                    job_id,
                    priority,
                    repeat_every_ms,
                    depends_on,
                    now_ms,
                ))
            }
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "SingleConsumer",
                found: queue.type_name(),
            }),
        }
    }

    pub fn acquire_lease(
        &mut self,
        queue_name: &str,
        consumer_id: &str,
        now_ms: u64,
        lease_timeout_ms: u64,
    ) -> Result<Option<WorkItem>, QueueRouterError> {
        let queue = self
            .queues
            .get_mut(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::SingleConsumer { processor, .. } => {
                Ok(processor.acquire_lease(consumer_id, now_ms, lease_timeout_ms))
            }
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "SingleConsumer",
                found: queue.type_name(),
            }),
        }
    }

    pub fn ack(
        &mut self,
        queue_name: &str,
        message_id: u64,
        consumer_id: &str,
    ) -> Result<bool, QueueRouterError> {
        let queue = self
            .queues
            .get_mut(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::SingleConsumer { processor, .. } => {
                Ok(processor.ack(message_id, consumer_id))
            }
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "SingleConsumer",
                found: queue.type_name(),
            }),
        }
    }

    pub fn nack(
        &mut self,
        queue_name: &str,
        message_id: u64,
        consumer_id: &str,
        max_retries: u32,
    ) -> Result<Option<NackOutcome>, QueueRouterError> {
        self.nack_with_backoff(queue_name, message_id, consumer_id, max_retries, None, 0)
    }

    pub fn nack_with_backoff(
        &mut self,
        queue_name: &str,
        message_id: u64,
        consumer_id: &str,
        max_retries: u32,
        backoff_delay_ms: Option<u64>,
        now_ms: u64,
    ) -> Result<Option<NackOutcome>, QueueRouterError> {
        let (outcome, dlq_target) = {
            let queue = self
                .queues
                .get_mut(queue_name)
                .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

            match queue {
                QueueInstance::SingleConsumer { config, processor } => {
                    let outcome = processor.nack_with_backoff(
                        message_id,
                        consumer_id,
                        max_retries,
                        backoff_delay_ms,
                        now_ms,
                    );
                    (outcome, config.dlq.clone())
                }
                _ => {
                    return Err(QueueRouterError::TypeMismatch {
                        expected: "SingleConsumer",
                        found: queue.type_name(),
                    });
                }
            }
        };

        if let Some(NackOutcome::DeadLetter(ref item)) = outcome
            && let Some(ref dlq_name) = dlq_target
        {
            let _ = self.publish_work_queue(dlq_name, item.payload.clone());
        }

        Ok(outcome)
    }

    pub fn replay_dlq(
        &mut self,
        dlq_name: &str,
        target_queue: &str,
        limit: usize,
    ) -> Result<usize, QueueRouterError> {
        let items: Vec<Bytes> = {
            let dlq = self
                .queues
                .get_mut(dlq_name)
                .ok_or_else(|| QueueRouterError::QueueNotFound(dlq_name.to_string()))?;
            match dlq {
                QueueInstance::SingleConsumer { processor, .. } => processor
                    .drain_ready(limit)
                    .into_iter()
                    .map(|it| it.payload)
                    .collect(),
                _ => {
                    return Err(QueueRouterError::TypeMismatch {
                        expected: "SingleConsumer",
                        found: dlq.type_name(),
                    });
                }
            }
        };

        let count = items.len();
        for payload in items {
            self.publish_work_queue(target_queue, payload)?;
        }
        Ok(count)
    }

    pub fn purge_queue(&mut self, queue_name: &str) -> Result<usize, QueueRouterError> {
        let queue = self
            .queues
            .get_mut(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;
        match queue {
            QueueInstance::SingleConsumer { processor, .. } => Ok(processor.clear()),
            _ => Ok(0),
        }
    }

    pub fn update_progress(
        &mut self,
        queue_name: &str,
        message_id: u64,
        consumer_id: &str,
        progress: u8,
        data: Option<Bytes>,
    ) -> Result<bool, QueueRouterError> {
        let queue = self
            .queues
            .get_mut(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::SingleConsumer { processor, .. } => {
                Ok(processor.update_progress(message_id, consumer_id, progress, data))
            }
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "SingleConsumer",
                found: queue.type_name(),
            }),
        }
    }

    pub fn publish_stream(
        &mut self,
        queue_name: &str,
        payload: Bytes,
    ) -> Result<u64, QueueRouterError> {
        let queue = self
            .queues
            .get_mut(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::MultiConsumer { processor, .. } => Ok(processor.publish(payload)),
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "MultiConsumer",
                found: queue.type_name(),
            }),
        }
    }

    pub fn publish_stream_batch(
        &mut self,
        queue_name: &str,
        payloads: Vec<Bytes>,
    ) -> Result<Vec<u64>, QueueRouterError> {
        let queue = self
            .queues
            .get_mut(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::MultiConsumer { processor, .. } => Ok(processor.publish_batch(payloads)),
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "MultiConsumer",
                found: queue.type_name(),
            }),
        }
    }

    pub fn fetch_stream(
        &mut self,
        queue_name: &str,
        group_id: &str,
        limit: usize,
    ) -> Result<Vec<StreamRecord>, QueueRouterError> {
        let queue = self
            .queues
            .get_mut(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::MultiConsumer { processor, .. } => Ok(processor.fetch(group_id, limit)),
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "MultiConsumer",
                found: queue.type_name(),
            }),
        }
    }

    pub fn fetch_stream_offset(
        &self,
        queue_name: &str,
        group_id: &str,
        offset: u64,
        limit: usize,
    ) -> Result<Vec<StreamRecord>, QueueRouterError> {
        let queue = self
            .queues
            .get(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::MultiConsumer { processor, .. } => {
                Ok(processor.fetch_offset(group_id, offset, limit))
            }
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "MultiConsumer",
                found: queue.type_name(),
            }),
        }
    }

    pub fn publish_stream_keyed(
        &mut self,
        queue_name: &str,
        key: &str,
        payload: Bytes,
        timestamp_ms: u64,
    ) -> Result<(usize, u64), QueueRouterError> {
        let queue = self
            .queues
            .get_mut(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::MultiConsumer { processor, .. } => {
                Ok(processor.publish_keyed(key, payload, timestamp_ms))
            }
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "MultiConsumer",
                found: queue.type_name(),
            }),
        }
    }

    pub fn publish_stream_partition(
        &mut self,
        queue_name: &str,
        partition_id: usize,
        payload: Bytes,
        key: Option<String>,
        timestamp_ms: u64,
    ) -> Result<u64, QueueRouterError> {
        let queue = self
            .queues
            .get_mut(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::MultiConsumer { processor, .. } => processor
                .publish_to_partition(partition_id, payload, key, timestamp_ms)
                .map_err(QueueRouterError::Unauthorized),
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "MultiConsumer",
                found: queue.type_name(),
            }),
        }
    }

    pub fn fetch_stream_partition(
        &mut self,
        queue_name: &str,
        partition_id: usize,
        group_id: &str,
        limit: usize,
    ) -> Result<Vec<StreamRecord>, QueueRouterError> {
        let queue = self
            .queues
            .get_mut(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::MultiConsumer { processor, .. } => processor
                .fetch_partition(partition_id, group_id, limit)
                .map_err(QueueRouterError::Unauthorized),
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "MultiConsumer",
                found: queue.type_name(),
            }),
        }
    }

    pub fn fetch_stream_partition_offset(
        &self,
        queue_name: &str,
        partition_id: usize,
        group_id: &str,
        offset: u64,
        limit: usize,
    ) -> Result<Vec<StreamRecord>, QueueRouterError> {
        let queue = self
            .queues
            .get(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::MultiConsumer { processor, .. } => processor
                .fetch_partition_offset(partition_id, group_id, offset, limit)
                .map_err(QueueRouterError::Unauthorized),
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "MultiConsumer",
                found: queue.type_name(),
            }),
        }
    }

    pub fn commit_stream_offset(
        &mut self,
        queue_name: &str,
        group_id: &str,
        offset: u64,
    ) -> Result<(), QueueRouterError> {
        let queue = self
            .queues
            .get_mut(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::MultiConsumer { processor, .. } => {
                processor.commit_offset(group_id, offset);
                Ok(())
            }
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "MultiConsumer",
                found: queue.type_name(),
            }),
        }
    }

    pub fn commit_stream_partition_offset(
        &mut self,
        queue_name: &str,
        partition_id: usize,
        group_id: &str,
        offset: u64,
    ) -> Result<(), QueueRouterError> {
        self.commit_stream_partition_offset_concurrent(queue_name, partition_id, group_id, offset)
    }

    /// Configures the storage tier (`Memory`, `PageCache`, `Disk`) of a `MultiConsumer` stream
    /// or `SingleConsumer` work queue via `&self`.
    pub fn set_queue_storage_tier(
        &self,
        queue_name: &str,
        tier: StorageTier,
    ) -> Result<(), QueueRouterError> {
        let queue = self
            .queues
            .get(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::MultiConsumer { processor, .. } => {
                let stream_dir = self
                    .data_dir()
                    .map(|d| d.join("streams").join(sanitize_stream_dir_name(queue_name)));
                processor
                    .configure_storage(
                        stream_dir.as_deref(),
                        tier,
                        self.raft_managed_streams.load(Ordering::Acquire),
                        self.replaying.load(Ordering::Acquire),
                    )
                    .map_err(QueueRouterError::Unauthorized)
            }
            QueueInstance::SingleConsumer { processor, .. } => {
                processor.set_storage_tier(tier);
                Ok(())
            }
            _ => Ok(()),
        }
    }

    pub fn get_queue_storage_tier(
        &self,
        queue_name: &str,
    ) -> Result<StorageTier, QueueRouterError> {
        let queue = self
            .queues
            .get(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::MultiConsumer { processor, .. } => Ok(processor.storage_tier()),
            QueueInstance::SingleConsumer { processor, .. } => Ok(processor.storage_tier()),
            _ => Ok(StorageTier::Disk),
        }
    }

    /// Explicitly `sync_data()`s all dirty `SegmentWalStore` files for `queue_name` (used before Raft log purge).
    pub fn sync_stream_wals(&self, queue_name: &str) -> Result<(), QueueRouterError> {
        let queue = self
            .queues
            .get(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::MultiConsumer { processor, .. } => processor
                .sync_wals()
                .map_err(QueueRouterError::Unauthorized),
            _ => Ok(()),
        }
    }

    /// Explicitly `sync_data()`s all dirty `SegmentWalStore` files across every `MultiConsumer` queue.
    pub fn sync_all_stream_wals(&self) -> Result<(), QueueRouterError> {
        for inst in self.queues.values() {
            if let QueueInstance::MultiConsumer { processor, .. } = inst {
                processor
                    .sync_wals()
                    .map_err(QueueRouterError::Unauthorized)?;
            }
        }
        Ok(())
    }

    #[inline]
    fn check_stream_overflow(
        config: &QueueConfig,
        processor: &MultiConsumerProcessor,
        target_partition: usize,
        incoming_count: usize,
    ) -> Result<bool, QueueRouterError> {
        if config.max_messages == usize::MAX {
            return Ok(true);
        }
        let current = processor.len();
        if current.saturating_add(incoming_count) <= config.max_messages {
            return Ok(true);
        }
        match config.overflow_policy {
            OverflowPolicy::RejectPublish => Err(QueueRouterError::CapacityReached {
                max: config.max_messages,
            }),
            OverflowPolicy::DropNewest => Ok(false),
            OverflowPolicy::DropOldest => {
                let excess = current.saturating_add(incoming_count) - config.max_messages;
                let _ = processor.evict_oldest_concurrent(target_partition, excess);
                Ok(true)
            }
        }
    }

    /// Concurrent `&self` stream publish to partition 0.
    pub fn publish_stream_concurrent(
        &self,
        queue_name: &str,
        payload: Bytes,
    ) -> Result<u64, QueueRouterError> {
        self.publish_stream_partition_concurrent(queue_name, 0, payload, None, 0)
    }

    /// Concurrent `&self` stream publish targeting a specific partition (`0..partitions`).
    pub fn publish_stream_partition_concurrent(
        &self,
        queue_name: &str,
        partition_id: usize,
        payload: Bytes,
        key: Option<String>,
        timestamp_ms: u64,
    ) -> Result<u64, QueueRouterError> {
        let queue = self
            .queues
            .get(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::MultiConsumer { config, processor } => {
                if !Self::check_stream_overflow(config, processor, partition_id, 1)? {
                    return Ok(u64::MAX);
                }
                processor
                    .publish_to_partition_concurrent(partition_id, payload, key, timestamp_ms)
                    .map_err(QueueRouterError::Unauthorized)
            }
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "MultiConsumer",
                found: queue.type_name(),
            }),
        }
    }

    /// Concurrent `&self` keyed stream publish routed deterministically by `CRC32(key) % partitions`.
    pub fn publish_stream_keyed_concurrent(
        &self,
        queue_name: &str,
        key: &str,
        payload: Bytes,
        timestamp_ms: u64,
    ) -> Result<(usize, u64), QueueRouterError> {
        let queue = self
            .queues
            .get(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::MultiConsumer { config, processor } => {
                let pid = processor.route_key(key);
                if !Self::check_stream_overflow(config, processor, pid, 1)? {
                    return Ok((pid, u64::MAX));
                }
                Ok(processor.publish_keyed_concurrent(key, payload, timestamp_ms))
            }
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "MultiConsumer",
                found: queue.type_name(),
            }),
        }
    }

    /// Concurrent `&self` batch stream publish to partition 0 in a single WAL `pwrite`.
    pub fn publish_stream_batch_concurrent(
        &self,
        queue_name: &str,
        payloads: Vec<Bytes>,
    ) -> Result<Vec<u64>, QueueRouterError> {
        self.publish_stream_batch_partition_concurrent(queue_name, 0, payloads, 0)
    }

    /// Concurrent `&self` batch stream publish targeting `partition_id` in a single WAL `pwrite`.
    pub fn publish_stream_batch_partition_concurrent(
        &self,
        queue_name: &str,
        partition_id: usize,
        payloads: Vec<Bytes>,
        timestamp_ms: u64,
    ) -> Result<Vec<u64>, QueueRouterError> {
        let queue = self
            .queues
            .get(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::MultiConsumer { config, processor } => {
                if payloads.is_empty() {
                    return Ok(Vec::new());
                }
                if !Self::check_stream_overflow(config, processor, partition_id, payloads.len())? {
                    return Ok(Vec::new());
                }
                processor
                    .publish_batch_to_partition_concurrent(partition_id, payloads, timestamp_ms)
                    .map_err(QueueRouterError::Unauthorized)
            }
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "MultiConsumer",
                found: queue.type_name(),
            }),
        }
    }

    pub fn fetch_stream_concurrent(
        &self,
        queue_name: &str,
        group_id: &str,
        limit: usize,
    ) -> Result<Vec<StreamRecord>, QueueRouterError> {
        self.fetch_stream_partition_concurrent(queue_name, 0, group_id, limit)
    }

    pub fn fetch_stream_partition_concurrent(
        &self,
        queue_name: &str,
        partition_id: usize,
        group_id: &str,
        limit: usize,
    ) -> Result<Vec<StreamRecord>, QueueRouterError> {
        let queue = self
            .queues
            .get(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::MultiConsumer { processor, .. } => processor
                .fetch_partition_concurrent(partition_id, group_id, limit)
                .map_err(QueueRouterError::Unauthorized),
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "MultiConsumer",
                found: queue.type_name(),
            }),
        }
    }

    /// Concurrent `&self` `pread` / RAM stream fetch at `offset` on `partition_id`.
    pub fn fetch_stream_partition_offset_concurrent(
        &self,
        queue_name: &str,
        partition_id: usize,
        group_id: &str,
        offset: u64,
        limit: usize,
    ) -> Result<Vec<StreamRecord>, QueueRouterError> {
        self.fetch_stream_partition_offset(queue_name, partition_id, group_id, offset, limit)
    }

    pub fn commit_stream_offset_concurrent(
        &self,
        queue_name: &str,
        group_id: &str,
        offset: u64,
    ) -> Result<(), QueueRouterError> {
        self.commit_stream_partition_offset_concurrent(queue_name, 0, group_id, offset)
    }

    pub fn commit_stream_partition_offset_concurrent(
        &self,
        queue_name: &str,
        partition_id: usize,
        group_id: &str,
        offset: u64,
    ) -> Result<(), QueueRouterError> {
        let queue = self
            .queues
            .get(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::MultiConsumer { processor, .. } => processor
                .commit_partition_offset_concurrent(partition_id, group_id, offset)
                .map_err(QueueRouterError::Unauthorized),
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "MultiConsumer",
                found: queue.type_name(),
            }),
        }
    }

    pub fn trim_stream_concurrent(
        &self,
        queue_name: &str,
        min_offset: u64,
    ) -> Result<usize, QueueRouterError> {
        let queue = self
            .queues
            .get(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::MultiConsumer { processor, .. } => {
                Ok(processor.trim_concurrent(min_offset))
            }
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "MultiConsumer",
                found: queue.type_name(),
            }),
        }
    }

    pub fn compact_stream_concurrent(
        &self,
        queue_name: &str,
        tombstone_grace_ms: u64,
        now_ms: u64,
    ) -> Result<usize, QueueRouterError> {
        let queue = self
            .queues
            .get(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::MultiConsumer { processor, .. } => {
                Ok(processor.compact_concurrent(tombstone_grace_ms, now_ms))
            }
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "MultiConsumer",
                found: queue.type_name(),
            }),
        }
    }

    #[inline]
    fn check_work_queue_overflow(
        config: &QueueConfig,
        state: &mut SingleConsumerState,
    ) -> Result<bool, QueueRouterError> {
        if state.total_messages() < config.max_messages {
            return Ok(true);
        }
        match config.overflow_policy {
            OverflowPolicy::RejectPublish => Err(QueueRouterError::CapacityReached {
                max: config.max_messages,
            }),
            OverflowPolicy::DropNewest => Ok(false),
            OverflowPolicy::DropOldest => {
                if state.evict_oldest_unleased().is_none() {
                    Err(QueueRouterError::CapacityReached {
                        max: config.max_messages,
                    })
                } else {
                    Ok(true)
                }
            }
        }
    }

    /// Registers or updates a competing consumer's prefetch window on `queue_name` and
    /// immediately assigns up to `max_prefetch` ready jobs in the same per-queue lock pass.
    pub fn register_work_consumer(
        &mut self,
        queue_name: &str,
        consumer_id: &str,
        max_prefetch: u32,
        lease_timeout_ms: u64,
        now_ms: u64,
    ) -> Result<Vec<AssignedWorkItem>, QueueRouterError> {
        self.register_work_consumer_concurrent(
            queue_name,
            consumer_id,
            max_prefetch,
            lease_timeout_ms,
            now_ms,
        )
    }

    pub fn register_work_consumer_concurrent(
        &self,
        queue_name: &str,
        consumer_id: &str,
        max_prefetch: u32,
        lease_timeout_ms: u64,
        now_ms: u64,
    ) -> Result<Vec<AssignedWorkItem>, QueueRouterError> {
        let queue = self
            .queues
            .get(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::SingleConsumer { processor, .. } => Ok(processor.with_state(|state| {
                state.register_consumer(consumer_id, max_prefetch, lease_timeout_ms);
                state.assign_available_leases(now_ms)
            })),
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "SingleConsumer",
                found: queue.type_name(),
            }),
        }
    }

    pub fn unregister_work_consumer(
        &mut self,
        queue_name: &str,
        consumer_id: &str,
    ) -> Result<bool, QueueRouterError> {
        self.unregister_work_consumer_concurrent(queue_name, consumer_id)
    }

    pub fn unregister_work_consumer_concurrent(
        &self,
        queue_name: &str,
        consumer_id: &str,
    ) -> Result<bool, QueueRouterError> {
        let queue = self
            .queues
            .get(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::SingleConsumer { processor, .. } => {
                Ok(processor.unregister_consumer_concurrent(consumer_id))
            }
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "SingleConsumer",
                found: queue.type_name(),
            }),
        }
    }

    /// Removes `consumer_id` from every `SingleConsumer` queue in the router via `&self`,
    /// keeping any already-issued in-flight leases intact until `Ack`/`Nack`/`ExpireLease`.
    pub fn unregister_work_consumer_all(&self, consumer_id: &str) -> usize {
        let mut removed = 0usize;
        for inst in self.queues.values() {
            if let QueueInstance::SingleConsumer { processor, .. } = inst
                && processor.unregister_consumer_concurrent(consumer_id)
            {
                removed += 1;
            }
        }
        removed
    }

    pub fn clear_all_work_consumers(&self) {
        for inst in self.queues.values() {
            if let QueueInstance::SingleConsumer { processor, .. } = inst {
                processor.clear_consumers();
            }
        }
    }

    pub fn assign_work_leases(
        &mut self,
        queue_name: &str,
        now_ms: u64,
    ) -> Result<Vec<AssignedWorkItem>, QueueRouterError> {
        self.assign_work_leases_concurrent(queue_name, now_ms)
    }

    pub fn assign_work_leases_concurrent(
        &self,
        queue_name: &str,
        now_ms: u64,
    ) -> Result<Vec<AssignedWorkItem>, QueueRouterError> {
        let queue = self
            .queues
            .get(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::SingleConsumer { processor, .. } => {
                Ok(processor.assign_available_leases_concurrent(now_ms))
            }
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "SingleConsumer",
                found: queue.type_name(),
            }),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn publish_work_queue_and_assign(
        &mut self,
        queue_name: &str,
        payload: Bytes,
        deliver_at_ms: Option<u64>,
        job_id: Option<String>,
        priority: Option<u8>,
        repeat_every_ms: Option<u64>,
        depends_on: Vec<String>,
        now_ms: u64,
    ) -> Result<(u64, bool, Vec<AssignedWorkItem>), QueueRouterError> {
        self.publish_work_queue_and_assign_concurrent(
            queue_name,
            payload,
            deliver_at_ms,
            job_id,
            priority,
            repeat_every_ms,
            depends_on,
            now_ms,
        )
    }

    /// Publishes a job (enforcing `max_messages` + `overflow_policy`) and assigns available
    /// competing-consumer leases in a single per-queue `Mutex` pass via `&self`.
    #[allow(clippy::too_many_arguments)]
    pub fn publish_work_queue_and_assign_concurrent(
        &self,
        queue_name: &str,
        payload: Bytes,
        deliver_at_ms: Option<u64>,
        job_id: Option<String>,
        priority: Option<u8>,
        repeat_every_ms: Option<u64>,
        depends_on: Vec<String>,
        now_ms: u64,
    ) -> Result<(u64, bool, Vec<AssignedWorkItem>), QueueRouterError> {
        let queue = self
            .queues
            .get(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::SingleConsumer { config, processor } => processor.with_state(|state| {
                if !Self::check_work_queue_overflow(config, state)? {
                    return Ok((u64::MAX, false, Vec::new()));
                }
                let (msg_id, deduplicated) = state.publish_advanced(
                    payload,
                    deliver_at_ms,
                    job_id,
                    priority,
                    repeat_every_ms,
                    depends_on,
                    now_ms,
                );
                let assigned = if !deduplicated {
                    state.assign_available_leases(now_ms)
                } else {
                    Vec::new()
                };
                Ok((msg_id, deduplicated, assigned))
            }),
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "SingleConsumer",
                found: queue.type_name(),
            }),
        }
    }

    pub fn publish_work_queue_batch_and_assign(
        &mut self,
        queue_name: &str,
        payloads: Vec<Bytes>,
        deliver_at_ms: Option<u64>,
        now_ms: u64,
    ) -> Result<(u32, Vec<AssignedWorkItem>), QueueRouterError> {
        self.publish_work_queue_batch_and_assign_concurrent(
            queue_name,
            payloads,
            deliver_at_ms,
            now_ms,
        )
    }

    /// Batch-publishes `payloads` into `queue_name` and runs round-robin credit assignment
    /// in a single per-queue `Mutex` pass via `&self`.
    pub fn publish_work_queue_batch_and_assign_concurrent(
        &self,
        queue_name: &str,
        payloads: Vec<Bytes>,
        deliver_at_ms: Option<u64>,
        now_ms: u64,
    ) -> Result<(u32, Vec<AssignedWorkItem>), QueueRouterError> {
        let queue = self
            .queues
            .get(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::SingleConsumer { config, processor } => processor.with_state(|state| {
                if payloads.is_empty() {
                    return Ok((0, Vec::new()));
                }
                let mut published_count = 0u32;
                for payload in payloads {
                    match Self::check_work_queue_overflow(config, state) {
                        Ok(true) => {
                            let (msg_id, _) = state.publish_advanced(
                                payload,
                                deliver_at_ms,
                                None,
                                None,
                                None,
                                Vec::new(),
                                now_ms,
                            );
                            if msg_id != u64::MAX {
                                published_count += 1;
                            }
                        }
                        Ok(false) => {}
                        Err(_) => break,
                    }
                }
                let assigned = if published_count > 0 {
                    state.assign_available_leases(now_ms)
                } else {
                    Vec::new()
                };
                Ok((published_count, assigned))
            }),
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "SingleConsumer",
                found: queue.type_name(),
            }),
        }
    }

    /// Batch-publishes `payloads` into `queue_name`, returning the per-item `message_id` vector
    /// (`u64::MAX` for `DropNewest` drops) plus all auto-assigned leases in a single lock pass.
    pub fn publish_work_queue_batch_ids_and_assign_concurrent(
        &self,
        queue_name: &str,
        payloads: Vec<Bytes>,
        deliver_at_ms: Option<u64>,
        now_ms: u64,
    ) -> Result<(Vec<u64>, Vec<AssignedWorkItem>), QueueRouterError> {
        let queue = self
            .queues
            .get(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::SingleConsumer { config, processor } => processor.with_state(|state| {
                if payloads.is_empty() {
                    return Ok((Vec::new(), Vec::new()));
                }
                let mut ids = Vec::with_capacity(payloads.len());
                for payload in payloads {
                    if !Self::check_work_queue_overflow(config, state)? {
                        ids.push(u64::MAX);
                        continue;
                    }
                    let (msg_id, _) = state.publish_advanced(
                        payload,
                        deliver_at_ms,
                        None,
                        None,
                        None,
                        Vec::new(),
                        now_ms,
                    );
                    ids.push(msg_id);
                }
                let assigned = state.assign_available_leases(now_ms);
                Ok((ids, assigned))
            }),
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "SingleConsumer",
                found: queue.type_name(),
            }),
        }
    }

    pub fn ack_work_and_assign(
        &mut self,
        queue_name: &str,
        message_id: u64,
        consumer_id: &str,
        now_ms: u64,
    ) -> Result<(bool, Vec<AssignedWorkItem>), QueueRouterError> {
        self.ack_work_and_assign_concurrent(queue_name, message_id, consumer_id, now_ms)
    }

    pub fn ack_work_and_assign_concurrent(
        &self,
        queue_name: &str,
        message_id: u64,
        consumer_id: &str,
        now_ms: u64,
    ) -> Result<(bool, Vec<AssignedWorkItem>), QueueRouterError> {
        let queue = self
            .queues
            .get(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::SingleConsumer { processor, .. } => Ok(processor.with_state(|state| {
                let acked = state.ack_with_time(message_id, consumer_id, now_ms);
                let assigned = if acked {
                    state.assign_available_leases(now_ms)
                } else {
                    Vec::new()
                };
                (acked, assigned)
            })),
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "SingleConsumer",
                found: queue.type_name(),
            }),
        }
    }

    pub fn ack_work_batch(
        &mut self,
        queue_name: &str,
        message_ids: &[u64],
        consumer_id: &str,
        now_ms: u64,
    ) -> Result<(usize, Vec<AssignedWorkItem>), QueueRouterError> {
        self.ack_work_batch_concurrent(queue_name, message_ids, consumer_id, now_ms)
    }

    /// Batch-acknowledges `message_ids` for `consumer_id`, refills prefetch credits once,
    /// and immediately assigns ready backlog items in a single per-queue `Mutex` pass.
    pub fn ack_work_batch_concurrent(
        &self,
        queue_name: &str,
        message_ids: &[u64],
        consumer_id: &str,
        now_ms: u64,
    ) -> Result<(usize, Vec<AssignedWorkItem>), QueueRouterError> {
        let queue = self
            .queues
            .get(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::SingleConsumer { processor, .. } => Ok(processor.with_state(|state| {
                let acked = state.ack_batch_with_time(message_ids, consumer_id, now_ms);
                let assigned = if acked > 0 {
                    state.assign_available_leases(now_ms)
                } else {
                    Vec::new()
                };
                (acked, assigned)
            })),
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "SingleConsumer",
                found: queue.type_name(),
            }),
        }
    }

    pub fn nack_work_and_assign(
        &mut self,
        queue_name: &str,
        message_id: u64,
        consumer_id: &str,
        max_retries: u32,
        backoff_delay_ms: Option<u64>,
        now_ms: u64,
    ) -> Result<(Option<NackOutcome>, Vec<QueueAssignedWorkItem>), QueueRouterError> {
        self.nack_work_and_assign_concurrent(
            queue_name,
            message_id,
            consumer_id,
            max_retries,
            backoff_delay_ms,
            now_ms,
        )
    }

    /// NACKs `message_id`, routes any `DeadLetter` item into companion `dlq`, and auto-assigns
    /// available leases on both `queue_name` and `dlq` without ever holding two queue locks at once.
    pub fn nack_work_and_assign_concurrent(
        &self,
        queue_name: &str,
        message_id: u64,
        consumer_id: &str,
        max_retries: u32,
        backoff_delay_ms: Option<u64>,
        now_ms: u64,
    ) -> Result<(Option<NackOutcome>, Vec<QueueAssignedWorkItem>), QueueRouterError> {
        let queue = self
            .queues
            .get(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        let (outcome, dlq_target, primary_assigned) = match queue {
            QueueInstance::SingleConsumer { config, processor } => {
                let (outcome, assigned) = processor.with_state(|state| {
                    let out = state.nack_with_backoff(
                        message_id,
                        consumer_id,
                        max_retries,
                        backoff_delay_ms,
                        now_ms,
                    );
                    let assigned = if out.is_some() {
                        state.assign_available_leases(now_ms)
                    } else {
                        Vec::new()
                    };
                    (out, assigned)
                });
                (outcome, config.dlq.clone(), assigned)
            }
            _ => {
                return Err(QueueRouterError::TypeMismatch {
                    expected: "SingleConsumer",
                    found: queue.type_name(),
                });
            }
        };

        let mut all_assigned: Vec<QueueAssignedWorkItem> = primary_assigned
            .into_iter()
            .map(|assignment| QueueAssignedWorkItem {
                queue: queue_name.to_string(),
                assignment,
            })
            .collect();

        if let Some(NackOutcome::DeadLetter(ref item)) = outcome
            && let Some(ref dlq_name) = dlq_target
            && let Ok((_id, _dedup, dlq_assigned)) = self.publish_work_queue_and_assign_concurrent(
                dlq_name,
                item.payload.clone(),
                None,
                None,
                None,
                None,
                Vec::new(),
                now_ms,
            )
        {
            for assignment in dlq_assigned {
                all_assigned.push(QueueAssignedWorkItem {
                    queue: dlq_name.clone(),
                    assignment,
                });
            }
        }

        Ok((outcome, all_assigned))
    }

    pub fn expire_work_leases_and_assign(
        &mut self,
        queue_name: &str,
        now_ms: u64,
        max_retries: u32,
    ) -> Result<LeaseExpiryBatchResult, QueueRouterError> {
        self.expire_work_leases_and_assign_concurrent(queue_name, now_ms, max_retries)
    }

    /// Expires due leases on `queue_name` (evicting expired workers from the credit ring before
    /// requeueing), moves dead-lettered items into companion `dlq`, and assigns available leases
    /// on both `queue_name` and `dlq` without holding two queue locks simultaneously.
    pub fn expire_work_leases_and_assign_concurrent(
        &self,
        queue_name: &str,
        now_ms: u64,
        max_retries: u32,
    ) -> Result<LeaseExpiryBatchResult, QueueRouterError> {
        let queue = self
            .queues
            .get(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        let (outcomes, dlq_target, primary_assigned) = match queue {
            QueueInstance::SingleConsumer { config, processor } => {
                let (outcomes, assigned) = processor.with_state(|state| {
                    let outcomes = state.expire_leases(now_ms, max_retries);
                    let assigned = if !outcomes.is_empty() {
                        state.assign_available_leases(now_ms)
                    } else {
                        Vec::new()
                    };
                    (outcomes, assigned)
                });
                (outcomes, config.dlq.clone(), assigned)
            }
            _ => {
                return Err(QueueRouterError::TypeMismatch {
                    expected: "SingleConsumer",
                    found: queue.type_name(),
                });
            }
        };

        let mut all_assigned: Vec<QueueAssignedWorkItem> = primary_assigned
            .into_iter()
            .map(|assignment| QueueAssignedWorkItem {
                queue: queue_name.to_string(),
                assignment,
            })
            .collect();

        if let Some(ref dlq_name) = dlq_target {
            let dlq_payloads: Vec<Bytes> = outcomes
                .iter()
                .filter_map(|(_, out)| match out {
                    LeaseExpiryOutcome::DeadLetter(item) => Some(item.payload.clone()),
                    LeaseExpiryOutcome::Requeued => None,
                })
                .collect();
            if !dlq_payloads.is_empty()
                && let Ok((_, dlq_assigned)) = self.publish_work_queue_batch_and_assign_concurrent(
                    dlq_name,
                    dlq_payloads,
                    None,
                    now_ms,
                )
            {
                for assignment in dlq_assigned {
                    all_assigned.push(QueueAssignedWorkItem {
                        queue: dlq_name.clone(),
                        assignment,
                    });
                }
            }
        }

        Ok((outcomes, all_assigned))
    }

    pub fn promote_delayed_and_assign(
        &mut self,
        queue_name: &str,
        now_ms: u64,
    ) -> Result<(usize, Vec<AssignedWorkItem>), QueueRouterError> {
        self.promote_delayed_and_assign_concurrent(queue_name, now_ms)
    }

    pub fn promote_delayed_and_assign_concurrent(
        &self,
        queue_name: &str,
        now_ms: u64,
    ) -> Result<(usize, Vec<AssignedWorkItem>), QueueRouterError> {
        let queue = self
            .queues
            .get(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::SingleConsumer { processor, .. } => Ok(processor.with_state(|state| {
                let promoted = state.promote_delayed(now_ms);
                let assigned = if promoted > 0 {
                    state.assign_available_leases(now_ms)
                } else {
                    Vec::new()
                };
                (promoted, assigned)
            })),
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "SingleConsumer",
                found: queue.type_name(),
            }),
        }
    }

    pub fn replay_dlq_and_assign(
        &mut self,
        dlq_name: &str,
        target_queue: &str,
        limit: usize,
        now_ms: u64,
    ) -> Result<(usize, Vec<AssignedWorkItem>), QueueRouterError> {
        self.replay_dlq_and_assign_concurrent(dlq_name, target_queue, limit, now_ms)
    }

    pub fn replay_dlq_and_assign_concurrent(
        &self,
        dlq_name: &str,
        target_queue: &str,
        limit: usize,
        now_ms: u64,
    ) -> Result<(usize, Vec<AssignedWorkItem>), QueueRouterError> {
        let payloads: Vec<Bytes> = {
            let dlq = self
                .queues
                .get(dlq_name)
                .ok_or_else(|| QueueRouterError::QueueNotFound(dlq_name.to_string()))?;
            match dlq {
                QueueInstance::SingleConsumer { processor, .. } => processor
                    .drain_ready_concurrent(limit)
                    .into_iter()
                    .map(|it| it.payload)
                    .collect(),
                _ => {
                    return Err(QueueRouterError::TypeMismatch {
                        expected: "SingleConsumer",
                        found: dlq.type_name(),
                    });
                }
            }
        };

        if payloads.is_empty() {
            let target = self
                .queues
                .get(target_queue)
                .ok_or_else(|| QueueRouterError::QueueNotFound(target_queue.to_string()))?;
            if target.queue_type() != QueueType::SingleConsumer {
                return Err(QueueRouterError::TypeMismatch {
                    expected: "SingleConsumer",
                    found: target.type_name(),
                });
            }
            return Ok((0, Vec::new()));
        }

        let (count, assigned) = self.publish_work_queue_batch_and_assign_concurrent(
            target_queue,
            payloads,
            None,
            now_ms,
        )?;
        Ok((count as usize, assigned))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn update_work_progress_concurrent(
        &self,
        queue_name: &str,
        message_id: u64,
        consumer_id: &str,
        progress: u8,
        data: Option<Bytes>,
        extend_lease_ms: Option<u64>,
        now_ms: u64,
    ) -> Result<bool, QueueRouterError> {
        let queue = self
            .queues
            .get(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::SingleConsumer { processor, .. } => Ok(processor
                .update_progress_and_renew_concurrent(
                    message_id,
                    consumer_id,
                    progress,
                    data,
                    extend_lease_ms,
                    now_ms,
                )),
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "SingleConsumer",
                found: queue.type_name(),
            }),
        }
    }

    pub fn acquire_lease_concurrent(
        &self,
        queue_name: &str,
        consumer_id: &str,
        now_ms: u64,
        lease_timeout_ms: u64,
    ) -> Result<Option<WorkItem>, QueueRouterError> {
        let queue = self
            .queues
            .get(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::SingleConsumer { processor, .. } => {
                Ok(processor.acquire_lease_concurrent(consumer_id, now_ms, lease_timeout_ms))
            }
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "SingleConsumer",
                found: queue.type_name(),
            }),
        }
    }

    pub fn purge_queue_concurrent(&self, queue_name: &str) -> Result<usize, QueueRouterError> {
        let queue = self
            .queues
            .get(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;
        match queue {
            QueueInstance::SingleConsumer { processor, .. } => Ok(processor.clear_concurrent()),
            _ => Ok(0),
        }
    }

    pub fn rollback_work_lease(
        &mut self,
        queue_name: &str,
        message_id: u64,
        consumer_id: &str,
    ) -> Result<bool, QueueRouterError> {
        self.rollback_work_lease_concurrent(queue_name, message_id, consumer_id)
    }

    pub fn rollback_work_lease_concurrent(
        &self,
        queue_name: &str,
        message_id: u64,
        consumer_id: &str,
    ) -> Result<bool, QueueRouterError> {
        let queue = self
            .queues
            .get(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::SingleConsumer { processor, .. } => {
                Ok(processor.rollback_lease_concurrent(message_id, consumer_id))
            }
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "SingleConsumer",
                found: queue.type_name(),
            }),
        }
    }

    /// Rolls back an undeliverable standalone lease (`attempts -= 1`, evicts `consumer_id`,
    /// requeues item) and immediately re-assigns it to the next available worker in `consumer_ring`.
    pub fn rollback_work_lease_and_assign_concurrent(
        &self,
        queue_name: &str,
        message_id: u64,
        consumer_id: &str,
        now_ms: u64,
    ) -> Result<(bool, Vec<AssignedWorkItem>), QueueRouterError> {
        let queue = self
            .queues
            .get(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::SingleConsumer { processor, .. } => Ok(processor.with_state(|state| {
                let rolled_back = state.rollback_lease(message_id, consumer_id);
                let assigned = if rolled_back {
                    state.assign_available_leases(now_ms)
                } else {
                    Vec::new()
                };
                (rolled_back, assigned)
            })),
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "SingleConsumer",
                found: queue.type_name(),
            }),
        }
    }

    pub fn export_snapshot(&self) -> QueueRouterSnapshot {
        let mut entries = Vec::new();
        for instance in self.queues.values() {
            match instance {
                QueueInstance::PubSub {
                    config, processor, ..
                } => {
                    entries.push(QueueSnapshotEntry {
                        config: config.clone(),
                        data: QueueDataSnapshot::PubSub {
                            retained: processor.export_retained(),
                        },
                    });
                }
                QueueInstance::SingleConsumer { config, processor } => {
                    entries.push(QueueSnapshotEntry {
                        config: config.clone(),
                        data: QueueDataSnapshot::SingleConsumer(processor.export_snapshot()),
                    });
                }
                QueueInstance::MultiConsumer { config, processor } => {
                    entries.push(QueueSnapshotEntry {
                        config: config.clone(),
                        data: QueueDataSnapshot::MultiConsumer(processor.export_snapshot()),
                    });
                }
            }
        }
        QueueRouterSnapshot { queues: entries }
    }

    pub fn import_snapshot(&mut self, snap: QueueRouterSnapshot) {
        self.queues.clear();
        for entry in snap.queues {
            match entry.data {
                QueueDataSnapshot::PubSub { retained } => {
                    let mut proc = PubSubProcessor::new();
                    proc.import_retained(retained);
                    self.queues.insert(
                        entry.config.name.clone(),
                        QueueInstance::PubSub {
                            config: entry.config,
                            processor: proc,
                            message_count: 0,
                        },
                    );
                }
                QueueDataSnapshot::SingleConsumer(sc_snap) => {
                    let mut proc = SingleConsumerProcessor::new();
                    proc.import_snapshot(sc_snap);
                    self.queues.insert(
                        entry.config.name.clone(),
                        QueueInstance::SingleConsumer {
                            config: entry.config,
                            processor: proc,
                        },
                    );
                }
                QueueDataSnapshot::MultiConsumer(mc_snap) => {
                    let mut proc = MultiConsumerProcessor::new();
                    proc.import_snapshot(mc_snap);
                    if let Some(base) = self.data_dir() {
                        let stream_dir = base
                            .join("streams")
                            .join(sanitize_stream_dir_name(&entry.config.name));
                        let tier = proc.storage_tier();
                        let _ = proc.configure_storage(
                            Some(&stream_dir),
                            tier,
                            self.raft_managed_streams.load(Ordering::Acquire),
                            self.replaying.load(Ordering::Acquire),
                        );
                    }
                    self.queues.insert(
                        entry.config.name.clone(),
                        QueueInstance::MultiConsumer {
                            config: entry.config,
                            processor: proc,
                        },
                    );
                }
            }
        }
    }
}

#[derive(Debug, Clone)]
pub enum QueueDataSnapshot {
    PubSub { retained: HashMap<String, Bytes> },
    SingleConsumer(SingleConsumerSnapshot),
    MultiConsumer(StreamSnapshot),
}

impl ToJson for QueueDataSnapshot {
    fn to_json(&self) -> Value {
        match self {
            Self::PubSub { retained } => json!({
                "type": "PubSub",
                "retained": retained,
            }),
            Self::SingleConsumer(snap) => json!({
                "type": "SingleConsumer",
                "data": snap,
            }),
            Self::MultiConsumer(snap) => json!({
                "type": "MultiConsumer",
                "data": snap,
            }),
        }
    }
}

impl FromJson for QueueDataSnapshot {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        let t: String = val.get_as("type")?;
        match t.as_str() {
            "PubSub" => Ok(Self::PubSub {
                retained: val.get_as("retained")?,
            }),
            "SingleConsumer" => Ok(Self::SingleConsumer(val.get_as("data")?)),
            "MultiConsumer" => Ok(Self::MultiConsumer(val.get_as("data")?)),
            other => Err(CodecError::message(format!(
                "Unknown QueueDataSnapshot type: {other}"
            ))),
        }
    }
}

#[derive(Debug, Clone)]
pub struct QueueSnapshotEntry {
    pub config: QueueConfig,
    pub data: QueueDataSnapshot,
}

impl ToJson for QueueSnapshotEntry {
    fn to_json(&self) -> Value {
        json!({
            "config": self.config,
            "data": self.data,
        })
    }
}

impl FromJson for QueueSnapshotEntry {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        Ok(Self {
            config: val.get_as("config")?,
            data: val.get_as("data")?,
        })
    }
}

#[derive(Debug, Clone)]
pub struct QueueRouterSnapshot {
    pub queues: Vec<QueueSnapshotEntry>,
}

impl ToJson for QueueRouterSnapshot {
    fn to_json(&self) -> Value {
        json!({
            "queues": self.queues,
        })
    }
}

impl FromJson for QueueRouterSnapshot {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        Ok(Self {
            queues: val.get_as("queues")?,
        })
    }
}

impl QueueInstance {
    pub fn config(&self) -> &QueueConfig {
        match self {
            Self::PubSub { config, .. } => config,
            Self::SingleConsumer { config, .. } => config,
            Self::MultiConsumer { config, .. } => config,
        }
    }

    pub fn type_name(&self) -> &'static str {
        match self {
            Self::PubSub { .. } => "PubSub",
            Self::SingleConsumer { .. } => "SingleConsumer",
            Self::MultiConsumer { .. } => "MultiConsumer",
        }
    }
}
