use std::collections::HashMap;
use std::fmt;
use webergency_stack_core::codec::{Bytes, ConfigValue as Value, FromJson, ToJson};
use webergency_stack_core::error::CodecError;
use webergency_stack_core::json;

use crate::processor::pubsub::{MatchedSubscribers, OverflowPolicy, PubSubProcessor};
use crate::processor::stream::{MultiConsumerProcessor, StreamRecord, StreamSnapshot};
use crate::processor::work_queue::{
    NackOutcome, SingleConsumerProcessor, SingleConsumerSnapshot, WorkItem,
};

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
}

impl QueueRouter {
    pub fn new() -> Self {
        Self::default()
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
            QueueType::MultiConsumer => QueueInstance::MultiConsumer {
                processor: MultiConsumerProcessor::with_partitions(config.partitions),
                config,
            },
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
        let queue = self
            .queues
            .get_mut(queue_name)
            .ok_or_else(|| QueueRouterError::QueueNotFound(queue_name.to_string()))?;

        match queue {
            QueueInstance::MultiConsumer { processor, .. } => processor
                .commit_partition_offset(partition_id, group_id, offset)
                .map_err(QueueRouterError::Unauthorized),
            _ => Err(QueueRouterError::TypeMismatch {
                expected: "MultiConsumer",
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
