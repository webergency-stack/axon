use bytes::Bytes;
use std::collections::{HashMap, HashSet};
use thiserror::Error;

use crate::processor::pubsub::{OverflowPolicy, PubSubProcessor};
use crate::processor::stream::{MultiConsumerProcessor, StreamRecord};
use crate::processor::work_queue::{NackOutcome, SingleConsumerProcessor, WorkItem};

#[derive(Debug, Error, PartialEq, Eq)]
pub enum QueueRouterError {
    #[error("Queue not found: {0}")]
    QueueNotFound(String),
    #[error("Queue already exists: {0}")]
    QueueAlreadyExists(String),
    #[error("Queue capacity reached: max {max}")]
    CapacityReached { max: usize },
    #[error("Queue type mismatch: expected {expected}, found {found}")]
    TypeMismatch {
        expected: &'static str,
        found: &'static str,
    },
    #[error("Unauthorized: {0}")]
    Unauthorized(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueType {
    PubSub,
    SingleConsumer,
    MultiConsumer,
}

#[derive(Debug, Clone)]
pub struct QueueConfig {
    pub name: String,
    pub queue_type: QueueType,
    pub max_messages: usize,
    pub max_bytes: usize,
    pub overflow_policy: OverflowPolicy,
    pub dlq: Option<String>,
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
                config,
                processor: MultiConsumerProcessor::new(),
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
    ) -> Result<HashSet<String>, QueueRouterError> {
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
                            return Ok(HashSet::new());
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
