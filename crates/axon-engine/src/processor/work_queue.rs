use bytes::Bytes;
use std::collections::{HashMap, VecDeque};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkItem {
    pub message_id: u64,
    pub attempts: u32,
    pub payload: Bytes,
}

#[derive(Debug, Clone)]
pub struct LeaseState {
    pub assigned_consumer: String,
    pub lease_deadline_ms: u64,
    pub attempts: u32,
    pub item: WorkItem,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NackOutcome {
    Requeued,
    DeadLetter(WorkItem),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeaseExpiryOutcome {
    Requeued,
    DeadLetter(WorkItem),
}

#[derive(Debug, Default)]
pub struct SingleConsumerProcessor {
    ready: VecDeque<WorkItem>,
    leases: HashMap<u64, LeaseState>,
    next_message_id: u64,
}

impl SingleConsumerProcessor {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn publish(&mut self, payload: Bytes) -> u64 {
        let message_id = self.next_message_id;
        self.next_message_id += 1;

        let item = WorkItem {
            message_id,
            attempts: 0,
            payload,
        };
        self.ready.push_back(item);
        message_id
    }

    pub fn acquire_lease(
        &mut self,
        consumer_id: &str,
        now_ms: u64,
        lease_timeout_ms: u64,
    ) -> Option<WorkItem> {
        let mut item = self.ready.pop_front()?;
        item.attempts += 1;

        let lease = LeaseState {
            assigned_consumer: consumer_id.to_string(),
            lease_deadline_ms: now_ms + lease_timeout_ms,
            attempts: item.attempts,
            item: item.clone(),
        };

        self.leases.insert(item.message_id, lease);
        Some(item)
    }

    pub fn ack(&mut self, message_id: u64, consumer_id: &str) -> bool {
        if let Some(lease) = self.leases.get(&message_id)
            && lease.assigned_consumer == consumer_id
        {
            self.leases.remove(&message_id);
            return true;
        }
        false
    }

    pub fn nack(
        &mut self,
        message_id: u64,
        consumer_id: &str,
        max_retries: u32,
    ) -> Option<NackOutcome> {
        let lease = self.leases.get(&message_id)?;
        if lease.assigned_consumer != consumer_id {
            return None;
        }

        let lease = self.leases.remove(&message_id).unwrap();
        if lease.attempts >= max_retries {
            Some(NackOutcome::DeadLetter(lease.item))
        } else {
            self.ready.push_front(lease.item);
            Some(NackOutcome::Requeued)
        }
    }

    pub fn expire_leases(
        &mut self,
        now_ms: u64,
        max_retries: u32,
    ) -> Vec<(u64, LeaseExpiryOutcome)> {
        let expired_ids: Vec<u64> = self
            .leases
            .iter()
            .filter(|(_, lease)| lease.lease_deadline_ms <= now_ms)
            .map(|(&id, _)| id)
            .collect();

        let mut outcomes = Vec::new();
        for id in expired_ids {
            let lease = self.leases.remove(&id).unwrap();
            if lease.attempts >= max_retries {
                outcomes.push((id, LeaseExpiryOutcome::DeadLetter(lease.item)));
            } else {
                self.ready.push_front(lease.item);
                outcomes.push((id, LeaseExpiryOutcome::Requeued));
            }
        }

        outcomes
    }

    pub fn ready_len(&self) -> usize {
        self.ready.len()
    }

    pub fn leased_len(&self) -> usize {
        self.leases.len()
    }

    pub fn total_messages(&self) -> usize {
        self.ready.len() + self.leases.len()
    }

    pub fn evict_oldest_unleased(&mut self) -> Option<WorkItem> {
        self.ready.pop_front()
    }
}
