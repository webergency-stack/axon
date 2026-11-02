use bytes::Bytes;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkItem {
    pub message_id: u64,
    pub attempts: u32,
    pub priority: u8,
    pub payload: Bytes,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrioritizedWorkItem(pub WorkItem);

impl Ord for PrioritizedWorkItem {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0
            .priority
            .cmp(&other.0.priority)
            .then_with(|| other.0.message_id.cmp(&self.0.message_id))
    }
}

impl PartialOrd for PrioritizedWorkItem {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DelayedWorkItem {
    pub deliver_at_ms: u64,
    pub item: WorkItem,
}

impl Ord for DelayedWorkItem {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.deliver_at_ms
            .cmp(&other.deliver_at_ms)
            .then_with(|| other.item.priority.cmp(&self.item.priority))
            .then_with(|| self.item.message_id.cmp(&other.item.message_id))
    }
}

impl PartialOrd for DelayedWorkItem {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Debug, Clone)]
pub struct LeaseState {
    pub assigned_consumer: String,
    pub lease_deadline_ms: u64,
    pub attempts: u32,
    pub item: WorkItem,
    pub progress: u8,
    pub progress_data: Option<Bytes>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NackOutcome {
    Requeued,
    Delayed(u64),
    DeadLetter(WorkItem),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeaseExpiryOutcome {
    Requeued,
    DeadLetter(WorkItem),
}

#[derive(Debug, Default)]
pub struct SingleConsumerProcessor {
    ready: BinaryHeap<PrioritizedWorkItem>,
    delayed: BinaryHeap<Reverse<DelayedWorkItem>>,
    leases: HashMap<u64, LeaseState>,
    dedup_map: HashMap<String, (u64, u64)>, // job_id -> (message_id, expires_at_ms)
    next_message_id: u64,
}

impl SingleConsumerProcessor {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn publish(&mut self, payload: Bytes) -> u64 {
        self.publish_with_options(payload, None, None, None, 0).0
    }

    pub fn publish_with_options(
        &mut self,
        payload: Bytes,
        deliver_at_ms: Option<u64>,
        job_id: Option<String>,
        priority: Option<u8>,
        now_ms: u64,
    ) -> (u64, bool) {
        // 1. Check idempotency / deduplication
        if let Some(ref jid) = job_id
            && let Some(&(existing_id, expires_at)) = self.dedup_map.get(jid)
            && expires_at > now_ms
        {
            return (existing_id, true);
        }

        let message_id = self.next_message_id;
        self.next_message_id += 1;

        if let Some(jid) = job_id {
            // Deduplication window: 5 minutes (300,000 ms)
            self.dedup_map.insert(jid, (message_id, now_ms + 300_000));
        }

        let item = WorkItem {
            message_id,
            attempts: 0,
            priority: priority.unwrap_or(0),
            payload,
        };

        // 2. Delayed execution check
        if let Some(target_time) = deliver_at_ms
            && target_time > now_ms
        {
            self.delayed.push(Reverse(DelayedWorkItem {
                deliver_at_ms: target_time,
                item,
            }));
        } else {
            self.ready.push(PrioritizedWorkItem(item));
        }

        (message_id, false)
    }

    pub fn promote_delayed(&mut self, now_ms: u64) -> usize {
        let mut promoted = 0;
        while let Some(Reverse(d)) = self.delayed.peek() {
            if d.deliver_at_ms <= now_ms {
                let Reverse(ready_item) = self.delayed.pop().unwrap();
                self.ready.push(PrioritizedWorkItem(ready_item.item));
                promoted += 1;
            } else {
                break;
            }
        }
        promoted
    }

    pub fn acquire_lease(
        &mut self,
        consumer_id: &str,
        now_ms: u64,
        lease_timeout_ms: u64,
    ) -> Option<WorkItem> {
        self.promote_delayed(now_ms);

        let PrioritizedWorkItem(mut item) = self.ready.pop()?;
        item.attempts += 1;

        let lease = LeaseState {
            assigned_consumer: consumer_id.to_string(),
            lease_deadline_ms: now_ms + lease_timeout_ms,
            attempts: item.attempts,
            item: item.clone(),
            progress: 0,
            progress_data: None,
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
        self.nack_with_backoff(message_id, consumer_id, max_retries, None, 0)
    }

    pub fn nack_with_backoff(
        &mut self,
        message_id: u64,
        consumer_id: &str,
        max_retries: u32,
        backoff_delay_ms: Option<u64>,
        now_ms: u64,
    ) -> Option<NackOutcome> {
        let lease = self.leases.get(&message_id)?;
        if lease.assigned_consumer != consumer_id {
            return None;
        }

        let lease = self.leases.remove(&message_id).unwrap();
        if lease.attempts >= max_retries {
            Some(NackOutcome::DeadLetter(lease.item))
        } else if let Some(delay) = backoff_delay_ms
            && delay > 0
        {
            let target_time = now_ms + delay;
            self.delayed.push(Reverse(DelayedWorkItem {
                deliver_at_ms: target_time,
                item: lease.item,
            }));
            Some(NackOutcome::Delayed(target_time))
        } else {
            self.ready.push(PrioritizedWorkItem(lease.item));
            Some(NackOutcome::Requeued)
        }
    }

    pub fn update_progress(
        &mut self,
        message_id: u64,
        consumer_id: &str,
        progress: u8,
        data: Option<Bytes>,
    ) -> bool {
        if let Some(lease) = self.leases.get_mut(&message_id)
            && lease.assigned_consumer == consumer_id
        {
            lease.progress = progress;
            lease.progress_data = data;
            return true;
        }
        false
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
                self.ready.push(PrioritizedWorkItem(lease.item));
                outcomes.push((id, LeaseExpiryOutcome::Requeued));
            }
        }

        outcomes
    }

    pub fn ready_len(&self) -> usize {
        self.ready.len()
    }

    pub fn delayed_len(&self) -> usize {
        self.delayed.len()
    }

    pub fn leased_len(&self) -> usize {
        self.leases.len()
    }

    pub fn total_messages(&self) -> usize {
        self.ready.len() + self.delayed.len() + self.leases.len()
    }

    pub fn evict_oldest_unleased(&mut self) -> Option<WorkItem> {
        self.ready.pop().map(|p| p.0)
    }
}
