use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet, VecDeque};
use std::sync::{Mutex, RwLock};
use webergency_stack_core::codec::{Bytes, ConfigValue as Value, FromJson, ToJson};
use webergency_stack_core::error::CodecError;
use webergency_stack_core::json;

use crate::processor::stream::StorageTier;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkItem {
    pub message_id: u64,
    pub attempts: u32,
    pub priority: u8,
    pub payload: Bytes,
    pub job_id: Option<String>,
    pub repeat_every_ms: Option<u64>,
    pub depends_on: Vec<String>,
}

impl ToJson for WorkItem {
    fn to_json(&self) -> Value {
        json!({
            "message_id": self.message_id,
            "attempts": self.attempts,
            "priority": self.priority,
            "payload": self.payload,
            "job_id": self.job_id,
            "repeat_every_ms": self.repeat_every_ms,
            "depends_on": self.depends_on,
        })
    }
}

impl FromJson for WorkItem {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        Ok(Self {
            message_id: val.get_as("message_id")?,
            attempts: val.get_as("attempts")?,
            priority: val.get_as("priority")?,
            payload: val.get_as("payload")?,
            job_id: val.get_as_opt("job_id")?,
            repeat_every_ms: val.get_as_opt("repeat_every_ms")?,
            depends_on: val.get_or_default("depends_on"),
        })
    }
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

impl ToJson for DelayedWorkItem {
    fn to_json(&self) -> Value {
        json!({
            "deliver_at_ms": self.deliver_at_ms,
            "item": self.item,
        })
    }
}

impl FromJson for DelayedWorkItem {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        Ok(Self {
            deliver_at_ms: val.get_as("deliver_at_ms")?,
            item: val.get_as("item")?,
        })
    }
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

impl ToJson for LeaseState {
    fn to_json(&self) -> Value {
        json!({
            "assigned_consumer": self.assigned_consumer,
            "lease_deadline_ms": self.lease_deadline_ms,
            "attempts": self.attempts,
            "item": self.item,
            "progress": self.progress,
            "progress_data": self.progress_data,
        })
    }
}

impl FromJson for LeaseState {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        Ok(Self {
            assigned_consumer: val.get_as("assigned_consumer")?,
            lease_deadline_ms: val.get_as("lease_deadline_ms")?,
            attempts: val.get_as("attempts")?,
            item: val.get_as("item")?,
            progress: val.get_as("progress")?,
            progress_data: val.get_as_opt("progress_data")?,
        })
    }
}

/// Credit-tracked competing worker registered on a `SingleConsumerProcessor` work queue.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompetingConsumer {
    pub consumer_id: String,
    pub max_prefetch: u32,
    pub active_leases: u32,
    pub lease_timeout_ms: u64,
}

impl ToJson for CompetingConsumer {
    fn to_json(&self) -> Value {
        json!({
            "consumer_id": self.consumer_id,
            "max_prefetch": self.max_prefetch,
            "active_leases": self.active_leases,
            "lease_timeout_ms": self.lease_timeout_ms,
        })
    }
}

impl FromJson for CompetingConsumer {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        Ok(Self {
            consumer_id: val.get_as("consumer_id")?,
            max_prefetch: val.get_as("max_prefetch")?,
            active_leases: val.get_as("active_leases")?,
            lease_timeout_ms: val.get_as("lease_timeout_ms")?,
        })
    }
}

/// Auto-assigned lease pushed directly to a competing worker with available prefetch credit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssignedWorkItem {
    pub consumer_id: String,
    pub message_id: u64,
    pub payload: Bytes,
    pub attempts: u32,
    pub priority: u8,
}

impl ToJson for AssignedWorkItem {
    fn to_json(&self) -> Value {
        json!({
            "consumer_id": self.consumer_id,
            "message_id": self.message_id,
            "payload": self.payload,
            "attempts": self.attempts,
            "priority": self.priority,
        })
    }
}

impl FromJson for AssignedWorkItem {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        Ok(Self {
            consumer_id: val.get_as("consumer_id")?,
            message_id: val.get_as("message_id")?,
            payload: val.get_as("payload")?,
            attempts: val.get_as("attempts")?,
            priority: val.get_as("priority")?,
        })
    }
}

/// Queue-scoped auto-assigned lease (used when an operation such as `Nack` or `ExpireLease`
/// may assign work on both the primary queue and a companion dead-letter queue).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueAssignedWorkItem {
    pub queue: String,
    pub assignment: AssignedWorkItem,
}

impl ToJson for QueueAssignedWorkItem {
    fn to_json(&self) -> Value {
        json!({
            "queue": self.queue,
            "assignment": self.assignment,
        })
    }
}

impl FromJson for QueueAssignedWorkItem {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        Ok(Self {
            queue: val.get_as("queue")?,
            assignment: val.get_as("assignment")?,
        })
    }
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
pub(crate) struct SingleConsumerState {
    ready: BinaryHeap<PrioritizedWorkItem>,
    delayed: BinaryHeap<Reverse<DelayedWorkItem>>,
    leases: HashMap<u64, LeaseState>,
    dedup_map: HashMap<String, (u64, u64)>, // job_id -> (message_id, expires_at_ms)
    completed_jobs: HashMap<String, u64>,   // job_id -> completed_at_ms
    waiting_deps: HashMap<u64, (WorkItem, HashSet<String>)>,
    dependents: HashMap<String, Vec<u64>>, // prerequisite_job_id -> waiting message_ids
    next_message_id: u64,
    consumers: HashMap<String, CompetingConsumer>,
    consumer_ring: VecDeque<String>,
    in_ring: HashSet<String>,
}

impl SingleConsumerState {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn publish_advanced(
        &mut self,
        payload: Bytes,
        deliver_at_ms: Option<u64>,
        job_id: Option<String>,
        priority: Option<u8>,
        repeat_every_ms: Option<u64>,
        depends_on: Vec<String>,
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

        if let Some(ref jid) = job_id {
            // Deduplication window: 5 minutes (300,000 ms)
            self.dedup_map
                .insert(jid.clone(), (message_id, now_ms + 300_000));
        }

        let item = WorkItem {
            message_id,
            attempts: 0,
            priority: priority.unwrap_or(0),
            payload,
            job_id: job_id.clone(),
            repeat_every_ms,
            depends_on: depends_on.clone(),
        };

        // 2. Check for unresolved dependencies (Job DAG / Flow)
        let unresolved: HashSet<String> = depends_on
            .into_iter()
            .filter(|dep| !self.completed_jobs.contains_key(dep))
            .collect();

        if !unresolved.is_empty() {
            for dep in &unresolved {
                self.dependents
                    .entry(dep.clone())
                    .or_default()
                    .push(message_id);
            }
            self.waiting_deps.insert(message_id, (item, unresolved));
            return (message_id, false);
        }

        // 3. Delayed execution check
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

    pub(crate) fn promote_delayed(&mut self, now_ms: u64) -> usize {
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

    pub(crate) fn register_consumer(
        &mut self,
        consumer_id: &str,
        max_prefetch: u32,
        lease_timeout_ms: u64,
    ) {
        if let Some(c) = self.consumers.get_mut(consumer_id) {
            c.max_prefetch = max_prefetch;
            c.lease_timeout_ms = lease_timeout_ms;
            if c.active_leases < c.max_prefetch {
                if self.in_ring.insert(c.consumer_id.clone()) {
                    self.consumer_ring.push_back(c.consumer_id.clone());
                }
            } else if self.in_ring.remove(consumer_id) {
                self.consumer_ring.retain(|id| id != consumer_id);
            }
        } else {
            let cid = consumer_id.to_string();
            self.consumers.insert(
                cid.clone(),
                CompetingConsumer {
                    consumer_id: cid.clone(),
                    max_prefetch,
                    active_leases: 0,
                    lease_timeout_ms,
                },
            );
            if max_prefetch > 0 {
                self.in_ring.insert(cid.clone());
                self.consumer_ring.push_back(cid);
            }
        }
    }

    pub(crate) fn unregister_consumer(&mut self, consumer_id: &str) -> bool {
        let removed = self.consumers.remove(consumer_id).is_some();
        if self.in_ring.remove(consumer_id) {
            self.consumer_ring.retain(|id| id != consumer_id);
        }
        removed
    }

    pub(crate) fn clear_consumers(&mut self) {
        self.consumers.clear();
        self.consumer_ring.clear();
        self.in_ring.clear();
    }

    #[inline]
    fn release_consumer_credit(&mut self, consumer_id: &str, count: u32) {
        if count == 0 {
            return;
        }
        if let Some(c) = self.consumers.get_mut(consumer_id) {
            c.active_leases = c.active_leases.saturating_sub(count);
            if c.active_leases < c.max_prefetch && self.in_ring.insert(c.consumer_id.clone()) {
                self.consumer_ring.push_back(c.consumer_id.clone());
            }
        }
    }

    pub(crate) fn assign_available_leases(&mut self, now_ms: u64) -> Vec<AssignedWorkItem> {
        self.promote_delayed(now_ms);
        if self.ready.is_empty() || self.consumer_ring.is_empty() {
            return Vec::new();
        }

        let mut assigned = Vec::new();
        while !self.ready.is_empty() {
            let Some(cid) = self.consumer_ring.pop_front() else {
                break;
            };
            self.in_ring.remove(&cid);

            let Some((lease_timeout_ms, still_has_credit)) =
                self.consumers.get_mut(&cid).and_then(|c| {
                    if c.active_leases < c.max_prefetch {
                        c.active_leases += 1;
                        Some((c.lease_timeout_ms, c.active_leases < c.max_prefetch))
                    } else {
                        None
                    }
                })
            else {
                continue;
            };

            let PrioritizedWorkItem(mut item) = self.ready.pop().unwrap();
            item.attempts += 1;

            let assignment = AssignedWorkItem {
                consumer_id: cid.clone(),
                message_id: item.message_id,
                payload: item.payload.clone(),
                attempts: item.attempts,
                priority: item.priority,
            };

            let lease = LeaseState {
                assigned_consumer: cid.clone(),
                lease_deadline_ms: now_ms.saturating_add(lease_timeout_ms),
                attempts: item.attempts,
                item,
                progress: 0,
                progress_data: None,
            };
            self.leases.insert(assignment.message_id, lease);

            if still_has_credit {
                self.in_ring.insert(cid.clone());
                self.consumer_ring.push_back(cid);
            }

            assigned.push(assignment);
        }
        assigned
    }

    pub(crate) fn acquire_lease(
        &mut self,
        consumer_id: &str,
        now_ms: u64,
        lease_timeout_ms: u64,
    ) -> Option<WorkItem> {
        self.promote_delayed(now_ms);

        let PrioritizedWorkItem(mut item) = self.ready.pop()?;
        item.attempts += 1;

        if let Some(c) = self.consumers.get_mut(consumer_id) {
            c.active_leases = c.active_leases.saturating_add(1);
            if c.active_leases >= c.max_prefetch && self.in_ring.remove(consumer_id) {
                self.consumer_ring.retain(|id| id != consumer_id);
            }
        }

        let lease = LeaseState {
            assigned_consumer: consumer_id.to_string(),
            lease_deadline_ms: now_ms.saturating_add(lease_timeout_ms),
            attempts: item.attempts,
            item: item.clone(),
            progress: 0,
            progress_data: None,
        };

        self.leases.insert(item.message_id, lease);
        Some(item)
    }

    fn ack_lease_entry(&mut self, message_id: u64, consumer_id: &str, now_ms: u64) -> bool {
        let valid_owner = self
            .leases
            .get(&message_id)
            .is_some_and(|l| l.assigned_consumer == consumer_id);
        if !valid_owner {
            return false;
        }
        let Some(lease) = self.leases.remove(&message_id) else {
            return false;
        };

        // 1. If job had a job_id, mark completed and resolve downstream dependents
        if let Some(ref jid) = lease.item.job_id {
            self.completed_jobs.insert(jid.clone(), now_ms);
            if let Some(waiting_msg_ids) = self.dependents.remove(jid) {
                for w_id in waiting_msg_ids {
                    if let Some((_, unres)) = self.waiting_deps.get_mut(&w_id) {
                        unres.remove(jid);
                    }
                    let is_ready = self
                        .waiting_deps
                        .get(&w_id)
                        .is_some_and(|(_, unres)| unres.is_empty());
                    if is_ready {
                        let (ready_item, _) = self.waiting_deps.remove(&w_id).unwrap();
                        self.ready.push(PrioritizedWorkItem(ready_item));
                    }
                }
            }
        }

        // 2. Repeatable schedule: automatically spawn next recurrence
        if let Some(every_ms) = lease.item.repeat_every_ms {
            let next_id = self.next_message_id;
            self.next_message_id += 1;
            let next_item = WorkItem {
                message_id: next_id,
                attempts: 0,
                priority: lease.item.priority,
                payload: lease.item.payload.clone(),
                job_id: lease
                    .item
                    .job_id
                    .as_ref()
                    .map(|j| format!("{}:{}", j, next_id)),
                repeat_every_ms: Some(every_ms),
                depends_on: Vec::new(),
            };
            self.delayed.push(Reverse(DelayedWorkItem {
                deliver_at_ms: now_ms + every_ms,
                item: next_item,
            }));
        }

        true
    }

    pub(crate) fn ack_with_time(
        &mut self,
        message_id: u64,
        consumer_id: &str,
        now_ms: u64,
    ) -> bool {
        if self.ack_lease_entry(message_id, consumer_id, now_ms) {
            self.release_consumer_credit(consumer_id, 1);
            true
        } else {
            false
        }
    }

    pub(crate) fn ack_batch_with_time(
        &mut self,
        message_ids: &[u64],
        consumer_id: &str,
        now_ms: u64,
    ) -> usize {
        let mut acked = 0usize;
        for &message_id in message_ids {
            if self.ack_lease_entry(message_id, consumer_id, now_ms) {
                acked += 1;
            }
        }
        if acked > 0 {
            self.release_consumer_credit(consumer_id, acked as u32);
        }
        acked
    }

    pub(crate) fn nack_with_backoff(
        &mut self,
        message_id: u64,
        consumer_id: &str,
        max_retries: u32,
        backoff_delay_ms: Option<u64>,
        now_ms: u64,
    ) -> Option<NackOutcome> {
        let valid_owner = self
            .leases
            .get(&message_id)
            .is_some_and(|l| l.assigned_consumer == consumer_id);
        if !valid_owner {
            return None;
        }
        let lease = self.leases.remove(&message_id)?;
        self.release_consumer_credit(consumer_id, 1);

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

    pub(crate) fn rollback_lease(&mut self, message_id: u64, consumer_id: &str) -> bool {
        let valid_owner = self
            .leases
            .get(&message_id)
            .is_some_and(|l| l.assigned_consumer == consumer_id);
        if !valid_owner {
            return false;
        }
        let Some(mut lease) = self.leases.remove(&message_id) else {
            return false;
        };
        lease.item.attempts = lease.item.attempts.saturating_sub(1);
        self.ready.push(PrioritizedWorkItem(lease.item));
        self.unregister_consumer(consumer_id);
        true
    }

    pub(crate) fn update_progress_and_renew(
        &mut self,
        message_id: u64,
        consumer_id: &str,
        progress: u8,
        data: Option<Bytes>,
        extend_lease_ms: Option<u64>,
        now_ms: u64,
    ) -> bool {
        if let Some(lease) = self.leases.get_mut(&message_id)
            && lease.assigned_consumer == consumer_id
        {
            lease.progress = progress;
            lease.progress_data = data;
            if let Some(extend_ms) = extend_lease_ms {
                lease.lease_deadline_ms = now_ms + extend_ms;
            }
            return true;
        }
        false
    }

    pub(crate) fn expire_leases(
        &mut self,
        now_ms: u64,
        max_retries: u32,
    ) -> Vec<(u64, LeaseExpiryOutcome)> {
        let mut expired_ids: Vec<u64> = self
            .leases
            .iter()
            .filter(|(_, lease)| lease.lease_deadline_ms <= now_ms)
            .map(|(&id, _)| id)
            .collect();
        expired_ids.sort_unstable();

        let mut outcomes = Vec::with_capacity(expired_ids.len());
        for id in expired_ids {
            let lease = self.leases.remove(&id).unwrap();
            // Evict consumer whose lease expired before reassignment so a crashed worker
            // whose TCP FIN has not processed yet cannot be re-assigned its own job.
            self.unregister_consumer(&lease.assigned_consumer);
            if lease.attempts >= max_retries {
                outcomes.push((id, LeaseExpiryOutcome::DeadLetter(lease.item)));
            } else {
                self.ready.push(PrioritizedWorkItem(lease.item));
                outcomes.push((id, LeaseExpiryOutcome::Requeued));
            }
        }
        outcomes
    }

    #[inline]
    pub(crate) fn total_messages(&self) -> usize {
        self.ready.len() + self.delayed.len() + self.leases.len() + self.waiting_deps.len()
    }

    #[inline]
    pub(crate) fn evict_oldest_unleased(&mut self) -> Option<WorkItem> {
        self.ready.pop().map(|p| p.0)
    }

    pub(crate) fn drain_ready(&mut self, limit: usize) -> Vec<WorkItem> {
        let mut drained = Vec::new();
        while drained.len() < limit {
            if let Some(PrioritizedWorkItem(item)) = self.ready.pop() {
                drained.push(item);
            } else {
                break;
            }
        }
        drained
    }

    pub(crate) fn clear(&mut self) -> usize {
        let count = self.total_messages();
        self.ready.clear();
        self.delayed.clear();
        self.leases.clear();
        self.waiting_deps.clear();
        self.dependents.clear();
        for c in self.consumers.values_mut() {
            c.active_leases = 0;
            if c.max_prefetch > 0 && self.in_ring.insert(c.consumer_id.clone()) {
                self.consumer_ring.push_back(c.consumer_id.clone());
            }
        }
        count
    }

    pub(crate) fn export_snapshot(&self, storage_tier: StorageTier) -> SingleConsumerSnapshot {
        let mut consumers: Vec<CompetingConsumer> = self.consumers.values().cloned().collect();
        consumers.sort_by(|a, b| a.consumer_id.cmp(&b.consumer_id));
        SingleConsumerSnapshot {
            ready: self.ready.iter().map(|p| p.0.clone()).collect(),
            delayed: self.delayed.iter().map(|d| d.0.clone()).collect(),
            leases: self.leases.iter().map(|(&k, v)| (k, v.clone())).collect(),
            dedup_map: self
                .dedup_map
                .iter()
                .map(|(k, &v)| (k.clone(), v))
                .collect(),
            completed_jobs: self
                .completed_jobs
                .iter()
                .map(|(k, &v)| (k.clone(), v))
                .collect(),
            waiting_deps: self
                .waiting_deps
                .iter()
                .map(|(&k, (w, deps))| (k, (w.clone(), deps.iter().cloned().collect())))
                .collect(),
            dependents: self
                .dependents
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
            next_message_id: self.next_message_id,
            consumers,
            consumer_ring: self.consumer_ring.iter().cloned().collect(),
            storage_tier: Some(storage_tier.as_str().to_string()),
        }
    }

    pub(crate) fn import_snapshot(&mut self, snap: SingleConsumerSnapshot) -> Option<StorageTier> {
        let restored_tier = snap.storage_tier.as_deref().map(StorageTier::from_str_name);
        self.ready.clear();
        for item in snap.ready {
            self.ready.push(PrioritizedWorkItem(item));
        }
        self.delayed.clear();
        for d in snap.delayed {
            self.delayed.push(Reverse(d));
        }
        self.leases = snap.leases.into_iter().collect();
        self.dedup_map = snap.dedup_map.into_iter().collect();
        self.completed_jobs = snap.completed_jobs.into_iter().collect();
        self.waiting_deps = snap
            .waiting_deps
            .into_iter()
            .map(|(k, (w, deps))| (k, (w, deps.into_iter().collect())))
            .collect();
        self.dependents = snap.dependents.into_iter().collect();
        self.next_message_id = snap.next_message_id;

        self.consumers.clear();
        self.consumer_ring.clear();
        self.in_ring.clear();
        for c in snap.consumers {
            self.consumers.insert(c.consumer_id.clone(), c);
        }
        for cid in snap.consumer_ring {
            if let Some(c) = self.consumers.get(&cid)
                && c.active_leases < c.max_prefetch
                && self.in_ring.insert(cid.clone())
            {
                self.consumer_ring.push_back(cid);
            }
        }
        restored_tier
    }
}

#[derive(Debug, Default)]
pub struct SingleConsumerProcessor {
    inner: Mutex<SingleConsumerState>,
    storage_tier: RwLock<StorageTier>,
}

impl SingleConsumerProcessor {
    pub fn new() -> Self {
        Self::default()
    }

    #[inline]
    pub(crate) fn with_state<R>(&self, f: impl FnOnce(&mut SingleConsumerState) -> R) -> R {
        let mut guard = self.inner.lock().unwrap();
        f(&mut guard)
    }

    pub fn storage_tier(&self) -> StorageTier {
        *self.storage_tier.read().unwrap()
    }

    pub fn set_storage_tier(&self, tier: StorageTier) {
        *self.storage_tier.write().unwrap() = tier;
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
        self.publish_advanced(
            payload,
            deliver_at_ms,
            job_id,
            priority,
            None,
            Vec::new(),
            now_ms,
        )
    }

    /// Full-featured publish supporting delays, priorities, idempotency deduplication,
    /// repeatable schedules (intervals/cron), and parent-child dependency flows (DAGs).
    #[allow(clippy::too_many_arguments)]
    pub fn publish_advanced(
        &mut self,
        payload: Bytes,
        deliver_at_ms: Option<u64>,
        job_id: Option<String>,
        priority: Option<u8>,
        repeat_every_ms: Option<u64>,
        depends_on: Vec<String>,
        now_ms: u64,
    ) -> (u64, bool) {
        self.inner.get_mut().unwrap().publish_advanced(
            payload,
            deliver_at_ms,
            job_id,
            priority,
            repeat_every_ms,
            depends_on,
            now_ms,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn publish_advanced_concurrent(
        &self,
        payload: Bytes,
        deliver_at_ms: Option<u64>,
        job_id: Option<String>,
        priority: Option<u8>,
        repeat_every_ms: Option<u64>,
        depends_on: Vec<String>,
        now_ms: u64,
    ) -> (u64, bool) {
        self.inner.lock().unwrap().publish_advanced(
            payload,
            deliver_at_ms,
            job_id,
            priority,
            repeat_every_ms,
            depends_on,
            now_ms,
        )
    }

    pub fn promote_delayed(&mut self, now_ms: u64) -> usize {
        self.inner.get_mut().unwrap().promote_delayed(now_ms)
    }

    pub fn promote_delayed_concurrent(&self, now_ms: u64) -> usize {
        self.inner.lock().unwrap().promote_delayed(now_ms)
    }

    pub fn register_consumer(
        &mut self,
        consumer_id: &str,
        max_prefetch: u32,
        lease_timeout_ms: u64,
    ) {
        self.inner.get_mut().unwrap().register_consumer(
            consumer_id,
            max_prefetch,
            lease_timeout_ms,
        );
    }

    pub fn register_consumer_concurrent(
        &self,
        consumer_id: &str,
        max_prefetch: u32,
        lease_timeout_ms: u64,
    ) {
        self.inner
            .lock()
            .unwrap()
            .register_consumer(consumer_id, max_prefetch, lease_timeout_ms);
    }

    pub fn unregister_consumer(&mut self, consumer_id: &str) -> bool {
        self.inner
            .get_mut()
            .unwrap()
            .unregister_consumer(consumer_id)
    }

    pub fn unregister_consumer_concurrent(&self, consumer_id: &str) -> bool {
        self.inner.lock().unwrap().unregister_consumer(consumer_id)
    }

    pub fn clear_consumers(&self) {
        self.inner.lock().unwrap().clear_consumers();
    }

    pub fn consumer_count(&self) -> usize {
        self.inner.lock().unwrap().consumers.len()
    }

    pub fn get_consumer(&self, consumer_id: &str) -> Option<CompetingConsumer> {
        self.inner
            .lock()
            .unwrap()
            .consumers
            .get(consumer_id)
            .cloned()
    }

    pub fn assign_available_leases(&mut self, now_ms: u64) -> Vec<AssignedWorkItem> {
        self.inner
            .get_mut()
            .unwrap()
            .assign_available_leases(now_ms)
    }

    pub fn assign_available_leases_concurrent(&self, now_ms: u64) -> Vec<AssignedWorkItem> {
        self.inner.lock().unwrap().assign_available_leases(now_ms)
    }

    pub fn acquire_lease(
        &mut self,
        consumer_id: &str,
        now_ms: u64,
        lease_timeout_ms: u64,
    ) -> Option<WorkItem> {
        self.inner
            .get_mut()
            .unwrap()
            .acquire_lease(consumer_id, now_ms, lease_timeout_ms)
    }

    pub fn acquire_lease_concurrent(
        &self,
        consumer_id: &str,
        now_ms: u64,
        lease_timeout_ms: u64,
    ) -> Option<WorkItem> {
        self.inner
            .lock()
            .unwrap()
            .acquire_lease(consumer_id, now_ms, lease_timeout_ms)
    }

    pub fn ack(&mut self, message_id: u64, consumer_id: &str) -> bool {
        self.ack_with_time(message_id, consumer_id, 0)
    }

    pub fn ack_with_time(&mut self, message_id: u64, consumer_id: &str, now_ms: u64) -> bool {
        self.inner
            .get_mut()
            .unwrap()
            .ack_with_time(message_id, consumer_id, now_ms)
    }

    pub fn ack_with_time_concurrent(
        &self,
        message_id: u64,
        consumer_id: &str,
        now_ms: u64,
    ) -> bool {
        self.inner
            .lock()
            .unwrap()
            .ack_with_time(message_id, consumer_id, now_ms)
    }

    pub fn ack_batch_with_time(
        &mut self,
        message_ids: &[u64],
        consumer_id: &str,
        now_ms: u64,
    ) -> usize {
        self.inner
            .get_mut()
            .unwrap()
            .ack_batch_with_time(message_ids, consumer_id, now_ms)
    }

    pub fn ack_batch_with_time_concurrent(
        &self,
        message_ids: &[u64],
        consumer_id: &str,
        now_ms: u64,
    ) -> usize {
        self.inner
            .lock()
            .unwrap()
            .ack_batch_with_time(message_ids, consumer_id, now_ms)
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
        self.inner.get_mut().unwrap().nack_with_backoff(
            message_id,
            consumer_id,
            max_retries,
            backoff_delay_ms,
            now_ms,
        )
    }

    pub fn nack_with_backoff_concurrent(
        &self,
        message_id: u64,
        consumer_id: &str,
        max_retries: u32,
        backoff_delay_ms: Option<u64>,
        now_ms: u64,
    ) -> Option<NackOutcome> {
        self.inner.lock().unwrap().nack_with_backoff(
            message_id,
            consumer_id,
            max_retries,
            backoff_delay_ms,
            now_ms,
        )
    }

    pub fn rollback_lease(&mut self, message_id: u64, consumer_id: &str) -> bool {
        self.inner
            .get_mut()
            .unwrap()
            .rollback_lease(message_id, consumer_id)
    }

    pub fn rollback_lease_concurrent(&self, message_id: u64, consumer_id: &str) -> bool {
        self.inner
            .lock()
            .unwrap()
            .rollback_lease(message_id, consumer_id)
    }

    pub fn update_progress(
        &mut self,
        message_id: u64,
        consumer_id: &str,
        progress: u8,
        data: Option<Bytes>,
    ) -> bool {
        self.update_progress_and_renew(message_id, consumer_id, progress, data, None, 0)
    }

    /// Updates task progress and optionally renews/extends the lease deadline (worker heartbeat)
    pub fn update_progress_and_renew(
        &mut self,
        message_id: u64,
        consumer_id: &str,
        progress: u8,
        data: Option<Bytes>,
        extend_lease_ms: Option<u64>,
        now_ms: u64,
    ) -> bool {
        self.inner.get_mut().unwrap().update_progress_and_renew(
            message_id,
            consumer_id,
            progress,
            data,
            extend_lease_ms,
            now_ms,
        )
    }

    pub fn update_progress_and_renew_concurrent(
        &self,
        message_id: u64,
        consumer_id: &str,
        progress: u8,
        data: Option<Bytes>,
        extend_lease_ms: Option<u64>,
        now_ms: u64,
    ) -> bool {
        self.inner.lock().unwrap().update_progress_and_renew(
            message_id,
            consumer_id,
            progress,
            data,
            extend_lease_ms,
            now_ms,
        )
    }

    pub fn expire_leases(
        &mut self,
        now_ms: u64,
        max_retries: u32,
    ) -> Vec<(u64, LeaseExpiryOutcome)> {
        self.inner
            .get_mut()
            .unwrap()
            .expire_leases(now_ms, max_retries)
    }

    pub fn expire_leases_concurrent(
        &self,
        now_ms: u64,
        max_retries: u32,
    ) -> Vec<(u64, LeaseExpiryOutcome)> {
        self.inner
            .lock()
            .unwrap()
            .expire_leases(now_ms, max_retries)
    }

    pub fn has_expired_leases(&self, now_ms: u64) -> bool {
        self.inner
            .lock()
            .unwrap()
            .leases
            .values()
            .any(|l| l.lease_deadline_ms <= now_ms)
    }

    pub fn has_due_delayed(&self, now_ms: u64) -> bool {
        self.inner
            .lock()
            .unwrap()
            .delayed
            .peek()
            .is_some_and(|Reverse(d)| d.deliver_at_ms <= now_ms)
    }

    pub fn ready_len(&self) -> usize {
        self.inner.lock().unwrap().ready.len()
    }

    pub fn delayed_len(&self) -> usize {
        self.inner.lock().unwrap().delayed.len()
    }

    pub fn leased_len(&self) -> usize {
        self.inner.lock().unwrap().leases.len()
    }

    pub fn waiting_deps_len(&self) -> usize {
        self.inner.lock().unwrap().waiting_deps.len()
    }

    pub fn total_messages(&self) -> usize {
        self.inner.lock().unwrap().total_messages()
    }

    pub fn evict_oldest_unleased(&mut self) -> Option<WorkItem> {
        self.inner.get_mut().unwrap().evict_oldest_unleased()
    }

    pub fn evict_oldest_unleased_concurrent(&self) -> Option<WorkItem> {
        self.inner.lock().unwrap().evict_oldest_unleased()
    }

    pub fn drain_ready(&mut self, limit: usize) -> Vec<WorkItem> {
        self.inner.get_mut().unwrap().drain_ready(limit)
    }

    pub fn drain_ready_concurrent(&self, limit: usize) -> Vec<WorkItem> {
        self.inner.lock().unwrap().drain_ready(limit)
    }

    pub fn clear(&mut self) -> usize {
        self.inner.get_mut().unwrap().clear()
    }

    pub fn clear_concurrent(&self) -> usize {
        self.inner.lock().unwrap().clear()
    }

    pub fn export_snapshot(&self) -> SingleConsumerSnapshot {
        let tier = self.storage_tier();
        self.inner.lock().unwrap().export_snapshot(tier)
    }

    pub fn import_snapshot(&mut self, snap: SingleConsumerSnapshot) {
        if let Some(tier) = self.inner.get_mut().unwrap().import_snapshot(snap) {
            *self.storage_tier.get_mut().unwrap() = tier;
        }
    }
}

#[derive(Debug, Clone)]
pub struct SingleConsumerSnapshot {
    pub ready: Vec<WorkItem>,
    pub delayed: Vec<DelayedWorkItem>,
    pub leases: Vec<(u64, LeaseState)>,
    pub dedup_map: Vec<(String, (u64, u64))>,
    pub completed_jobs: Vec<(String, u64)>,
    pub waiting_deps: Vec<(u64, (WorkItem, Vec<String>))>,
    pub dependents: Vec<(String, Vec<u64>)>,
    pub next_message_id: u64,
    pub consumers: Vec<CompetingConsumer>,
    pub consumer_ring: Vec<String>,
    pub storage_tier: Option<String>,
}

impl ToJson for SingleConsumerSnapshot {
    fn to_json(&self) -> Value {
        let leases_arr: Vec<Value> = self.leases.iter().map(|(k, v)| json!([k, v])).collect();
        let dedup_arr: Vec<Value> = self
            .dedup_map
            .iter()
            .map(|(k, (m, e))| json!([k, [m, e]]))
            .collect();
        let completed_arr: Vec<Value> = self
            .completed_jobs
            .iter()
            .map(|(k, v)| json!([k, v]))
            .collect();
        let waiting_arr: Vec<Value> = self
            .waiting_deps
            .iter()
            .map(|(k, (w, deps))| json!([k, [w, deps]]))
            .collect();
        let dependents_arr: Vec<Value> =
            self.dependents.iter().map(|(k, v)| json!([k, v])).collect();
        match &self.storage_tier {
            Some(tier) => json!({
                "ready": self.ready,
                "delayed": self.delayed,
                "leases": Value::Array(leases_arr),
                "dedup_map": Value::Array(dedup_arr),
                "completed_jobs": Value::Array(completed_arr),
                "waiting_deps": Value::Array(waiting_arr),
                "dependents": Value::Array(dependents_arr),
                "next_message_id": self.next_message_id,
                "consumers": self.consumers,
                "consumer_ring": self.consumer_ring,
                "storage_tier": tier,
            }),
            None => json!({
                "ready": self.ready,
                "delayed": self.delayed,
                "leases": Value::Array(leases_arr),
                "dedup_map": Value::Array(dedup_arr),
                "completed_jobs": Value::Array(completed_arr),
                "waiting_deps": Value::Array(waiting_arr),
                "dependents": Value::Array(dependents_arr),
                "next_message_id": self.next_message_id,
                "consumers": self.consumers,
                "consumer_ring": self.consumer_ring,
            }),
        }
    }
}

impl FromJson for SingleConsumerSnapshot {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        let mut leases = Vec::new();
        if let Some(Value::Array(arr)) = val.get("leases") {
            for item in arr {
                let Value::Array(pair) = item else {
                    return Err(CodecError::message("expected [k, v] in leases"));
                };
                if pair.len() != 2 {
                    return Err(CodecError::message("expected [k, v] len 2 in leases"));
                }
                leases.push((u64::from_json(&pair[0])?, LeaseState::from_json(&pair[1])?));
            }
        }
        let mut dedup_map = Vec::new();
        if let Some(Value::Array(arr)) = val.get("dedup_map") {
            for item in arr {
                let Value::Array(pair) = item else {
                    return Err(CodecError::message("expected [k, [m, e]] in dedup_map"));
                };
                if pair.len() != 2 {
                    return Err(CodecError::message("expected len 2 in dedup_map"));
                }
                let Value::Array(inner) = &pair[1] else {
                    return Err(CodecError::message("expected [m, e] in dedup_map"));
                };
                if inner.len() != 2 {
                    return Err(CodecError::message("expected [m, e] len 2 in dedup_map"));
                }
                dedup_map.push((
                    String::from_json(&pair[0])?,
                    (u64::from_json(&inner[0])?, u64::from_json(&inner[1])?),
                ));
            }
        }
        let mut completed_jobs = Vec::new();
        if let Some(Value::Array(arr)) = val.get("completed_jobs") {
            for item in arr {
                let Value::Array(pair) = item else {
                    return Err(CodecError::message("expected [k, v] in completed_jobs"));
                };
                if pair.len() != 2 {
                    return Err(CodecError::message("expected len 2 in completed_jobs"));
                }
                completed_jobs.push((String::from_json(&pair[0])?, u64::from_json(&pair[1])?));
            }
        }
        let mut waiting_deps = Vec::new();
        if let Some(Value::Array(arr)) = val.get("waiting_deps") {
            for item in arr {
                let Value::Array(pair) = item else {
                    return Err(CodecError::message(
                        "expected [k, [w, deps]] in waiting_deps",
                    ));
                };
                if pair.len() != 2 {
                    return Err(CodecError::message("expected len 2 in waiting_deps"));
                }
                let Value::Array(inner) = &pair[1] else {
                    return Err(CodecError::message("expected [w, deps] in waiting_deps"));
                };
                if inner.len() != 2 {
                    return Err(CodecError::message(
                        "expected [w, deps] len 2 in waiting_deps",
                    ));
                }
                waiting_deps.push((
                    u64::from_json(&pair[0])?,
                    (
                        WorkItem::from_json(&inner[0])?,
                        Vec::<String>::from_json(&inner[1])?,
                    ),
                ));
            }
        }
        let mut dependents = Vec::new();
        if let Some(Value::Array(arr)) = val.get("dependents") {
            for item in arr {
                let Value::Array(pair) = item else {
                    return Err(CodecError::message("expected [k, v] in dependents"));
                };
                if pair.len() != 2 {
                    return Err(CodecError::message("expected len 2 in dependents"));
                }
                dependents.push((
                    String::from_json(&pair[0])?,
                    Vec::<u64>::from_json(&pair[1])?,
                ));
            }
        }
        Ok(Self {
            ready: val.get_as("ready")?,
            delayed: val.get_as("delayed")?,
            leases,
            dedup_map,
            completed_jobs,
            waiting_deps,
            dependents,
            next_message_id: val.get_as("next_message_id")?,
            consumers: val.get_or_default("consumers"),
            consumer_ring: val.get_or_default("consumer_ring"),
            storage_tier: val.get_as_opt("storage_tier")?,
        })
    }
}
