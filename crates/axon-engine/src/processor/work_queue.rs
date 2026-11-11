use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet};
use webergency_stack_core::codec::{Bytes, ConfigValue as Value, FromJson, ToJson};
use webergency_stack_core::error::CodecError;
use webergency_stack_core::json;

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
    completed_jobs: HashMap<String, u64>,   // job_id -> completed_at_ms
    waiting_deps: HashMap<u64, (WorkItem, HashSet<String>)>,
    dependents: HashMap<String, Vec<u64>>, // prerequisite_job_id -> waiting message_ids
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
        self.ack_with_time(message_id, consumer_id, 0)
    }

    pub fn ack_with_time(&mut self, message_id: u64, consumer_id: &str, now_ms: u64) -> bool {
        if let Some(lease) = self.leases.remove(&message_id) {
            if lease.assigned_consumer != consumer_id {
                self.leases.insert(message_id, lease);
                return false;
            }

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
        let lease = self.leases.remove(&message_id)?;

        if lease.assigned_consumer != consumer_id {
            self.leases.insert(message_id, lease);
            return None;
        }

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

    pub fn waiting_deps_len(&self) -> usize {
        self.waiting_deps.len()
    }

    pub fn total_messages(&self) -> usize {
        self.ready.len() + self.delayed.len() + self.leases.len() + self.waiting_deps.len()
    }

    pub fn evict_oldest_unleased(&mut self) -> Option<WorkItem> {
        self.ready.pop().map(|p| p.0)
    }

    pub fn drain_ready(&mut self, limit: usize) -> Vec<WorkItem> {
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

    pub fn clear(&mut self) -> usize {
        let count = self.total_messages();
        self.ready.clear();
        self.delayed.clear();
        self.leases.clear();
        self.waiting_deps.clear();
        self.dependents.clear();
        count
    }

    pub fn export_snapshot(&self) -> SingleConsumerSnapshot {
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
        }
    }

    pub fn import_snapshot(&mut self, snap: SingleConsumerSnapshot) {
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
        json!({
            "ready": self.ready,
            "delayed": self.delayed,
            "leases": Value::Array(leases_arr),
            "dedup_map": Value::Array(dedup_arr),
            "completed_jobs": Value::Array(completed_arr),
            "waiting_deps": Value::Array(waiting_arr),
            "dependents": Value::Array(dependents_arr),
            "next_message_id": self.next_message_id,
        })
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
        })
    }
}
