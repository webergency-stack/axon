use std::collections::HashMap;
use webergency_stack_core::codec::crc32::Hasher;
use webergency_stack_core::codec::{Bytes, ConfigValue as Value, FromJson, ToJson};
use webergency_stack_core::error::CodecError;
use webergency_stack_core::json;

pub const DEFAULT_STREAM_PARTITIONS: usize = 12;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamRecord {
    pub offset: u64,
    pub payload: Bytes,
    pub key: Option<String>,
    pub timestamp_ms: u64,
}

impl ToJson for StreamRecord {
    fn to_json(&self) -> Value {
        json!({
            "offset": self.offset,
            "payload": self.payload,
            "key": self.key,
            "timestamp_ms": self.timestamp_ms,
        })
    }
}

impl FromJson for StreamRecord {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        Ok(Self {
            offset: val.get_as("offset")?,
            payload: val.get_as("payload")?,
            key: val.get_as_opt("key")?,
            timestamp_ms: val.get_or_default("timestamp_ms"),
        })
    }
}

/// A single ordered partition within a multi-consumer stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamPartition {
    pub partition_id: usize,
    pub records: Vec<StreamRecord>,
    pub cursors: HashMap<String, u64>,
    pub next_offset: u64,
}

impl ToJson for StreamPartition {
    fn to_json(&self) -> Value {
        json!({
            "partition_id": self.partition_id,
            "records": self.records,
            "cursors": self.cursors,
            "next_offset": self.next_offset,
        })
    }
}

impl FromJson for StreamPartition {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        Ok(Self {
            partition_id: val.get_as("partition_id")?,
            records: val.get_as("records")?,
            cursors: val.get_as("cursors")?,
            next_offset: val.get_as("next_offset")?,
        })
    }
}

impl StreamPartition {
    pub fn new(partition_id: usize) -> Self {
        Self {
            partition_id,
            records: Vec::new(),
            cursors: HashMap::new(),
            next_offset: 0,
        }
    }

    pub fn append(&mut self, payload: Bytes, key: Option<String>, timestamp_ms: u64) -> u64 {
        let offset = self.next_offset;
        self.next_offset += 1;
        self.records.push(StreamRecord {
            offset,
            payload,
            key,
            timestamp_ms,
        });
        offset
    }

    pub fn get_cursor(&self, group_id: &str) -> u64 {
        self.cursors.get(group_id).copied().unwrap_or(0)
    }

    pub fn commit_offset(&mut self, group_id: &str, offset: u64) {
        self.cursors.insert(group_id.to_string(), offset);
    }

    pub fn fetch(&mut self, group_id: &str, limit: usize) -> Vec<StreamRecord> {
        let cursor = self.get_cursor(group_id);
        let results = self.fetch_offset(cursor, limit);
        if let Some(last) = results.last() {
            self.cursors.insert(group_id.to_string(), last.offset + 1);
        }
        results
    }

    pub fn fetch_offset(&self, start_offset: u64, limit: usize) -> Vec<StreamRecord> {
        self.fetch_offset_slice(start_offset, limit).to_vec()
    }

    pub fn fetch_offset_slice(&self, start_offset: u64, limit: usize) -> &[StreamRecord] {
        let start_idx = self.records.partition_point(|r| r.offset < start_offset);
        let avail = &self.records[start_idx..];
        &avail[..avail.len().min(limit)]
    }

    pub fn compact(&mut self, tombstone_grace_ms: u64, now_ms: u64) -> usize {
        let prev_len = self.records.len();

        let mut newest_for_key: HashMap<String, (u64, bool, u64)> = HashMap::new();
        for r in &self.records {
            if let Some(ref k) = r.key {
                let is_tombstone = r.payload.is_empty();
                newest_for_key.insert(k.clone(), (r.offset, is_tombstone, r.timestamp_ms));
            }
        }

        self.records.retain(|r| match r.key {
            None => true,
            Some(ref k) => {
                let &(latest_offset, is_tombstone, ts) = newest_for_key.get(k).unwrap();
                if r.offset < latest_offset {
                    false
                } else if is_tombstone {
                    ts + tombstone_grace_ms > now_ms
                } else {
                    true
                }
            }
        });

        prev_len - self.records.len()
    }

    pub fn materialized_view(&self) -> HashMap<String, Bytes> {
        let mut view = HashMap::new();
        for r in &self.records {
            if let Some(ref k) = r.key {
                if r.payload.is_empty() {
                    view.remove(k);
                } else {
                    view.insert(k.clone(), r.payload.clone());
                }
            }
        }
        view
    }

    pub fn get_latest_by_key(&self, key: &str) -> Option<&StreamRecord> {
        self.records
            .iter()
            .rev()
            .find(|r| r.key.as_deref() == Some(key) && !r.payload.is_empty())
    }

    pub fn len(&self) -> usize {
        self.records.len()
    }

    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }
}

/// A partitioned multi-consumer stream processor.
/// Defaults to 12 partitions per stream (configurable on queue creation).
#[derive(Debug, Clone)]
pub struct MultiConsumerProcessor {
    pub partitions: Vec<StreamPartition>,
}

impl Default for MultiConsumerProcessor {
    fn default() -> Self {
        Self::with_partitions(DEFAULT_STREAM_PARTITIONS)
    }
}

impl MultiConsumerProcessor {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_partitions(num: usize) -> Self {
        let count = num.max(1);
        let mut partitions = Vec::with_capacity(count);
        for id in 0..count {
            partitions.push(StreamPartition::new(id));
        }
        Self { partitions }
    }

    pub fn num_partitions(&self) -> usize {
        self.partitions.len()
    }

    /// Computes the deterministic partition ID for a given key using CRC32.
    pub fn route_key(&self, key: &str) -> usize {
        let mut hasher = Hasher::new();
        hasher.update(key.as_bytes());
        (hasher.finalize() as usize) % self.partitions.len()
    }

    pub fn partition_count(&self) -> usize {
        self.partitions.len()
    }

    pub fn partition(&self, id: usize) -> Option<&StreamPartition> {
        self.partitions.get(id)
    }

    pub fn partition_mut(&mut self, id: usize) -> Option<&mut StreamPartition> {
        self.partitions.get_mut(id)
    }

    /// Appends to partition 0 (default unkeyed stream publish).
    pub fn publish(&mut self, payload: Bytes) -> u64 {
        self.partitions[0].append(payload, None, 0)
    }

    /// Appends a batch of records to partition 0.
    pub fn publish_batch(&mut self, payloads: impl IntoIterator<Item = Bytes>) -> Vec<u64> {
        let items: Vec<Bytes> = payloads.into_iter().collect();
        let mut offsets = Vec::with_capacity(items.len());
        for payload in items {
            offsets.push(self.partitions[0].append(payload, None, 0));
        }
        offsets
    }

    /// Appends a keyed record to the partition deterministically computed by CRC32(key).
    /// Returns `(partition_id, offset)`.
    pub fn publish_keyed(
        &mut self,
        key: impl Into<String>,
        payload: Bytes,
        timestamp_ms: u64,
    ) -> (usize, u64) {
        let k = key.into();
        let pid = self.route_key(&k);
        let offset = self.partitions[pid].append(payload, Some(k), timestamp_ms);
        (pid, offset)
    }

    /// Appends directly to a specific partition ID.
    pub fn publish_to_partition(
        &mut self,
        partition_id: usize,
        payload: Bytes,
        key: Option<String>,
        timestamp_ms: u64,
    ) -> Result<u64, String> {
        let total = self.partitions.len();
        let p = self
            .partitions
            .get_mut(partition_id)
            .ok_or_else(|| format!("Invalid partition {} (stream has {})", partition_id, total))?;
        Ok(p.append(payload, key, timestamp_ms))
    }

    pub fn get_cursor(&self, group_id: &str) -> u64 {
        self.partitions[0].get_cursor(group_id)
    }

    pub fn get_partition_cursor(&self, partition_id: usize, group_id: &str) -> Result<u64, String> {
        let total = self.partitions.len();
        let p = self
            .partitions
            .get(partition_id)
            .ok_or_else(|| format!("Invalid partition {} (stream has {})", partition_id, total))?;
        Ok(p.get_cursor(group_id))
    }

    pub fn commit_offset(&mut self, group_id: &str, offset: u64) {
        self.partitions[0].commit_offset(group_id, offset);
    }

    pub fn commit_partition_offset(
        &mut self,
        partition_id: usize,
        group_id: &str,
        offset: u64,
    ) -> Result<(), String> {
        let total = self.partitions.len();
        let p = self
            .partitions
            .get_mut(partition_id)
            .ok_or_else(|| format!("Invalid partition {} (stream has {})", partition_id, total))?;
        p.commit_offset(group_id, offset);
        Ok(())
    }

    pub fn fetch(&mut self, group_id: &str, limit: usize) -> Vec<StreamRecord> {
        self.partitions[0].fetch(group_id, limit)
    }

    pub fn fetch_offset(
        &self,
        _group_id: &str,
        start_offset: u64,
        limit: usize,
    ) -> Vec<StreamRecord> {
        self.partitions[0].fetch_offset(start_offset, limit)
    }

    pub fn fetch_partition(
        &mut self,
        partition_id: usize,
        group_id: &str,
        limit: usize,
    ) -> Result<Vec<StreamRecord>, String> {
        let total = self.partitions.len();
        let p = self
            .partitions
            .get_mut(partition_id)
            .ok_or_else(|| format!("Invalid partition {} (stream has {})", partition_id, total))?;
        Ok(p.fetch(group_id, limit))
    }

    pub fn fetch_partition_offset(
        &self,
        partition_id: usize,
        _group_id: &str,
        start_offset: u64,
        limit: usize,
    ) -> Result<Vec<StreamRecord>, String> {
        Ok(self
            .fetch_partition_offset_slice(partition_id, start_offset, limit)?
            .to_vec())
    }

    pub fn fetch_partition_offset_slice(
        &self,
        partition_id: usize,
        start_offset: u64,
        limit: usize,
    ) -> Result<&[StreamRecord], String> {
        let total = self.partitions.len();
        let p = self
            .partitions
            .get(partition_id)
            .ok_or_else(|| format!("Invalid partition {} (stream has {})", partition_id, total))?;
        Ok(p.fetch_offset_slice(start_offset, limit))
    }

    /// Kafka-style Log Compaction across all partitions:
    /// Retains only the latest offset for each distinct key.
    pub fn compact(&mut self, tombstone_grace_ms: u64, now_ms: u64) -> usize {
        self.partitions
            .iter_mut()
            .map(|p| p.compact(tombstone_grace_ms, now_ms))
            .sum()
    }

    /// Returns the materialized key-value table state across all partitions.
    pub fn materialized_view(&self) -> HashMap<String, Bytes> {
        let mut view = HashMap::new();
        for p in &self.partitions {
            for (k, v) in p.materialized_view() {
                view.insert(k, v);
            }
        }
        view
    }

    /// Lookup the latest live value for a specific key.
    pub fn get_latest_by_key(&self, key: &str) -> Option<&StreamRecord> {
        let pid = self.route_key(key);
        self.partitions[pid].get_latest_by_key(key)
    }

    pub fn len(&self) -> usize {
        self.partitions.iter().map(|p| p.len()).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.partitions.iter().all(|p| p.is_empty())
    }

    pub fn export_snapshot(&self) -> StreamSnapshot {
        StreamSnapshot {
            records: self
                .partitions
                .first()
                .map(|p| p.records.clone())
                .unwrap_or_default(),
            cursors: self
                .partitions
                .first()
                .map(|p| p.cursors.clone())
                .unwrap_or_default(),
            next_offset: self
                .partitions
                .first()
                .map(|p| p.next_offset)
                .unwrap_or_default(),
            partitions: self.partitions.clone(),
        }
    }

    pub fn import_snapshot(&mut self, snap: StreamSnapshot) {
        if !snap.partitions.is_empty() {
            self.partitions = snap.partitions;
        } else {
            let mut p0 = StreamPartition::new(0);
            p0.records = snap.records;
            p0.cursors = snap.cursors;
            p0.next_offset = snap.next_offset;
            self.partitions = vec![p0];
            while self.partitions.len() < DEFAULT_STREAM_PARTITIONS {
                self.partitions
                    .push(StreamPartition::new(self.partitions.len()));
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct StreamSnapshot {
    pub records: Vec<StreamRecord>,
    pub cursors: HashMap<String, u64>,
    pub next_offset: u64,
    pub partitions: Vec<StreamPartition>,
}

impl ToJson for StreamSnapshot {
    fn to_json(&self) -> Value {
        json!({
            "records": self.records,
            "cursors": self.cursors,
            "next_offset": self.next_offset,
            "partitions": self.partitions,
        })
    }
}

impl FromJson for StreamSnapshot {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        Ok(Self {
            records: val.get_or_default("records"),
            cursors: val.get_or_default("cursors"),
            next_offset: val.get_or_default("next_offset"),
            partitions: val.get_or_default("partitions"),
        })
    }
}
