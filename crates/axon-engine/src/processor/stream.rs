use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamRecord {
    pub offset: u64,
    pub payload: Bytes,
    #[serde(default)]
    pub key: Option<String>,
    #[serde(default)]
    pub timestamp_ms: u64,
}

#[derive(Debug, Default)]
pub struct MultiConsumerProcessor {
    records: Vec<StreamRecord>,
    cursors: HashMap<String, u64>,
    next_offset: u64,
}

impl MultiConsumerProcessor {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn publish(&mut self, payload: Bytes) -> u64 {
        let offset = self.next_offset;
        self.next_offset += 1;
        self.records.push(StreamRecord {
            offset,
            payload,
            key: None,
            timestamp_ms: 0,
        });
        offset
    }

    pub fn publish_keyed(
        &mut self,
        key: impl Into<String>,
        payload: Bytes,
        timestamp_ms: u64,
    ) -> u64 {
        let offset = self.next_offset;
        self.next_offset += 1;
        self.records.push(StreamRecord {
            offset,
            payload,
            key: Some(key.into()),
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
        let results = self.fetch_offset(group_id, cursor, limit);
        if let Some(last) = results.last() {
            self.cursors.insert(group_id.to_string(), last.offset + 1);
        }
        results
    }

    pub fn fetch_offset(
        &self,
        _group_id: &str,
        start_offset: u64,
        limit: usize,
    ) -> Vec<StreamRecord> {
        self.records
            .iter()
            .filter(|r| r.offset >= start_offset)
            .take(limit)
            .cloned()
            .collect()
    }

    /// Kafka-style Log Compaction:
    /// Retains only the latest offset for each distinct key.
    /// Tombstones (records with empty payload) delete the key.
    /// Once a tombstone exceeds `tombstone_grace_ms`, it is completely purged from the stream.
    pub fn compact(&mut self, tombstone_grace_ms: u64, now_ms: u64) -> usize {
        let prev_len = self.records.len();

        // 1. Find the newest record (offset) for each key
        let mut newest_for_key: HashMap<String, (u64, bool, u64)> = HashMap::new();
        for r in &self.records {
            if let Some(ref k) = r.key {
                let is_tombstone = r.payload.is_empty();
                newest_for_key.insert(k.clone(), (r.offset, is_tombstone, r.timestamp_ms));
            }
        }

        // 2. Filter records
        self.records.retain(|r| {
            match r.key {
                None => true, // unkeyed records are retained in order
                Some(ref k) => {
                    let &(latest_offset, is_tombstone, ts) = newest_for_key.get(k).unwrap();
                    if r.offset < latest_offset {
                        // Superseded by newer key version
                        false
                    } else if is_tombstone {
                        // This is the tombstone record
                        // If tombstone retention window has elapsed, purge it completely
                        ts + tombstone_grace_ms > now_ms
                    } else {
                        // Latest live record for key
                        true
                    }
                }
            }
        });

        prev_len - self.records.len()
    }

    /// Returns the materialized key-value table state by taking the latest non-tombstone
    /// record for each key.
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

    /// Lookup the latest live value for a specific key.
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
