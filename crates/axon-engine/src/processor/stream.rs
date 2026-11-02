use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamRecord {
    pub offset: u64,
    pub payload: Bytes,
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
        self.records.push(StreamRecord { offset, payload });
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

    pub fn len(&self) -> usize {
        self.records.len()
    }

    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }
}
