use crate::{AxonStorageError, Record, StorageEngine};
use std::collections::BTreeMap;

#[derive(Debug, Default)]
pub struct MemoryStore {
    records: BTreeMap<u64, Record>,
    next_offset: u64,
}

impl MemoryStore {
    pub fn new() -> Self {
        Self {
            records: BTreeMap::new(),
            next_offset: 0,
        }
    }
}

impl StorageEngine for MemoryStore {
    fn append(&mut self, mut record: Record) -> Result<u64, AxonStorageError> {
        let offset = self.next_offset;
        record.offset = offset;
        self.records.insert(offset, record);
        self.next_offset += 1;
        Ok(offset)
    }

    fn read_at(&self, offset: u64) -> Result<Record, AxonStorageError> {
        self.records
            .get(&offset)
            .cloned()
            .ok_or(AxonStorageError::NotFound(offset))
    }

    fn read_range(&self, start_offset: u64, limit: usize) -> Result<Vec<Record>, AxonStorageError> {
        let range = self
            .records
            .range(start_offset..)
            .take(limit)
            .map(|(_, record)| record.clone())
            .collect();
        Ok(range)
    }

    fn trim_prefix(&mut self, up_to_offset: u64) -> Result<usize, AxonStorageError> {
        let keys_to_remove: Vec<u64> = self
            .records
            .range(..up_to_offset)
            .map(|(&k, _)| k)
            .collect();
        let count = keys_to_remove.len();
        for k in keys_to_remove {
            self.records.remove(&k);
        }
        Ok(count)
    }

    fn flush(&mut self) -> Result<(), AxonStorageError> {
        Ok(())
    }

    fn first_offset(&self) -> Option<u64> {
        self.records.keys().next().copied()
    }

    fn next_offset(&self) -> u64 {
        self.next_offset
    }
}
