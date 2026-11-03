pub mod memory_store;
pub mod raft_store;
pub mod segment;
pub mod wal;

use bytes::Bytes;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum AxonStorageError {
    #[error("Corrupt record at offset {offset}: {reason}")]
    CorruptRecord { offset: u64, reason: String },

    #[error("Record not found at offset {0}")]
    NotFound(u64),

    #[error("Offset {offset} already exists")]
    DuplicateOffset { offset: u64 },

    #[error("Incompatible storage format version: expected <= {expected}, found {found}")]
    IncompatibleStorageVersion { expected: u16, found: u16 },

    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Serialization error: {0}")]
    Serialization(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub offset: u64,
    pub timestamp: u64,
    pub payload: Bytes,
}

impl Record {
    pub fn new(offset: u64, timestamp: u64, payload: Bytes) -> Self {
        Self {
            offset,
            timestamp,
            payload,
        }
    }
}

pub trait StorageEngine: Send + Sync {
    fn append(&mut self, record: Record) -> Result<u64, AxonStorageError>;
    fn append_batch(&mut self, records: Vec<Record>) -> Result<Vec<u64>, AxonStorageError> {
        let mut offsets = Vec::with_capacity(records.len());
        for r in records {
            offsets.push(self.append(r)?);
        }
        Ok(offsets)
    }
    fn read_at(&self, offset: u64) -> Result<Record, AxonStorageError>;
    fn read_range(&self, start_offset: u64, limit: usize) -> Result<Vec<Record>, AxonStorageError>;
    fn trim_prefix(&mut self, up_to_offset: u64) -> Result<usize, AxonStorageError>;
    fn flush(&mut self) -> Result<(), AxonStorageError>;
    fn first_offset(&self) -> Option<u64>;
    fn next_offset(&self) -> u64;
}

pub use memory_store::MemoryStore;
pub use raft_store::RaftLogStore;
pub use segment::Segment;
pub use wal::SegmentWalStore;
