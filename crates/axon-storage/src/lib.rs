pub mod memory_store;
pub mod migration;
pub mod raft_store;
pub mod segment;
pub mod wal;

use std::fmt;

use axon_protocol::bytes::Bytes;

#[derive(Debug)]
pub enum AxonStorageError {
    CorruptRecord { offset: u64, reason: String },
    NotFound(u64),
    DuplicateOffset { offset: u64 },
    IncompatibleStorageVersion { expected: u16, found: u16 },
    Io(std::io::Error),
    Serialization(String),
}

impl fmt::Display for AxonStorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CorruptRecord { offset, reason } => {
                write!(f, "Corrupt record at offset {}: {}", offset, reason)
            }
            Self::NotFound(offset) => write!(f, "Record not found at offset {}", offset),
            Self::DuplicateOffset { offset } => write!(f, "Offset {} already exists", offset),
            Self::IncompatibleStorageVersion { expected, found } => write!(
                f,
                "Incompatible storage format version: expected <= {}, found {}",
                expected, found
            ),
            Self::Io(err) => write!(f, "IO error: {}", err),
            Self::Serialization(msg) => write!(f, "Serialization error: {}", msg),
        }
    }
}

impl std::error::Error for AxonStorageError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(err) => Some(err),
            _ => None,
        }
    }
}

impl From<std::io::Error> for AxonStorageError {
    fn from(err: std::io::Error) -> Self {
        Self::Io(err)
    }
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
pub use migration::{StorageInspection, inspect_storage, migrate_storage};
pub use raft_store::RaftLogStore;
pub use segment::{SPARSE_INDEX_INTERVAL_BYTES, Segment, SparseIndexEntry};
pub use wal::{DEFAULT_MAX_SEGMENT_SIZE, SegmentWalStore, WalSyncMode};
