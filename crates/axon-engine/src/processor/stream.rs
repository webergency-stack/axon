use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::RwLock;
use std::sync::atomic::{AtomicBool, Ordering};

use axon_storage::{
    DEFAULT_MAX_SEGMENT_SIZE, Record as WalRecord, SegmentWalStore, StorageEngine, WalSyncMode,
};
use webergency_stack_core::codec::crc32::Hasher;
use webergency_stack_core::codec::{Bytes, ConfigValue as Value, FromJson, ToJson};
use webergency_stack_core::error::CodecError;
use webergency_stack_core::json;

pub const DEFAULT_STREAM_PARTITIONS: usize = 12;

/// High bit of `WalRecord.timestamp` flags keyed framing `[key_len: u16 BE][key][raw_payload]`.
/// Unkeyed records (`99.9%` of stream traffic) store `100%` raw untouched payload bytes on disk
/// so `pread` slices `Bytes` zero-copy with zero framing header strip.
const KEYED_TS_FLAG: u64 = 1u64 << 63;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StorageTier {
    Memory,
    PageCache,
    #[default]
    Disk,
}

impl StorageTier {
    pub fn from_str_name(s: &str) -> Self {
        match s.trim().to_ascii_lowercase().as_str() {
            "memory" | "ram" => Self::Memory,
            "page_cache" | "pagecache" | "wal" | "ssd" => Self::PageCache,
            _ => Self::Disk,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Memory => "memory",
            Self::PageCache => "page_cache",
            Self::Disk => "disk",
        }
    }

    #[inline]
    pub fn wal_sync_mode(&self, raft_managed: bool) -> Option<WalSyncMode> {
        match self {
            Self::Memory => None,
            Self::PageCache => Some(WalSyncMode::PageCache),
            Self::Disk => {
                if raft_managed {
                    // Raft log store already fsyncs every committed batch; write stream segments
                    // to OS page cache on apply and explicitly `sync()` before Raft log purge.
                    Some(WalSyncMode::PageCache)
                } else {
                    Some(WalSyncMode::Immediate)
                }
            }
        }
    }
}

#[inline]
fn encode_wal_record(
    offset: u64,
    payload: Bytes,
    key: Option<&str>,
    timestamp_ms: u64,
) -> WalRecord {
    let clean_ts = timestamp_ms & !KEYED_TS_FLAG;
    match key {
        None => WalRecord::new(offset, clean_ts, payload),
        Some(k) => {
            let kb = k.as_bytes();
            let k_len = kb.len().min(u16::MAX as usize);
            let mut framed = Vec::with_capacity(2 + k_len + payload.len());
            framed.extend_from_slice(&(k_len as u16).to_be_bytes());
            framed.extend_from_slice(&kb[..k_len]);
            framed.extend_from_slice(&payload);
            WalRecord::new(offset, clean_ts | KEYED_TS_FLAG, Bytes::from(framed))
        }
    }
}

#[inline]
fn decode_wal_record(rec: WalRecord) -> StreamRecord {
    if (rec.timestamp & KEYED_TS_FLAG) == 0 {
        StreamRecord {
            offset: rec.offset,
            payload: rec.payload,
            key: None,
            timestamp_ms: rec.timestamp,
        }
    } else {
        let timestamp_ms = rec.timestamp & !KEYED_TS_FLAG;
        if rec.payload.len() >= 2 {
            let k_len = u16::from_be_bytes([rec.payload[0], rec.payload[1]]) as usize;
            if rec.payload.len() >= 2 + k_len {
                let key = String::from_utf8_lossy(&rec.payload[2..2 + k_len]).into_owned();
                let payload = rec.payload.slice(2 + k_len..);
                return StreamRecord {
                    offset: rec.offset,
                    payload,
                    key: Some(key),
                    timestamp_ms,
                };
            }
        }
        StreamRecord {
            offset: rec.offset,
            payload: rec.payload,
            key: None,
            timestamp_ms,
        }
    }
}

#[inline]
fn extract_wal_key_and_tombstone(rec: &WalRecord) -> Option<(Bytes, bool)> {
    if (rec.timestamp & KEYED_TS_FLAG) == 0 || rec.payload.len() < 2 {
        return None;
    }
    let k_len = u16::from_be_bytes([rec.payload[0], rec.payload[1]]) as usize;
    if rec.payload.len() < 2 + k_len {
        return None;
    }
    let key_bytes = rec.payload.slice(2..2 + k_len);
    let is_tombstone = rec.payload.len() == 2 + k_len;
    Some((key_bytes, is_tombstone))
}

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
/// When `wal` is attached (`PageCache` or `Disk`), `records` remains empty (`0 B` payload RAM)
/// and `fetch_offset` serves records directly from `SegmentWalStore` via positional `pread`.
#[derive(Debug)]
pub struct StreamPartition {
    pub partition_id: usize,
    pub records: Vec<StreamRecord>,
    pub cursors: HashMap<String, u64>,
    pub next_offset: u64,
    wal: Option<SegmentWalStore>,
}

impl Clone for StreamPartition {
    fn clone(&self) -> Self {
        Self {
            partition_id: self.partition_id,
            records: self.records.clone(),
            cursors: self.cursors.clone(),
            next_offset: self.next_offset,
            wal: None,
        }
    }
}

impl PartialEq for StreamPartition {
    fn eq(&self, other: &Self) -> bool {
        self.partition_id == other.partition_id
            && self.records == other.records
            && self.cursors == other.cursors
            && self.next_offset == other.next_offset
    }
}

impl Eq for StreamPartition {}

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
            wal: None,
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
            wal: None,
        }
    }

    pub fn is_wal_backed(&self) -> bool {
        self.wal.is_some()
    }

    pub fn wal_next_offset(&self) -> Option<u64> {
        self.wal.as_ref().map(|w| w.next_offset())
    }

    /// Attaches (or updates sync mode of) a `SegmentWalStore` at `dir` (`<data_dir>/streams/<q>/p<id>`).
    /// Drains any pre-existing in-RAM `records` with `offset >= wal.next_offset()` to disk and frees RAM.
    pub fn attach_wal(
        &mut self,
        dir: &Path,
        sync_mode: WalSyncMode,
        replaying: bool,
    ) -> Result<(), String> {
        if let Some(ref mut existing) = self.wal {
            existing.set_sync_mode(sync_mode);
            if !replaying {
                self.next_offset = self.next_offset.max(existing.next_offset());
            }
            return Ok(());
        }

        let mut store =
            SegmentWalStore::open_with_sync_mode(dir, DEFAULT_MAX_SEGMENT_SIZE, sync_mode)
                .map_err(|e| e.to_string())?;

        if !self.records.is_empty() {
            let wal_head = store.next_offset();
            let pending: Vec<WalRecord> = self
                .records
                .drain(..)
                .filter(|r| r.offset >= wal_head)
                .map(|r| encode_wal_record(r.offset, r.payload, r.key.as_deref(), r.timestamp_ms))
                .collect();
            self.records.shrink_to_fit();
            if !pending.is_empty() {
                store.append_batch(pending).map_err(|e| e.to_string())?;
                store.flush().map_err(|e| e.to_string())?;
            }
        }

        if !replaying {
            self.next_offset = self.next_offset.max(store.next_offset());
        }

        self.wal = Some(store);
        Ok(())
    }

    /// Detaches any backing `SegmentWalStore` for `StorageTier::Memory`.
    pub fn detach_wal(&mut self) {
        self.wal = None;
    }

    /// Reconciles `self.next_offset` with `wal.next_offset()` once cold-restart replay completes.
    pub fn reconcile_wal_offset(&mut self) {
        if let Some(ref store) = self.wal {
            self.next_offset = self.next_offset.max(store.next_offset());
        }
    }

    /// Explicitly `sync_data()`s dirty WAL segments (used prior to Raft log purge).
    pub fn sync_wal(&self) -> Result<(), String> {
        if let Some(ref store) = self.wal {
            store.sync().map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    pub fn append(&mut self, payload: Bytes, key: Option<String>, timestamp_ms: u64) -> u64 {
        let offset = self.next_offset;
        self.next_offset += 1;

        if let Some(ref mut store) = self.wal {
            // Crash-recovery idempotency guard: skip re-appending records already recovered in WAL
            if offset < store.next_offset() {
                return offset;
            }
            let rec = encode_wal_record(offset, payload, key.as_deref(), timestamp_ms);
            let _ = store.append(rec);
            let _ = store.flush();
            return offset;
        }

        self.records.push(StreamRecord {
            offset,
            payload,
            key,
            timestamp_ms,
        });
        offset
    }

    pub fn append_batch(&mut self, payloads: Vec<Bytes>, timestamp_ms: u64) -> Vec<u64> {
        if payloads.is_empty() {
            return Vec::new();
        }

        let mut offsets = Vec::with_capacity(payloads.len());
        if let Some(ref mut store) = self.wal {
            let wal_head = store.next_offset();
            let mut to_write = Vec::with_capacity(payloads.len());
            for payload in payloads {
                let offset = self.next_offset;
                self.next_offset += 1;
                offsets.push(offset);
                if offset >= wal_head {
                    to_write.push(encode_wal_record(offset, payload, None, timestamp_ms));
                }
            }
            if !to_write.is_empty() {
                let _ = store.append_batch(to_write);
                let _ = store.flush();
            }
            return offsets;
        }

        self.records.reserve(payloads.len());
        for payload in payloads {
            let offset = self.next_offset;
            self.next_offset += 1;
            offsets.push(offset);
            self.records.push(StreamRecord {
                offset,
                payload,
                key: None,
                timestamp_ms,
            });
        }
        offsets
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
        if limit == 0 {
            return Vec::new();
        }
        if let Some(ref store) = self.wal {
            return store
                .read_range(start_offset, limit)
                .unwrap_or_default()
                .into_iter()
                .map(decode_wal_record)
                .collect();
        }
        self.fetch_offset_slice(start_offset, limit).to_vec()
    }

    pub fn fetch_offset_slice(&self, start_offset: u64, limit: usize) -> &[StreamRecord] {
        let start_idx = self.records.partition_point(|r| r.offset < start_offset);
        let avail = &self.records[start_idx..];
        &avail[..avail.len().min(limit)]
    }

    pub fn trim_prefix(&mut self, min_offset: u64) -> usize {
        if let Some(ref mut store) = self.wal {
            return store.trim_prefix(min_offset).unwrap_or(0);
        }
        let cut = self.records.partition_point(|r| r.offset < min_offset);
        if cut > 0 {
            self.records.drain(..cut);
        }
        cut
    }

    pub fn evict_oldest(&mut self, count: usize) -> usize {
        if count == 0 {
            return 0;
        }
        if let Some(ref mut store) = self.wal {
            if let Some(first) = store.first_offset() {
                return store
                    .trim_prefix(first.saturating_add(count as u64))
                    .unwrap_or(0);
            }
            return 0;
        }
        let n = count.min(self.records.len());
        if n > 0 {
            self.records.drain(..n);
        }
        n
    }

    pub fn compact(&mut self, tombstone_grace_ms: u64, now_ms: u64) -> usize {
        if let Some(ref mut store) = self.wal {
            return store
                .compact_by_key(tombstone_grace_ms, now_ms, extract_wal_key_and_tombstone)
                .unwrap_or(0);
        }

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
        if let Some(ref store) = self.wal {
            let count = store.len();
            if count == 0 {
                return view;
            }
            if let Ok(recs) = store.read_range(0, count) {
                for rec in recs {
                    let sr = decode_wal_record(rec);
                    if let Some(k) = sr.key {
                        if sr.payload.is_empty() {
                            view.remove(&k);
                        } else {
                            view.insert(k, sr.payload);
                        }
                    }
                }
            }
            return view;
        }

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

    pub fn get_latest_by_key(&self, key: &str) -> Option<StreamRecord> {
        if let Some(ref store) = self.wal {
            let count = store.len();
            if count == 0 {
                return None;
            }
            let recs = store.read_range(0, count).ok()?;
            let mut latest: Option<StreamRecord> = None;
            for rec in recs {
                let sr = decode_wal_record(rec);
                if sr.key.as_deref() == Some(key) {
                    if sr.payload.is_empty() {
                        latest = None;
                    } else {
                        latest = Some(sr);
                    }
                }
            }
            return latest;
        }

        for r in self.records.iter().rev() {
            if r.key.as_deref() == Some(key) {
                return if r.payload.is_empty() {
                    None
                } else {
                    Some(r.clone())
                };
            }
        }
        None
    }

    pub fn in_memory_record_count(&self) -> usize {
        self.records.len()
    }

    pub fn len(&self) -> usize {
        if let Some(ref store) = self.wal {
            store.len()
        } else {
            self.records.len()
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[derive(Debug)]
struct PartitionSlot(RwLock<StreamPartition>);

impl PartitionSlot {
    #[inline]
    fn new(p: StreamPartition) -> Self {
        Self(RwLock::new(p))
    }

    #[inline]
    fn read(&self) -> std::sync::RwLockReadGuard<'_, StreamPartition> {
        self.0.read().unwrap()
    }

    #[inline]
    fn write(&self) -> std::sync::RwLockWriteGuard<'_, StreamPartition> {
        self.0.write().unwrap()
    }

    #[inline]
    fn get_mut(&mut self) -> &mut StreamPartition {
        self.0.get_mut().unwrap()
    }
}

impl Clone for PartitionSlot {
    fn clone(&self) -> Self {
        Self::new(self.read().clone())
    }
}

/// A partitioned multi-consumer stream processor with per-partition `RwLock` concurrency.
/// Defaults to 12 independent partitions per stream so concurrent producers and `pread` consumers
/// scale across all 12 partitions in parallel via `&self`.
#[derive(Debug)]
pub struct MultiConsumerProcessor {
    partitions: Vec<PartitionSlot>,
    storage_tier: RwLock<StorageTier>,
    wal_dir: RwLock<Option<PathBuf>>,
    raft_managed: AtomicBool,
    replaying: AtomicBool,
}

impl Clone for MultiConsumerProcessor {
    fn clone(&self) -> Self {
        Self {
            partitions: self.partitions.clone(),
            storage_tier: RwLock::new(*self.storage_tier.read().unwrap()),
            wal_dir: RwLock::new(self.wal_dir.read().unwrap().clone()),
            raft_managed: AtomicBool::new(self.raft_managed.load(Ordering::Relaxed)),
            replaying: AtomicBool::new(self.replaying.load(Ordering::Relaxed)),
        }
    }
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
            partitions.push(PartitionSlot::new(StreamPartition::new(id)));
        }
        Self {
            partitions,
            storage_tier: RwLock::new(StorageTier::Disk),
            wal_dir: RwLock::new(None),
            raft_managed: AtomicBool::new(false),
            replaying: AtomicBool::new(false),
        }
    }

    pub fn storage_tier(&self) -> StorageTier {
        *self.storage_tier.read().unwrap()
    }

    /// Configures or switches the storage tier and optional `<data_dir>/streams/<safe_queue>` directory.
    /// Safe to invoke concurrently via `&self` (e.g. on `SetQueueStorageTier`).
    pub fn configure_storage(
        &self,
        stream_dir: Option<&Path>,
        tier: StorageTier,
        raft_managed: bool,
        replaying: bool,
    ) -> Result<(), String> {
        *self.storage_tier.write().unwrap() = tier;
        *self.wal_dir.write().unwrap() = stream_dir.map(Path::to_path_buf);
        self.raft_managed.store(raft_managed, Ordering::Release);
        self.replaying.store(replaying, Ordering::Release);

        match (stream_dir, tier.wal_sync_mode(raft_managed)) {
            (Some(base_dir), Some(sync_mode)) => {
                for (id, slot) in self.partitions.iter().enumerate() {
                    let part_dir = base_dir.join(format!("p{id}"));
                    slot.write().attach_wal(&part_dir, sync_mode, replaying)?;
                }
            }
            _ => {
                for slot in &self.partitions {
                    slot.write().detach_wal();
                }
            }
        }
        Ok(())
    }

    pub fn set_replaying(&self, replaying: bool) {
        self.replaying.store(replaying, Ordering::Release);
        if !replaying {
            self.reconcile_wal_offsets();
        }
    }

    pub fn reconcile_wal_offsets(&self) {
        for slot in &self.partitions {
            slot.write().reconcile_wal_offset();
        }
    }

    /// Explicitly `sync_data()`s all dirty partition WALs (used prior to Raft log purge).
    pub fn sync_wals(&self) -> Result<(), String> {
        for slot in &self.partitions {
            slot.read().sync_wal()?;
        }
        Ok(())
    }

    pub fn in_memory_record_count(&self) -> usize {
        self.partitions
            .iter()
            .map(|s| s.read().in_memory_record_count())
            .sum()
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

    pub fn partition_mut(&mut self, id: usize) -> Option<&mut StreamPartition> {
        self.partitions.get_mut(id).map(PartitionSlot::get_mut)
    }

    pub fn with_partition<R>(&self, id: usize, f: impl FnOnce(&StreamPartition) -> R) -> Option<R> {
        self.partitions.get(id).map(|slot| f(&slot.read()))
    }

    pub fn with_partition_mut<R>(
        &self,
        id: usize,
        f: impl FnOnce(&mut StreamPartition) -> R,
    ) -> Option<R> {
        self.partitions.get(id).map(|slot| f(&mut slot.write()))
    }

    /// Appends to partition 0 concurrently via `&self`.
    pub fn publish_concurrent(&self, payload: Bytes) -> u64 {
        self.partitions[0].write().append(payload, None, 0)
    }

    /// Appends to partition 0 (`&mut self` compatibility wrapper).
    pub fn publish(&mut self, payload: Bytes) -> u64 {
        self.partitions[0].get_mut().append(payload, None, 0)
    }

    /// Appends a batch of records to partition 0 concurrently via `&self` in a single WAL `pwrite`.
    pub fn publish_batch_concurrent(&self, payloads: impl IntoIterator<Item = Bytes>) -> Vec<u64> {
        let items: Vec<Bytes> = payloads.into_iter().collect();
        self.partitions[0].write().append_batch(items, 0)
    }

    /// Appends a batch of records to partition 0 (`&mut self` compatibility wrapper).
    pub fn publish_batch(&mut self, payloads: impl IntoIterator<Item = Bytes>) -> Vec<u64> {
        let items: Vec<Bytes> = payloads.into_iter().collect();
        self.partitions[0].get_mut().append_batch(items, 0)
    }

    /// Appends a batch of records directly to `partition_id` concurrently via `&self` in a single WAL `pwrite`.
    pub fn publish_batch_to_partition_concurrent(
        &self,
        partition_id: usize,
        payloads: Vec<Bytes>,
        timestamp_ms: u64,
    ) -> Result<Vec<u64>, String> {
        let total = self.partitions.len();
        let slot = self
            .partitions
            .get(partition_id)
            .ok_or_else(|| format!("Invalid partition {} (stream has {})", partition_id, total))?;
        Ok(slot.write().append_batch(payloads, timestamp_ms))
    }

    /// Appends a keyed record concurrently via `&self` to the CRC32-routed partition.
    pub fn publish_keyed_concurrent(
        &self,
        key: impl Into<String>,
        payload: Bytes,
        timestamp_ms: u64,
    ) -> (usize, u64) {
        let k = key.into();
        let pid = self.route_key(&k);
        let offset = self.partitions[pid]
            .write()
            .append(payload, Some(k), timestamp_ms);
        (pid, offset)
    }

    /// Appends a keyed record (`&mut self` compatibility wrapper).
    pub fn publish_keyed(
        &mut self,
        key: impl Into<String>,
        payload: Bytes,
        timestamp_ms: u64,
    ) -> (usize, u64) {
        let k = key.into();
        let pid = self.route_key(&k);
        let offset = self.partitions[pid]
            .get_mut()
            .append(payload, Some(k), timestamp_ms);
        (pid, offset)
    }

    /// Appends directly to a specific partition ID concurrently via `&self`.
    pub fn publish_to_partition_concurrent(
        &self,
        partition_id: usize,
        payload: Bytes,
        key: Option<String>,
        timestamp_ms: u64,
    ) -> Result<u64, String> {
        let total = self.partitions.len();
        let slot = self
            .partitions
            .get(partition_id)
            .ok_or_else(|| format!("Invalid partition {} (stream has {})", partition_id, total))?;
        Ok(slot.write().append(payload, key, timestamp_ms))
    }

    /// Appends directly to a specific partition ID (`&mut self` compatibility wrapper).
    pub fn publish_to_partition(
        &mut self,
        partition_id: usize,
        payload: Bytes,
        key: Option<String>,
        timestamp_ms: u64,
    ) -> Result<u64, String> {
        let total = self.partitions.len();
        let slot = self
            .partitions
            .get_mut(partition_id)
            .ok_or_else(|| format!("Invalid partition {} (stream has {})", partition_id, total))?;
        Ok(slot.get_mut().append(payload, key, timestamp_ms))
    }

    pub fn get_cursor(&self, group_id: &str) -> u64 {
        self.partitions[0].read().get_cursor(group_id)
    }

    pub fn get_partition_cursor(&self, partition_id: usize, group_id: &str) -> Result<u64, String> {
        let total = self.partitions.len();
        let slot = self
            .partitions
            .get(partition_id)
            .ok_or_else(|| format!("Invalid partition {} (stream has {})", partition_id, total))?;
        Ok(slot.read().get_cursor(group_id))
    }

    pub fn commit_offset_concurrent(&self, group_id: &str, offset: u64) {
        self.partitions[0].write().commit_offset(group_id, offset);
    }

    pub fn commit_offset(&mut self, group_id: &str, offset: u64) {
        self.partitions[0].get_mut().commit_offset(group_id, offset);
    }

    pub fn commit_partition_offset_concurrent(
        &self,
        partition_id: usize,
        group_id: &str,
        offset: u64,
    ) -> Result<(), String> {
        let total = self.partitions.len();
        let slot = self
            .partitions
            .get(partition_id)
            .ok_or_else(|| format!("Invalid partition {} (stream has {})", partition_id, total))?;
        slot.write().commit_offset(group_id, offset);
        Ok(())
    }

    pub fn commit_partition_offset(
        &mut self,
        partition_id: usize,
        group_id: &str,
        offset: u64,
    ) -> Result<(), String> {
        let total = self.partitions.len();
        let slot = self
            .partitions
            .get_mut(partition_id)
            .ok_or_else(|| format!("Invalid partition {} (stream has {})", partition_id, total))?;
        slot.get_mut().commit_offset(group_id, offset);
        Ok(())
    }

    pub fn fetch_concurrent(&self, group_id: &str, limit: usize) -> Vec<StreamRecord> {
        self.partitions[0].write().fetch(group_id, limit)
    }

    pub fn fetch(&mut self, group_id: &str, limit: usize) -> Vec<StreamRecord> {
        self.partitions[0].get_mut().fetch(group_id, limit)
    }

    pub fn fetch_offset(
        &self,
        _group_id: &str,
        start_offset: u64,
        limit: usize,
    ) -> Vec<StreamRecord> {
        self.partitions[0].read().fetch_offset(start_offset, limit)
    }

    pub fn fetch_partition_concurrent(
        &self,
        partition_id: usize,
        group_id: &str,
        limit: usize,
    ) -> Result<Vec<StreamRecord>, String> {
        let total = self.partitions.len();
        let slot = self
            .partitions
            .get(partition_id)
            .ok_or_else(|| format!("Invalid partition {} (stream has {})", partition_id, total))?;
        Ok(slot.write().fetch(group_id, limit))
    }

    pub fn fetch_partition(
        &mut self,
        partition_id: usize,
        group_id: &str,
        limit: usize,
    ) -> Result<Vec<StreamRecord>, String> {
        let total = self.partitions.len();
        let slot = self
            .partitions
            .get_mut(partition_id)
            .ok_or_else(|| format!("Invalid partition {} (stream has {})", partition_id, total))?;
        Ok(slot.get_mut().fetch(group_id, limit))
    }

    /// Concurrent per-partition `pread` / RAM fetch via `&self`.
    pub fn fetch_partition_offset(
        &self,
        partition_id: usize,
        _group_id: &str,
        start_offset: u64,
        limit: usize,
    ) -> Result<Vec<StreamRecord>, String> {
        let total = self.partitions.len();
        let slot = self
            .partitions
            .get(partition_id)
            .ok_or_else(|| format!("Invalid partition {} (stream has {})", partition_id, total))?;
        Ok(slot.read().fetch_offset(start_offset, limit))
    }

    /// Trims records `< min_offset` across all partitions concurrently via `&self`.
    pub fn trim_concurrent(&self, min_offset: u64) -> usize {
        self.partitions
            .iter()
            .map(|slot| slot.write().trim_prefix(min_offset))
            .sum()
    }

    pub fn trim(&mut self, min_offset: u64) -> usize {
        self.partitions
            .iter_mut()
            .map(|slot| slot.get_mut().trim_prefix(min_offset))
            .sum()
    }

    pub fn evict_oldest_concurrent(&self, partition_id: usize, count: usize) -> usize {
        self.partitions
            .get(partition_id)
            .map_or(0, |slot| slot.write().evict_oldest(count))
    }

    /// Kafka-style Log Compaction across all partitions concurrently via `&self`.
    pub fn compact_concurrent(&self, tombstone_grace_ms: u64, now_ms: u64) -> usize {
        self.partitions
            .iter()
            .map(|slot| slot.write().compact(tombstone_grace_ms, now_ms))
            .sum()
    }

    /// Kafka-style Log Compaction across all partitions:
    /// Retains only the latest offset for each distinct key.
    pub fn compact(&mut self, tombstone_grace_ms: u64, now_ms: u64) -> usize {
        self.partitions
            .iter_mut()
            .map(|slot| slot.get_mut().compact(tombstone_grace_ms, now_ms))
            .sum()
    }

    /// Returns the materialized key-value table state across all partitions.
    pub fn materialized_view(&self) -> HashMap<String, Bytes> {
        let mut view = HashMap::new();
        for slot in &self.partitions {
            for (k, v) in slot.read().materialized_view() {
                view.insert(k, v);
            }
        }
        view
    }

    /// Lookup the latest live value for a specific key.
    pub fn get_latest_by_key(&self, key: &str) -> Option<StreamRecord> {
        let pid = self.route_key(key);
        self.partitions[pid].read().get_latest_by_key(key)
    }

    pub fn len(&self) -> usize {
        self.partitions.iter().map(|s| s.read().len()).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.partitions.iter().all(|s| s.read().is_empty())
    }

    pub fn export_snapshot(&self) -> StreamSnapshot {
        let parts: Vec<StreamPartition> =
            self.partitions.iter().map(|s| s.read().clone()).collect();
        let p0 = parts.first();
        StreamSnapshot {
            records: p0.map(|p| p.records.clone()).unwrap_or_default(),
            cursors: p0.map(|p| p.cursors.clone()).unwrap_or_default(),
            next_offset: p0.map(|p| p.next_offset).unwrap_or_default(),
            partitions: parts,
            storage_tier: Some(self.storage_tier().as_str().to_string()),
        }
    }

    pub fn import_snapshot(&mut self, snap: StreamSnapshot) {
        if let Some(ref tier_str) = snap.storage_tier {
            *self.storage_tier.get_mut().unwrap() = StorageTier::from_str_name(tier_str);
        }
        let raw_parts = if !snap.partitions.is_empty() {
            snap.partitions
        } else {
            let mut p0 = StreamPartition::new(0);
            p0.records = snap.records;
            p0.cursors = snap.cursors;
            p0.next_offset = snap.next_offset;
            let mut v = vec![p0];
            while v.len() < DEFAULT_STREAM_PARTITIONS {
                v.push(StreamPartition::new(v.len()));
            }
            v
        };
        self.partitions = raw_parts.into_iter().map(PartitionSlot::new).collect();
    }
}

#[derive(Debug, Clone)]
pub struct StreamSnapshot {
    pub records: Vec<StreamRecord>,
    pub cursors: HashMap<String, u64>,
    pub next_offset: u64,
    pub partitions: Vec<StreamPartition>,
    pub storage_tier: Option<String>,
}

impl ToJson for StreamSnapshot {
    fn to_json(&self) -> Value {
        match &self.storage_tier {
            Some(tier) => json!({
                "records": self.records,
                "cursors": self.cursors,
                "next_offset": self.next_offset,
                "partitions": self.partitions,
                "storage_tier": tier,
            }),
            None => json!({
                "records": self.records,
                "cursors": self.cursors,
                "next_offset": self.next_offset,
                "partitions": self.partitions,
            }),
        }
    }
}

impl FromJson for StreamSnapshot {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        Ok(Self {
            records: val.get_or_default("records"),
            cursors: val.get_or_default("cursors"),
            next_offset: val.get_or_default("next_offset"),
            partitions: val.get_or_default("partitions"),
            storage_tier: val.get_as_opt("storage_tier")?,
        })
    }
}
