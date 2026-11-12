use axon_protocol::bytes::Bytes;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use crate::segment::{SUPERBLOCK_LEN, Segment, SegmentSuperblock};
use crate::{AxonStorageError, Record, StorageEngine};

pub const DEFAULT_MAX_SEGMENT_SIZE: u64 = 64 * 1024 * 1024; // 64 MB

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalSyncMode {
    /// Forces `sync_data()` (`F_FULLFSYNC` / `fdatasync`) on every `flush()`.
    Immediate,
    /// Forces `sync_data()` only when at least `interval_ms` has elapsed since the last sync.
    IntervalMs(u64),
    /// Flushes writes to the OS page cache without calling `sync_data()`.
    PageCache,
}

#[derive(Debug)]
pub struct SegmentWalStore {
    dir: PathBuf,
    max_segment_size: u64,
    segments: BTreeMap<u64, Segment>,
    active_base_offset: u64,
    min_live_offset: u64,
    live_records: usize,
    next_offset: u64,
    sync_mode: WalSyncMode,
    last_sync: Instant,
}

impl SegmentWalStore {
    pub fn open<P: AsRef<Path>>(dir: P, max_segment_size: u64) -> Result<Self, AxonStorageError> {
        Self::open_with_sync_mode(dir, max_segment_size, WalSyncMode::Immediate)
    }

    pub fn open_with_sync_mode<P: AsRef<Path>>(
        dir: P,
        max_segment_size: u64,
        sync_mode: WalSyncMode,
    ) -> Result<Self, AxonStorageError> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;

        let mut segment_files = Vec::new();
        for entry in fs::read_dir(&dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.is_file()
                && path.extension().and_then(|s| s.to_str()) == Some("seg")
                && let Some(stem) = path.file_stem().and_then(|s| s.to_str())
                && let Ok(base_offset) = stem.parse::<u64>()
            {
                segment_files.push((base_offset, path));
            }
        }

        segment_files.sort_by_key(|(base, _)| *base);

        let mut segments = BTreeMap::new();
        let mut live_records = 0usize;
        let mut next_offset = 0u64;

        if segment_files.is_empty() {
            let initial_seg = Segment::create(&dir, 0)?;
            segments.insert(0, initial_seg);
            return Ok(Self {
                dir,
                max_segment_size,
                segments,
                active_base_offset: 0,
                min_live_offset: 0,
                live_records: 0,
                next_offset: 0,
                sync_mode,
                last_sync: Instant::now(),
            });
        }

        for (base_offset, path) in segment_files {
            let mut seg = Segment::open(path, base_offset)?;
            seg.recover_sparse()?;
            live_records += seg.record_count();
            if let Some(max_off) = seg.max_offset()
                && max_off >= next_offset
            {
                next_offset = max_off + 1;
            }
            segments.insert(base_offset, seg);
        }

        let &active_base_offset = segments.keys().last().unwrap();
        let min_live_offset = segments
            .values()
            .find_map(|s| s.first_record_offset())
            .unwrap_or(next_offset);

        Ok(Self {
            dir,
            max_segment_size,
            segments,
            active_base_offset,
            min_live_offset,
            live_records,
            next_offset,
            sync_mode,
            last_sync: Instant::now(),
        })
    }

    pub fn sync_mode(&self) -> WalSyncMode {
        self.sync_mode
    }

    pub fn set_sync_mode(&mut self, mode: WalSyncMode) {
        self.sync_mode = mode;
    }

    /// Explicitly `sync_data()`s any dirty segment files to stable storage (e.g. prior to Raft log purge).
    pub fn sync(&self) -> Result<(), AxonStorageError> {
        for seg in self.segments.values() {
            seg.sync()?;
        }
        Ok(())
    }

    pub fn len(&self) -> usize {
        self.live_records
    }

    pub fn is_empty(&self) -> bool {
        self.live_records == 0
    }

    pub fn segment_count(&self) -> usize {
        self.segments.len()
    }

    /// Deletes sealed segments whose records all precede `self.min_live_offset`.
    pub fn compact(&mut self) -> Result<usize, AxonStorageError> {
        if self.live_records == 0 {
            let sealed_keys: Vec<u64> = self
                .segments
                .keys()
                .filter(|&&base| base != self.active_base_offset)
                .copied()
                .collect();
            let mut deleted = 0usize;
            for base in sealed_keys {
                if let Some(seg) = self.segments.remove(&base) {
                    let _ = fs::remove_file(seg.path());
                    deleted += 1;
                }
            }
            return Ok(deleted);
        }

        let first_live_offset = self.min_live_offset;
        let sealed_keys: Vec<u64> = self
            .segments
            .keys()
            .filter(|&&base| base != self.active_base_offset)
            .copied()
            .collect();

        let mut deleted_count = 0usize;
        for current_base in sealed_keys {
            let can_purge = self
                .segments
                .get(&current_base)
                .is_some_and(|seg| seg.max_offset().is_none_or(|m| m < first_live_offset));
            if can_purge && let Some(seg) = self.segments.remove(&current_base) {
                let _ = fs::remove_file(seg.path());
                deleted_count += 1;
            }
        }

        Ok(deleted_count)
    }

    /// Kafka-style Log Compaction by Key without per-record tombstone RAM overhead:
    /// Rewrites segments that had records pruned while preserving each surviving record's original `WAL1` offset,
    /// then rebuilds each rewritten segment's sparse index so `read_at(pruned_offset)` returns `NotFound`.
    pub fn compact_by_key<F>(
        &mut self,
        tombstone_grace_ms: u64,
        now_ms: u64,
        key_extractor: F,
    ) -> Result<usize, AxonStorageError>
    where
        F: Fn(&Record) -> Option<(Bytes, bool)>,
    {
        if self.live_records == 0 {
            return Ok(0);
        }

        let seg_keys: Vec<u64> = self.segments.keys().copied().collect();
        let mut per_seg_records: Vec<(u64, Vec<Record>)> = Vec::with_capacity(seg_keys.len());
        let mut newest_for_key: HashMap<Bytes, (u64, bool, u64)> = HashMap::new();
        let mut pruned_offsets: HashSet<u64> = HashSet::new();

        for &base in &seg_keys {
            let seg = &self.segments[&base];
            let recs = seg.read_all_live(self.min_live_offset)?;
            for rec in &recs {
                if let Some((key, is_tombstone)) = key_extractor(rec)
                    && let Some((prev_off, _, _)) =
                        newest_for_key.insert(key, (rec.offset, is_tombstone, rec.timestamp))
                {
                    pruned_offsets.insert(prev_off);
                }
            }
            per_seg_records.push((base, recs));
        }

        for &(latest_off, is_tombstone, ts) in newest_for_key.values() {
            let clean_ts = ts & !(1u64 << 63);
            if is_tombstone && clean_ts.saturating_add(tombstone_grace_ms) <= now_ms {
                pruned_offsets.insert(latest_off);
            }
        }

        let removed_count = pruned_offsets.len();
        if removed_count == 0 {
            return Ok(0);
        }

        for (base, recs) in per_seg_records {
            let had_pruned = recs.iter().any(|r| pruned_offsets.contains(&r.offset));
            let had_trimmed_prefix = self
                .segments
                .get(&base)
                .and_then(|s| s.first_record_offset())
                .is_some_and(|f| f < self.min_live_offset);

            if !had_pruned && !had_trimmed_prefix {
                continue;
            }

            let surviving: Vec<Record> = recs
                .into_iter()
                .filter(|r| !pruned_offsets.contains(&r.offset))
                .collect();

            if surviving.is_empty() && base != self.active_base_offset && self.segments.len() > 1 {
                if let Some(old_seg) = self.segments.remove(&base) {
                    let _ = fs::remove_file(old_seg.path());
                }
                continue;
            }

            let seg_path = self.segments[&base].path().to_path_buf();
            let tmp_path = seg_path.with_extension("seg.compact.tmp");
            {
                let mut tmp_file = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create(true)
                    .truncate(true)
                    .open(&tmp_path)?;
                let sb = SegmentSuperblock::new(base);
                tmp_file.write_all(&sb.serialize())?;
                tmp_file.flush()?;
            }

            {
                let mut tmp_seg = Segment::open(tmp_path.clone(), base)?;
                tmp_seg.recover_sparse()?;
                if !surviving.is_empty() {
                    tmp_seg.append_batch(&surviving)?;
                }
                if self.sync_mode == WalSyncMode::Immediate {
                    tmp_seg.flush()?;
                } else {
                    tmp_seg.write_only_flush()?;
                }
            }

            fs::rename(&tmp_path, &seg_path)?;
            let mut reopened = Segment::open(seg_path, base)?;
            reopened.recover_sparse()?;
            self.segments.insert(base, reopened);
        }

        self.active_base_offset = *self.segments.keys().last().unwrap();
        self.live_records = self.segments.values().map(|s| s.record_count()).sum();
        self.min_live_offset = self
            .segments
            .values()
            .find_map(|s| s.first_record_offset())
            .unwrap_or(self.next_offset);

        Ok(removed_count)
    }

    fn maybe_roll_segment(&mut self, incoming_bytes: u64) -> Result<(), AxonStorageError> {
        let active_seg_size = self
            .segments
            .get(&self.active_base_offset)
            .map_or(0, |s| s.size());
        let should_roll = if incoming_bytes == 0 {
            active_seg_size >= self.max_segment_size
        } else {
            active_seg_size > (SUPERBLOCK_LEN as u64)
                && (active_seg_size >= self.max_segment_size
                    || active_seg_size + incoming_bytes > self.max_segment_size)
        };

        if should_roll {
            if self.sync_mode == WalSyncMode::Immediate
                && let Some(prev_seg) = self.segments.get(&self.active_base_offset)
            {
                prev_seg.sync()?;
            }
            let new_base = self.next_offset;
            let new_seg = Segment::create(&self.dir, new_base)?;
            self.active_base_offset = new_base;
            self.segments.insert(new_base, new_seg);
        }
        Ok(())
    }
}

impl StorageEngine for SegmentWalStore {
    fn append(&mut self, mut record: Record) -> Result<u64, AxonStorageError> {
        let offset = self.next_offset;
        record.offset = offset;

        let rec_bytes = (crate::segment::RECORD_HEADER_LEN + record.payload.len()) as u64;
        self.maybe_roll_segment(rec_bytes)?;

        let seg = self.segments.get_mut(&self.active_base_offset).unwrap();
        seg.append(&record)?;

        if self.live_records == 0 {
            self.min_live_offset = offset;
        }
        self.live_records += 1;
        self.next_offset = offset + 1;

        Ok(offset)
    }

    fn append_batch(&mut self, mut records: Vec<Record>) -> Result<Vec<u64>, AxonStorageError> {
        if records.is_empty() {
            return Ok(Vec::new());
        }

        let batch_bytes: usize = records
            .iter()
            .map(|r| crate::segment::RECORD_HEADER_LEN + r.payload.len())
            .sum();

        self.maybe_roll_segment(batch_bytes as u64)?;

        let first_assigned = self.next_offset;
        let mut offsets = Vec::with_capacity(records.len());
        for r in &mut records {
            let offset = self.next_offset;
            r.offset = offset;
            offsets.push(offset);
            self.next_offset += 1;
        }

        let seg = self.segments.get_mut(&self.active_base_offset).unwrap();
        seg.append_batch(&records)?;

        if self.live_records == 0 {
            self.min_live_offset = first_assigned;
        }
        self.live_records += records.len();

        Ok(offsets)
    }

    fn read_at(&self, offset: u64) -> Result<Record, AxonStorageError> {
        if self.live_records == 0 || offset < self.min_live_offset || offset >= self.next_offset {
            return Err(AxonStorageError::NotFound(offset));
        }

        let (_, seg) = self
            .segments
            .range(..=offset)
            .next_back()
            .ok_or(AxonStorageError::NotFound(offset))?;

        seg.read_at_sparse(offset)
    }

    fn read_range(&self, start_offset: u64, limit: usize) -> Result<Vec<Record>, AxonStorageError> {
        if limit == 0 || self.live_records == 0 {
            return Ok(Vec::new());
        }

        let effective_start = start_offset.max(self.min_live_offset);
        if effective_start >= self.next_offset {
            return Ok(Vec::new());
        }

        let Some(start_seg_key) = self
            .segments
            .range(..=effective_start)
            .next_back()
            .map(|(&k, _)| k)
            .or_else(|| self.segments.keys().next().copied())
        else {
            return Ok(Vec::new());
        };

        let mut results = Vec::with_capacity(limit.min(self.live_records));
        for (_, seg) in self.segments.range(start_seg_key..) {
            if results.len() >= limit {
                break;
            }
            let remaining = limit - results.len();
            let chunk = seg.read_range_sparse(effective_start, remaining)?;
            results.extend(chunk);
        }

        Ok(results)
    }

    fn trim_prefix(&mut self, up_to_offset: u64) -> Result<usize, AxonStorageError> {
        if self.live_records == 0 || up_to_offset <= self.min_live_offset {
            return Ok(0);
        }

        let prev_min = self.min_live_offset;
        let target = up_to_offset.min(self.next_offset);
        let mut trimmed = 0usize;

        let keys: Vec<u64> = self.segments.keys().copied().collect();
        for base in keys {
            let (first_off, max_off) = {
                let seg = &self.segments[&base];
                (seg.first_record_offset(), seg.max_offset())
            };

            let Some(seg_max) = max_off else {
                if base != self.active_base_offset
                    && let Some(seg) = self.segments.remove(&base)
                {
                    let _ = fs::remove_file(seg.path());
                }
                continue;
            };

            if seg_max < prev_min {
                if base != self.active_base_offset
                    && let Some(seg) = self.segments.remove(&base)
                {
                    let _ = fs::remove_file(seg.path());
                }
                continue;
            }

            if seg_max < target {
                let seg_count = if first_off.is_some_and(|f| f >= prev_min) {
                    self.segments[&base].record_count()
                } else {
                    self.segments[&base].count_records_in_range(prev_min, target)?
                };
                trimmed += seg_count;
                if base != self.active_base_offset
                    && let Some(seg) = self.segments.remove(&base)
                {
                    let _ = fs::remove_file(seg.path());
                }
                continue;
            }

            if first_off.is_some_and(|f| f < target) {
                trimmed += self.segments[&base].count_records_in_range(prev_min, target)?;
            } else {
                break;
            }
        }

        self.live_records = self.live_records.saturating_sub(trimmed);
        self.min_live_offset = if self.live_records == 0 {
            self.next_offset
        } else {
            target
        };
        Ok(trimmed)
    }

    fn flush(&mut self) -> Result<(), AxonStorageError> {
        match self.sync_mode {
            WalSyncMode::Immediate => {
                if let Some(seg) = self.segments.get_mut(&self.active_base_offset) {
                    seg.flush()?;
                }
                self.last_sync = Instant::now();
            }
            WalSyncMode::IntervalMs(interval_ms) => {
                if let Some(seg) = self.segments.get_mut(&self.active_base_offset) {
                    seg.write_only_flush()?;
                }
                if self.last_sync.elapsed() >= Duration::from_millis(interval_ms) {
                    self.sync()?;
                    self.last_sync = Instant::now();
                }
            }
            WalSyncMode::PageCache => {
                if let Some(seg) = self.segments.get_mut(&self.active_base_offset) {
                    seg.write_only_flush()?;
                }
            }
        }
        Ok(())
    }

    fn first_offset(&self) -> Option<u64> {
        if self.live_records == 0 {
            return None;
        }
        for seg in self.segments.values() {
            let Some(max_off) = seg.max_offset() else {
                continue;
            };
            if max_off < self.min_live_offset {
                continue;
            }
            if let Some(first_off) = seg.first_record_offset()
                && first_off >= self.min_live_offset
            {
                return Some(first_off);
            }
            if let Ok(recs) = seg.read_range_sparse(self.min_live_offset, 1)
                && let Some(first_rec) = recs.first()
            {
                return Some(first_rec.offset);
            }
        }
        None
    }

    fn next_offset(&self) -> u64 {
        self.next_offset
    }
}
