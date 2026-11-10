use axon_protocol::bytes::Bytes;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use crate::segment::Segment;
use crate::{AxonStorageError, Record, StorageEngine};

pub const DEFAULT_MAX_SEGMENT_SIZE: u64 = 64 * 1024 * 1024; // 64 MB

#[derive(Debug)]
pub struct SegmentWalStore {
    dir: PathBuf,
    max_segment_size: u64,
    segments: BTreeMap<u64, Segment>,
    active_base_offset: u64,
    /// Maps record offset -> (segment_base_offset, file_position, payload_len)
    index: BTreeMap<u64, (u64, u64, u32)>,
    next_offset: u64,
}

impl SegmentWalStore {
    pub fn open<P: AsRef<Path>>(dir: P, max_segment_size: u64) -> Result<Self, AxonStorageError> {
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
        let mut index = BTreeMap::new();
        let mut next_offset = 0u64;

        if segment_files.is_empty() {
            let initial_seg = Segment::create(&dir, 0)?;
            segments.insert(0, initial_seg);
            let active_base_offset = 0;
            return Ok(Self {
                dir,
                max_segment_size,
                segments,
                active_base_offset,
                index,
                next_offset: 0,
            });
        }

        for (base_offset, path) in segment_files {
            let mut seg = Segment::open(path, base_offset)?;
            let entries = seg.recover()?;
            for entry in entries {
                index.insert(
                    entry.offset,
                    (base_offset, entry.file_pos, entry.payload_len),
                );
                if entry.offset >= next_offset {
                    next_offset = entry.offset + 1;
                }
            }
            segments.insert(base_offset, seg);
        }

        let &active_base_offset = segments.keys().last().unwrap();

        Ok(Self {
            dir,
            max_segment_size,
            segments,
            active_base_offset,
            index,
            next_offset,
        })
    }

    /// Deletes sealed segments that contain no live offsets anymore.
    pub fn compact(&mut self) -> Result<usize, AxonStorageError> {
        if self.index.is_empty() {
            return Ok(0);
        }
        let first_live_offset = *self.index.keys().next().unwrap();

        let mut deleted_count = 0;
        let sealed_keys: Vec<u64> = self
            .segments
            .keys()
            .filter(|&&base| base != self.active_base_offset)
            .copied()
            .collect();

        for i in 0..sealed_keys.len() {
            let current_base = sealed_keys[i];
            let next_base = if i + 1 < sealed_keys.len() {
                sealed_keys[i + 1]
            } else {
                self.active_base_offset
            };

            // If the next segment starts at or before first_live_offset,
            // current segment has only records < first_live_offset, so it can be purged.
            if next_base <= first_live_offset
                && let Some(seg) = self.segments.remove(&current_base)
            {
                let _ = fs::remove_file(seg.path());
                deleted_count += 1;
            }
        }

        Ok(deleted_count)
    }

    /// Kafka-style Log Compaction by Key:
    /// Scans live records in a single pass, identifies the newest offset for each key using `key_extractor`,
    /// removes superseded records and expired tombstones from the live index, and prunes empty segments.
    pub fn compact_by_key<F>(
        &mut self,
        tombstone_grace_ms: u64,
        now_ms: u64,
        key_extractor: F,
    ) -> Result<usize, AxonStorageError>
    where
        F: Fn(&Record) -> Option<(Bytes, bool)>,
    {
        use std::collections::HashMap;

        if self.index.is_empty() {
            return Ok(0);
        }

        let offsets: Vec<u64> = self.index.keys().copied().collect();
        let mut newest_for_key: HashMap<Bytes, (u64, bool, u64)> = HashMap::new();
        let mut to_remove = Vec::new();

        // Single-pass scan: track newest offset per key and immediately mark superseded predecessors
        for &off in &offsets {
            if let Ok(rec) = self.read_at(off)
                && let Some((key, is_tombstone)) = key_extractor(&rec)
                && let Some((prev_off, _, _)) =
                    newest_for_key.insert(key, (off, is_tombstone, rec.timestamp))
            {
                to_remove.push(prev_off);
            }
        }

        // Purge expired tombstones from the latest version of each key
        for &(latest_off, is_tombstone, ts) in newest_for_key.values() {
            if is_tombstone && ts + tombstone_grace_ms <= now_ms {
                to_remove.push(latest_off);
            }
        }

        let removed_count = to_remove.len();
        for off in to_remove {
            self.index.remove(&off);
        }

        // Compact sealed segments if any have no more live records
        self.compact()?;

        Ok(removed_count)
    }
}

impl StorageEngine for SegmentWalStore {
    fn append(&mut self, mut record: Record) -> Result<u64, AxonStorageError> {
        let offset = self.next_offset;
        record.offset = offset;

        // Check if active segment should roll
        let active_seg_size = self
            .segments
            .get(&self.active_base_offset)
            .map_or(0, |s| s.size());
        if active_seg_size >= self.max_segment_size {
            let new_seg = Segment::create(&self.dir, offset)?;
            self.active_base_offset = offset;
            self.segments.insert(offset, new_seg);
        }

        let seg = self.segments.get_mut(&self.active_base_offset).unwrap();
        let payload_len = record.payload.len() as u32;
        let file_pos = seg.append(&record)?;

        self.index
            .insert(offset, (self.active_base_offset, file_pos, payload_len));
        self.next_offset += 1;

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

        let active_seg_size = self
            .segments
            .get(&self.active_base_offset)
            .map_or(0, |s| s.size());
        if active_seg_size > 0 && active_seg_size + (batch_bytes as u64) > self.max_segment_size {
            let new_seg = Segment::create(&self.dir, self.next_offset)?;
            self.active_base_offset = self.next_offset;
            self.segments.insert(self.next_offset, new_seg);
        }

        let mut offsets = Vec::with_capacity(records.len());
        for r in &mut records {
            let offset = self.next_offset;
            r.offset = offset;
            offsets.push(offset);
            self.next_offset += 1;
        }

        let seg = self.segments.get_mut(&self.active_base_offset).unwrap();
        let file_positions = seg.append_batch(&records)?;

        for (record, file_pos) in records.iter().zip(file_positions) {
            self.index.insert(
                record.offset,
                (
                    self.active_base_offset,
                    file_pos,
                    record.payload.len() as u32,
                ),
            );
        }

        Ok(offsets)
    }

    fn read_at(&self, offset: u64) -> Result<Record, AxonStorageError> {
        let (base_offset, file_pos, payload_len) = self
            .index
            .get(&offset)
            .copied()
            .ok_or(AxonStorageError::NotFound(offset))?;

        let seg = self
            .segments
            .get(&base_offset)
            .ok_or(AxonStorageError::NotFound(offset))?;

        seg.read_record_with_len(file_pos, Some(payload_len))
    }

    fn read_range(&self, start_offset: u64, limit: usize) -> Result<Vec<Record>, AxonStorageError> {
        if limit == 0 {
            return Ok(Vec::new());
        }

        let mut results = Vec::with_capacity(limit.min(self.index.len()));
        let mut iter = self.index.range(start_offset..).take(limit).peekable();

        while let Some((&_off, &(base_offset, first_pos, first_len))) = iter.next() {
            let mut run_bytes = crate::segment::RECORD_HEADER_LEN + (first_len as usize);
            let mut run_count = 1usize;
            let mut expected_next_pos = first_pos + (run_bytes as u64);

            while let Some(&(&_next_off, &(next_base, next_pos, next_len))) = iter.peek() {
                let rec_bytes = crate::segment::RECORD_HEADER_LEN + (next_len as usize);
                // Coalesce contiguous records in the same segment up to 4 MB per pread batch
                if next_base == base_offset
                    && next_pos == expected_next_pos
                    && run_bytes + rec_bytes <= 4 * 1024 * 1024
                {
                    iter.next();
                    run_bytes += rec_bytes;
                    run_count += 1;
                    expected_next_pos += rec_bytes as u64;
                } else {
                    break;
                }
            }

            let seg = self
                .segments
                .get(&base_offset)
                .ok_or(AxonStorageError::NotFound(start_offset))?;

            if run_count == 1 {
                results.push(seg.read_record_with_len(first_pos, Some(first_len))?);
            } else {
                let batch = seg.read_contiguous_batch(first_pos, run_bytes, run_count)?;
                results.extend(batch);
            }
        }

        Ok(results)
    }

    fn trim_prefix(&mut self, up_to_offset: u64) -> Result<usize, AxonStorageError> {
        let prev_len = self.index.len();
        self.index = self.index.split_off(&up_to_offset);
        let count = prev_len - self.index.len();
        self.compact()?;
        Ok(count)
    }

    fn flush(&mut self) -> Result<(), AxonStorageError> {
        if let Some(seg) = self.segments.get_mut(&self.active_base_offset) {
            seg.flush()?;
        }
        Ok(())
    }

    fn first_offset(&self) -> Option<u64> {
        self.index.keys().next().copied()
    }

    fn next_offset(&self) -> u64 {
        self.next_offset
    }
}
