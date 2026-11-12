use axon_protocol::bytes::Bytes;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

use crate::{AxonStorageError, Record};

pub const WAL_MAGIC: u32 = 0x5741_4C31; // "WAL1"
pub const SUPERBLOCK_MAGIC: u32 = 0x5345_4731; // "SEG1"
pub const SUPERBLOCK_LEN: usize = 64;
pub const STORAGE_FORMAT_V1: u16 = 1;
pub const CURRENT_STORAGE_FORMAT: u16 = 1;
pub const RECORD_HEADER_LEN: usize = 28;
pub const SPARSE_INDEX_INTERVAL_BYTES: u64 = 4096;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SparseIndexEntry {
    pub offset: u64,
    pub file_pos: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SegmentSuperblock {
    pub magic: u32,
    pub format_version: u16,
    pub flags: u16,
    pub base_offset: u64,
    pub created_at_ms: u64,
}

impl SegmentSuperblock {
    pub fn new(base_offset: u64) -> Self {
        let created_at_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        Self {
            magic: SUPERBLOCK_MAGIC,
            format_version: CURRENT_STORAGE_FORMAT,
            flags: 0,
            base_offset,
            created_at_ms,
        }
    }

    pub fn serialize(&self) -> [u8; SUPERBLOCK_LEN] {
        let mut buf = [0u8; SUPERBLOCK_LEN];
        buf[0..4].copy_from_slice(&self.magic.to_be_bytes());
        buf[4..6].copy_from_slice(&self.format_version.to_be_bytes());
        buf[6..8].copy_from_slice(&self.flags.to_be_bytes());
        buf[8..16].copy_from_slice(&self.base_offset.to_be_bytes());
        buf[16..24].copy_from_slice(&self.created_at_ms.to_be_bytes());
        buf
    }

    pub fn deserialize(buf: &[u8]) -> Option<Self> {
        if buf.len() < SUPERBLOCK_LEN {
            return None;
        }
        let magic = u32::from_be_bytes(buf[0..4].try_into().ok()?);
        if magic != SUPERBLOCK_MAGIC {
            return None;
        }
        let format_version = u16::from_be_bytes(buf[4..6].try_into().ok()?);
        let flags = u16::from_be_bytes(buf[6..8].try_into().ok()?);
        let base_offset = u64::from_be_bytes(buf[8..16].try_into().ok()?);
        let created_at_ms = u64::from_be_bytes(buf[16..24].try_into().ok()?);

        Some(Self {
            magic,
            format_version,
            flags,
            base_offset,
            created_at_ms,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C, align(32))]
pub struct RecordIndexEntry {
    pub offset: u64,
    pub file_pos: u64,
    pub timestamp: u64,
    pub payload_len: u32,
    _pad: u32,
}

impl RecordIndexEntry {
    pub fn new(offset: u64, file_pos: u64, payload_len: u32, timestamp: u64) -> Self {
        Self {
            offset,
            file_pos,
            timestamp,
            payload_len,
            _pad: 0,
        }
    }
}

#[derive(Debug)]
pub struct Segment {
    path: PathBuf,
    base_offset: u64,
    file: File,
    size: u64,
    data_start_pos: u64,
    sparse_index: Vec<SparseIndexEntry>,
    bytes_since_index: u64,
    first_record_offset: Option<u64>,
    max_offset: Option<u64>,
    record_count: usize,
    needs_sync: AtomicBool,
}

impl Segment {
    pub fn create(dir: &Path, base_offset: u64) -> Result<Self, AxonStorageError> {
        let filename = format!("{:020}.seg", base_offset);
        let path = dir.join(filename);
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)?;

        let mut size = file.metadata()?.len();
        let mut needs_sync = false;
        if size == 0 {
            let sb = SegmentSuperblock::new(base_offset);
            file.write_all(&sb.serialize())?;
            file.flush()?;
            size = SUPERBLOCK_LEN as u64;
            needs_sync = true;
        }

        Ok(Self {
            path,
            base_offset,
            file,
            size,
            data_start_pos: SUPERBLOCK_LEN as u64,
            sparse_index: Vec::new(),
            bytes_since_index: 0,
            first_record_offset: None,
            max_offset: None,
            record_count: 0,
            needs_sync: AtomicBool::new(needs_sync),
        })
    }

    pub fn open(path: PathBuf, base_offset: u64) -> Result<Self, AxonStorageError> {
        let file = OpenOptions::new().read(true).write(true).open(&path)?;
        let size = file.metadata()?.len();

        Ok(Self {
            path,
            base_offset,
            file,
            size,
            data_start_pos: SUPERBLOCK_LEN as u64,
            sparse_index: Vec::new(),
            bytes_since_index: 0,
            first_record_offset: None,
            max_offset: None,
            record_count: 0,
            needs_sync: AtomicBool::new(false),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn base_offset(&self) -> u64 {
        self.base_offset
    }

    pub fn size(&self) -> u64 {
        self.size
    }

    pub fn first_record_offset(&self) -> Option<u64> {
        self.first_record_offset
    }

    pub fn max_offset(&self) -> Option<u64> {
        self.max_offset
    }

    pub fn record_count(&self) -> usize {
        self.record_count
    }

    pub fn sparse_index(&self) -> &[SparseIndexEntry] {
        &self.sparse_index
    }

    #[inline]
    fn record_sparse_entry(&mut self, offset: u64, file_pos: u64, record_bytes: u64) {
        if self.sparse_index.is_empty() || self.bytes_since_index >= SPARSE_INDEX_INTERVAL_BYTES {
            self.sparse_index
                .push(SparseIndexEntry { offset, file_pos });
            self.bytes_since_index = record_bytes;
        } else {
            self.bytes_since_index += record_bytes;
        }
        if self.first_record_offset.is_none() {
            self.first_record_offset = Some(offset);
        }
        self.max_offset = Some(self.max_offset.map_or(offset, |m| m.max(offset)));
        self.record_count += 1;
    }

    #[inline]
    fn sparse_floor_pos(&self, target_offset: u64) -> u64 {
        let idx = self
            .sparse_index
            .partition_point(|e| e.offset <= target_offset);
        if idx == 0 {
            self.sparse_index
                .first()
                .map_or(self.data_start_pos, |e| e.file_pos)
        } else {
            self.sparse_index[idx - 1].file_pos
        }
    }

    /// Reads up to `max_bytes` starting at `start_pos` in a single positional `pread` syscall.
    pub fn read_raw_slice(
        &self,
        start_pos: u64,
        max_bytes: usize,
    ) -> Result<Bytes, AxonStorageError> {
        if start_pos >= self.size || max_bytes == 0 {
            return Ok(Bytes::new());
        }
        let available = (self.size - start_pos) as usize;
        let to_read = available.min(max_bytes);
        let mut raw = vec![0u8; to_read];

        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt;
            self.file.read_exact_at(&mut raw, start_pos)?;
        }

        #[cfg(not(unix))]
        {
            let mut file = &self.file;
            file.seek(SeekFrom::Start(start_pos))?;
            file.read_exact(&mut raw)?;
        }

        Ok(Bytes::from(raw))
    }

    /// Appends a record to the segment and returns the file position where it starts.
    pub fn append(&mut self, record: &Record) -> Result<u64, AxonStorageError> {
        let pos = self.size;
        let payload_len = record.payload.len() as u32;

        let mut header = [0u8; RECORD_HEADER_LEN];
        header[0..4].copy_from_slice(&WAL_MAGIC.to_be_bytes());
        header[4..12].copy_from_slice(&record.offset.to_be_bytes());
        header[12..20].copy_from_slice(&record.timestamp.to_be_bytes());
        header[20..24].copy_from_slice(&payload_len.to_be_bytes());

        // CRC32 over header[4..24] (offset, timestamp, payload_len) + payload
        let mut hasher = webergency_stack_core::codec::crc32::Hasher::new();
        hasher.update(&header[4..24]);
        hasher.update(&record.payload);
        let crc = hasher.finalize();

        header[24..28].copy_from_slice(&crc.to_be_bytes());

        let total_len = RECORD_HEADER_LEN + record.payload.len();

        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt;
            // Coalesce header + payload into a single pwrite syscall
            if total_len <= 4096 {
                let mut stack_buf = [0u8; 4096];
                stack_buf[..RECORD_HEADER_LEN].copy_from_slice(&header);
                stack_buf[RECORD_HEADER_LEN..total_len].copy_from_slice(&record.payload);
                self.file.write_all_at(&stack_buf[..total_len], pos)?;
            } else {
                let mut combined = Vec::with_capacity(total_len);
                combined.extend_from_slice(&header);
                combined.extend_from_slice(&record.payload);
                self.file.write_all_at(&combined, pos)?;
            }
        }

        #[cfg(not(unix))]
        {
            self.file.seek(SeekFrom::Start(pos))?;
            self.file.write_all(&header)?;
            self.file.write_all(&record.payload)?;
            self.file.flush()?;
        }

        let record_bytes = total_len as u64;
        self.size += record_bytes;
        self.record_sparse_entry(record.offset, pos, record_bytes);
        self.needs_sync.store(true, Ordering::Release);

        Ok(pos)
    }

    /// Appends a batch of records to the segment contiguously using a single write syscall.
    pub fn append_batch(&mut self, records: &[Record]) -> Result<Vec<u64>, AxonStorageError> {
        if records.is_empty() {
            return Ok(Vec::new());
        }

        let mut positions = Vec::with_capacity(records.len());
        let total_bytes: usize = records
            .iter()
            .map(|r| RECORD_HEADER_LEN + r.payload.len())
            .sum();

        let mut buf = Vec::with_capacity(total_bytes);
        let start_pos = self.size;
        let mut curr_pos = start_pos;

        for record in records {
            positions.push(curr_pos);
            let payload_len = record.payload.len() as u32;

            let mut header = [0u8; RECORD_HEADER_LEN];
            header[0..4].copy_from_slice(&WAL_MAGIC.to_be_bytes());
            header[4..12].copy_from_slice(&record.offset.to_be_bytes());
            header[12..20].copy_from_slice(&record.timestamp.to_be_bytes());
            header[20..24].copy_from_slice(&payload_len.to_be_bytes());

            let mut hasher = webergency_stack_core::codec::crc32::Hasher::new();
            hasher.update(&header[4..24]);
            hasher.update(&record.payload);
            let crc = hasher.finalize();
            header[24..28].copy_from_slice(&crc.to_be_bytes());

            buf.extend_from_slice(&header);
            buf.extend_from_slice(&record.payload);

            curr_pos += (RECORD_HEADER_LEN + record.payload.len()) as u64;
        }

        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt;
            self.file.write_all_at(&buf, start_pos)?;
        }

        #[cfg(not(unix))]
        {
            self.file.seek(SeekFrom::Start(start_pos))?;
            self.file.write_all(&buf)?;
            self.file.flush()?;
        }

        self.size = curr_pos;
        for (record, &file_pos) in records.iter().zip(&positions) {
            let rec_bytes = (RECORD_HEADER_LEN + record.payload.len()) as u64;
            self.record_sparse_entry(record.offset, file_pos, rec_bytes);
        }
        self.needs_sync.store(true, Ordering::Release);

        Ok(positions)
    }

    /// Point lookup via sparse offset index + single `pread` window (`<= 4 KiB` header scan).
    pub fn read_at_sparse(&self, target_offset: u64) -> Result<Record, AxonStorageError> {
        let Some(first_off) = self.first_record_offset else {
            return Err(AxonStorageError::NotFound(target_offset));
        };
        let Some(max_off) = self.max_offset else {
            return Err(AxonStorageError::NotFound(target_offset));
        };
        if target_offset < first_off || target_offset > max_off {
            return Err(AxonStorageError::NotFound(target_offset));
        }

        let mut window_pos = self.sparse_floor_pos(target_offset);
        let window_len = 65536usize;
        let mut shared = self.read_raw_slice(window_pos, window_len)?;
        let mut cursor = 0usize;

        loop {
            if cursor + RECORD_HEADER_LEN > shared.len() {
                if window_pos + (cursor as u64) >= self.size {
                    return Err(AxonStorageError::NotFound(target_offset));
                }
                window_pos += cursor as u64;
                shared = self.read_raw_slice(window_pos, window_len)?;
                cursor = 0;
                if shared.len() < RECORD_HEADER_LEN {
                    return Err(AxonStorageError::NotFound(target_offset));
                }
            }

            let header = &shared[cursor..cursor + RECORD_HEADER_LEN];
            let magic = u32::from_be_bytes([header[0], header[1], header[2], header[3]]);
            if magic != WAL_MAGIC {
                return Err(AxonStorageError::CorruptRecord {
                    offset: target_offset,
                    reason: format!("Invalid WAL magic 0x{:08X}", magic),
                });
            }

            let rec_offset = u64::from_be_bytes(header[4..12].try_into().unwrap());
            if rec_offset > target_offset {
                return Err(AxonStorageError::NotFound(target_offset));
            }

            let timestamp = u64::from_be_bytes(header[12..20].try_into().unwrap());
            let payload_len = u32::from_be_bytes(header[20..24].try_into().unwrap()) as usize;
            let expected_crc = u32::from_be_bytes(header[24..28].try_into().unwrap());
            let rec_total = RECORD_HEADER_LEN + payload_len;

            if rec_offset < target_offset {
                if cursor + rec_total <= shared.len() {
                    cursor += rec_total;
                    continue;
                }
                window_pos += (cursor + rec_total) as u64;
                if window_pos >= self.size {
                    return Err(AxonStorageError::NotFound(target_offset));
                }
                shared = self.read_raw_slice(window_pos, window_len)?;
                cursor = 0;
                continue;
            }

            // Found target_offset
            if cursor + rec_total > shared.len() {
                let abs_pos = window_pos + (cursor as u64);
                if abs_pos + (rec_total as u64) > self.size {
                    return Err(AxonStorageError::CorruptRecord {
                        offset: rec_offset,
                        reason: "Truncated record payload".to_string(),
                    });
                }
                shared = self.read_raw_slice(abs_pos, rec_total)?;
                cursor = 0;
            }

            let header_check = &shared[cursor + 4..cursor + 24];
            let payload_start = cursor + RECORD_HEADER_LEN;
            let payload_end = cursor + rec_total;
            let payload_slice = &shared[payload_start..payload_end];

            let mut hasher = webergency_stack_core::codec::crc32::Hasher::new();
            hasher.update(header_check);
            hasher.update(payload_slice);
            let computed_crc = hasher.finalize();

            if expected_crc != computed_crc {
                return Err(AxonStorageError::CorruptRecord {
                    offset: rec_offset,
                    reason: format!(
                        "CRC mismatch: expected 0x{:08X}, computed 0x{:08X}",
                        expected_crc, computed_crc
                    ),
                });
            }

            return Ok(Record {
                offset: rec_offset,
                timestamp,
                payload: shared.slice(payload_start..payload_end),
            });
        }
    }

    /// Range scan via sparse offset index + contiguous `pread` window returning zero-copy `Bytes` slices.
    pub fn read_range_sparse(
        &self,
        start_offset: u64,
        limit: usize,
    ) -> Result<Vec<Record>, AxonStorageError> {
        if limit == 0 || self.record_count == 0 {
            return Ok(Vec::new());
        }
        let Some(max_off) = self.max_offset else {
            return Ok(Vec::new());
        };
        if start_offset > max_off {
            return Ok(Vec::new());
        }

        let mut window_pos = self.sparse_floor_pos(start_offset);
        let window_len = limit.saturating_mul(1280).clamp(65536, 4 * 1024 * 1024);
        let mut shared = self.read_raw_slice(window_pos, window_len)?;
        let mut cursor = 0usize;
        let mut out = Vec::with_capacity(limit.min(self.record_count));

        while out.len() < limit {
            if cursor + RECORD_HEADER_LEN > shared.len() {
                if window_pos + (cursor as u64) >= self.size {
                    break;
                }
                window_pos += cursor as u64;
                shared = self.read_raw_slice(window_pos, window_len)?;
                cursor = 0;
                if shared.len() < RECORD_HEADER_LEN {
                    break;
                }
            }

            let header = &shared[cursor..cursor + RECORD_HEADER_LEN];
            let magic = u32::from_be_bytes([header[0], header[1], header[2], header[3]]);
            if magic != WAL_MAGIC {
                return Err(AxonStorageError::CorruptRecord {
                    offset: 0,
                    reason: format!("Invalid WAL magic 0x{:08X}", magic),
                });
            }

            let rec_offset = u64::from_be_bytes(header[4..12].try_into().unwrap());
            let timestamp = u64::from_be_bytes(header[12..20].try_into().unwrap());
            let payload_len = u32::from_be_bytes(header[20..24].try_into().unwrap()) as usize;
            let rec_total = RECORD_HEADER_LEN + payload_len;

            if rec_offset < start_offset {
                if cursor + rec_total <= shared.len() {
                    cursor += rec_total;
                    continue;
                }
                window_pos += (cursor + rec_total) as u64;
                if window_pos >= self.size {
                    break;
                }
                shared = self.read_raw_slice(window_pos, window_len)?;
                cursor = 0;
                continue;
            }

            if cursor + rec_total > shared.len() {
                let abs_pos = window_pos + (cursor as u64);
                if abs_pos + (rec_total as u64) > self.size {
                    return Err(AxonStorageError::CorruptRecord {
                        offset: rec_offset,
                        reason: "Truncated record in range read".to_string(),
                    });
                }
                window_pos = abs_pos;
                shared = self.read_raw_slice(window_pos, window_len.max(rec_total))?;
                cursor = 0;
            }

            let payload_start = cursor + RECORD_HEADER_LEN;
            let payload_end = cursor + rec_total;
            out.push(Record {
                offset: rec_offset,
                timestamp,
                payload: shared.slice(payload_start..payload_end),
            });
            cursor = payload_end;
        }

        Ok(out)
    }

    /// Counts records in `[start_inclusive, end_exclusive)` within this segment using header scanning.
    pub fn count_records_in_range(
        &self,
        start_inclusive: u64,
        end_exclusive: u64,
    ) -> Result<usize, AxonStorageError> {
        if start_inclusive >= end_exclusive || self.record_count == 0 {
            return Ok(0);
        }
        let Some(first_off) = self.first_record_offset else {
            return Ok(0);
        };
        let Some(max_off) = self.max_offset else {
            return Ok(0);
        };
        if end_exclusive <= first_off || start_inclusive > max_off {
            return Ok(0);
        }

        let mut window_pos = self.sparse_floor_pos(start_inclusive);
        let window_len = 262_144usize;
        let mut shared = self.read_raw_slice(window_pos, window_len)?;
        let mut cursor = 0usize;
        let mut count = 0usize;

        loop {
            if cursor + RECORD_HEADER_LEN > shared.len() {
                if window_pos + (cursor as u64) >= self.size {
                    break;
                }
                window_pos += cursor as u64;
                shared = self.read_raw_slice(window_pos, window_len)?;
                cursor = 0;
                if shared.len() < RECORD_HEADER_LEN {
                    break;
                }
            }

            let header = &shared[cursor..cursor + RECORD_HEADER_LEN];
            let magic = u32::from_be_bytes([header[0], header[1], header[2], header[3]]);
            if magic != WAL_MAGIC {
                return Err(AxonStorageError::CorruptRecord {
                    offset: 0,
                    reason: format!("Invalid WAL magic 0x{:08X}", magic),
                });
            }

            let rec_offset = u64::from_be_bytes(header[4..12].try_into().unwrap());
            if rec_offset >= end_exclusive {
                break;
            }
            if rec_offset >= start_inclusive {
                count += 1;
            }

            let payload_len = u32::from_be_bytes(header[20..24].try_into().unwrap()) as usize;
            let rec_total = RECORD_HEADER_LEN + payload_len;
            if cursor + rec_total <= shared.len() {
                cursor += rec_total;
            } else {
                window_pos += (cursor + rec_total) as u64;
                if window_pos >= self.size {
                    break;
                }
                shared = self.read_raw_slice(window_pos, window_len)?;
                cursor = 0;
            }
        }

        Ok(count)
    }

    /// Reads all records in this segment with `offset >= min_offset` (verifying CRC32) for compaction.
    pub fn read_all_live(&self, min_offset: u64) -> Result<Vec<Record>, AxonStorageError> {
        if self.record_count == 0 || self.max_offset.is_none_or(|m| min_offset > m) {
            return Ok(Vec::new());
        }

        let mut window_pos = self.sparse_floor_pos(min_offset);
        let window_len = 4 * 1024 * 1024usize;
        let mut shared = self.read_raw_slice(window_pos, window_len)?;
        let mut cursor = 0usize;
        let mut out = Vec::with_capacity(self.record_count);

        loop {
            if cursor + RECORD_HEADER_LEN > shared.len() {
                if window_pos + (cursor as u64) >= self.size {
                    break;
                }
                window_pos += cursor as u64;
                shared = self.read_raw_slice(window_pos, window_len)?;
                cursor = 0;
                if shared.len() < RECORD_HEADER_LEN {
                    break;
                }
            }

            let header = &shared[cursor..cursor + RECORD_HEADER_LEN];
            let magic = u32::from_be_bytes([header[0], header[1], header[2], header[3]]);
            if magic != WAL_MAGIC {
                return Err(AxonStorageError::CorruptRecord {
                    offset: 0,
                    reason: format!("Invalid WAL magic 0x{:08X}", magic),
                });
            }

            let rec_offset = u64::from_be_bytes(header[4..12].try_into().unwrap());
            let timestamp = u64::from_be_bytes(header[12..20].try_into().unwrap());
            let payload_len = u32::from_be_bytes(header[20..24].try_into().unwrap()) as usize;
            let expected_crc = u32::from_be_bytes(header[24..28].try_into().unwrap());
            let rec_total = RECORD_HEADER_LEN + payload_len;

            if cursor + rec_total > shared.len() {
                let abs_pos = window_pos + (cursor as u64);
                if abs_pos + (rec_total as u64) > self.size {
                    return Err(AxonStorageError::CorruptRecord {
                        offset: rec_offset,
                        reason: "Truncated record during compaction scan".to_string(),
                    });
                }
                window_pos = abs_pos;
                shared = self.read_raw_slice(window_pos, window_len.max(rec_total))?;
                cursor = 0;
            }

            let header_check = &shared[cursor + 4..cursor + 24];
            let payload_start = cursor + RECORD_HEADER_LEN;
            let payload_end = cursor + rec_total;
            let payload_slice = &shared[payload_start..payload_end];

            let mut hasher = webergency_stack_core::codec::crc32::Hasher::new();
            hasher.update(header_check);
            hasher.update(payload_slice);
            let computed_crc = hasher.finalize();

            if expected_crc != computed_crc {
                return Err(AxonStorageError::CorruptRecord {
                    offset: rec_offset,
                    reason: format!(
                        "CRC mismatch: expected 0x{:08X}, computed 0x{:08X}",
                        expected_crc, computed_crc
                    ),
                });
            }

            if rec_offset >= min_offset {
                out.push(Record {
                    offset: rec_offset,
                    timestamp,
                    payload: shared.slice(payload_start..payload_end),
                });
            }
            cursor = payload_end;
        }

        Ok(out)
    }

    /// Reads a record from the specified file position.
    pub fn read_record(&self, pos: u64) -> Result<Record, AxonStorageError> {
        self.read_record_with_len(pos, None)
    }

    /// Reads a record using an optional known payload length hint to coalesce header + payload
    /// into a single positional `pread` syscall.
    pub fn read_record_with_len(
        &self,
        pos: u64,
        payload_len_hint: Option<u32>,
    ) -> Result<Record, AxonStorageError> {
        #[cfg(unix)]
        if let Some(hint_len) = payload_len_hint {
            use std::os::unix::fs::FileExt;
            let payload_len = hint_len as usize;
            let total_len = RECORD_HEADER_LEN + payload_len;
            let mut combined = vec![0u8; total_len];
            self.file.read_exact_at(&mut combined, pos)?;

            let header = &combined[..RECORD_HEADER_LEN];
            let magic = u32::from_be_bytes([header[0], header[1], header[2], header[3]]);
            if magic != WAL_MAGIC {
                return Err(AxonStorageError::CorruptRecord {
                    offset: 0,
                    reason: format!("Invalid WAL magic 0x{:08X}", magic),
                });
            }

            let offset = u64::from_be_bytes(header[4..12].try_into().unwrap());
            let timestamp = u64::from_be_bytes(header[12..20].try_into().unwrap());
            let actual_len = u32::from_be_bytes(header[20..24].try_into().unwrap()) as usize;
            let expected_crc = u32::from_be_bytes(header[24..28].try_into().unwrap());

            if actual_len == payload_len {
                let payload_slice = &combined[RECORD_HEADER_LEN..];
                let mut hasher = webergency_stack_core::codec::crc32::Hasher::new();
                hasher.update(&header[4..24]);
                hasher.update(payload_slice);
                let computed_crc = hasher.finalize();

                if expected_crc != computed_crc {
                    return Err(AxonStorageError::CorruptRecord {
                        offset,
                        reason: format!(
                            "CRC mismatch: expected 0x{:08X}, computed 0x{:08X}",
                            expected_crc, computed_crc
                        ),
                    });
                }

                let payload = Bytes::from(combined).slice(RECORD_HEADER_LEN..);
                return Ok(Record {
                    offset,
                    timestamp,
                    payload,
                });
            }
        }

        let mut header = [0u8; RECORD_HEADER_LEN];

        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt;
            self.file.read_exact_at(&mut header, pos)?;
        }

        #[cfg(not(unix))]
        {
            let mut file = &self.file;
            file.seek(SeekFrom::Start(pos))?;
            file.read_exact(&mut header)?;
        }

        let magic = u32::from_be_bytes([header[0], header[1], header[2], header[3]]);
        if magic != WAL_MAGIC {
            return Err(AxonStorageError::CorruptRecord {
                offset: 0,
                reason: format!("Invalid WAL magic 0x{:08X}", magic),
            });
        }

        let offset = u64::from_be_bytes(header[4..12].try_into().unwrap());
        let timestamp = u64::from_be_bytes(header[12..20].try_into().unwrap());
        let payload_len = u32::from_be_bytes(header[20..24].try_into().unwrap()) as usize;
        let expected_crc = u32::from_be_bytes(header[24..28].try_into().unwrap());

        let mut payload_buf = vec![0u8; payload_len];

        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt;
            self.file
                .read_exact_at(&mut payload_buf, pos + RECORD_HEADER_LEN as u64)?;
        }

        #[cfg(not(unix))]
        {
            let mut file = &self.file;
            file.read_exact(&mut payload_buf)?;
        }

        let mut hasher = webergency_stack_core::codec::crc32::Hasher::new();
        hasher.update(&header[4..24]);
        hasher.update(&payload_buf);
        let computed_crc = hasher.finalize();

        if expected_crc != computed_crc {
            return Err(AxonStorageError::CorruptRecord {
                offset,
                reason: format!(
                    "CRC mismatch: expected 0x{:08X}, computed 0x{:08X}",
                    expected_crc, computed_crc
                ),
            });
        }

        Ok(Record {
            offset,
            timestamp,
            payload: Bytes::from(payload_buf),
        })
    }

    /// Reads a contiguous span of `expected_count` records starting at `start_pos` spanning `total_bytes`
    /// in a single positional `pread` (`read_exact_at`) syscall and zero-copy slices payloads from a shared `Bytes` buffer.
    pub fn read_contiguous_batch(
        &self,
        start_pos: u64,
        total_bytes: usize,
        expected_count: usize,
    ) -> Result<Vec<Record>, AxonStorageError> {
        let shared_bytes = self.read_raw_slice(start_pos, total_bytes)?;
        if shared_bytes.len() < total_bytes {
            return Err(AxonStorageError::CorruptRecord {
                offset: 0,
                reason: "Truncated contiguous batch read".to_string(),
            });
        }

        let mut records = Vec::with_capacity(expected_count);
        let mut cursor = 0usize;

        while cursor + RECORD_HEADER_LEN <= total_bytes && records.len() < expected_count {
            let header = &shared_bytes[cursor..cursor + RECORD_HEADER_LEN];
            let magic = u32::from_be_bytes([header[0], header[1], header[2], header[3]]);
            if magic != WAL_MAGIC {
                return Err(AxonStorageError::CorruptRecord {
                    offset: 0,
                    reason: format!("Invalid WAL magic 0x{:08X}", magic),
                });
            }

            let offset = u64::from_be_bytes(header[4..12].try_into().unwrap());
            let timestamp = u64::from_be_bytes(header[12..20].try_into().unwrap());
            let payload_len = u32::from_be_bytes(header[20..24].try_into().unwrap()) as usize;
            let expected_crc = u32::from_be_bytes(header[24..28].try_into().unwrap());

            let payload_start = cursor + RECORD_HEADER_LEN;
            let payload_end = payload_start + payload_len;
            if payload_end > total_bytes {
                return Err(AxonStorageError::CorruptRecord {
                    offset,
                    reason: "Truncated contiguous batch record".to_string(),
                });
            }

            let payload_slice = &shared_bytes[payload_start..payload_end];
            let mut hasher = webergency_stack_core::codec::crc32::Hasher::new();
            hasher.update(&header[4..24]);
            hasher.update(payload_slice);
            let computed_crc = hasher.finalize();

            if expected_crc != computed_crc {
                return Err(AxonStorageError::CorruptRecord {
                    offset,
                    reason: format!(
                        "CRC mismatch: expected 0x{:08X}, computed 0x{:08X}",
                        expected_crc, computed_crc
                    ),
                });
            }

            records.push(Record {
                offset,
                timestamp,
                payload: shared_bytes.slice(payload_start..payload_end),
            });

            cursor = payload_end;
        }

        Ok(records)
    }

    /// Recovers segment metadata and builds the sparse `4 KiB` offset index without allocating per-record entries.
    /// Truncates incomplete or torn records at EOF while rejecting inner-record corruption.
    pub fn recover_sparse(&mut self) -> Result<(), AxonStorageError> {
        self.recover_internal(None)?;
        Ok(())
    }

    /// Scans the segment file from beginning to end, recovering valid records and populating the sparse index.
    /// If a torn write is found at EOF, truncates the file back to the last valid record.
    pub fn recover(&mut self) -> Result<Vec<RecordIndexEntry>, AxonStorageError> {
        let mut entries = Vec::new();
        self.recover_internal(Some(&mut entries))?;
        Ok(entries)
    }

    fn recover_internal(
        &mut self,
        mut dense_out: Option<&mut Vec<RecordIndexEntry>>,
    ) -> Result<(), AxonStorageError> {
        self.sparse_index.clear();
        self.bytes_since_index = 0;
        self.first_record_offset = None;
        self.max_offset = None;
        self.record_count = 0;

        let total_len = self.file.metadata()?.len();
        let mut pos = 0u64;

        if total_len >= 4 {
            let mut magic_buf = [0u8; 4];
            self.file.seek(SeekFrom::Start(0))?;
            self.file.read_exact(&mut magic_buf)?;
            let first_magic = u32::from_be_bytes(magic_buf);
            if first_magic == SUPERBLOCK_MAGIC {
                if total_len < SUPERBLOCK_LEN as u64 {
                    self.file.set_len(0)?;
                    self.size = 0;
                    self.data_start_pos = 0;
                    return Ok(());
                }
                let mut sb_buf = [0u8; SUPERBLOCK_LEN];
                self.file.seek(SeekFrom::Start(0))?;
                self.file.read_exact(&mut sb_buf)?;
                let sb = SegmentSuperblock::deserialize(&sb_buf).ok_or_else(|| {
                    AxonStorageError::CorruptRecord {
                        offset: self.base_offset,
                        reason: "Invalid segment superblock".to_string(),
                    }
                })?;
                if sb.format_version > CURRENT_STORAGE_FORMAT {
                    return Err(AxonStorageError::IncompatibleStorageVersion {
                        expected: CURRENT_STORAGE_FORMAT,
                        found: sb.format_version,
                    });
                }
                pos = SUPERBLOCK_LEN as u64;
            } else if first_magic == WAL_MAGIC {
                pos = 0;
            }
        }

        self.data_start_pos = pos;
        self.size = total_len;

        let chunk_cap = 262_144usize;
        let mut window_pos = pos;
        let mut buf = self.read_raw_slice(window_pos, chunk_cap)?;
        let mut cursor = 0usize;

        while pos < total_len {
            let bytes_remaining = total_len - pos;
            if bytes_remaining < RECORD_HEADER_LEN as u64 {
                self.file.set_len(pos)?;
                self.size = pos;
                break;
            }

            if cursor + RECORD_HEADER_LEN > buf.len() {
                window_pos = pos;
                buf = self.read_raw_slice(window_pos, chunk_cap)?;
                cursor = 0;
                if buf.len() < RECORD_HEADER_LEN {
                    self.file.set_len(pos)?;
                    self.size = pos;
                    break;
                }
            }

            let header = &buf[cursor..cursor + RECORD_HEADER_LEN];
            let magic = u32::from_be_bytes([header[0], header[1], header[2], header[3]]);
            if magic != WAL_MAGIC {
                if header == [0u8; RECORD_HEADER_LEN] {
                    self.file.set_len(pos)?;
                    self.size = pos;
                    break;
                }
                return Err(AxonStorageError::CorruptRecord {
                    offset: 0,
                    reason: format!("Invalid WAL magic 0x{:08X} at pos {}", magic, pos),
                });
            }

            let offset = u64::from_be_bytes(header[4..12].try_into().unwrap());
            let timestamp = u64::from_be_bytes(header[12..20].try_into().unwrap());
            let payload_len = u32::from_be_bytes(header[20..24].try_into().unwrap()) as usize;
            let expected_crc = u32::from_be_bytes(header[24..28].try_into().unwrap());

            let record_total_len = RECORD_HEADER_LEN as u64 + payload_len as u64;
            if pos + record_total_len > total_len {
                self.file.set_len(pos)?;
                self.size = pos;
                break;
            }

            let rec_total = RECORD_HEADER_LEN + payload_len;
            if cursor + rec_total > buf.len() {
                window_pos = pos;
                buf = self.read_raw_slice(window_pos, chunk_cap.max(rec_total))?;
                cursor = 0;
                if buf.len() < rec_total {
                    self.file.set_len(pos)?;
                    self.size = pos;
                    break;
                }
            }

            let header_check = &buf[cursor + 4..cursor + 24];
            let payload_slice = &buf[cursor + RECORD_HEADER_LEN..cursor + rec_total];

            let mut hasher = webergency_stack_core::codec::crc32::Hasher::new();
            hasher.update(header_check);
            hasher.update(payload_slice);
            let computed_crc = hasher.finalize();

            if expected_crc != computed_crc {
                if pos + record_total_len == total_len {
                    self.file.set_len(pos)?;
                    self.size = pos;
                    break;
                } else {
                    return Err(AxonStorageError::CorruptRecord {
                        offset,
                        reason: format!(
                            "Corrupt payload checksum at pos {}: expected 0x{:08X}, computed 0x{:08X}",
                            pos, expected_crc, computed_crc
                        ),
                    });
                }
            }

            self.record_sparse_entry(offset, pos, record_total_len);
            if let Some(ref mut out) = dense_out {
                out.push(RecordIndexEntry::new(
                    offset,
                    pos,
                    payload_len as u32,
                    timestamp,
                ));
            }

            pos += record_total_len;
            cursor += rec_total;
        }

        self.size = self.file.metadata()?.len();
        self.file.seek(SeekFrom::End(0))?;
        self.needs_sync.store(false, Ordering::Release);
        Ok(())
    }

    /// Flushes OS write buffers without forcing an `fsync` (`sync_data`).
    pub fn write_only_flush(&mut self) -> Result<(), AxonStorageError> {
        self.file.flush()?;
        Ok(())
    }

    /// Forces `sync_data()` (`F_FULLFSYNC` / `fdatasync`) if this segment has unsynced writes.
    pub fn sync(&self) -> Result<(), AxonStorageError> {
        if self.needs_sync.swap(false, Ordering::AcqRel)
            && let Err(e) = self.file.sync_data()
        {
            self.needs_sync.store(true, Ordering::Release);
            return Err(AxonStorageError::from(e));
        }
        Ok(())
    }

    pub fn flush(&mut self) -> Result<(), AxonStorageError> {
        self.file.flush()?;
        self.file.sync_data()?;
        self.needs_sync.store(false, Ordering::Release);
        Ok(())
    }
}
