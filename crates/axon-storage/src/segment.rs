use bytes::Bytes;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::{AxonStorageError, Record};

pub const WAL_MAGIC: u32 = 0x5741_4C31; // "WAL1"
pub const RECORD_HEADER_LEN: usize = 28;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordIndexEntry {
    pub offset: u64,
    pub file_pos: u64,
    pub payload_len: u32,
    pub timestamp: u64,
}

#[derive(Debug)]
pub struct Segment {
    path: PathBuf,
    base_offset: u64,
    file: File,
    size: u64,
}

impl Segment {
    pub fn create(dir: &Path, base_offset: u64) -> Result<Self, AxonStorageError> {
        let filename = format!("{:020}.seg", base_offset);
        let path = dir.join(filename);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)?;

        let size = file.metadata()?.len();

        Ok(Self {
            path,
            base_offset,
            file,
            size,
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

    /// Appends a record to the segment and returns the file position where it starts.
    pub fn append(&mut self, record: &Record) -> Result<u64, AxonStorageError> {
        let pos = self.file.seek(SeekFrom::End(0))?;
        let payload_len = record.payload.len() as u32;

        let mut header = [0u8; RECORD_HEADER_LEN];
        header[0..4].copy_from_slice(&WAL_MAGIC.to_be_bytes());
        header[4..12].copy_from_slice(&record.offset.to_be_bytes());
        header[12..20].copy_from_slice(&record.timestamp.to_be_bytes());
        header[20..24].copy_from_slice(&payload_len.to_be_bytes());

        // CRC32 over header[4..24] (offset, timestamp, payload_len) + payload
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&header[4..24]);
        hasher.update(&record.payload);
        let crc = hasher.finalize();

        header[24..28].copy_from_slice(&crc.to_be_bytes());

        self.file.write_all(&header)?;
        self.file.write_all(&record.payload)?;
        self.file.flush()?;

        let written = (RECORD_HEADER_LEN + record.payload.len()) as u64;
        self.size += written;

        Ok(pos)
    }

    /// Reads a record from the specified file position.
    pub fn read_record(&self, pos: u64) -> Result<Record, AxonStorageError> {
        let mut file = &self.file;
        file.seek(SeekFrom::Start(pos))?;

        let mut header = [0u8; RECORD_HEADER_LEN];
        file.read_exact(&mut header)?;

        let magic = u32::from_be_bytes([header[0], header[1], header[2], header[3]]);
        if magic != WAL_MAGIC {
            return Err(AxonStorageError::CorruptRecord {
                offset: 0,
                reason: format!("Invalid WAL magic 0x{:08X}", magic),
            });
        }

        let offset = u64::from_be_bytes([
            header[4], header[5], header[6], header[7], header[8], header[9], header[10],
            header[11],
        ]);
        let timestamp = u64::from_be_bytes([
            header[12], header[13], header[14], header[15], header[16], header[17], header[18],
            header[19],
        ]);
        let payload_len =
            u32::from_be_bytes([header[20], header[21], header[22], header[23]]) as usize;
        let expected_crc = u32::from_be_bytes([header[24], header[25], header[26], header[27]]);

        let mut payload_buf = vec![0u8; payload_len];
        file.read_exact(&mut payload_buf)?;

        let mut hasher = crc32fast::Hasher::new();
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

    /// Scans the segment file from beginning to end, recovering valid records.
    /// If a torn write is found at EOF, truncates the file back to the last valid record.
    pub fn recover(&mut self) -> Result<Vec<RecordIndexEntry>, AxonStorageError> {
        let mut entries = Vec::new();
        let total_len = self.file.metadata()?.len();
        let mut pos = 0u64;

        self.file.seek(SeekFrom::Start(0))?;

        while pos < total_len {
            let bytes_remaining = total_len - pos;
            if bytes_remaining < RECORD_HEADER_LEN as u64 {
                // Torn write: incomplete header at EOF -> truncate
                self.file.set_len(pos)?;
                self.size = pos;
                break;
            }

            self.file.seek(SeekFrom::Start(pos))?;
            let mut header = [0u8; RECORD_HEADER_LEN];
            if let Err(e) = self.file.read_exact(&mut header) {
                if e.kind() == std::io::ErrorKind::UnexpectedEof {
                    self.file.set_len(pos)?;
                    self.size = pos;
                    break;
                }
                return Err(AxonStorageError::from(e));
            }

            let magic = u32::from_be_bytes([header[0], header[1], header[2], header[3]]);
            if magic != WAL_MAGIC {
                // Check if remaining bytes are all zero (e.g. preallocated file truncation)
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

            let offset = u64::from_be_bytes([
                header[4], header[5], header[6], header[7], header[8], header[9], header[10],
                header[11],
            ]);
            let timestamp = u64::from_be_bytes([
                header[12], header[13], header[14], header[15], header[16], header[17], header[18],
                header[19],
            ]);
            let payload_len =
                u32::from_be_bytes([header[20], header[21], header[22], header[23]]) as usize;
            let expected_crc = u32::from_be_bytes([header[24], header[25], header[26], header[27]]);

            let record_total_len = RECORD_HEADER_LEN as u64 + payload_len as u64;
            if pos + record_total_len > total_len {
                // Torn write: header present but payload incomplete at EOF -> truncate
                self.file.set_len(pos)?;
                self.size = pos;
                break;
            }

            let mut payload_buf = vec![0u8; payload_len];
            if let Err(e) = self.file.read_exact(&mut payload_buf) {
                if e.kind() == std::io::ErrorKind::UnexpectedEof {
                    self.file.set_len(pos)?;
                    self.size = pos;
                    break;
                }
                return Err(AxonStorageError::from(e));
            }

            let mut hasher = crc32fast::Hasher::new();
            hasher.update(&header[4..24]);
            hasher.update(&payload_buf);
            let computed_crc = hasher.finalize();

            if expected_crc != computed_crc {
                // If this is the last record at EOF, treat as torn write and truncate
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

            entries.push(RecordIndexEntry {
                offset,
                file_pos: pos,
                payload_len: payload_len as u32,
                timestamp,
            });

            pos += record_total_len;
        }

        self.size = self.file.metadata()?.len();
        self.file.seek(SeekFrom::End(0))?;
        Ok(entries)
    }

    pub fn flush(&mut self) -> Result<(), AxonStorageError> {
        self.file.flush()?;
        self.file.sync_data()?;
        Ok(())
    }
}
