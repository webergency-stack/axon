use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::AxonStorageError;
use crate::segment::{
    CURRENT_STORAGE_FORMAT, SUPERBLOCK_LEN, SUPERBLOCK_MAGIC, SegmentSuperblock, WAL_MAGIC,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageInspection {
    pub total_segments: usize,
    pub total_bytes: u64,
    pub format_versions: BTreeMap<u16, usize>,
    pub legacy_segments: usize,
    pub incompatible_segments: usize,
}

impl StorageInspection {
    pub fn is_compatible(&self) -> bool {
        self.incompatible_segments == 0
    }

    pub fn needs_migration(&self) -> bool {
        self.legacy_segments > 0
    }
}

fn collect_seg_files(dir: &Path, files: &mut Vec<PathBuf>) -> std::io::Result<()> {
    if !dir.exists() || !dir.is_dir() {
        return Ok(());
    }
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if path.is_dir() {
            collect_seg_files(&path, files)?;
        } else if path.is_file() && path.extension().and_then(|s| s.to_str()) == Some("seg") {
            files.push(path);
        }
    }
    Ok(())
}

/// Recursively scans `data_dir` for all `.seg` WAL files and inspects format compatibility.
pub fn inspect_storage<P: AsRef<Path>>(data_dir: P) -> Result<StorageInspection, AxonStorageError> {
    let mut seg_files = Vec::new();
    let _ = collect_seg_files(data_dir.as_ref(), &mut seg_files);

    let mut total_bytes = 0u64;
    let mut format_versions = BTreeMap::new();
    let mut legacy_segments = 0;
    let mut incompatible_segments = 0;

    for path in &seg_files {
        let mut file = File::open(path)?;
        let meta = file.metadata()?;
        total_bytes += meta.len();

        if meta.len() < 4 {
            continue;
        }

        let mut magic_buf = [0u8; 4];
        file.read_exact(&mut magic_buf)?;
        let magic = u32::from_be_bytes(magic_buf);

        if magic == SUPERBLOCK_MAGIC {
            if meta.len() >= SUPERBLOCK_LEN as u64 {
                let mut sb_buf = [0u8; SUPERBLOCK_LEN];
                file.seek(SeekFrom::Start(0))?;
                file.read_exact(&mut sb_buf)?;
                if let Some(sb) = SegmentSuperblock::deserialize(&sb_buf) {
                    *format_versions.entry(sb.format_version).or_insert(0) += 1;
                    if sb.format_version > CURRENT_STORAGE_FORMAT {
                        incompatible_segments += 1;
                    }
                } else {
                    incompatible_segments += 1;
                }
            } else {
                incompatible_segments += 1;
            }
        } else if magic == WAL_MAGIC {
            legacy_segments += 1;
            *format_versions.entry(0).or_insert(0) += 1;
        } else {
            incompatible_segments += 1;
        }
    }

    Ok(StorageInspection {
        total_segments: seg_files.len(),
        total_bytes,
        format_versions,
        legacy_segments,
        incompatible_segments,
    })
}

/// Upgrades legacy or previous format segments in `data_dir` to `CURRENT_STORAGE_FORMAT`
/// using atomic file replacement.
pub fn migrate_storage<P: AsRef<Path>>(data_dir: P) -> Result<usize, AxonStorageError> {
    let mut seg_files = Vec::new();
    let _ = collect_seg_files(data_dir.as_ref(), &mut seg_files);

    let mut migrated_count = 0;

    for path in &seg_files {
        let mut file = File::open(path)?;
        let meta = file.metadata()?;
        if meta.len() < 4 {
            continue;
        }

        let mut magic_buf = [0u8; 4];
        file.read_exact(&mut magic_buf)?;
        let magic = u32::from_be_bytes(magic_buf);

        if magic == WAL_MAGIC {
            // Legacy segment without superblock: migrate to V1 with atomic swap
            let base_offset = path
                .file_stem()
                .and_then(|s| s.to_str())
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0);

            let mut contents = Vec::new();
            file.seek(SeekFrom::Start(0))?;
            file.read_to_end(&mut contents)?;

            let tmp_path = path.with_extension("seg.tmp");
            {
                let mut tmp_file = OpenOptions::new()
                    .create(true)
                    .write(true)
                    .truncate(true)
                    .open(&tmp_path)?;

                let sb = SegmentSuperblock::new(base_offset);
                tmp_file.write_all(&sb.serialize())?;
                tmp_file.write_all(&contents)?;
                tmp_file.flush()?;
            }

            fs::rename(&tmp_path, path)?;
            migrated_count += 1;
        } else if magic == SUPERBLOCK_MAGIC {
            let mut sb_buf = [0u8; SUPERBLOCK_LEN];
            file.seek(SeekFrom::Start(0))?;
            if file.read_exact(&mut sb_buf).is_ok()
                && let Some(sb) = SegmentSuperblock::deserialize(&sb_buf)
                && sb.format_version > CURRENT_STORAGE_FORMAT
            {
                return Err(AxonStorageError::IncompatibleStorageVersion {
                    expected: CURRENT_STORAGE_FORMAT,
                    found: sb.format_version,
                });
            }
        }
    }

    Ok(migrated_count)
}
