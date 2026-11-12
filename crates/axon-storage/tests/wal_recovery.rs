use axon_protocol::bytes::Bytes;
use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
struct TempDir(std::path::PathBuf);
impl TempDir {
    fn new() -> Self {
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let id = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("axon-wal-test-{}-{}", std::process::id(), id));
        let _ = std::fs::create_dir_all(&path);
        Self(path)
    }
    fn path(&self) -> &std::path::Path {
        &self.0
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn tempdir() -> std::io::Result<TempDir> {
    Ok(TempDir::new())
}

use axon_storage::{AxonStorageError, Record, SegmentWalStore, StorageEngine};

#[test]
fn test_wal_happy_path_1000_records_multiple_segments() {
    let dir = tempdir().unwrap();
    // Use a small segment size to force segment rolling across multiple files
    let max_segment_size = 4096; // 4 KB per segment

    let mut expected_records = Vec::new();

    {
        let mut store = SegmentWalStore::open(dir.path(), max_segment_size).unwrap();

        for i in 0..1000 {
            let payload = Bytes::from(format!("telemetry-event-record-payload-{}", i));
            let record = Record::new(0, 1700000000 + i, payload.clone());
            let offset = store.append(record).unwrap();
            assert_eq!(offset, i);
            expected_records.push((offset, 1700000000 + i, payload));
        }

        store.flush().unwrap();
    }

    // Verify multiple .seg files were created
    let seg_files: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.path().extension().and_then(|s| s.to_str()) == Some("seg"))
        .collect();
    assert!(
        seg_files.len() >= 3,
        "Expected at least 3 segment files, found {}",
        seg_files.len()
    );

    // Reopen store and verify recovery
    {
        let store = SegmentWalStore::open(dir.path(), max_segment_size).unwrap();
        assert_eq!(store.next_offset(), 1000);
        assert_eq!(store.first_offset(), Some(0));

        for (expected_offset, expected_ts, expected_payload) in expected_records {
            let record = store.read_at(expected_offset).unwrap();
            assert_eq!(record.offset, expected_offset);
            assert_eq!(record.timestamp, expected_ts);
            assert_eq!(record.payload, expected_payload);
        }
    }
}

#[test]
fn test_wal_torn_write_recovery() {
    let dir = tempdir().unwrap();
    let max_segment_size = 1024 * 1024;

    {
        let mut store = SegmentWalStore::open(dir.path(), max_segment_size).unwrap();
        for i in 0..10 {
            let record = Record::new(0, 100 + i, Bytes::from(format!("valid-record-{}", i)));
            store.append(record).unwrap();
        }
        store.flush().unwrap();
    }

    // Locate active segment file
    let seg_file_path = dir.path().join("00000000000000000000.seg");
    assert!(seg_file_path.exists());

    // Corrupt by appending a torn 10-byte fragment at the end
    {
        let mut file = OpenOptions::new()
            .append(true)
            .open(&seg_file_path)
            .unwrap();
        file.write_all(&[0x57, 0x41, 0x4C, 0x31, 0x00, 0x00, 0x00, 0x0A, 0x00, 0x00])
            .unwrap();
        file.flush().unwrap();
    }

    // Reopen store; recovery must truncate the torn tail and restore all 10 valid records
    {
        let mut store = SegmentWalStore::open(dir.path(), max_segment_size).unwrap();
        assert_eq!(store.next_offset(), 10);

        for i in 0..10 {
            let record = store.read_at(i).unwrap();
            assert_eq!(record.offset, i);
            assert_eq!(record.payload, Bytes::from(format!("valid-record-{}", i)));
        }

        // Appending new record should work seamlessly after torn tail truncation
        let new_record = Record::new(0, 200, Bytes::from("new-record-after-recovery"));
        let new_offset = store.append(new_record).unwrap();
        assert_eq!(new_offset, 10);
        assert_eq!(store.next_offset(), 11);
    }
}

#[test]
fn test_wal_compaction_and_trim_prefix() {
    let dir = tempdir().unwrap();
    let max_segment_size = 500; // Small segment size to generate multiple segments quickly

    {
        let mut store = SegmentWalStore::open(dir.path(), max_segment_size).unwrap();
        for i in 0..100 {
            let record = Record::new(
                0,
                1000 + i,
                Bytes::from(format!("payload-data-line-{:04}", i)),
            );
            store.append(record).unwrap();
        }
        store.flush().unwrap();
    }

    let initial_seg_count = std::fs::read_dir(dir.path())
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.path().extension().and_then(|s| s.to_str()) == Some("seg"))
        .count();
    assert!(
        initial_seg_count >= 5,
        "Expected at least 5 segments, got {}",
        initial_seg_count
    );

    {
        let mut store = SegmentWalStore::open(dir.path(), max_segment_size).unwrap();
        // Trim up to offset 60
        let trimmed = store.trim_prefix(60).unwrap();
        assert_eq!(trimmed, 60);

        // Offsets < 60 should be NotFound
        assert!(matches!(
            store.read_at(0),
            Err(AxonStorageError::NotFound(0))
        ));
        assert!(matches!(
            store.read_at(59),
            Err(AxonStorageError::NotFound(59))
        ));

        // Offset 60 should be present
        let rec60 = store.read_at(60).unwrap();
        assert_eq!(rec60.offset, 60);

        let final_seg_count = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().and_then(|s| s.to_str()) == Some("seg"))
            .count();
        assert!(
            final_seg_count < initial_seg_count,
            "Compaction should have deleted purged segment files: before={}, after={}",
            initial_seg_count,
            final_seg_count
        );
    }
}

#[test]
fn test_wal_inner_record_bit_flip_corrupt_detection() {
    let dir = tempdir().unwrap();
    let max_segment_size = 1024 * 1024;

    {
        let mut store = SegmentWalStore::open(dir.path(), max_segment_size).unwrap();
        for i in 0..5 {
            let record = Record::new(
                0,
                500 + i,
                Bytes::from(format!("secure-record-content-{}", i)),
            );
            store.append(record).unwrap();
        }
        store.flush().unwrap();
    }

    let seg_file_path = dir.path().join("00000000000000000000.seg");

    // Corrupt a byte in record 2 payload (record 0 and 1 are ~50 bytes each)
    {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&seg_file_path)
            .unwrap();
        // Seek to approximately the payload of record 2
        file.seek(SeekFrom::Start(130)).unwrap();
        let mut byte = [0u8; 1];
        file.read_exact(&mut byte).unwrap();
        byte[0] ^= 0xFF; // Flip bits
        file.seek(SeekFrom::Start(130)).unwrap();
        file.write_all(&byte).unwrap();
        file.flush().unwrap();
    }

    // Reopen store: record 2 (or the corrupted record) should fail recovery or read with CorruptRecord
    let result = SegmentWalStore::open(dir.path(), max_segment_size);
    match result {
        Ok(store) => {
            // If recovery stopped at the corrupted record or let it through to read
            let read_res = store.read_at(2);
            assert!(
                matches!(
                    read_res,
                    Err(AxonStorageError::CorruptRecord { .. })
                        | Err(AxonStorageError::NotFound(_))
                ),
                "Expected CorruptRecord or NotFound due to corruption, got {:?}",
                read_res
            );
        }
        Err(AxonStorageError::CorruptRecord { .. }) => {
            // Successfully detected corrupt record on recovery!
        }
        Err(other) => panic!("Expected CorruptRecord error, got {:?}", other),
    }
}

#[test]
fn test_wal_compact_by_key_with_tombstones() {
    let dir = tempdir().unwrap();
    let mut store = SegmentWalStore::open(dir.path(), 4096).unwrap();

    fn encode_kv(key: &str, val: Option<&str>) -> Bytes {
        let k_bytes = key.as_bytes();
        let k_len = k_bytes.len() as u16;
        let mut buf = Vec::new();
        buf.extend_from_slice(&k_len.to_be_bytes());
        buf.extend_from_slice(k_bytes);
        if let Some(v) = val {
            buf.extend_from_slice(v.as_bytes());
        }
        Bytes::from(buf)
    }

    fn extract_kv(record: &Record) -> Option<(Bytes, bool)> {
        if record.payload.len() < 2 {
            return None;
        }
        let k_len = u16::from_be_bytes([record.payload[0], record.payload[1]]) as usize;
        if record.payload.len() < 2 + k_len {
            return None;
        }
        let key = record.payload.slice(2..2 + k_len);
        let val_len = record.payload.len() - (2 + k_len);
        let is_tombstone = val_len == 0;
        Some((key, is_tombstone))
    }

    // Append user-1 -> v1 at offset 0
    let off0 = store
        .append(Record::new(0, 1000, encode_kv("user-1", Some("v1"))))
        .unwrap();
    assert_eq!(off0, 0);

    // Append user-2 -> v1 at offset 1
    let off1 = store
        .append(Record::new(0, 1000, encode_kv("user-2", Some("v1"))))
        .unwrap();
    assert_eq!(off1, 1);

    // Append user-1 -> v2 at offset 2 (supersedes off0)
    let off2 = store
        .append(Record::new(0, 1050, encode_kv("user-1", Some("v2"))))
        .unwrap();
    assert_eq!(off2, 2);

    // Append user-2 -> tombstone at offset 3 (timestamp 1100)
    let off3 = store
        .append(Record::new(0, 1100, encode_kv("user-2", None)))
        .unwrap();
    assert_eq!(off3, 3);

    // Step 1: Compaction at now_ms = 1200 with 500ms tombstone grace.
    // off0 (user-1 v1) and off1 (user-2 v1) should be removed as superseded.
    // off3 (tombstone) was created at 1100, so 1100 + 500 = 1600 > 1200 -> retained.
    let pruned = store.compact_by_key(500, 1200, extract_kv).unwrap();
    assert_eq!(pruned, 2); // off0 and off1 removed
    assert!(store.read_at(off0).is_err());
    assert!(store.read_at(off1).is_err());
    assert!(store.read_at(off2).is_ok());
    assert!(store.read_at(off3).is_ok());

    // Step 2: Compaction at now_ms = 1700 (tombstone grace has expired)
    let pruned2 = store.compact_by_key(500, 1700, extract_kv).unwrap();
    assert_eq!(pruned2, 1); // off3 tombstone purged
    assert!(store.read_at(off3).is_err());
    assert!(store.read_at(off2).is_ok());
}

#[test]
fn test_wal_append_batch_single_syscall_and_recovery() {
    let dir = tempdir().unwrap();
    let max_segment_size = 8192;

    let batch1 = (0..50)
        .map(|i| Record::new(0, 2000000000 + i, Bytes::from(format!("batch-1-msg-{}", i))))
        .collect::<Vec<_>>();

    let batch2 = (50..100)
        .map(|i| Record::new(0, 2000000000 + i, Bytes::from(format!("batch-2-msg-{}", i))))
        .collect::<Vec<_>>();

    {
        let mut store = SegmentWalStore::open(dir.path(), max_segment_size).unwrap();
        let offsets1 = store.append_batch(batch1).unwrap();
        assert_eq!(offsets1.len(), 50);
        for (idx, &off) in offsets1.iter().enumerate() {
            assert_eq!(off, idx as u64);
        }

        let offsets2 = store.append_batch(batch2).unwrap();
        assert_eq!(offsets2.len(), 50);
        for (idx, &off) in offsets2.iter().enumerate() {
            assert_eq!(off, (idx + 50) as u64);
        }

        store.flush().unwrap();
    }

    // Reopen and verify persistence and index recovery
    {
        let store = SegmentWalStore::open(dir.path(), max_segment_size).unwrap();
        assert_eq!(store.next_offset(), 100);
        assert_eq!(store.first_offset(), Some(0));

        let range = store.read_range(0, 100).unwrap();
        assert_eq!(range.len(), 100);
        for (i, r) in range.iter().enumerate() {
            assert_eq!(r.offset, i as u64);
            if i < 50 {
                assert_eq!(r.payload, Bytes::from(format!("batch-1-msg-{}", i)));
            } else {
                assert_eq!(r.payload, Bytes::from(format!("batch-2-msg-{}", i)));
            }
        }
    }
}

#[test]
fn test_wal_superblock_and_legacy_backward_compatibility() {
    let dir = tempdir().unwrap();
    let max_segment_size = 16384;

    // 1. Create a store and write records: this writes a 64-byte SEG1 superblock
    {
        let mut store = SegmentWalStore::open(dir.path(), max_segment_size).unwrap();
        store
            .append(Record::new(0, 1000, Bytes::from("sb-rec-0")))
            .unwrap();
        store.flush().unwrap();
    }

    // Verify the segment starts with "SEG1" (0x53454731)
    let seg_path = dir.path().join("00000000000000000000.seg");
    let data = std::fs::read(&seg_path).unwrap();
    assert_eq!(&data[0..4], b"SEG1");
    assert_eq!(&data[4..6], &[0x00, 0x01]); // format_version = 1

    // Reopen and verify reading works
    {
        let store = SegmentWalStore::open(dir.path(), max_segment_size).unwrap();
        let rec = store.read_at(0).unwrap();
        assert_eq!(rec.payload, Bytes::from("sb-rec-0"));
    }

    // 2. Test future format version rejection
    {
        let mut corrupted_future = data.clone();
        // Overwrite format_version to 999
        corrupted_future[4..6].copy_from_slice(&999u16.to_be_bytes());
        let future_dir = tempdir().unwrap();
        std::fs::write(
            future_dir.path().join("00000000000000000000.seg"),
            &corrupted_future,
        )
        .unwrap();

        let err = SegmentWalStore::open(future_dir.path(), max_segment_size).unwrap_err();
        assert!(matches!(
            err,
            AxonStorageError::IncompatibleStorageVersion {
                expected: 1,
                found: 999
            }
        ));
    }

    // 3. Test legacy backward compatibility: strip superblock so it starts directly with WAL1
    {
        let legacy_dir = tempdir().unwrap();
        let legacy_seg_path = legacy_dir.path().join("00000000000000000000.seg");
        // Superblock is 64 bytes; slice from 64 onwards contains raw records with WAL1
        let legacy_data = &data[64..];
        assert_eq!(&legacy_data[0..4], b"WAL1");
        std::fs::write(&legacy_seg_path, legacy_data).unwrap();

        let mut legacy_store = SegmentWalStore::open(legacy_dir.path(), max_segment_size).unwrap();
        assert_eq!(legacy_store.next_offset(), 1);
        let rec = legacy_store.read_at(0).unwrap();
        assert_eq!(rec.payload, Bytes::from("sb-rec-0"));

        // Appending a new record to the legacy store should work seamlessly
        let off1 = legacy_store
            .append(Record::new(0, 1001, Bytes::from("legacy-next-1")))
            .unwrap();
        assert_eq!(off1, 1);
        assert_eq!(
            legacy_store.read_at(1).unwrap().payload,
            Bytes::from("legacy-next-1")
        );
    }
}

#[test]
fn test_storage_inspection_and_migration() {
    use axon_storage::{inspect_storage, migrate_storage};

    let dir = tempdir().unwrap();

    // 1. Create a legacy segment (unversioned, starts with WAL1)
    let legacy_seg = dir.path().join("00000000000000000000.seg");
    let mut store = SegmentWalStore::open(dir.path(), 8192).unwrap();
    store
        .append(Record::new(0, 100, Bytes::from("msg-for-migration")))
        .unwrap();
    store.flush().unwrap();
    drop(store);

    // Strip superblock to simulate legacy V0 segment
    let full_data = std::fs::read(&legacy_seg).unwrap();
    let legacy_raw = &full_data[64..];
    assert_eq!(&legacy_raw[0..4], b"WAL1");
    std::fs::write(&legacy_seg, legacy_raw).unwrap();

    // 2. Run inspect_storage -> should detect 1 legacy segment needing migration
    let report = inspect_storage(dir.path()).unwrap();
    assert_eq!(report.total_segments, 1);
    assert_eq!(report.legacy_segments, 1);
    assert_eq!(report.incompatible_segments, 0);
    assert!(report.needs_migration());
    assert!(report.is_compatible());

    // 3. Run migrate_storage -> should migrate 1 segment to V1
    let migrated = migrate_storage(dir.path()).unwrap();
    assert_eq!(migrated, 1);

    // 4. Re-run inspect_storage -> 0 legacy segments, V1 format
    let report_after = inspect_storage(dir.path()).unwrap();
    assert_eq!(report_after.legacy_segments, 0);
    assert!(!report_after.needs_migration());
    assert_eq!(*report_after.format_versions.get(&1).unwrap(), 1);

    // 5. Open store with SegmentWalStore and verify data is 100% intact
    let store_after = SegmentWalStore::open(dir.path(), 8192).unwrap();
    let rec = store_after.read_at(0).unwrap();
    assert_eq!(rec.payload, Bytes::from("msg-for-migration"));
}

#[test]
fn test_wal_sparse_index_multi_segment_range_and_sync_modes() {
    use axon_storage::WalSyncMode;

    let dir = tempdir().unwrap();
    let max_segment_size = 16 * 1024; // 16 KiB -> forces multiple segments & sparse index steps

    {
        let mut store = SegmentWalStore::open_with_sync_mode(
            dir.path(),
            max_segment_size,
            WalSyncMode::PageCache,
        )
        .unwrap();
        assert_eq!(store.sync_mode(), WalSyncMode::PageCache);

        // Append 120 x 512B records (~64 KiB -> >= 4 segments, ~16 sparse index entries)
        let batch: Vec<Record> = (0..120u64)
            .map(|i| {
                let mut payload = vec![b'x'; 512];
                payload[0..8].copy_from_slice(&i.to_be_bytes());
                Record::new(0, 10_000 + i, Bytes::from(payload))
            })
            .collect();
        for chunk in batch.chunks(15) {
            store.append_batch(chunk.to_vec()).unwrap();
        }
        // Also append a 96 KiB jumbo record (> default 64 KiB pread window)
        let jumbo = Bytes::from(vec![0xAB; 96 * 1024]);
        let jumbo_off = store.append(Record::new(0, 99_999, jumbo.clone())).unwrap();
        assert_eq!(jumbo_off, 120);

        store.flush().unwrap(); // PageCache mode: write-only flush
        store.sync().unwrap(); // Explicit pre-purge durability barrier
        assert!(store.segment_count() >= 4);

        // Cross-segment range read (offsets 10..110 = 100 records across 3+ segments)
        let slice = store.read_range(10, 100).unwrap();
        assert_eq!(slice.len(), 100);
        for (idx, rec) in slice.iter().enumerate() {
            let expected_off = 10 + idx as u64;
            assert_eq!(rec.offset, expected_off);
            assert_eq!(
                u64::from_be_bytes(rec.payload[0..8].try_into().unwrap()),
                expected_off
            );
        }

        // Jumbo record point + range read
        assert_eq!(store.read_at(120).unwrap().payload, jumbo);
        let tail_range = store.read_range(118, 5).unwrap();
        assert_eq!(tail_range.len(), 3);
        assert_eq!(tail_range[2].payload.len(), 96 * 1024);

        store.set_sync_mode(WalSyncMode::IntervalMs(50));
        store.flush().unwrap();
    }

    // Reopen and verify sparse index recovery + post-compaction reopen
    {
        let mut store = SegmentWalStore::open(dir.path(), max_segment_size).unwrap();
        assert_eq!(store.len(), 121);
        assert_eq!(store.next_offset(), 121);
        let trimmed = store.trim_prefix(45).unwrap();
        assert_eq!(trimmed, 45);
        assert_eq!(store.first_offset(), Some(45));
        let r = store.read_range(0, 10).unwrap();
        assert_eq!(r.len(), 10);
        assert_eq!(r[0].offset, 45);
    }
}
