use bytes::Bytes;
use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use tempfile::tempdir;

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
