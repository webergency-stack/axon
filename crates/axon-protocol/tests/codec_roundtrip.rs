use axon_protocol::bytes::{Bytes, BytesMut};
use axon_protocol::codec::{Decoder, Encoder};
use axon_protocol::json;
use webergency_stack_core::codec::crc32::crc32;

use axon_protocol::{
    AxonCodecError, AxonFrame, AxonFrameCodec, CompactFrame, FrameFlags, MAGIC, PROTOCOL_VERSION,
    StandardFrame, StandardOpcode,
};

#[test]
fn test_compact_frame_roundtrip_ping_pong() {
    let mut codec = AxonFrameCodec::default();
    let mut buf = BytesMut::new();

    // 1. PING with urgent_flush = false
    let ping = AxonFrame::Compact(CompactFrame::new_ping(false));
    codec.encode(ping.clone(), &mut buf).unwrap();
    assert_eq!(&buf[..], &[0x01, 0x00]);

    let decoded = codec.decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded, ping);
    assert!(buf.is_empty());

    // 2. PONG with urgent_flush = true
    let pong = AxonFrame::Compact(CompactFrame::new_pong(true));
    codec.encode(pong.clone(), &mut buf).unwrap();
    assert_eq!(&buf[..], &[0x02, 0x01]);

    let decoded = codec.decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded, pong);
    assert!(buf.is_empty());
}

#[test]
fn test_standard_frame_all_opcodes_byte_offsets() {
    let mut codec = AxonFrameCodec::default();

    let opcodes = [
        StandardOpcode::Auth,
        StandardOpcode::AuthOk,
        StandardOpcode::Disconnect,
        StandardOpcode::Publish,
        StandardOpcode::PubAck,
        StandardOpcode::Subscribe,
        StandardOpcode::Deliver,
        StandardOpcode::SubAck,
        StandardOpcode::Ack,
        StandardOpcode::Nack,
        StandardOpcode::CmdAck,
        StandardOpcode::FetchOffset,
        StandardOpcode::CommitOffset,
        StandardOpcode::FetchResp,
        StandardOpcode::Admin,
        StandardOpcode::AdminOk,
        StandardOpcode::Error,
    ];

    for (idx, &opcode) in opcodes.iter().enumerate() {
        let mut buf = BytesMut::new();
        let payload = Bytes::from(format!("payload-data-{}", idx));
        let correlation_id = 1000 + idx as u32;

        let frame = StandardFrame {
            opcode,
            flags: FrameFlags {
                batch: (idx % 2 == 0),
                ack_quorum: (idx % 3 == 0),
                ack_local: (idx % 3 == 1),
                retain: false,
                missed_overflow: false,
                integrity_crc32: false,
                delayed: false,
            },
            correlation_id,
            payload: payload.clone(),
        };

        codec
            .encode(AxonFrame::Standard(frame.clone()), &mut buf)
            .unwrap();

        // Check header layout in network byte order (Big-Endian)
        assert_eq!(u16::from_be_bytes([buf[0], buf[1]]), MAGIC);
        assert_eq!(buf[2], PROTOCOL_VERSION);
        assert_eq!(buf[3], opcode.as_u8());

        let flags_u16 = u16::from_be_bytes([buf[4], buf[5]]);
        assert_eq!(flags_u16, frame.flags.to_u16());

        let corr_id = u32::from_be_bytes([buf[6], buf[7], buf[8], buf[9]]);
        assert_eq!(corr_id, correlation_id);

        let p_len = u32::from_be_bytes([buf[10], buf[11], buf[12], buf[13]]);
        assert_eq!(p_len as usize, payload.len());

        let header_crc = u16::from_be_bytes([buf[14], buf[15]]);
        let expected_header_crc = (crc32(&buf[0..14]) & 0xFFFF) as u16;
        assert_eq!(header_crc, expected_header_crc);

        assert_eq!(&buf[16..16 + payload.len()], payload.as_ref());

        // Decode and verify
        let decoded = codec.decode(&mut buf).unwrap().unwrap();
        assert_eq!(decoded, AxonFrame::Standard(frame));
        assert!(buf.is_empty());
    }
}

#[test]
fn test_standard_frame_with_integrity_crc32() {
    let mut codec = AxonFrameCodec::default();
    let mut buf = BytesMut::new();

    let payload = Bytes::from("critical-durable-sensor-telemetry");
    let frame = StandardFrame {
        opcode: StandardOpcode::Publish,
        flags: FrameFlags {
            batch: false,
            ack_quorum: true,
            ack_local: false,
            retain: false,
            missed_overflow: false,
            integrity_crc32: true,
            delayed: false,
        },
        correlation_id: 42,
        payload: payload.clone(),
    };

    codec
        .encode(AxonFrame::Standard(frame.clone()), &mut buf)
        .unwrap();

    // Check payload_len includes 4 bytes for trailing CRC32
    let wire_payload_len = u32::from_be_bytes([buf[10], buf[11], buf[12], buf[13]]) as usize;
    assert_eq!(wire_payload_len, payload.len() + 4);

    let trailing_crc = u32::from_be_bytes([
        buf[16 + payload.len()],
        buf[16 + payload.len() + 1],
        buf[16 + payload.len() + 2],
        buf[16 + payload.len() + 3],
    ]);
    assert_eq!(trailing_crc, crc32(&payload));

    let decoded = codec.decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded, AxonFrame::Standard(frame));
    assert!(buf.is_empty());
}

#[test]
fn test_fragmented_frame_decoding() {
    let mut codec = AxonFrameCodec::default();
    let mut buf = BytesMut::new();

    let payload = Bytes::from("fragmented-payload-to-test-partial-buffer-arrivals");
    let frame = StandardFrame::new(StandardOpcode::Publish, 999, payload);

    codec
        .encode(AxonFrame::Standard(frame.clone()), &mut buf)
        .unwrap();

    let full_encoded = buf.split();
    let mut receiving_buf = BytesMut::new();

    // Deliver byte-by-byte
    for (i, byte) in full_encoded.iter().enumerate() {
        receiving_buf.extend_from_slice(&[*byte]);
        if i + 1 < full_encoded.len() {
            assert!(codec.decode(&mut receiving_buf).unwrap().is_none());
        }
    }

    let decoded = codec.decode(&mut receiving_buf).unwrap().unwrap();
    assert_eq!(decoded, AxonFrame::Standard(frame));
    assert!(receiving_buf.is_empty());
}

#[test]
fn test_corrupted_header_checksum() {
    let mut codec = AxonFrameCodec::default();
    let mut buf = BytesMut::new();

    let frame = StandardFrame::new(StandardOpcode::Auth, 1, Bytes::from("secret-token"));
    codec.encode(AxonFrame::Standard(frame), &mut buf).unwrap();

    // Corrupt one byte in header (correlation id)
    buf[7] ^= 0xFF;

    let err = codec.decode(&mut buf).unwrap_err();
    match err {
        AxonCodecError::InvalidHeaderChecksum { expected, computed } => {
            assert_ne!(expected, computed);
        }
        other => panic!("Expected InvalidHeaderChecksum, got: {:?}", other),
    }
}

#[test]
fn test_corrupted_payload_checksum() {
    let mut codec = AxonFrameCodec::default();
    let mut buf = BytesMut::new();

    let frame = StandardFrame {
        opcode: StandardOpcode::Publish,
        flags: FrameFlags {
            batch: false,
            ack_quorum: true,
            ack_local: false,
            retain: false,
            missed_overflow: false,
            integrity_crc32: true,
            delayed: false,
        },
        correlation_id: 1,
        payload: Bytes::from("hello world"),
    };
    codec.encode(AxonFrame::Standard(frame), &mut buf).unwrap();

    // Corrupt a byte in payload body
    buf[18] ^= 0x01;

    let err = codec.decode(&mut buf).unwrap_err();
    match err {
        AxonCodecError::InvalidPayloadChecksum { expected, computed } => {
            assert_ne!(expected, computed);
        }
        other => panic!("Expected InvalidPayloadChecksum, got: {:?}", other),
    }
}

#[test]
fn test_frame_too_large() {
    let mut codec = AxonFrameCodec::new(100); // 100 bytes max
    let mut buf = BytesMut::new();

    let frame = StandardFrame::new(StandardOpcode::Publish, 1, Bytes::from(vec![0u8; 120]));
    let encode_err = codec
        .encode(AxonFrame::Standard(frame), &mut buf)
        .unwrap_err();
    assert!(matches!(
        encode_err,
        AxonCodecError::FrameTooLarge { len: 120, max: 100 }
    ));
}

#[test]
fn test_invalid_magic() {
    let mut codec = AxonFrameCodec::default();
    let mut buf = BytesMut::from(
        &[
            0xBE, 0xEF, 0x01, 0x10, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00,
        ][..],
    );

    let err = codec.decode(&mut buf).unwrap_err();
    assert!(matches!(err, AxonCodecError::InvalidMagic(0xBEEF)));
}

#[test]
fn test_unsupported_version() {
    let mut codec = AxonFrameCodec::default();
    let mut buf = BytesMut::from(
        &[
            0xA8, 0x01, 0x99, 0x10, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00,
        ][..],
    );

    let err = codec.decode(&mut buf).unwrap_err();
    assert!(matches!(err, AxonCodecError::UnsupportedVersion(0x99)));
}

#[test]
fn test_handshake_frame_codec_roundtrip() {
    use axon_protocol::{HandshakeRequest, HandshakeResponse, capabilities};

    let req = HandshakeRequest {
        client_name: "@webergency/axon-client".to_string(),
        client_version: "0.2.0".to_string(),
        min_protocol_version: 1,
        max_protocol_version: 1,
        capabilities: capabilities::CAP_MICRO_BATCH | capabilities::CAP_BINARY_STREAM,
    };

    let req_payload = json::to_vec(&req).unwrap();
    let frame = StandardFrame {
        opcode: StandardOpcode::Handshake,
        flags: FrameFlags::default(),
        correlation_id: 101,
        payload: Bytes::from(req_payload),
    };

    let mut codec = AxonFrameCodec::default();
    let mut buf = BytesMut::new();
    codec.encode(AxonFrame::Standard(frame), &mut buf).unwrap();

    let decoded = codec.decode(&mut buf).unwrap().unwrap();
    match decoded {
        AxonFrame::Standard(decoded_frame) => {
            assert_eq!(decoded_frame.opcode, StandardOpcode::Handshake);
            assert_eq!(decoded_frame.correlation_id, 101);
            let parsed_req: HandshakeRequest = json::from_slice(&decoded_frame.payload).unwrap();
            assert_eq!(parsed_req, req);
        }
        _ => panic!("Expected standard frame"),
    }

    // Response roundtrip
    let resp = HandshakeResponse {
        server_name: "AxonBroker".to_string(),
        server_version: "0.2.0".to_string(),
        selected_version: 1,
        capabilities: capabilities::DEFAULT_SERVER_CAPABILITIES,
        deprecation_warnings: vec!["Notice: Opcode 0x99 deprecated".to_string()],
    };
    let resp_payload = json::to_vec(&resp).unwrap();
    let resp_frame = StandardFrame {
        opcode: StandardOpcode::HandshakeOk,
        flags: FrameFlags::default(),
        correlation_id: 101,
        payload: Bytes::from(resp_payload),
    };

    buf.clear();
    codec
        .encode(AxonFrame::Standard(resp_frame), &mut buf)
        .unwrap();
    let decoded_resp = codec.decode(&mut buf).unwrap().unwrap();
    match decoded_resp {
        AxonFrame::Standard(decoded_frame) => {
            assert_eq!(decoded_frame.opcode, StandardOpcode::HandshakeOk);
            let parsed_resp: HandshakeResponse = json::from_slice(&decoded_frame.payload).unwrap();
            assert_eq!(parsed_resp, resp);
        }
        _ => panic!("Expected standard frame"),
    }
}

#[test]
fn test_fetch_batch_binary_roundtrip_and_wire_size() {
    use axon_protocol::{
        FETCH_BATCH_HEADER_LEN, FETCH_RECORD_FIXED_LEN, FetchOffsetRequest, FetchRecord,
        decode_fetch_batch, decode_fetch_batch_slice, decode_fetch_offset_request,
        decode_publish_batch, encode_fetch_batch, encode_fetch_offset_request,
        encode_publish_batch,
    };

    // 1. Empty batch
    let empty_encoded = encode_fetch_batch(&[]);
    assert_eq!(empty_encoded.len(), FETCH_BATCH_HEADER_LEN);
    assert_eq!(&empty_encoded[..], &[0, 0, 0, 0]);
    assert!(decode_fetch_batch(&empty_encoded).unwrap().is_empty());

    // 2. Mixed keyed, unkeyed, and zero-length tombstone records
    let mixed = vec![
        FetchRecord {
            offset: 0,
            timestamp_ms: 1_700_000_000_001,
            key: None,
            payload: Bytes::from_static(b"unkeyed-event-0"),
        },
        FetchRecord {
            offset: 1,
            timestamp_ms: 1_700_000_000_002,
            key: Some("customer:42".to_string()),
            payload: Bytes::from_static(&[0x00, 0xFF, 0x5B, 0x7B, 0xA8, 0x01]),
        },
        FetchRecord {
            offset: 2,
            timestamp_ms: 1_700_000_000_003,
            key: Some("customer:42".to_string()),
            payload: Bytes::new(),
        },
    ];
    let mixed_encoded = encode_fetch_batch(&mixed);
    let mixed_decoded = decode_fetch_batch(&mixed_encoded).unwrap();
    assert_eq!(mixed_decoded, mixed);
    assert_eq!(decode_fetch_batch_slice(&mixed_encoded).unwrap(), mixed);

    // 3. 100 x 1 KiB unkeyed batch wire size regression check (~1.02x, NOT 314,891 B / 3.08x!)
    let batch_100: Vec<FetchRecord> = (0..100u64)
        .map(|i| FetchRecord {
            offset: i,
            timestamp_ms: 1_700_000_000_000 + i,
            key: None,
            payload: Bytes::from(vec![(i as u8).wrapping_mul(37); 1024]),
        })
        .collect();
    let encoded_100 = encode_fetch_batch(&batch_100);
    let expected_payload_len = FETCH_BATCH_HEADER_LEN + 100 * (FETCH_RECORD_FIXED_LEN + 1024);
    assert_eq!(encoded_100.len(), expected_payload_len); // 104,604 B (1.0215x)
    assert!(
        encoded_100.len() < 106_000,
        "Expected ~1.02x compact binary batch, got {} bytes",
        encoded_100.len()
    );

    let mut frame_buf = BytesMut::new();
    let mut codec = AxonFrameCodec::default();
    codec
        .encode(
            AxonFrame::Standard(StandardFrame::new(
                StandardOpcode::FetchResp,
                77,
                encoded_100.clone(),
            )),
            &mut frame_buf,
        )
        .unwrap();
    assert_eq!(frame_buf.len(), 16 + expected_payload_len); // 104,620 B total wire frame

    let decoded_frame = codec.decode(&mut frame_buf).unwrap().unwrap();
    match decoded_frame {
        AxonFrame::Standard(sf) => {
            assert_eq!(sf.opcode, StandardOpcode::FetchResp);
            let decoded_100 = decode_fetch_batch(&sf.payload).unwrap();
            assert_eq!(decoded_100, batch_100);
        }
        _ => panic!("Expected StandardFrame"),
    }

    // 4. Legacy JSON '[' array fallback compatibility
    let legacy_json =
        br#"[{"offset":7,"payload":[79,114,100,101,114],"key":"ord-7","timestamp_ms":999}]"#;
    let legacy_bytes = Bytes::from_static(legacy_json);
    let legacy_decoded = decode_fetch_batch(&legacy_bytes).unwrap();
    assert_eq!(legacy_decoded.len(), 1);
    assert_eq!(legacy_decoded[0].offset, 7);
    assert_eq!(legacy_decoded[0].key.as_deref(), Some("ord-7"));
    assert_eq!(legacy_decoded[0].timestamp_ms, 999);
    assert_eq!(legacy_decoded[0].payload.as_ref(), b"Order");

    // 5. Reject bogus / huge count without panicking or OOM
    let bogus_huge_count = Bytes::from_static(&[0x0A, 0xFF, 0xFF, 0xFF]);
    assert!(matches!(
        decode_fetch_batch(&bogus_huge_count),
        Err(AxonCodecError::InvalidBatchPayload(_))
    ));

    // 6. FetchOffsetRequest and PublishBatch helpers roundtrip
    let fetch_req_bin = encode_fetch_offset_request("orders.stream", "cg-1", 42, 250, 3);
    assert_eq!(
        decode_fetch_offset_request(&fetch_req_bin).unwrap(),
        FetchOffsetRequest {
            queue: "orders.stream".to_string(),
            group_id: "cg-1".to_string(),
            offset: 42,
            max_count: 250,
            partition: 3,
        }
    );

    let pub_items = [b"alpha".as_slice(), b"beta-payload".as_slice()];
    let pub_batch_bin = encode_publish_batch("orders.stream", "eu-west", pub_items);
    let (pq, pt, pvecs) = decode_publish_batch(&pub_batch_bin).unwrap();
    assert_eq!(pq, "orders.stream");
    assert_eq!(pt, "eu-west");
    assert_eq!(pvecs.len(), 2);
    assert_eq!(pvecs[0].as_ref(), b"alpha");
    assert_eq!(pvecs[1].as_ref(), b"beta-payload");
}
