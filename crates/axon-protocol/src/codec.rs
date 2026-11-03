use bytes::{Buf, BufMut, BytesMut};
use tokio_util::codec::{Decoder, Encoder};

use crate::error::AxonCodecError;
use crate::frame::{AxonFrame, CompactFrame, FrameFlags, StandardFrame};
use crate::opcodes::{
    COMPACT_FRAME_LEN, CompactOpcode, MAGIC, PROTOCOL_VERSION, STANDARD_HEADER_LEN, StandardOpcode,
    flags,
};

pub const DEFAULT_MAX_FRAME_SIZE: usize = 16 * 1024 * 1024; // 16 MB

#[derive(Debug, Clone)]
pub struct AxonFrameCodec {
    max_frame_size: usize,
}

impl Default for AxonFrameCodec {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_FRAME_SIZE)
    }
}

impl AxonFrameCodec {
    pub fn new(max_frame_size: usize) -> Self {
        Self { max_frame_size }
    }

    pub fn max_frame_size(&self) -> usize {
        self.max_frame_size
    }
}

impl Decoder for AxonFrameCodec {
    type Item = AxonFrame;
    type Error = AxonCodecError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        if src.is_empty() {
            return Ok(None);
        }

        let first_byte = src[0];

        // 2-byte compact frame (PING / PONG): high bit is 0
        if (first_byte & 0x80) == 0 {
            if src.len() < COMPACT_FRAME_LEN {
                return Ok(None);
            }

            let opcode_byte = src.get_u8();
            let flags_byte = src.get_u8();

            let opcode = CompactOpcode::from_u8(opcode_byte)
                .ok_or(AxonCodecError::UnknownOpcode(opcode_byte))?;
            let urgent_flush = (flags_byte & flags::COMPACT_FLAG_URGENT_FLUSH) != 0;

            return Ok(Some(AxonFrame::Compact(CompactFrame {
                opcode,
                urgent_flush,
            })));
        }

        // Standard frame: requires at least 16-byte header
        if src.len() < STANDARD_HEADER_LEN {
            return Ok(None);
        }

        let magic = u16::from_be_bytes([src[0], src[1]]);
        if magic != MAGIC {
            return Err(AxonCodecError::InvalidMagic(magic));
        }

        let version = src[2];
        if version < crate::opcodes::MIN_PROTOCOL_VERSION
            || version > crate::opcodes::MAX_PROTOCOL_VERSION
        {
            return Err(AxonCodecError::UnsupportedVersion(version));
        }

        let opcode_byte = src[3];
        let opcode = StandardOpcode::from_u8(opcode_byte)
            .ok_or(AxonCodecError::UnknownOpcode(opcode_byte))?;

        let flags_bits = u16::from_be_bytes([src[4], src[5]]);
        let frame_flags = FrameFlags::from_u16(flags_bits);

        let correlation_id = u32::from_be_bytes([src[6], src[7], src[8], src[9]]);
        let payload_len = u32::from_be_bytes([src[10], src[11], src[12], src[13]]) as usize;
        let expected_header_crc = u16::from_be_bytes([src[14], src[15]]);

        let computed_header_crc = (crc32fast::hash(&src[0..14]) & 0xFFFF) as u16;
        if expected_header_crc != computed_header_crc {
            return Err(AxonCodecError::InvalidHeaderChecksum {
                expected: expected_header_crc,
                computed: computed_header_crc,
            });
        }

        if payload_len > self.max_frame_size {
            return Err(AxonCodecError::FrameTooLarge {
                len: payload_len,
                max: self.max_frame_size,
            });
        }

        let total_frame_len = STANDARD_HEADER_LEN + payload_len;
        if src.len() < total_frame_len {
            src.reserve(total_frame_len - src.len());
            return Ok(None);
        }

        src.advance(STANDARD_HEADER_LEN);
        let raw_payload = src.split_to(payload_len).freeze();

        let payload = if frame_flags.integrity_crc32 {
            if raw_payload.len() < 4 {
                return Err(AxonCodecError::PayloadTruncated(raw_payload.len()));
            }
            let data_len = raw_payload.len() - 4;
            let data = raw_payload.slice(0..data_len);
            let expected_payload_crc = u32::from_be_bytes([
                raw_payload[data_len],
                raw_payload[data_len + 1],
                raw_payload[data_len + 2],
                raw_payload[data_len + 3],
            ]);
            let computed_payload_crc = crc32fast::hash(&data);
            if expected_payload_crc != computed_payload_crc {
                return Err(AxonCodecError::InvalidPayloadChecksum {
                    expected: expected_payload_crc,
                    computed: computed_payload_crc,
                });
            }
            data
        } else {
            raw_payload
        };

        Ok(Some(AxonFrame::Standard(StandardFrame {
            opcode,
            flags: frame_flags,
            correlation_id,
            payload,
        })))
    }
}

impl Encoder<AxonFrame> for AxonFrameCodec {
    type Error = AxonCodecError;

    fn encode(&mut self, item: AxonFrame, dst: &mut BytesMut) -> Result<(), Self::Error> {
        match item {
            AxonFrame::Compact(compact) => {
                dst.reserve(COMPACT_FRAME_LEN);
                dst.put_u8(compact.opcode.as_u8());
                let flags = if compact.urgent_flush {
                    flags::COMPACT_FLAG_URGENT_FLUSH
                } else {
                    0
                };
                dst.put_u8(flags);
                Ok(())
            }
            AxonFrame::Standard(standard) => {
                let payload_len = if standard.flags.integrity_crc32 {
                    standard.payload.len() + 4
                } else {
                    standard.payload.len()
                };

                if payload_len > self.max_frame_size {
                    return Err(AxonCodecError::FrameTooLarge {
                        len: payload_len,
                        max: self.max_frame_size,
                    });
                }

                dst.reserve(STANDARD_HEADER_LEN + payload_len);

                let mut header = [0u8; STANDARD_HEADER_LEN];
                header[0..2].copy_from_slice(&MAGIC.to_be_bytes());
                header[2] = PROTOCOL_VERSION;
                header[3] = standard.opcode.as_u8();
                header[4..6].copy_from_slice(&standard.flags.to_u16().to_be_bytes());
                header[6..10].copy_from_slice(&standard.correlation_id.to_be_bytes());
                header[10..14].copy_from_slice(&(payload_len as u32).to_be_bytes());

                let header_crc = (crc32fast::hash(&header[0..14]) & 0xFFFF) as u16;
                header[14..16].copy_from_slice(&header_crc.to_be_bytes());

                dst.extend_from_slice(&header);
                dst.extend_from_slice(&standard.payload);

                if standard.flags.integrity_crc32 {
                    let payload_crc = crc32fast::hash(&standard.payload);
                    dst.put_u32(payload_crc);
                }

                Ok(())
            }
        }
    }
}
