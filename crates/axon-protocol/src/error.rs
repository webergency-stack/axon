use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum AxonCodecError {
    #[error("Invalid magic: expected 0x{:04X}, found 0x{:04X}", crate::opcodes::MAGIC, .0)]
    InvalidMagic(u16),

    #[error("Unsupported protocol version: expected 0x{:02X}, found 0x{:02X}", crate::opcodes::PROTOCOL_VERSION, .0)]
    UnsupportedVersion(u8),

    #[error("Unknown opcode: 0x{:02X}", .0)]
    UnknownOpcode(u8),

    #[error("Invalid header checksum: expected 0x{:04X}, computed 0x{:04X}", .expected, .computed)]
    InvalidHeaderChecksum { expected: u16, computed: u16 },

    #[error("Invalid payload checksum: expected 0x{:08X}, computed 0x{:08X}", .expected, .computed)]
    InvalidPayloadChecksum { expected: u32, computed: u32 },

    #[error("Frame too large: {len} bytes exceeds max allowed {max}")]
    FrameTooLarge { len: usize, max: usize },

    #[error("Payload truncated for integrity check: payload len {0} < 4")]
    PayloadTruncated(usize),

    #[error("IO error: {0}")]
    Io(String),
}

impl From<std::io::Error> for AxonCodecError {
    fn from(err: std::io::Error) -> Self {
        Self::Io(err.to_string())
    }
}
