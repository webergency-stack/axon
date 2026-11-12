use std::fmt;

#[derive(Debug, PartialEq, Eq)]
pub enum AxonCodecError {
    InvalidMagic(u16),
    UnsupportedVersion(u8),
    UnknownOpcode(u8),
    InvalidHeaderChecksum { expected: u16, computed: u16 },
    InvalidPayloadChecksum { expected: u32, computed: u32 },
    FrameTooLarge { len: usize, max: usize },
    PayloadTruncated(usize),
    InvalidBatchPayload(String),
    Io(String),
}

impl fmt::Display for AxonCodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidMagic(found) => write!(
                f,
                "Invalid magic: expected 0x{:04X}, found 0x{:04X}",
                crate::opcodes::MAGIC,
                found
            ),
            Self::UnsupportedVersion(found) => write!(
                f,
                "Unsupported protocol version: expected 0x{:02X}, found 0x{:02X}",
                crate::opcodes::PROTOCOL_VERSION,
                found
            ),
            Self::UnknownOpcode(op) => write!(f, "Unknown opcode: 0x{:02X}", op),
            Self::InvalidHeaderChecksum { expected, computed } => write!(
                f,
                "Invalid header checksum: expected 0x{:04X}, computed 0x{:04X}",
                expected, computed
            ),
            Self::InvalidPayloadChecksum { expected, computed } => write!(
                f,
                "Invalid payload checksum: expected 0x{:08X}, computed 0x{:08X}",
                expected, computed
            ),
            Self::FrameTooLarge { len, max } => {
                write!(
                    f,
                    "Frame too large: {} bytes exceeds max allowed {}",
                    len, max
                )
            }
            Self::PayloadTruncated(len) => write!(
                f,
                "Payload truncated for integrity check: payload len {} < 4",
                len
            ),
            Self::InvalidBatchPayload(msg) => write!(f, "Invalid batch payload: {}", msg),
            Self::Io(msg) => write!(f, "IO error: {}", msg),
        }
    }
}

impl std::error::Error for AxonCodecError {}

impl From<std::io::Error> for AxonCodecError {
    fn from(err: std::io::Error) -> Self {
        Self::Io(err.to_string())
    }
}
