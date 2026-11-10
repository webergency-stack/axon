use crate::bytes::Bytes;
use crate::opcodes::{CompactOpcode, StandardOpcode, flags};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct FrameFlags {
    pub batch: bool,
    pub ack_quorum: bool,
    pub ack_local: bool,
    pub retain: bool,
    pub missed_overflow: bool,
    pub integrity_crc32: bool,
    pub delayed: bool,
}

impl FrameFlags {
    pub fn to_u16(self) -> u16 {
        let mut bits = 0u16;
        if self.batch {
            bits |= flags::FLAG_BATCH;
        }
        if self.ack_quorum {
            bits |= flags::FLAG_ACK_QUORUM;
        }
        if self.ack_local {
            bits |= flags::FLAG_ACK_LOCAL;
        }
        if self.retain {
            bits |= flags::FLAG_RETAIN;
        }
        if self.missed_overflow {
            bits |= flags::FLAG_MISSED_OVERFLOW;
        }
        if self.integrity_crc32 {
            bits |= flags::FLAG_INTEGRITY_CRC32;
        }
        if self.delayed {
            bits |= flags::FLAG_DELAYED;
        }
        bits
    }

    pub fn from_u16(bits: u16) -> Self {
        Self {
            batch: (bits & flags::FLAG_BATCH) != 0,
            ack_quorum: (bits & flags::FLAG_ACK_QUORUM) != 0,
            ack_local: (bits & flags::FLAG_ACK_LOCAL) != 0,
            retain: (bits & flags::FLAG_RETAIN) != 0,
            missed_overflow: (bits & flags::FLAG_MISSED_OVERFLOW) != 0,
            integrity_crc32: (bits & flags::FLAG_INTEGRITY_CRC32) != 0,
            delayed: (bits & flags::FLAG_DELAYED) != 0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactFrame {
    pub opcode: CompactOpcode,
    pub urgent_flush: bool,
}

impl CompactFrame {
    pub fn new_ping(urgent_flush: bool) -> Self {
        Self {
            opcode: CompactOpcode::Ping,
            urgent_flush,
        }
    }

    pub fn new_pong(urgent_flush: bool) -> Self {
        Self {
            opcode: CompactOpcode::Pong,
            urgent_flush,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StandardFrame {
    pub opcode: StandardOpcode,
    pub flags: FrameFlags,
    pub correlation_id: u32,
    pub payload: Bytes,
}

impl StandardFrame {
    pub fn new(opcode: StandardOpcode, correlation_id: u32, payload: Bytes) -> Self {
        Self {
            opcode,
            flags: FrameFlags::default(),
            correlation_id,
            payload,
        }
    }

    pub fn with_flags(mut self, flags: FrameFlags) -> Self {
        self.flags = flags;
        self
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AxonFrame {
    Compact(CompactFrame),
    Standard(StandardFrame),
}

impl From<CompactFrame> for AxonFrame {
    fn from(frame: CompactFrame) -> Self {
        Self::Compact(frame)
    }
}

impl From<StandardFrame> for AxonFrame {
    fn from(frame: StandardFrame) -> Self {
        Self::Standard(frame)
    }
}
