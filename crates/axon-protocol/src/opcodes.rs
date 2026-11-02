pub const MAGIC: u16 = 0xA801;
pub const PROTOCOL_VERSION: u8 = 0x01;
pub const STANDARD_HEADER_LEN: usize = 16;
pub const COMPACT_FRAME_LEN: usize = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum CompactOpcode {
    Ping = 0x01,
    Pong = 0x02,
}

impl CompactOpcode {
    pub fn from_u8(val: u8) -> Option<Self> {
        match val {
            0x01 => Some(Self::Ping),
            0x02 => Some(Self::Pong),
            _ => None,
        }
    }

    pub fn as_u8(self) -> u8 {
        self as u8
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum StandardOpcode {
    Auth = 0x10,
    AuthOk = 0x11,
    Disconnect = 0x12,
    Publish = 0x20,
    PubAck = 0x21,
    Subscribe = 0x30,
    Deliver = 0x31,
    SubAck = 0x32,
    Ack = 0x40,
    Nack = 0x41,
    CmdAck = 0x42,
    JobProgress = 0x43,
    FetchOffset = 0x50,
    CommitOffset = 0x51,
    FetchResp = 0x52,
    Admin = 0x60,
    AdminOk = 0x61,
    Error = 0x7F,
}

impl StandardOpcode {
    pub fn from_u8(val: u8) -> Option<Self> {
        match val {
            0x10 => Some(Self::Auth),
            0x11 => Some(Self::AuthOk),
            0x12 => Some(Self::Disconnect),
            0x20 => Some(Self::Publish),
            0x21 => Some(Self::PubAck),
            0x30 => Some(Self::Subscribe),
            0x31 => Some(Self::Deliver),
            0x32 => Some(Self::SubAck),
            0x40 => Some(Self::Ack),
            0x41 => Some(Self::Nack),
            0x42 => Some(Self::CmdAck),
            0x43 => Some(Self::JobProgress),
            0x50 => Some(Self::FetchOffset),
            0x51 => Some(Self::CommitOffset),
            0x52 => Some(Self::FetchResp),
            0x60 => Some(Self::Admin),
            0x61 => Some(Self::AdminOk),
            0x7F => Some(Self::Error),
            _ => None,
        }
    }

    pub fn as_u8(self) -> u8 {
        self as u8
    }
}

pub mod flags {
    pub const COMPACT_FLAG_URGENT_FLUSH: u8 = 0x01;

    pub const FLAG_BATCH: u16 = 0x0001;
    pub const FLAG_ACK_QUORUM: u16 = 0x0002;
    pub const FLAG_ACK_LOCAL: u16 = 0x0004;
    pub const FLAG_RETAIN: u16 = 0x0008;
    pub const FLAG_MISSED_OVERFLOW: u16 = 0x0010;
    pub const FLAG_INTEGRITY_CRC32: u16 = 0x0020;
    pub const FLAG_DELAYED: u16 = 0x0040;
}
