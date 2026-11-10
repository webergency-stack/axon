use webergency_stack_core::codec::{FromJson, ToJson, Value};
use webergency_stack_core::error::CodecError;
use webergency_stack_core::json;

pub const MAGIC: u16 = 0xA801;
pub const PROTOCOL_VERSION: u8 = 0x01;
pub const MIN_PROTOCOL_VERSION: u8 = 0x01;
pub const MAX_PROTOCOL_VERSION: u8 = 0x01;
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
    Handshake = 0x08,
    HandshakeOk = 0x09,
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
            0x08 => Some(Self::Handshake),
            0x09 => Some(Self::HandshakeOk),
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
    pub const FLAG_DEPRECATION_WARNING: u16 = 0x0080;
    pub const FLAG_DRAINING: u16 = 0x0100;
}

pub mod capabilities {
    pub const CAP_MICRO_BATCH: u64 = 1 << 0;
    pub const CAP_BINARY_STREAM: u64 = 1 << 1;
    pub const CAP_COMPACT_PING: u64 = 1 << 2;
    pub const CAP_WEBSOCKET: u64 = 1 << 3;
    pub const CAP_JOB_PROGRESS: u64 = 1 << 4;
    pub const CAP_DRAIN_AWARE: u64 = 1 << 5;

    pub const DEFAULT_SERVER_CAPABILITIES: u64 = CAP_MICRO_BATCH
        | CAP_BINARY_STREAM
        | CAP_COMPACT_PING
        | CAP_WEBSOCKET
        | CAP_JOB_PROGRESS
        | CAP_DRAIN_AWARE;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandshakeRequest {
    pub client_name: String,
    pub client_version: String,
    pub min_protocol_version: u8,
    pub max_protocol_version: u8,
    pub capabilities: u64,
}

impl ToJson for HandshakeRequest {
    fn to_json(&self) -> Value {
        json!({
            "client_name": self.client_name,
            "client_version": self.client_version,
            "min_protocol_version": self.min_protocol_version,
            "max_protocol_version": self.max_protocol_version,
            "capabilities": self.capabilities,
        })
    }
}

impl FromJson for HandshakeRequest {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        Ok(Self {
            client_name: val.get_as::<String>("client_name")?,
            client_version: val.get_as::<String>("client_version")?,
            min_protocol_version: val.get_as::<u8>("min_protocol_version")?,
            max_protocol_version: val.get_as::<u8>("max_protocol_version")?,
            capabilities: val.get_as::<u64>("capabilities")?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandshakeResponse {
    pub server_name: String,
    pub server_version: String,
    pub selected_version: u8,
    pub capabilities: u64,
    pub deprecation_warnings: Vec<String>,
}

impl ToJson for HandshakeResponse {
    fn to_json(&self) -> Value {
        json!({
            "server_name": self.server_name,
            "server_version": self.server_version,
            "selected_version": self.selected_version,
            "capabilities": self.capabilities,
            "deprecation_warnings": self.deprecation_warnings,
        })
    }
}

impl FromJson for HandshakeResponse {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        Ok(Self {
            server_name: val.get_as::<String>("server_name")?,
            server_version: val.get_as::<String>("server_version")?,
            selected_version: val.get_as::<u8>("selected_version")?,
            capabilities: val.get_as::<u64>("capabilities")?,
            deprecation_warnings: val.get_or_default::<Vec<String>>("deprecation_warnings"),
        })
    }
}
