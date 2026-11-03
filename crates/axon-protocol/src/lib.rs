pub mod codec;
pub mod error;
pub mod frame;
pub mod opcodes;

pub use codec::AxonFrameCodec;
pub use error::AxonCodecError;
pub use frame::{AxonFrame, CompactFrame, FrameFlags, StandardFrame};
pub use opcodes::{
    CompactOpcode, HandshakeRequest, HandshakeResponse, MAGIC, MAX_PROTOCOL_VERSION,
    MIN_PROTOCOL_VERSION, PROTOCOL_VERSION, StandardOpcode, capabilities, flags,
};
