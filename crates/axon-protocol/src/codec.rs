use std::future::Future;
use std::io;

use webergency_stack_core::codec::crc32::crc32;

use crate::bytes::BytesMut;
use crate::error::AxonCodecError;
use crate::frame::{AxonFrame, CompactFrame, FrameFlags, StandardFrame};
use crate::opcodes::{
    COMPACT_FRAME_LEN, CompactOpcode, MAGIC, PROTOCOL_VERSION, STANDARD_HEADER_LEN, StandardOpcode,
    flags,
};

pub const DEFAULT_MAX_FRAME_SIZE: usize = 16 * 1024 * 1024; // 16 MB

/// Zero-dependency frame decoder trait.
pub trait Decoder {
    type Item;
    type Error: From<io::Error>;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error>;
}

/// Zero-dependency frame encoder trait.
pub trait Encoder<Item> {
    type Error: From<io::Error>;

    fn encode(&mut self, item: Item, dst: &mut BytesMut) -> Result<(), Self::Error>;
}

/// Async read half transport trait for `FramedRead` and `Framed`.
pub trait AsyncReadStream: Send + 'static {
    fn read(&mut self, buf: &mut [u8]) -> impl Future<Output = io::Result<usize>> + Send;
}

/// Async write half transport trait for `FramedWrite` and `Framed`.
pub trait AsyncWriteStream: Send + 'static {
    fn write_all(&mut self, buf: &[u8]) -> impl Future<Output = io::Result<()>> + Send;

    fn flush(&mut self) -> impl Future<Output = io::Result<()>> + Send;
}

/// Async full-duplex transport stream abstraction for `Framed`.
pub trait AsyncStream: AsyncReadStream + AsyncWriteStream + Sized {
    type ReadHalf: AsyncReadStream;
    type WriteHalf: AsyncWriteStream;

    fn try_split_io(self) -> io::Result<(Self::ReadHalf, Self::WriteHalf)>;
}

impl AsyncReadStream for webergency_stack_core::net::TcpStream {
    fn read(&mut self, buf: &mut [u8]) -> impl Future<Output = io::Result<usize>> + Send {
        webergency_stack_core::net::TcpStream::read(self, buf)
    }
}

impl AsyncWriteStream for webergency_stack_core::net::TcpStream {
    fn write_all(&mut self, buf: &[u8]) -> impl Future<Output = io::Result<()>> + Send {
        webergency_stack_core::net::TcpStream::write_all(self, buf)
    }

    fn flush(&mut self) -> impl Future<Output = io::Result<()>> + Send {
        webergency_stack_core::net::TcpStream::flush(self)
    }
}

impl AsyncStream for webergency_stack_core::net::TcpStream {
    type ReadHalf = Self;
    type WriteHalf = Self;

    fn try_split_io(self) -> io::Result<(Self::ReadHalf, Self::WriteHalf)> {
        let writer = self.try_clone()?;
        Ok((self, writer))
    }
}

impl AsyncReadStream for webergency_stack_core::net::tls::AsyncTlsReadHalf {
    fn read(&mut self, buf: &mut [u8]) -> impl Future<Output = io::Result<usize>> + Send {
        webergency_stack_core::net::tls::AsyncTlsReadHalf::read(self, buf)
    }
}

impl AsyncWriteStream for webergency_stack_core::net::tls::AsyncTlsWriteHalf {
    fn write_all(&mut self, buf: &[u8]) -> impl Future<Output = io::Result<()>> + Send {
        webergency_stack_core::net::tls::AsyncTlsWriteHalf::write_all(self, buf)
    }

    fn flush(&mut self) -> impl Future<Output = io::Result<()>> + Send {
        webergency_stack_core::net::tls::AsyncTlsWriteHalf::flush(self)
    }
}

impl AsyncReadStream for webergency_stack_core::net::tls::AsyncTlsStream {
    fn read(&mut self, buf: &mut [u8]) -> impl Future<Output = io::Result<usize>> + Send {
        webergency_stack_core::net::tls::AsyncTlsStream::read(self, buf)
    }
}

impl AsyncWriteStream for webergency_stack_core::net::tls::AsyncTlsStream {
    fn write_all(&mut self, buf: &[u8]) -> impl Future<Output = io::Result<()>> + Send {
        webergency_stack_core::net::tls::AsyncTlsStream::write_all(self, buf)
    }

    fn flush(&mut self) -> impl Future<Output = io::Result<()>> + Send {
        webergency_stack_core::net::tls::AsyncTlsStream::flush(self)
    }
}

impl AsyncStream for webergency_stack_core::net::tls::AsyncTlsStream {
    type ReadHalf = webergency_stack_core::net::tls::AsyncTlsReadHalf;
    type WriteHalf = webergency_stack_core::net::tls::AsyncTlsWriteHalf;

    fn try_split_io(self) -> io::Result<(Self::ReadHalf, Self::WriteHalf)> {
        webergency_stack_core::net::tls::AsyncTlsStream::try_split_io(self)
    }
}

/// Write half of a split `Framed` transport.
pub struct FramedWrite<S, C> {
    stream: S,
    codec: C,
    write_buf: BytesMut,
}

impl<S: AsyncWriteStream, C> FramedWrite<S, C> {
    pub async fn feed<I>(&mut self, item: I) -> Result<(), C::Error>
    where
        C: Encoder<I>,
    {
        self.codec.encode(item, &mut self.write_buf)
    }

    pub async fn flush<I>(&mut self) -> Result<(), C::Error>
    where
        C: Encoder<I>,
    {
        if !self.write_buf.is_empty() {
            self.stream.write_all(&self.write_buf).await?;
            self.write_buf.clear();
        }
        self.stream.flush().await?;
        Ok(())
    }

    pub async fn send<I>(&mut self, item: I) -> Result<(), C::Error>
    where
        C: Encoder<I>,
    {
        self.codec.encode(item, &mut self.write_buf)?;
        if !self.write_buf.is_empty() {
            self.stream.write_all(&self.write_buf).await?;
            self.write_buf.clear();
        }
        self.stream.flush().await?;
        Ok(())
    }
}

const DIRECT_READ_CHUNK_SIZE: usize = 65536;

/// Read half of a split `Framed` transport.
pub struct FramedRead<S, C> {
    stream: S,
    codec: C,
    read_buf: BytesMut,
}

impl<S: AsyncReadStream, C: Decoder> FramedRead<S, C> {
    /// Synchronously decodes the next already-buffered frame in `read_buf` without reading from `stream`.
    #[inline]
    pub fn try_next(&mut self) -> Result<Option<C::Item>, C::Error> {
        self.codec.decode(&mut self.read_buf)
    }

    pub async fn next(&mut self) -> Option<Result<C::Item, C::Error>> {
        loop {
            match self.codec.decode(&mut self.read_buf) {
                Ok(Some(item)) => return Some(Ok(item)),
                Ok(None) => {}
                Err(e) => return Some(Err(e)),
            }

            let chunk = self.read_buf.write_buf(DIRECT_READ_CHUNK_SIZE);
            match self.stream.read(chunk).await {
                Ok(0) => {
                    if self.read_buf.is_empty() {
                        return None;
                    }
                    match self.codec.decode(&mut self.read_buf) {
                        Ok(Some(item)) => return Some(Ok(item)),
                        Ok(None) => {
                            self.read_buf.clear();
                            return None;
                        }
                        Err(e) => return Some(Err(e)),
                    }
                }
                Ok(n) => {
                    self.read_buf.advance_mut(n);
                }
                Err(e) => return Some(Err(e.into())),
            }
        }
    }
}

/// Full-duplex framed transport combining an `AsyncStream` and a `Decoder` + `Encoder`.
pub struct Framed<S, C> {
    stream: S,
    codec: C,
    read_buf: BytesMut,
    write_buf: BytesMut,
}

impl<S, C> Framed<S, C> {
    pub fn new(stream: S, codec: C) -> Self {
        Self {
            stream,
            codec,
            read_buf: BytesMut::with_capacity(DIRECT_READ_CHUNK_SIZE),
            write_buf: BytesMut::with_capacity(DIRECT_READ_CHUNK_SIZE),
        }
    }

    pub fn into_inner(self) -> S {
        self.stream
    }
}

pub type FramedSplit<S, C> = (
    FramedWrite<<S as AsyncStream>::WriteHalf, C>,
    FramedRead<<S as AsyncStream>::ReadHalf, C>,
);

impl<S: AsyncStream, C: Clone> Framed<S, C> {
    pub fn try_split(self) -> io::Result<FramedSplit<S, C>> {
        let (read_stream, write_stream) = self.stream.try_split_io()?;
        let writer = FramedWrite {
            stream: write_stream,
            codec: self.codec.clone(),
            write_buf: self.write_buf,
        };
        let reader = FramedRead {
            stream: read_stream,
            codec: self.codec,
            read_buf: self.read_buf,
        };
        Ok((writer, reader))
    }
}

impl<S: AsyncStream, C: Decoder> Framed<S, C> {
    pub async fn next(&mut self) -> Option<Result<C::Item, C::Error>> {
        loop {
            match self.codec.decode(&mut self.read_buf) {
                Ok(Some(item)) => return Some(Ok(item)),
                Ok(None) => {}
                Err(e) => return Some(Err(e)),
            }

            let chunk = self.read_buf.write_buf(DIRECT_READ_CHUNK_SIZE);
            match self.stream.read(chunk).await {
                Ok(0) => {
                    if self.read_buf.is_empty() {
                        return None;
                    }
                    match self.codec.decode(&mut self.read_buf) {
                        Ok(Some(item)) => return Some(Ok(item)),
                        Ok(None) => {
                            self.read_buf.clear();
                            return None;
                        }
                        Err(e) => return Some(Err(e)),
                    }
                }
                Ok(n) => {
                    self.read_buf.advance_mut(n);
                }
                Err(e) => return Some(Err(e.into())),
            }
        }
    }
}

impl<S: AsyncStream, C> Framed<S, C> {
    pub async fn feed<I>(&mut self, item: I) -> Result<(), C::Error>
    where
        C: Encoder<I>,
    {
        self.codec.encode(item, &mut self.write_buf)
    }

    pub async fn flush<I>(&mut self) -> Result<(), C::Error>
    where
        C: Encoder<I>,
    {
        if !self.write_buf.is_empty() {
            self.stream.write_all(&self.write_buf).await?;
            self.write_buf.clear();
        }
        self.stream.flush().await?;
        Ok(())
    }

    pub async fn send<I>(&mut self, item: I) -> Result<(), C::Error>
    where
        C: Encoder<I>,
    {
        self.codec.encode(item, &mut self.write_buf)?;
        if !self.write_buf.is_empty() {
            self.stream.write_all(&self.write_buf).await?;
            self.write_buf.clear();
        }
        self.stream.flush().await?;
        Ok(())
    }
}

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
        if !(crate::opcodes::MIN_PROTOCOL_VERSION..=crate::opcodes::MAX_PROTOCOL_VERSION)
            .contains(&version)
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

        let computed_header_crc = (crc32(&src[0..14]) & 0xFFFF) as u16;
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
            let computed_payload_crc = crc32(&data);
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

                let header_crc = (crc32(&header[0..14]) & 0xFFFF) as u16;
                header[14..16].copy_from_slice(&header_crc.to_be_bytes());

                dst.extend_from_slice(&header);
                dst.extend_from_slice(&standard.payload);

                if standard.flags.integrity_crc32 {
                    let payload_crc = crc32(&standard.payload);
                    dst.put_u32(payload_crc);
                }

                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};

    use webergency_stack_core::rt::block_on;

    use crate::bytes::Bytes;

    use super::*;

    #[derive(Clone, Default)]
    struct MemoryStream {
        buf: Arc<Mutex<VecDeque<u8>>>,
    }

    impl AsyncReadStream for MemoryStream {
        fn read(&mut self, out: &mut [u8]) -> impl Future<Output = io::Result<usize>> + Send {
            let res = io::Read::read(&mut *self.buf.lock().unwrap(), out);
            std::future::ready(res)
        }
    }

    impl AsyncWriteStream for MemoryStream {
        fn write_all(&mut self, data: &[u8]) -> impl Future<Output = io::Result<()>> + Send {
            self.buf.lock().unwrap().extend(data);
            std::future::ready(Ok(()))
        }

        fn flush(&mut self) -> impl Future<Output = io::Result<()>> + Send {
            std::future::ready(Ok(()))
        }
    }

    impl AsyncStream for MemoryStream {
        type ReadHalf = Self;
        type WriteHalf = Self;

        fn try_split_io(self) -> io::Result<(Self::ReadHalf, Self::WriteHalf)> {
            let writer = self.clone();
            Ok((self, writer))
        }
    }

    fn assert_future_send<F: Future + Send>(_: F) {}

    fn check_stream_futures_send<S: AsyncStream>(mut framed: Framed<S, AxonFrameCodec>) {
        assert_future_send(framed.next());
        assert_future_send(framed.send(AxonFrame::Compact(CompactFrame::new_ping(false))));
        assert_future_send(framed.flush::<AxonFrame>());
        if let Ok((mut writer, mut reader)) = framed.try_split() {
            assert_future_send(reader.next());
            assert_future_send(writer.send(AxonFrame::Compact(CompactFrame::new_pong(true))));
            assert_future_send(writer.flush::<AxonFrame>());
        }
    }

    #[test]
    fn framed_rpitit_roundtrip_and_send_bounds() {
        let _ = check_stream_futures_send::<webergency_stack_core::net::TcpStream>;
        let _ = check_stream_futures_send::<webergency_stack_core::net::tls::AsyncTlsStream>;

        block_on(async {
            let mut framed = Framed::new(MemoryStream::default(), AxonFrameCodec::default());
            let ping = AxonFrame::Compact(CompactFrame::new_ping(true));
            framed.send(ping.clone()).await.unwrap();
            let decoded_ping = framed.next().await.unwrap().unwrap();
            assert_eq!(decoded_ping, ping);

            let (mut writer, mut reader) = framed.try_split().unwrap();
            let std_frame = AxonFrame::Standard(StandardFrame {
                opcode: StandardOpcode::Publish,
                flags: FrameFlags {
                    integrity_crc32: true,
                    ..Default::default()
                },
                correlation_id: 42,
                payload: Bytes::from_static(b"hello"),
            });
            writer.feed(std_frame.clone()).await.unwrap();
            writer.flush::<AxonFrame>().await.unwrap();

            let decoded_std = reader.next().await.unwrap().unwrap();
            assert_eq!(decoded_std, std_frame);
        });
    }

    #[test]
    fn framed_64kib_direct_socket_read_with_live_zero_copy_slices() {
        block_on(async {
            let framed = Framed::new(MemoryStream::default(), AxonFrameCodec::default());
            let (mut writer, mut reader) = framed.try_split().unwrap();

            // Feed 160 x 1 KiB frames (~162 KiB total -> spans 3 x 64 KiB direct socket reads)
            let mut expected = Vec::with_capacity(160);
            for i in 0..160u32 {
                let mut body = vec![0u8; 1024];
                body[0..4].copy_from_slice(&i.to_be_bytes());
                body[1020..1024].copy_from_slice(&(i ^ 0xDEAD_BEEF).to_be_bytes());
                let payload = Bytes::from(body);
                expected.push((i, payload.clone()));
                writer
                    .feed(AxonFrame::Standard(StandardFrame::new(
                        StandardOpcode::Publish,
                        i,
                        payload,
                    )))
                    .await
                    .unwrap();
            }
            writer.flush::<AxonFrame>().await.unwrap();

            // Hold decoded zero-copy `Bytes` slices alive across subsequent 64 KiB reads
            let mut retained = Vec::with_capacity(160);
            for _ in 0..160 {
                match reader.next().await.unwrap().unwrap() {
                    AxonFrame::Standard(f) => retained.push((f.correlation_id, f.payload)),
                    other => panic!("expected Standard frame, got {other:?}"),
                }
            }
            assert_eq!(retained, expected);

            // Drop retained slices and verify unique-Arc buffer reuse on next read cycle
            drop(retained);
            let tail = AxonFrame::Standard(StandardFrame::new(
                StandardOpcode::PubAck,
                999,
                Bytes::from_static(b"ok"),
            ));
            writer.send(tail.clone()).await.unwrap();
            assert_eq!(reader.next().await.unwrap().unwrap(), tail);
            assert!(reader.next().await.is_none());
        });
    }
}
