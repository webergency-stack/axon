use std::io;
use std::time::Duration;

use webergency_stack_core::net::ws::{
    WsMessage, build_upgrade_response, compute_accept_key, decode_frame, encode_frame,
    parse_upgrade_request,
};
use webergency_stack_core::rt::{mpsc, timeout};

use crate::bytes::BytesMut;
use crate::codec::{
    AsyncReadStream, AsyncStream, AsyncWriteStream, Decoder, Encoder, Framed, FramedRead,
    FramedWrite,
};

/// Wraps an `AsyncReadStream` with pre-read prefix bytes replayed before underlying socket reads.
pub struct PrefixedRead<R> {
    prefix: Vec<u8>,
    pos: usize,
    inner: R,
}

impl<R> PrefixedRead<R> {
    pub fn new(inner: R, prefix: Vec<u8>) -> Self {
        Self {
            prefix,
            pos: 0,
            inner,
        }
    }
}

impl<R: AsyncReadStream> AsyncReadStream for PrefixedRead<R> {
    async fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.pos < self.prefix.len() {
            let rem = self.prefix.len() - self.pos;
            let n = rem.min(buf.len());
            buf[..n].copy_from_slice(&self.prefix[self.pos..self.pos + n]);
            self.pos += n;
            if self.pos >= self.prefix.len() {
                self.prefix = Vec::new();
                self.pos = 0;
            }
            return Ok(n);
        }
        self.inner.read(buf).await
    }
}

/// Full-duplex stream replaying sniffed prefix bytes transparently on the read half.
pub struct PrefixedStream<S> {
    prefix: Vec<u8>,
    pos: usize,
    inner: S,
}

impl<S> PrefixedStream<S> {
    pub fn new(inner: S, prefix: Vec<u8>) -> Self {
        Self {
            prefix,
            pos: 0,
            inner,
        }
    }
}

impl<S: AsyncReadStream> AsyncReadStream for PrefixedStream<S> {
    async fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.pos < self.prefix.len() {
            let rem = self.prefix.len() - self.pos;
            let n = rem.min(buf.len());
            buf[..n].copy_from_slice(&self.prefix[self.pos..self.pos + n]);
            self.pos += n;
            if self.pos >= self.prefix.len() {
                self.prefix = Vec::new();
                self.pos = 0;
            }
            return Ok(n);
        }
        self.inner.read(buf).await
    }
}

impl<S: AsyncWriteStream> AsyncWriteStream for PrefixedStream<S> {
    async fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        self.inner.write_all(buf).await
    }

    async fn flush(&mut self) -> io::Result<()> {
        self.inner.flush().await
    }
}

impl<S: AsyncStream> AsyncStream for PrefixedStream<S> {
    type ReadHalf = PrefixedRead<S::ReadHalf>;
    type WriteHalf = S::WriteHalf;

    fn try_split_io(self) -> io::Result<(Self::ReadHalf, Self::WriteHalf)> {
        let (r, w) = self.inner.try_split_io()?;
        let rem_prefix = if self.pos < self.prefix.len() {
            self.prefix[self.pos..].to_vec()
        } else {
            Vec::new()
        };
        Ok((PrefixedRead::new(r, rem_prefix), w))
    }
}

/// RFC 6455 WebSocket frame codec backed by `webergency_stack_core::net::ws`.
#[derive(Debug, Clone)]
pub struct WebSocketCodec {
    is_server: bool,
}

impl WebSocketCodec {
    pub fn server() -> Self {
        Self { is_server: true }
    }

    pub fn client() -> Self {
        Self { is_server: false }
    }
}

impl Decoder for WebSocketCodec {
    type Item = WsMessage;
    type Error = io::Error;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        let mut v = src.to_vec();
        match decode_frame(&mut v) {
            Ok(Some(msg)) => {
                let consumed = src.len() - v.len();
                let _ = src.split_to(consumed);
                Ok(Some(msg))
            }
            Ok(None) => Ok(None),
            Err(e) => Err(io::Error::new(io::ErrorKind::InvalidData, e)),
        }
    }
}

impl Encoder<WsMessage> for WebSocketCodec {
    type Error = io::Error;

    fn encode(&mut self, item: WsMessage, dst: &mut BytesMut) -> Result<(), Self::Error> {
        let mask = if self.is_server {
            None
        } else {
            Some([0x13, 0x37, 0x42, 0x99])
        };
        let mut out = Vec::new();
        encode_frame(item.opcode(), item.payload(), mask, &mut out);
        dst.extend_from_slice(&out);
        Ok(())
    }
}

/// Byte-stream read half over WebSocket binary frames (used for MQTT-over-WebSocket).
pub struct WsByteRead<R> {
    reader: FramedRead<R, WebSocketCodec>,
    pending: Vec<u8>,
    pos: usize,
    pong_tx: mpsc::Sender<Vec<u8>>,
}

impl<R: AsyncReadStream> AsyncReadStream for WsByteRead<R> {
    async fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        if self.pos < self.pending.len() {
            let rem = self.pending.len() - self.pos;
            let n = rem.min(buf.len());
            buf[..n].copy_from_slice(&self.pending[self.pos..self.pos + n]);
            self.pos += n;
            if self.pos >= self.pending.len() {
                self.pending.clear();
                self.pos = 0;
            }
            return Ok(n);
        }

        loop {
            match self.reader.next().await {
                Some(Ok(WsMessage::Binary(b))) if !b.is_empty() => {
                    let n = b.len().min(buf.len());
                    buf[..n].copy_from_slice(&b[..n]);
                    if n < b.len() {
                        self.pending = b;
                        self.pos = n;
                    }
                    return Ok(n);
                }
                Some(Ok(WsMessage::Ping(payload))) => {
                    let _ = self.pong_tx.try_send(payload);
                }
                Some(Ok(WsMessage::Close(_))) | None => return Ok(0),
                Some(Err(e)) => return Err(e),
                _ => {}
            }
        }
    }
}

/// Byte-stream write half over WebSocket binary frames (used for MQTT-over-WebSocket).
pub struct WsByteWrite<W> {
    writer: FramedWrite<W, WebSocketCodec>,
    pong_rx: mpsc::Receiver<Vec<u8>>,
}

impl<W: AsyncWriteStream> AsyncWriteStream for WsByteWrite<W> {
    async fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        while let Some(pong) = self.pong_rx.try_recv() {
            self.writer.send(WsMessage::Pong(pong)).await?;
        }
        if !buf.is_empty() {
            self.writer.send(WsMessage::Binary(buf.to_vec())).await?;
        }
        Ok(())
    }

    async fn flush(&mut self) -> io::Result<()> {
        while let Some(pong) = self.pong_rx.try_recv() {
            self.writer.send(WsMessage::Pong(pong)).await?;
        }
        self.writer.flush::<WsMessage>().await
    }
}

/// Adapts an upgraded WebSocket connection into a raw `AsyncStream` for MQTT-over-WebSocket.
pub struct WsByteStream<S> {
    framed: Framed<S, WebSocketCodec>,
    pending: Vec<u8>,
    pos: usize,
}

impl<S> WsByteStream<S> {
    pub fn new(framed: Framed<S, WebSocketCodec>) -> Self {
        Self {
            framed,
            pending: Vec::new(),
            pos: 0,
        }
    }
}

impl<S: AsyncStream> AsyncReadStream for WsByteStream<S> {
    async fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        if self.pos < self.pending.len() {
            let rem = self.pending.len() - self.pos;
            let n = rem.min(buf.len());
            buf[..n].copy_from_slice(&self.pending[self.pos..self.pos + n]);
            self.pos += n;
            if self.pos >= self.pending.len() {
                self.pending.clear();
                self.pos = 0;
            }
            return Ok(n);
        }

        loop {
            match self.framed.next().await {
                Some(Ok(WsMessage::Binary(b))) if !b.is_empty() => {
                    let n = b.len().min(buf.len());
                    buf[..n].copy_from_slice(&b[..n]);
                    if n < b.len() {
                        self.pending = b;
                        self.pos = n;
                    }
                    return Ok(n);
                }
                Some(Ok(WsMessage::Ping(payload))) => {
                    self.framed.send(WsMessage::Pong(payload)).await?;
                }
                Some(Ok(WsMessage::Close(_))) | None => return Ok(0),
                Some(Err(e)) => return Err(e),
                _ => {}
            }
        }
    }
}

impl<S: AsyncStream> AsyncWriteStream for WsByteStream<S> {
    async fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        if !buf.is_empty() {
            self.framed.send(WsMessage::Binary(buf.to_vec())).await?;
        }
        Ok(())
    }

    async fn flush(&mut self) -> io::Result<()> {
        self.framed.flush::<WsMessage>().await
    }
}

impl<S: AsyncStream> AsyncStream for WsByteStream<S> {
    type ReadHalf = WsByteRead<S::ReadHalf>;
    type WriteHalf = WsByteWrite<S::WriteHalf>;

    fn try_split_io(self) -> io::Result<(Self::ReadHalf, Self::WriteHalf)> {
        let (writer, reader) = self.framed.try_split()?;
        let (pong_tx, pong_rx) = mpsc::channel(16);
        let rem_pending = if self.pos < self.pending.len() {
            self.pending[self.pos..].to_vec()
        } else {
            Vec::new()
        };
        Ok((
            WsByteRead {
                reader,
                pending: rem_pending,
                pos: 0,
                pong_tx,
            },
            WsByteWrite { writer, pong_rx },
        ))
    }
}

pub enum SniffedConnection<S> {
    AxonBinary(PrefixedStream<S>),
    AxonWebSocket(Framed<PrefixedStream<S>, WebSocketCodec>),
    Mqtt(PrefixedStream<S>),
    MqttOverWs(WsByteStream<PrefixedStream<S>>),
    HttpProbe { stream: S, request_head: String },
}

/// Peeks the initial client bytes on a single port to classify:
/// - `0xA8` (`0xA801`) or `0x01`/`0x02` (`CompactFrame`) -> Axon Binary
/// - `0x10` (`CONNECT`) -> Native MQTT v3.1.1 / v5.0
/// - HTTP ASCII (`GET `, `HEAD `, etc.) -> WebSocket (`axon` or `mqtt` subprotocol) or HTTP probe
pub async fn sniff_and_upgrade<S: AsyncStream>(
    mut stream: S,
    sniff_timeout: Duration,
) -> io::Result<SniffedConnection<S>> {
    timeout(sniff_timeout, sniff_inner(&mut stream))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "protocol sniff timed out"))?
        .map(|kind| match kind {
            RawSniff::AxonBinary(prefix) => {
                SniffedConnection::AxonBinary(PrefixedStream::new(stream, prefix))
            }
            RawSniff::Mqtt(prefix) => SniffedConnection::Mqtt(PrefixedStream::new(stream, prefix)),
            RawSniff::WebSocket {
                trailing,
                is_mqtt_subproto,
            } => {
                let prefixed = PrefixedStream::new(stream, trailing);
                let ws_framed = Framed::new(prefixed, WebSocketCodec::server());
                if is_mqtt_subproto {
                    SniffedConnection::MqttOverWs(WsByteStream::new(ws_framed))
                } else {
                    SniffedConnection::AxonWebSocket(ws_framed)
                }
            }
            RawSniff::HttpProbe(request_head) => SniffedConnection::HttpProbe {
                stream,
                request_head,
            },
        })
}

enum RawSniff {
    AxonBinary(Vec<u8>),
    Mqtt(Vec<u8>),
    WebSocket {
        trailing: Vec<u8>,
        is_mqtt_subproto: bool,
    },
    HttpProbe(String),
}

async fn sniff_inner<S: AsyncStream>(stream: &mut S) -> io::Result<RawSniff> {
    let mut buf = [0u8; 4096];
    let n = stream.read(&mut buf).await?;
    if n == 0 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "connection closed before first byte",
        ));
    }

    let first = buf[0];

    if first == 0xA8 || first == 0x01 || first == 0x02 {
        return Ok(RawSniff::AxonBinary(buf[..n].to_vec()));
    }

    if first == 0x10 {
        return Ok(RawSniff::Mqtt(buf[..n].to_vec()));
    }

    if matches!(first, b'G' | b'P' | b'H' | b'O' | b'D') {
        let mut read_len = n;
        let header_end = loop {
            if let Some(pos) = find_double_crlf(&buf[..read_len]) {
                break pos;
            }
            if read_len >= buf.len() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "HTTP header exceeds 4096 bytes",
                ));
            }
            let more = stream.read(&mut buf[read_len..]).await?;
            if more == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "connection closed during HTTP header read",
                ));
            }
            read_len += more;
        };

        let head_str = String::from_utf8_lossy(&buf[..header_end]).into_owned();
        let trailing = buf[header_end..read_len].to_vec();

        if let Some(ws_key) = parse_upgrade_request(&head_str) {
            let accept = compute_accept_key(&ws_key);
            let is_mqtt_subproto = requests_mqtt_subprotocol(&head_str);
            let resp = if is_mqtt_subproto {
                format!(
                    "HTTP/1.1 101 Switching Protocols\r\n\
                     Upgrade: websocket\r\n\
                     Connection: Upgrade\r\n\
                     Sec-WebSocket-Accept: {}\r\n\
                     Sec-WebSocket-Protocol: mqtt\r\n\r\n",
                    accept
                )
            } else {
                build_upgrade_response(&accept)
            };
            stream.write_all(resp.as_bytes()).await?;
            stream.flush().await?;
            return Ok(RawSniff::WebSocket {
                trailing,
                is_mqtt_subproto,
            });
        }

        return Ok(RawSniff::HttpProbe(head_str));
    }

    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        format!("unrecognized protocol prefix byte 0x{:02X}", first),
    ))
}

fn find_double_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(4)
        .position(|w| w == b"\r\n\r\n")
        .map(|idx| idx + 4)
}

fn requests_mqtt_subprotocol(headers: &str) -> bool {
    for line in headers.lines() {
        if let Some((name, val)) = line.split_once(':')
            && name.trim().eq_ignore_ascii_case("sec-websocket-protocol")
        {
            for proto in val.split(',') {
                let p = proto.trim();
                if p.eq_ignore_ascii_case("mqtt") || p.eq_ignore_ascii_case("mqttv3.1") {
                    return true;
                }
            }
        }
    }
    false
}
