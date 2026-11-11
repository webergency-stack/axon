use axon_protocol::bytes::BytesMut;
use axon_protocol::codec::{AsyncStream, Decoder, Encoder, Framed};
use axon_protocol::log;
use axon_protocol::sync::CancellationToken;
use std::io;
use std::net::SocketAddr;
use webergency_stack_core::net::ws::{
    WsMessage, build_upgrade_request, build_upgrade_response, compute_accept_key, decode_frame,
    encode_frame, parse_upgrade_request,
};
use webergency_stack_core::net::{TcpListener, TcpStream};
use webergency_stack_core::rt::{select, spawn};

use crate::config::WebSocketConfig;
use crate::connector::connection::{ConnectionContext, ConnectionHandler};

/// Frame codec for WebSocket messages using `webergency_stack_core::net::ws`.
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

/// Upgrades an established stream to an RFC 6455 WebSocket stream on the server.
pub async fn accept_async<S>(mut stream: S) -> Result<Framed<S, WebSocketCodec>, io::Error>
where
    S: AsyncStream,
{
    let mut buf = [0u8; 4096];
    let mut read_len = 0;
    let mut key = None;

    loop {
        let n = stream.read(&mut buf[read_len..]).await?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "Connection closed during WebSocket handshake",
            ));
        }
        read_len += n;
        let text = String::from_utf8_lossy(&buf[..read_len]);
        if let Some(k) = parse_upgrade_request(&text) {
            key = Some(k);
            break;
        }
        if text.contains("\r\n\r\n") || read_len >= buf.len() {
            break;
        }
    }

    let key = key.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "Missing Sec-WebSocket-Key in WebSocket upgrade request",
        )
    })?;
    let accept = compute_accept_key(&key);
    let resp = build_upgrade_response(&accept);

    stream.write_all(resp.as_bytes()).await?;
    stream.flush().await?;

    Ok(Framed::new(stream, WebSocketCodec::server()))
}

/// Connects as a client to a WebSocket endpoint.
pub async fn connect_async(
    url: &str,
) -> Result<(Framed<TcpStream, WebSocketCodec>, ()), io::Error> {
    let clean = url
        .trim_start_matches("ws://")
        .trim_start_matches("http://");
    let (host_port, path) = clean
        .split_once('/')
        .map(|(h, p)| (h, format!("/{}", p)))
        .unwrap_or((clean, "/".to_string()));

    let mut stream = TcpStream::connect(host_port).await?;
    let nonce = "dGhlIHNhbXBsZSBub25jZQ==";
    let req = build_upgrade_request(host_port, &path, nonce);

    stream.write_all(req.as_bytes()).await?;
    stream.flush().await?;

    let mut resp_buf = [0u8; 2048];
    let n = stream.read(&mut resp_buf).await?;
    let resp_str = String::from_utf8_lossy(&resp_buf[..n]);
    if !resp_str.starts_with("HTTP/1.1 101") {
        return Err(io::Error::new(
            io::ErrorKind::ConnectionRefused,
            format!("WebSocket upgrade rejected by server: {}", resp_str),
        ));
    }

    Ok((Framed::new(stream, WebSocketCodec::client()), ()))
}

pub struct WebSocketConnector {
    config: WebSocketConfig,
    context: ConnectionContext,
    tls_acceptor: Option<webergency_stack_core::net::tls::TlsAcceptor>,
}

impl WebSocketConnector {
    pub fn new(config: WebSocketConfig, context: ConnectionContext) -> Self {
        Self {
            config,
            context,
            tls_acceptor: None,
        }
    }

    pub fn with_tls(
        mut self,
        tls_acceptor: Option<webergency_stack_core::net::tls::TlsAcceptor>,
    ) -> Self {
        self.tls_acceptor = tls_acceptor;
        self
    }

    pub async fn run(
        &self,
        cancel_token: CancellationToken,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let listener = TcpListener::bind(&self.config.listen_addr)?;
        log::info!(
            "WebSocket connector listening on {}",
            self.config.listen_addr
        );

        loop {
            select! {
                _ = cancel_token.cancelled() => {
                    log::info!("WebSocket connector shutting down");
                    break;
                },
                accept_res = listener.accept() => {
                    match accept_res {
                        Ok((stream, addr)) => {
                            log::debug!("WebSocket accepted connection from {}", addr);
                            let handler = ConnectionHandler::new(self.context.clone());
                            let max_frame = self.config.max_frame_size;
                            let tls = self.tls_acceptor.clone();
                            spawn(async move {
                                if let Some(acceptor) = tls {
                                    if let Ok(tls_stream) = acceptor.accept(stream).await {
                                        let _ = handler.run_websocket(tls_stream, max_frame).await;
                                    }
                                } else if let Err(e) = handler.run_websocket(stream, max_frame).await {
                                    log::debug!("WebSocket connection from {} closed: {}", addr, e);
                                }
                            });
                        }
                        Err(e) => {
                            log::warn!("WebSocket accept error: {}", e);
                        }
                    }
                }
            }
        }

        Ok(())
    }

    pub async fn local_addr(&self) -> Result<SocketAddr, std::io::Error> {
        let listener = TcpListener::bind(&self.config.listen_addr)?;
        listener.local_addr()
    }
}
