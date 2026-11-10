#![allow(unused_parens)]

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;

use axon_protocol::codec::AsyncStream;
use webergency_stack_core::net::TcpStream;
use webergency_stack_core::net::tls::{
    TlsClientConfig, TlsServerConfig, TlsStream, TrafficCipher,
};
use webergency_stack_core::rt::{AsyncMutex, spawn_blocking};
use webergency_stack_core::security::crypto::x509::{
    RootCertStore, X509Certificate, parse_pkcs8_ed25519_pem,
};

use crate::config::TlsConfig;

struct TlsReadState {
    read_cipher: TrafficCipher,
    raw_read_buf: Vec<u8>,
    expected_record_len: Option<usize>,
    plain_buf: Vec<u8>,
    plain_pos: usize,
    read_eof: bool,
}

struct TlsWriteState {
    write_cipher: TrafficCipher,
    write_buf: Vec<u8>,
}

/// Asynchronous TLS 1.3 stream wrapping a `webergency_stack_core::net::TcpStream` with record framing encryption.
pub struct AsyncTlsStream {
    stream: TcpStream,
    read_state: Arc<AsyncMutex<TlsReadState>>,
    write_state: Arc<AsyncMutex<TlsWriteState>>,
    pub negotiated_cipher_suite: u16,
    pub peer_certificate: Option<X509Certificate>,
}

impl AsyncTlsStream {
    pub fn new(
        stream: TcpStream,
        read_cipher: TrafficCipher,
        write_cipher: TrafficCipher,
        negotiated_cipher_suite: u16,
        peer_certificate: Option<X509Certificate>,
    ) -> Self {
        Self {
            stream,
            read_state: Arc::new(AsyncMutex::new(TlsReadState {
                read_cipher,
                raw_read_buf: Vec::with_capacity(16384),
                expected_record_len: None,
                plain_buf: Vec::new(),
                plain_pos: 0,
                read_eof: false,
            })),
            write_state: Arc::new(AsyncMutex::new(TlsWriteState {
                write_cipher,
                write_buf: Vec::with_capacity(16448),
            })),
            negotiated_cipher_suite,
            peer_certificate,
        }
    }

    pub fn get_ref(&self) -> &TcpStream {
        &self.stream
    }

    pub fn get_mut(&mut self) -> &mut TcpStream {
        &mut self.stream
    }

    pub async fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let mut r = self.read_state.lock().await;

        // 1. Return any remaining decrypted plaintext
        if r.plain_pos < r.plain_buf.len() {
            let available = r.plain_buf.len() - r.plain_pos;
            let to_copy = std::cmp::min(buf.len(), available);
            buf[..to_copy].copy_from_slice(&r.plain_buf[r.plain_pos..r.plain_pos + to_copy]);
            r.plain_pos += to_copy;
            if r.plain_pos == r.plain_buf.len() {
                r.plain_buf.clear();
                r.plain_pos = 0;
            }
            return Ok(to_copy);
        }

        if r.read_eof {
            return Ok(0);
        }

        loop {
            // 2. Read 5-byte TLS header to determine record body length
            if r.expected_record_len.is_none() {
                while r.raw_read_buf.len() < 5 {
                    let mut chunk = [0u8; 5];
                    let needed = 5 - r.raw_read_buf.len();
                    let n = self.stream.read(&mut chunk[..needed]).await?;
                    if n == 0 {
                        if r.raw_read_buf.is_empty() {
                            r.read_eof = true;
                            return Ok(0);
                        } else {
                            return Err(io::Error::new(
                                io::ErrorKind::UnexpectedEof,
                                "TLS record header truncated",
                            ));
                        }
                    }
                    r.raw_read_buf.extend_from_slice(&chunk[..n]);
                }

                let body_len = u16::from_be_bytes([r.raw_read_buf[3], r.raw_read_buf[4]]) as usize;
                r.expected_record_len = Some(5 + body_len);
                r.raw_read_buf.reserve(body_len);
            }

            // 3. Read the encrypted record payload
            let total_len = r.expected_record_len.unwrap();
            while r.raw_read_buf.len() < total_len {
                let needed = total_len - r.raw_read_buf.len();
                let mut chunk = [0u8; 8192];
                let to_read = std::cmp::min(needed, chunk.len());
                let n = self.stream.read(&mut chunk[..to_read]).await?;
                if n == 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "TLS record payload truncated",
                    ));
                }
                r.raw_read_buf.extend_from_slice(&chunk[..n]);
            }

            // 4. Decrypt record
            let mut header = [0u8; 5];
            header.copy_from_slice(&r.raw_read_buf[..5]);
            let payload_slice = r.raw_read_buf[5..total_len].to_vec();
            let decrypt_res = r.read_cipher.decrypt_record(&header, &payload_slice);

            r.raw_read_buf.clear();
            r.expected_record_len = None;

            let (inner_type, plain) =
                decrypt_res.map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

            match inner_type {
                23 => {
                    if plain.is_empty() {
                        continue;
                    }
                    r.plain_buf = plain;
                    r.plain_pos = 0;
                    let available = r.plain_buf.len();
                    let to_copy = std::cmp::min(buf.len(), available);
                    buf[..to_copy].copy_from_slice(&r.plain_buf[..to_copy]);
                    r.plain_pos = to_copy;
                    if r.plain_pos == r.plain_buf.len() {
                        r.plain_buf.clear();
                        r.plain_pos = 0;
                    }
                    return Ok(to_copy);
                }
                21 => {
                    r.read_eof = true;
                    return Ok(0);
                }
                22 => {
                    continue;
                }
                _ => {
                    continue;
                }
            }
        }
    }

    pub async fn write_all(&mut self, mut buf: &[u8]) -> io::Result<()> {
        let mut w = self.write_state.lock().await;
        while !buf.is_empty() {
            let chunk_len = std::cmp::min(buf.len(), 16384);
            let mut encrypted = Vec::with_capacity(chunk_len + 32);
            w.write_cipher
                .encrypt_record_into(23, &buf[..chunk_len], &mut encrypted);
            w.write_buf.clear();
            self.stream.write_all(&encrypted).await?;
            buf = &buf[chunk_len..];
        }
        Ok(())
    }

    pub async fn flush(&mut self) -> io::Result<()> {
        self.stream.flush().await
    }
}

impl AsyncStream for AsyncTlsStream {
    fn read<'a>(
        &'a mut self,
        buf: &'a mut [u8],
    ) -> Pin<Box<dyn Future<Output = io::Result<usize>> + Send + 'a>> {
        Box::pin(async move { AsyncTlsStream::read(self, buf).await })
    }

    fn write_all<'a>(
        &'a mut self,
        buf: &'a [u8],
    ) -> Pin<Box<dyn Future<Output = io::Result<()>> + Send + 'a>> {
        Box::pin(async move { AsyncTlsStream::write_all(self, buf).await })
    }

    fn flush<'a>(&'a mut self) -> Pin<Box<dyn Future<Output = io::Result<()>> + Send + 'a>> {
        Box::pin(async move { AsyncTlsStream::flush(self).await })
    }

    fn split_io(self) -> (Self, Self) {
        let cloned_tcp = self
            .stream
            .try_clone()
            .expect("Failed to clone TcpStream in AsyncTlsStream::split_io");
        let other = Self {
            stream: cloned_tcp,
            read_state: self.read_state.clone(),
            write_state: self.write_state.clone(),
            negotiated_cipher_suite: self.negotiated_cipher_suite,
            peer_certificate: self.peer_certificate.clone(),
        };
        (self, other)
    }
}

/// TLS Acceptor for incoming connections.
#[derive(Clone)]
pub struct TlsAcceptor {
    config: Arc<TlsServerConfig>,
}

impl TlsAcceptor {
    pub fn new(config: TlsServerConfig) -> Self {
        Self {
            config: Arc::new(config),
        }
    }

    pub async fn accept(
        &self,
        stream: TcpStream,
    ) -> Result<AsyncTlsStream, Box<dyn std::error::Error + Send + Sync>> {
        let config = self.config.clone();
        let std_stream = stream.try_clone_std()?;
        drop(stream);
        std_stream.set_nonblocking(false)?;

        let (std_stream, read_cipher, write_cipher, suite, peer_cert) = spawn_blocking(move || {
            let tls = TlsStream::accept(std_stream, &config)
                .map_err(|e| io::Error::new(io::ErrorKind::ConnectionAborted, e))?;
            Ok::<_, io::Error>(tls.into_parts())
        })
        .await
        .map_err(|e| io::Error::other(e.to_string()))??;

        std_stream.set_nonblocking(true)?;
        let core_stream = TcpStream::from_std(std_stream)?;
        Ok(AsyncTlsStream::new(
            core_stream,
            read_cipher,
            write_cipher,
            suite,
            peer_cert,
        ))
    }
}

pub fn create_tls_acceptor(
    config: &TlsConfig,
) -> Result<TlsAcceptor, Box<dyn std::error::Error + Send + Sync>> {
    let cert_pem = std::fs::read_to_string(&config.cert_path)?;
    let certs = X509Certificate::from_pem_bundle(&cert_pem)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    if certs.is_empty() {
        return Err("No certificates found in certificate file".into());
    }
    let cert_chain_der: Vec<Vec<u8>> = certs.into_iter().map(|c| c.raw_der).collect();

    let key_pem = std::fs::read_to_string(&config.key_path)?;
    let keypair = parse_pkcs8_ed25519_pem(&key_pem)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

    let mut server_config = TlsServerConfig::new(cert_chain_der, keypair);

    if config.require_client_cert {
        let ca_path = config
            .ca_cert_path
            .as_ref()
            .ok_or("require_client_cert is true but ca_cert_path is not provided")?;
        let ca_pem = std::fs::read_to_string(ca_path)?;
        let mut root_store = RootCertStore::new();
        root_store
            .add_pem_bundle(&ca_pem)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        server_config = server_config.with_client_auth(Arc::new(root_store), true);
    } else if let Some(ref ca_path) = config.ca_cert_path {
        let ca_pem = std::fs::read_to_string(ca_path)?;
        let mut root_store = RootCertStore::new();
        root_store
            .add_pem_bundle(&ca_pem)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        server_config = server_config.with_client_auth(Arc::new(root_store), false);
    }

    Ok(TlsAcceptor::new(server_config))
}

/// Connects to a TLS server asynchronously using `TlsClientConfig`.
pub async fn connect_tls(
    addr: SocketAddr,
    domain: &str,
    client_config: &TlsClientConfig,
) -> Result<AsyncTlsStream, Box<dyn std::error::Error + Send + Sync>> {
    let tcp_stream = TcpStream::connect(addr).await?;
    let std_stream = tcp_stream.try_clone_std()?;
    drop(tcp_stream);
    std_stream.set_nonblocking(false)?;
    let domain_string = domain.to_string();
    let config = client_config.clone();

    let (std_stream, read_cipher, write_cipher, suite, peer_cert) = spawn_blocking(move || {
        let tls = TlsStream::connect_with_config(std_stream, &domain_string, &config)
            .map_err(|e| io::Error::new(io::ErrorKind::ConnectionAborted, e))?;
        Ok::<_, io::Error>(tls.into_parts())
    })
    .await
    .map_err(|e| io::Error::other(e.to_string()))??;

    std_stream.set_nonblocking(true)?;
    let core_stream = TcpStream::from_std(std_stream)?;
    Ok(AsyncTlsStream::new(
        core_stream,
        read_cipher,
        write_cipher,
        suite,
        peer_cert,
    ))
}
