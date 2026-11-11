use axon_protocol::log;
use axon_protocol::sync::CancellationToken;
use std::net::SocketAddr;
use webergency_stack_core::net::TcpListener;
use webergency_stack_core::rt::{select, spawn};

use crate::config::LowBandwidthConfig;
use crate::connector::connection::{ConnectionContext, ConnectionHandler};

pub struct LowBandwidthConnector {
    config: LowBandwidthConfig,
    context: ConnectionContext,
    tls_acceptor: Option<webergency_stack_core::net::tls::TlsAcceptor>,
}

impl LowBandwidthConnector {
    pub fn new(config: LowBandwidthConfig, context: ConnectionContext) -> Self {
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
            "LowBandwidth connector listening on {}",
            self.config.listen_addr
        );

        loop {
            select! {
                _ = cancel_token.cancelled() => {
                    log::info!("LowBandwidth connector shutting down");
                    break;
                },
                accept_res = listener.accept() => {
                    match accept_res {
                        Ok((stream, addr)) => {
                            log::debug!("LowBandwidth accepted connection from {}", addr);
                            let handler = ConnectionHandler::new(self.context.clone());
                            let max_frame = self.config.max_frame_size;
                            let nodelay = self.config.tcp_nodelay;
                            let tls = self.tls_acceptor.clone();
                            spawn(async move {
                                if nodelay {
                                    let _ = stream.set_nodelay(true);
                                }
                                if let Some(acceptor) = tls {
                                    if let Ok(tls_stream) = acceptor.accept(stream).await {
                                        let _ = handler.run_stream(tls_stream, max_frame).await;
                                    }
                                } else if let Err(e) = handler.run(stream, max_frame, false).await {
                                    log::debug!("Connection from {} closed: {}", addr, e);
                                }
                            });
                        }
                        Err(e) => {
                            log::warn!("LowBandwidth accept error: {}", e);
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
