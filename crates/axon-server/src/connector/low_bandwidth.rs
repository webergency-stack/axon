use std::net::SocketAddr;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

use crate::config::LowBandwidthConfig;
use crate::connector::connection::{ConnectionContext, ConnectionHandler};

pub struct LowBandwidthConnector {
    config: LowBandwidthConfig,
    context: ConnectionContext,
}

impl LowBandwidthConnector {
    pub fn new(config: LowBandwidthConfig, context: ConnectionContext) -> Self {
        Self { config, context }
    }

    pub async fn run(
        &self,
        cancel_token: CancellationToken,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let listener = TcpListener::bind(&self.config.listen_addr).await?;
        tracing::info!(
            "LowBandwidth connector listening on {}",
            self.config.listen_addr
        );

        loop {
            tokio::select! {
                _ = cancel_token.cancelled() => {
                    tracing::info!("LowBandwidth connector shutting down");
                    break;
                }
                accept_res = listener.accept() => {
                    match accept_res {
                        Ok((stream, addr)) => {
                            tracing::debug!("LowBandwidth accepted connection from {}", addr);
                            let handler = ConnectionHandler::new(self.context.clone());
                            let max_frame = self.config.max_frame_size;
                            let nodelay = self.config.tcp_nodelay;
                            tokio::spawn(async move {
                                if let Err(e) = handler.run(stream, max_frame, nodelay).await {
                                    tracing::debug!("Connection from {} closed: {}", addr, e);
                                }
                            });
                        }
                        Err(e) => {
                            tracing::warn!("LowBandwidth accept error: {}", e);
                        }
                    }
                }
            }
        }

        Ok(())
    }

    pub async fn local_addr(&self) -> Result<SocketAddr, std::io::Error> {
        let listener = TcpListener::bind(&self.config.listen_addr).await?;
        listener.local_addr()
    }
}
