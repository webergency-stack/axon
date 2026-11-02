use std::net::SocketAddr;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

use crate::config::HighThroughputConfig;
use crate::connector::connection::{ConnectionContext, ConnectionHandler};

pub struct HighThroughputConnector {
    config: HighThroughputConfig,
    context: ConnectionContext,
}

impl HighThroughputConnector {
    pub fn new(config: HighThroughputConfig, context: ConnectionContext) -> Self {
        Self { config, context }
    }

    pub async fn run(
        &self,
        cancel_token: CancellationToken,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let listener = TcpListener::bind(&self.config.listen_addr).await?;
        tracing::info!(
            "HighThroughput connector listening on {}",
            self.config.listen_addr
        );

        loop {
            tokio::select! {
                _ = cancel_token.cancelled() => {
                    tracing::info!("HighThroughput connector shutting down");
                    break;
                }
                accept_res = listener.accept() => {
                    match accept_res {
                        Ok((stream, addr)) => {
                            tracing::debug!("HighThroughput accepted connection from {}", addr);
                            let handler = ConnectionHandler::new(self.context.clone());
                            let max_frame = self.config.max_frame_size;
                            tokio::spawn(async move {
                                if let Err(e) = handler.run(stream, max_frame, false).await {
                                    tracing::debug!("Connection from {} closed: {}", addr, e);
                                }
                            });
                        }
                        Err(e) => {
                            tracing::warn!("HighThroughput accept error: {}", e);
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
