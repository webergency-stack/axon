use std::net::SocketAddr;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

use crate::config::WebSocketConfig;
use crate::connector::connection::{ConnectionContext, ConnectionHandler};

pub struct WebSocketConnector {
    config: WebSocketConfig,
    context: ConnectionContext,
}

impl WebSocketConnector {
    pub fn new(config: WebSocketConfig, context: ConnectionContext) -> Self {
        Self { config, context }
    }

    pub async fn run(
        &self,
        cancel_token: CancellationToken,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let listener = TcpListener::bind(&self.config.listen_addr).await?;
        tracing::info!(
            "WebSocket connector listening on {}",
            self.config.listen_addr
        );

        loop {
            tokio::select! {
                _ = cancel_token.cancelled() => {
                    tracing::info!("WebSocket connector shutting down");
                    break;
                }
                accept_res = listener.accept() => {
                    match accept_res {
                        Ok((stream, addr)) => {
                            tracing::debug!("WebSocket accepted connection from {}", addr);
                            let handler = ConnectionHandler::new(self.context.clone());
                            let max_frame = self.config.max_frame_size;
                            tokio::spawn(async move {
                                if let Err(e) = handler.run_websocket(stream, max_frame).await {
                                    tracing::debug!("WebSocket connection from {} closed: {}", addr, e);
                                }
                            });
                        }
                        Err(e) => {
                            tracing::warn!("WebSocket accept error: {}", e);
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
