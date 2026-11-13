pub mod config;
pub mod connector;
pub mod mqtt;
pub use axon_protocol::mux;
pub mod state;
pub mod uplink;

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use axon_protocol::log;
use axon_protocol::sync::CancellationToken;
use webergency_stack_core::net::TcpListener;
use webergency_stack_core::rt::{JoinHandle, spawn};

use crate::config::EdgeConfig;
use crate::connector::run_multiplexed_listener;
use crate::state::EdgeRouter;
use crate::uplink::run_uplink_loop;

pub struct AxonEdge {
    pub config: EdgeConfig,
    pub listen_addr: SocketAddr,
    pub router: Arc<EdgeRouter>,
    pub cancel_token: CancellationToken,
    handles: Mutex<Vec<JoinHandle<()>>>,
}

impl AxonEdge {
    pub async fn start(
        config: EdgeConfig,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let tls_acceptor = match config.tls {
            Some(ref tls_cfg) => Some(tls_cfg.build_acceptor()?),
            None => None,
        };

        let listener = TcpListener::bind(&config.listen_addr)?;
        let listen_addr = listener.local_addr()?;

        let router = EdgeRouter::new(config.max_offline_queue);
        let cancel_token = CancellationToken::new();

        let shared_cfg = Arc::new(config.clone());
        let listener_handle = spawn(run_multiplexed_listener(
            listener,
            tls_acceptor,
            Arc::clone(&shared_cfg),
            Arc::clone(&router),
            cancel_token.clone(),
        ));

        let uplink_handle = spawn(run_uplink_loop(
            config.clone(),
            Arc::clone(&router),
            cancel_token.clone(),
        ));

        log::info!(
            "axon-edge '{}' multiplexed listener on {} (tls={}, upstream={})",
            config.edge_id,
            listen_addr,
            config.tls.is_some(),
            config.upstream_addr
        );

        Ok(Self {
            config,
            listen_addr,
            router,
            cancel_token,
            handles: Mutex::new(vec![listener_handle, uplink_handle]),
        })
    }

    pub async fn shutdown(&self) {
        self.cancel_token.cancel();
        let handles = {
            let mut guard = self.handles.lock().unwrap_or_else(|e| e.into_inner());
            std::mem::take(&mut *guard)
        };
        for h in handles {
            let _ = h.await;
        }
    }
}
