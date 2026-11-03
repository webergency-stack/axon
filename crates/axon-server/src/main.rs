use std::env;
use std::path::PathBuf;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

use axon_server::AxonServer;
use axon_server::config::ServerConfig;

#[cfg(all(not(target_env = "msvc"), feature = "jemalloc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,axon_server=debug".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    let args: Vec<String> = env::args().collect();
    let config_path = if args.len() > 1 {
        PathBuf::from(&args[1])
    } else {
        PathBuf::from("./config/axon.example.toml")
    };

    tracing::info!("Starting Axon Broker from config: {:?}", config_path);

    let config = ServerConfig::from_file(&config_path)
        .map_err(|e| format!("Failed to read config {:?}: {}", config_path, e))?;

    let server = AxonServer::start(config, None).await?;

    tracing::info!(
        "Axon broker node {} started successfully. HighThroughput: {:?}, LowBandwidth: {:?}, WebSocket: {:?}",
        server.node_id,
        server.ht_addr,
        server.lb_addr,
        server.ws_addr
    );

    tokio::signal::ctrl_c().await?;
    tracing::info!("Shutdown signal received. Shutting down Axon broker...");

    server.shutdown().await;
    tracing::info!("Axon broker stopped cleanly.");

    Ok(())
}
