use axon_edge::AxonEdge;
use axon_edge::config::EdgeConfig;
use axon_protocol::log;

fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    log::init_fmt();
    let rt = webergency_stack_core::rt::Builder::new_multi_thread()
        .build()
        .expect("Failed to build runtime");
    rt.block_on(async_main())
}

async fn async_main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let args: Vec<String> = std::env::args().collect();
    if args.iter().any(|a| a == "-h" || a == "--help") {
        println!("Axon Edge — Single-Port Multiplexed Leaf & Multicast Bridge");
        println!();
        println!("ENV VARS:");
        println!("    AXON_EDGE_ID                 Edge node identifier (default: edge-1)");
        println!(
            "    AXON_EDGE_LISTEN             Multiplexed listen address (default: 0.0.0.0:443)"
        );
        println!(
            "    AXON_EDGE_UPSTREAM           Upstream axon-server address (default: 127.0.0.1:8883)"
        );
        println!("    AXON_EDGE_UPSTREAM_API_KEY   Upstream sk_... Ed25519 API key");
        println!("    AXON_EDGE_UPSTREAM_TOKEN     Upstream bearer/static token");
        println!("    AXON_EDGE_TLS_CERT           PEM certificate chain path for :443 TLS");
        println!("    AXON_EDGE_TLS_KEY            PEM Ed25519 private key path for :443 TLS");
        println!("    AXON_EDGE_TLS_CA             Optional client CA PEM bundle path (mTLS)");
        println!(
            "    AXON_EDGE_MQTT_DEFAULT_QUEUE Default Axon queue for MQTT topics (default: mqtt)"
        );
        println!("    AXON_EDGE_CLIENT_TOKEN       Required client token (disables anonymous)");
        println!(
            "    AXON_EDGE_ALLOW_ANONYMOUS    Allow unauthenticated local clients (default: true)"
        );
        println!("    AXON_EDGE_RECONNECT_MS       Uplink reconnect backoff ms (default: 500)");
        println!(
            "    AXON_EDGE_MAX_OFFLINE_QUEUE  Max offline buffered publishes (default: 10000)"
        );
        return Ok(());
    }

    let config = EdgeConfig::from_env();
    let edge = AxonEdge::start(config).await?;

    let shutdown = webergency_stack_core::sys::ShutdownCoordinator::new();
    shutdown.install_signal_handlers();
    shutdown.bridge_cancellation_token(edge.cancel_token.clone());
    let shutdown_token = shutdown.subscribe();
    shutdown_token.wait_async().await;
    log::info!("Shutting down axon-edge...");
    edge.shutdown().await;
    Ok(())
}
