use std::env;
use std::path::PathBuf;

use axon_protocol::log;
use axon_server::AxonServer;
use axon_server::config::ServerConfig;

fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    log::init_fmt();
    let rt = webergency_stack_core::rt::Builder::new_multi_thread()
        .build()
        .expect("Failed to build runtime");
    rt.block_on(async_main())
}

async fn async_main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {

    let args: Vec<String> = env::args().collect();

    // Check for flags
    if args.iter().any(|a| a == "-h" || a == "--help") {
        println!("Axon Universal Message Queue Broker");
        println!();
        println!("USAGE:");
        println!("    axon-server [OPTIONS] [CONFIG_PATH]");
        println!();
        println!("OPTIONS:");
        println!(
            "    --check-storage [CONFIG]    Inspect on-disk storage format compatibility and report status"
        );
        println!(
            "    --migrate [CONFIG]          Perform atomic migration of on-disk storage segments to current format"
        );
        println!("    -h, --help                  Print help information");
        println!("    -V, --version               Print version information");
        println!();
        println!("ARGS:");
        println!(
            "    <CONFIG_PATH>               Path to axon.toml [default: /etc/axon/axon.toml or ./config/axon.example.toml]"
        );
        return Ok(());
    }

    if args.iter().any(|a| a == "-V" || a == "--version") {
        println!("axon-server {}", env!("CARGO_PKG_VERSION"));
        return Ok(());
    }

    let resolve_config_path = |skip_arg: Option<&str>| -> PathBuf {
        let mut candidates = Vec::new();
        let mut skip_next = false;
        for (idx, arg) in args.iter().enumerate().skip(1) {
            if skip_next {
                skip_next = false;
                continue;
            }
            if let Some(target) = skip_arg
                && arg == target
            {
                if idx + 1 < args.len() && !args[idx + 1].starts_with('-') {
                    candidates.push(PathBuf::from(&args[idx + 1]));
                    skip_next = true;
                }
                continue;
            }
            if (arg == "-c" || arg == "--config") && idx + 1 < args.len() {
                candidates.push(PathBuf::from(&args[idx + 1]));
                skip_next = true;
                continue;
            }
            if !arg.starts_with('-') {
                candidates.push(PathBuf::from(arg));
            }
        }

        let app_paths = webergency_stack_core::sys::paths::AppPaths::for_app("axon");
        let app_cfg = app_paths.config_file("toml");

        if let Some(first) = candidates.first() {
            first.clone()
        } else if let Ok(env_cfg) = std::env::var("AXON_CONFIG")
            && !env_cfg.trim().is_empty()
        {
            PathBuf::from(env_cfg)
        } else if app_cfg.exists() {
            app_cfg
        } else if std::path::Path::new("/etc/axon/axon.toml").exists() {
            PathBuf::from("/etc/axon/axon.toml")
        } else if std::path::Path::new("./config/axon.example.toml").exists() {
            PathBuf::from("./config/axon.example.toml")
        } else {
            let _ = app_paths.ensure_dirs();
            if let Some(parent) = app_cfg.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            let default_toml = format!(
                r#"# Axon Universal Message Queue & Event Mesh Configuration
node_id = 1
data_dir = "{}"
auto_migrate = true

[cluster]
secret = "axon-shared-cluster-secret-key-32b"
listen_addr = "127.0.0.1:9001"
peers = []

[connectors.high_throughput]
enabled = true
listen_addr = "127.0.0.1:8883"
max_frame_size = 16777216

[connectors.low_bandwidth]
enabled = true
listen_addr = "127.0.0.1:8884"
max_frame_size = 1048576

[connectors.websocket]
enabled = true
listen_addr = "127.0.0.1:8885"
max_frame_size = 1048576

[connectors.mqtt]
enabled = true
listen_addr = "127.0.0.1:1883"
default_queue = "mqtt.events"
max_frame_size = 1048576

[connectors.http]
enabled = true
listen_addr = "127.0.0.1:8886"
admin_token = "dev-admin-token-12345"

[[auth.providers]]
type = "api_token"
tokens = [
    {{ token = "dev-admin-token-12345", role = "admin", subject = "operator-admin", tenant_id = "*" }},
]

[[acls]]
tenant_id = "*"
role = "admin"
permissions = ["admin", "publish", "consume"]
pattern = "*"
"#,
                app_paths.data_dir.to_string_lossy()
            );
            let _ = std::fs::write(&app_cfg, default_toml);
            log::info!(
                "First run detected: initialized default config at {:?} and data_dir at {:?}",
                app_cfg,
                app_paths.data_dir
            );
            app_cfg
        }
    };

    if args.iter().any(|a| a == "--check-storage") {
        let config_path = resolve_config_path(Some("--check-storage"));
        let config = ServerConfig::from_file(&config_path)
            .map_err(|e| format!("Failed to read config {:?}: {}", config_path, e))?;

        println!("=== Axon Storage Inspection ===");
        println!("Configuration:          {:?}", config_path);
        println!("Data Directory:         {}", config.data_dir);

        let report = axon_storage::inspect_storage(&config.data_dir)?;
        println!("Total Segment Files:    {}", report.total_segments);
        println!(
            "Total On-Disk Size:     {:.2} MB",
            report.total_bytes as f64 / 1_048_576.0
        );
        print!("Format Versions:        ");
        if report.format_versions.is_empty() {
            println!("None (empty storage directory)");
        } else {
            let ver_strs: Vec<String> = report
                .format_versions
                .iter()
                .map(|(v, count)| {
                    if *v == 0 {
                        format!("V0 (legacy): {}", count)
                    } else {
                        format!("V{}: {}", v, count)
                    }
                })
                .collect();
            println!("{}", ver_strs.join(", "));
        }
        println!("Legacy Segments:        {}", report.legacy_segments);
        println!("Incompatible Segments:  {}", report.incompatible_segments);

        if !report.is_compatible() {
            eprintln!("Status:                 INCOMPATIBLE FORMAT VERSION DETECTED!");
            std::process::exit(1);
        } else if report.needs_migration() {
            println!("Status:                 MIGRATION NEEDED (Run: axon-server --migrate)");
        } else {
            println!("Status:                 HEALTHY & COMPATIBLE (V1)");
        }
        return Ok(());
    }

    if args.iter().any(|a| a == "--migrate") {
        let config_path = resolve_config_path(Some("--migrate"));
        let config = ServerConfig::from_file(&config_path)
            .map_err(|e| format!("Failed to read config {:?}: {}", config_path, e))?;

        println!("=== Axon Storage Migration ===");
        println!("Configuration:          {:?}", config_path);
        println!("Data Directory:         {}", config.data_dir);

        let report = axon_storage::inspect_storage(&config.data_dir)?;
        if !report.is_compatible() {
            eprintln!("Error: Cannot migrate storage containing incompatible segment versions.");
            std::process::exit(1);
        }

        if !report.needs_migration() {
            println!(
                "Storage is already at the current format version (V{}). No migration needed.",
                axon_storage::segment::CURRENT_STORAGE_FORMAT
            );
            return Ok(());
        }

        let migrated = axon_storage::migrate_storage(&config.data_dir)?;
        println!(
            "✓ Migration completed successfully: upgraded {} segment(s) to format version V{}.",
            migrated,
            axon_storage::segment::CURRENT_STORAGE_FORMAT
        );
        return Ok(());
    }

    let config_path = resolve_config_path(None);

    if let Ok((cur_fd, max_fd)) = webergency_stack_core::sys::raise_fd_limit(1_048_576) {
        log::info!(
            "Raised process file descriptor limit (RLIMIT_NOFILE): soft={}, hard={}",
            cur_fd,
            max_fd
        );
    }

    log::info!("Starting Axon Broker from config: {:?}", config_path);

    let config = ServerConfig::from_file(&config_path)
        .map_err(|e| format!("Failed to read config {:?}: {}", config_path, e))?;

    let server = AxonServer::start(config, None).await?;

    log::info!(
        "Axon broker node {} started successfully. HighThroughput: {:?}, LowBandwidth: {:?}, WebSocket: {:?}, MQTT: {:?}, HTTP: {:?}",
        server.node_id,
        server.ht_addr,
        server.lb_addr,
        server.ws_addr,
        server.mqtt_addr,
        server.http_addr
    );

    let shutdown = webergency_stack_core::sys::ShutdownCoordinator::new();
    shutdown.install_signal_handlers();
    let token = shutdown.subscribe();
    while !token.is_shutting_down() {
        webergency_stack_core::rt::sleep(std::time::Duration::from_millis(100)).await;
    }
    log::info!("Shutdown signal received. Shutting down Axon broker...");

    server.shutdown().await;
    log::info!("Axon broker stopped cleanly.");

    Ok(())
}
