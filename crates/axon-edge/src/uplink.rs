use std::sync::Arc;
use std::time::Duration;

use axon_protocol::bytes::Bytes;
use axon_protocol::codec::{AxonFrameCodec, DEFAULT_MAX_FRAME_SIZE, Framed};
use axon_protocol::frame::{AxonFrame, CompactFrame, StandardFrame};
use axon_protocol::json;
use axon_protocol::log;
use axon_protocol::opcodes::{CompactOpcode, StandardOpcode};
use axon_protocol::sync::CancellationToken;
use webergency_stack_core::net::TcpStream;
use webergency_stack_core::rt::{mpsc, select, sleep};
use webergency_stack_core::security::auth::ParsedApiKey;

use crate::config::{EdgeConfig, UpstreamAuth};
use crate::state::{EdgeRouter, UpstreamCommand, encode_subscribe_payload};

pub async fn run_uplink_loop(
    config: EdgeConfig,
    router: Arc<EdgeRouter>,
    cancel: CancellationToken,
) {
    let mut next_corr_id: u32 = 1;
    let backoff = Duration::from_millis(config.reconnect_interval_ms.max(50));

    loop {
        if cancel.is_cancelled() {
            break;
        }

        match connect_and_run(&config, &router, &cancel, &mut next_corr_id).await {
            Ok(()) => {
                if cancel.is_cancelled() {
                    break;
                }
            }
            Err(err) => {
                log::warn!("axon-edge uplink disconnected: {}", err);
            }
        }

        router.set_uplink_connected(None);

        if cancel.is_cancelled() {
            break;
        }

        select! {
            _ = cancel.cancelled() => break,
            _ = sleep(backoff) => {}
        }
    }
}

async fn connect_and_run(
    config: &EdgeConfig,
    router: &Arc<EdgeRouter>,
    cancel: &CancellationToken,
    next_corr_id: &mut u32,
) -> Result<(), String> {
    let stream = TcpStream::connect(&config.upstream_addr)
        .await
        .map_err(|e| format!("connect {} failed: {}", config.upstream_addr, e))?;

    let mut framed = Framed::new(stream, AxonFrameCodec::new(DEFAULT_MAX_FRAME_SIZE));

    // 1. Handshake
    let hs_corr = alloc_corr(next_corr_id);
    let hs_payload = json::to_vec(&json::json!({
        "version": 1,
        "client": "axon-edge",
        "edge_id": config.edge_id,
    }))
    .map_err(|e| e.to_string())?;
    framed
        .send(AxonFrame::Standard(StandardFrame::new(
            StandardOpcode::Handshake,
            hs_corr,
            Bytes::from(hs_payload),
        )))
        .await
        .map_err(|e| format!("handshake send failed: {}", e))?;

    match framed.next().await {
        Some(Ok(AxonFrame::Standard(f))) if f.opcode == StandardOpcode::HandshakeOk => {}
        Some(Ok(AxonFrame::Standard(f))) if f.opcode == StandardOpcode::Error => {
            return Err(format!(
                "handshake error: {}",
                String::from_utf8_lossy(&f.payload)
            ));
        }
        other => return Err(format!("unexpected handshake response: {:?}", other)),
    }

    // 2. Authenticate
    let auth_corr = alloc_corr(next_corr_id);
    let auth_payload = build_auth_payload(&config.upstream_auth, &config.edge_id)?;
    framed
        .send(AxonFrame::Standard(StandardFrame::new(
            StandardOpcode::Auth,
            auth_corr,
            Bytes::from(auth_payload),
        )))
        .await
        .map_err(|e| format!("auth send failed: {}", e))?;

    match framed.next().await {
        Some(Ok(AxonFrame::Standard(f))) if f.opcode == StandardOpcode::AuthOk => {}
        Some(Ok(AxonFrame::Standard(f))) if f.opcode == StandardOpcode::Error => {
            return Err(format!(
                "auth rejected: {}",
                String::from_utf8_lossy(&f.payload)
            ));
        }
        other => return Err(format!("unexpected auth response: {:?}", other)),
    }

    log::info!(
        "axon-edge '{}' connected to upstream {}",
        config.edge_id,
        config.upstream_addr
    );

    let (mut writer, mut reader) = framed
        .try_split()
        .map_err(|e| format!("split failed: {}", e))?;

    let (cmd_tx, mut cmd_rx) = mpsc::channel::<UpstreamCommand>(4096);
    let (active_subs, pending_publishes) = router.set_uplink_connected(Some(cmd_tx));

    // 3. Re-register active upstream subscriptions
    for (queue, pattern) in active_subs {
        let corr = alloc_corr(next_corr_id);
        let payload = encode_subscribe_payload(&queue, &pattern);
        writer
            .send(AxonFrame::Standard(StandardFrame::new(
                StandardOpcode::Subscribe,
                corr,
                payload,
            )))
            .await
            .map_err(|e| format!("resubscribe failed: {}", e))?;
    }

    // 4. Drain offline buffered publishes in FIFO order
    for pending in pending_publishes {
        let corr = alloc_corr(next_corr_id);
        let frame = StandardFrame::new(StandardOpcode::Publish, corr, pending.payload)
            .with_flags(pending.flags);
        writer
            .send(AxonFrame::Standard(frame))
            .await
            .map_err(|e| format!("offline drain failed: {}", e))?;
        router
            .published_upstream
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    // 5. Bidirectional bridge loop
    loop {
        select! {
            _ = cancel.cancelled() => {
                return Ok(());
            },
            cmd = cmd_rx.recv() => {
                let Some(cmd) = cmd else {
                    return Ok(());
                };
                match cmd {
                    UpstreamCommand::Publish { flags, payload } => {
                        let corr = alloc_corr(next_corr_id);
                        let frame = StandardFrame::new(StandardOpcode::Publish, corr, payload)
                            .with_flags(flags);
                        writer
                            .send(AxonFrame::Standard(frame))
                            .await
                            .map_err(|e| format!("upstream publish send failed: {}", e))?;
                    }
                    UpstreamCommand::Subscribe { queue, pattern } => {
                        let corr = alloc_corr(next_corr_id);
                        let payload = encode_subscribe_payload(&queue, &pattern);
                        writer
                            .send(AxonFrame::Standard(StandardFrame::new(
                                StandardOpcode::Subscribe,
                                corr,
                                payload,
                            )))
                            .await
                            .map_err(|e| format!("upstream subscribe send failed: {}", e))?;
                    }
                }
            },
            incoming = reader.next() => {
                match incoming {
                    Some(Ok(AxonFrame::Standard(frame))) => match frame.opcode {
                        StandardOpcode::Deliver => {
                            router.multicast_deliver(frame.payload, frame.flags);
                        }
                        StandardOpcode::PubAck | StandardOpcode::SubAck => {}
                        StandardOpcode::Error => {
                            log::warn!(
                                "upstream error (corr={}): {}",
                                frame.correlation_id,
                                String::from_utf8_lossy(&frame.payload)
                            );
                        }
                        StandardOpcode::Disconnect => {
                            return Err("upstream sent disconnect".to_string());
                        }
                        _ => {}
                    },
                    Some(Ok(AxonFrame::Compact(cf))) => {
                        if cf.opcode == CompactOpcode::Ping {
                            let _ = writer
                                .send(AxonFrame::Compact(CompactFrame::new_pong(false)))
                                .await;
                        }
                    }
                    Some(Err(e)) => {
                        return Err(format!("upstream read error: {}", e));
                    }
                    None => {
                        return Err("upstream closed connection".to_string());
                    }
                }
            }
        }
    }
}

fn alloc_corr(counter: &mut u32) -> u32 {
    let id = *counter;
    *counter = counter.wrapping_add(1).max(1);
    id
}

fn build_auth_payload(auth: &UpstreamAuth, edge_id: &str) -> Result<Vec<u8>, String> {
    let val = match auth {
        UpstreamAuth::None => json::json!({
            "token": "",
            "subject": edge_id,
        }),
        UpstreamAuth::Token(tok) => json::json!({
            "token": tok,
            "subject": edge_id,
        }),
        UpstreamAuth::ApiKey(raw_key) => {
            let parsed = ParsedApiKey::parse(raw_key)
                .map_err(|e| format!("invalid upstream api key: {}", e))?;
            let challenge = parsed
                .create_challenge()
                .map_err(|e| format!("failed to sign api key challenge: {}", e))?;
            json::json!({
                "key_id": challenge.key_id,
                "timestamp": challenge.timestamp,
                "nonce": challenge.nonce,
                "signature": challenge.signature,
                "subject": edge_id,
            })
        }
    };
    json::to_vec(&val).map_err(|e| e.to_string())
}
