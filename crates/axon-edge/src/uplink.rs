use std::collections::HashMap;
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
    let upstreams = config.effective_upstream_addrs();
    let mut rr_idx: usize = 0;

    loop {
        if cancel.is_cancelled() {
            break;
        }

        let mut connected_once = false;
        let peer_count = upstreams.len().max(1);

        for attempt in 0..peer_count {
            if cancel.is_cancelled() {
                break;
            }
            let addr = &upstreams[(rr_idx + attempt) % peer_count];
            match connect_and_run(&config, addr, &router, &cancel, &mut next_corr_id).await {
                Ok(()) => {
                    connected_once = true;
                    rr_idx = (rr_idx + attempt) % peer_count;
                    if cancel.is_cancelled() {
                        break;
                    }
                }
                Err(err) => {
                    log::warn!("axon-edge uplink {} disconnected: {}", addr, err);
                }
            }
            router.set_uplink_connected(None);
        }

        if !connected_once {
            rr_idx = rr_idx.wrapping_add(1) % peer_count;
        }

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
    upstream_addr: &str,
    router: &Arc<EdgeRouter>,
    cancel: &CancellationToken,
    next_corr_id: &mut u32,
) -> Result<(), String> {
    let stream = TcpStream::connect(upstream_addr)
        .await
        .map_err(|e| format!("connect {} failed: {}", upstream_addr, e))?;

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
        upstream_addr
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

    let mut pending_replies: HashMap<u32, (mpsc::Sender<AxonFrame>, u32)> = HashMap::new();

    // 5. Bidirectional bridge loop
    let loop_res: Result<(), String> = loop {
        select! {
            _ = cancel.cancelled() => {
                break Ok(());
            },
            cmd = cmd_rx.recv() => {
                let Some(cmd) = cmd else {
                    break Ok(());
                };
                match cmd {
                    UpstreamCommand::Publish { flags, payload } => {
                        let corr = alloc_corr(next_corr_id);
                        let frame = StandardFrame::new(StandardOpcode::Publish, corr, payload)
                            .with_flags(flags);
                        if let Err(e) = writer.send(AxonFrame::Standard(frame)).await {
                            break Err(format!("upstream publish send failed: {}", e));
                        }
                    }
                    UpstreamCommand::Subscribe { queue, pattern } => {
                        let corr = alloc_corr(next_corr_id);
                        let payload = encode_subscribe_payload(&queue, &pattern);
                        if let Err(e) = writer
                            .send(AxonFrame::Standard(StandardFrame::new(
                                StandardOpcode::Subscribe,
                                corr,
                                payload,
                            )))
                            .await
                        {
                            break Err(format!("upstream subscribe send failed: {}", e));
                        }
                    }
                    UpstreamCommand::ProxyRequest {
                        opcode,
                        flags,
                        payload,
                        reply_tx,
                        client_corr,
                    } => {
                        let up_corr = alloc_corr(next_corr_id);
                        pending_replies.insert(up_corr, (reply_tx, client_corr));
                        let frame = StandardFrame::new(opcode, up_corr, payload).with_flags(flags);
                        if let Err(e) = writer.send(AxonFrame::Standard(frame)).await {
                            if let Some((tx, c_corr)) = pending_replies.remove(&up_corr) {
                                let _ = tx.try_send(AxonFrame::Standard(StandardFrame::new(
                                    StandardOpcode::Error,
                                    c_corr,
                                    Bytes::from("Upstream send failed"),
                                )));
                            }
                            break Err(format!("upstream proxy send failed: {}", e));
                        }
                    }
                }
            },
            incoming = reader.next() => {
                match incoming {
                    Some(Ok(AxonFrame::Standard(mut frame))) => {
                        if frame.opcode == StandardOpcode::Deliver {
                            router.route_deliver(frame.payload, frame.flags);
                        } else if frame.opcode == StandardOpcode::Disconnect {
                            break Err("upstream sent disconnect".to_string());
                        } else if frame.correlation_id != 0
                            && let Some((reply_tx, client_corr)) =
                                pending_replies.remove(&frame.correlation_id)
                        {
                            frame.correlation_id = client_corr;
                            let _ = reply_tx.try_send(AxonFrame::Standard(frame));
                        } else if frame.opcode == StandardOpcode::Error {
                            log::warn!(
                                "upstream error (corr={}): {}",
                                frame.correlation_id,
                                String::from_utf8_lossy(&frame.payload)
                            );
                        }
                    }
                    Some(Ok(AxonFrame::Compact(cf))) => {
                        if cf.opcode == CompactOpcode::Ping {
                            let _ = writer
                                .send(AxonFrame::Compact(CompactFrame::new_pong(false)))
                                .await;
                        }
                    }
                    Some(Err(e)) => {
                        break Err(format!("upstream read error: {}", e));
                    }
                    None => {
                        break Err("upstream closed connection".to_string());
                    }
                }
            }
        }
    };

    for (_, (reply_tx, client_corr)) in pending_replies.drain() {
        let _ = reply_tx.try_send(AxonFrame::Standard(StandardFrame::new(
            StandardOpcode::Error,
            client_corr,
            Bytes::from("Upstream disconnected"),
        )));
    }

    loop_res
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
