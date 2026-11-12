use axon_protocol::sync::CancellationToken;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use webergency_stack_core::rt::{JoinHandle, select, sleep, spawn};

use crate::types::{MeshCommand, MeshTypeConfig};

pub struct LeaderTimerLoop {
    running: Arc<AtomicBool>,
    cancel: CancellationToken,
    handle: Mutex<Option<JoinHandle<()>>>,
}

impl LeaderTimerLoop {
    pub fn new() -> Self {
        Self {
            running: Arc::new(AtomicBool::new(false)),
            cancel: CancellationToken::new(),
            handle: Mutex::new(None),
        }
    }

    pub fn start(
        &self,
        raft: webergency_stack_core::consensus::Raft<MeshTypeConfig>,
        interval_ms: u64,
    ) {
        let running = self.running.clone();
        let cancel = self.cancel.clone();
        running.store(true, Ordering::SeqCst);

        let jh = spawn(async move {
            while running.load(Ordering::SeqCst) {
                select! {
                    _ = cancel.cancelled() => break,
                    _ = sleep(Duration::from_millis(interval_ms)) => {}
                }
                if !running.load(Ordering::SeqCst) || cancel.is_cancelled() {
                    break;
                }

                // Check if this node is currently the active leader
                let metrics = raft.metrics().borrow().clone();
                if metrics.current_leader == Some(metrics.id) {
                    let now_ms = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_millis() as u64;

                    // Propose expired session cleanup through Raft consensus
                    let _ = raft
                        .client_write(MeshCommand::ExpireSession { now_ms })
                        .await;
                }
            }
        });
        *self.handle.lock().unwrap_or_else(|p| p.into_inner()) = Some(jh);
    }

    pub fn stop(&self) {
        self.running.store(false, Ordering::SeqCst);
        self.cancel.cancel();
    }

    pub async fn shutdown(&self) {
        self.stop();
        let jh = self.handle.lock().unwrap_or_else(|p| p.into_inner()).take();
        if let Some(handle) = jh {
            let _ = handle.await;
        }
    }
}

impl Default for LeaderTimerLoop {
    fn default() -> Self {
        Self::new()
    }
}
