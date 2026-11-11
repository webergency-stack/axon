use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use webergency_stack_core::rt::{sleep, spawn};

use crate::types::{MeshCommand, MeshTypeConfig};

pub struct LeaderTimerLoop {
    running: Arc<AtomicBool>,
}

impl LeaderTimerLoop {
    pub fn new() -> Self {
        Self {
            running: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn start(
        &self,
        raft: webergency_stack_core::consensus::Raft<MeshTypeConfig>,
        interval_ms: u64,
    ) {
        let running = self.running.clone();
        running.store(true, Ordering::SeqCst);

        spawn(async move {
            while running.load(Ordering::SeqCst) {
                sleep(Duration::from_millis(interval_ms)).await;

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
    }

    pub fn stop(&self) {
        self.running.store(false, Ordering::SeqCst);
    }
}

impl Default for LeaderTimerLoop {
    fn default() -> Self {
        Self::new()
    }
}
