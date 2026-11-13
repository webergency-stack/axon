use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use axon_engine::processor::pubsub::matches_topic;
use axon_protocol::bytes::{Bytes, BytesMut};
use axon_protocol::frame::{AxonFrame, FrameFlags, StandardFrame};
use axon_protocol::opcodes::StandardOpcode;
use webergency_stack_core::rt::mpsc;

pub enum UpstreamCommand {
    Publish {
        flags: FrameFlags,
        payload: Bytes,
    },
    Subscribe {
        queue: String,
        pattern: String,
    },
    ProxyRequest {
        opcode: StandardOpcode,
        flags: FrameFlags,
        payload: Bytes,
        reply_tx: mpsc::Sender<AxonFrame>,
        client_corr: u32,
    },
}

#[derive(Debug, Clone)]
pub struct PendingPublish {
    pub flags: FrameFlags,
    pub payload: Bytes,
}

#[derive(Clone)]
struct LocalSubscriber {
    client_id: u64,
    queue: String,
    pattern: String,
    tx: mpsc::Sender<AxonFrame>,
}

#[derive(Clone)]
struct WorkConsumer {
    client_id: u64,
    queue: String,
    tx: mpsc::Sender<AxonFrame>,
}

struct RouterInner {
    subscribers: Vec<LocalSubscriber>,
    work_consumers: Vec<WorkConsumer>,
    work_rr: usize,
    upstream_sub_refs: HashMap<(String, String), usize>,
    offline_queue: VecDeque<PendingPublish>,
    uplink_tx: Option<mpsc::Sender<UpstreamCommand>>,
}

pub struct EdgeRouter {
    inner: Mutex<RouterInner>,
    max_offline_queue: usize,
    next_client_id: AtomicU64,
    uplink_connected: AtomicBool,
    pub published_upstream: AtomicU64,
    pub buffered_offline: AtomicU64,
    pub delivered_multicast: AtomicU64,
    pub delivered_work: AtomicU64,
}

impl EdgeRouter {
    pub fn new(max_offline_queue: usize) -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(RouterInner {
                subscribers: Vec::new(),
                work_consumers: Vec::new(),
                work_rr: 0,
                upstream_sub_refs: HashMap::new(),
                offline_queue: VecDeque::new(),
                uplink_tx: None,
            }),
            max_offline_queue: max_offline_queue.max(1),
            next_client_id: AtomicU64::new(1),
            uplink_connected: AtomicBool::new(false),
            published_upstream: AtomicU64::new(0),
            buffered_offline: AtomicU64::new(0),
            delivered_multicast: AtomicU64::new(0),
            delivered_work: AtomicU64::new(0),
        })
    }

    pub fn alloc_client_id(&self) -> u64 {
        self.next_client_id.fetch_add(1, Ordering::Relaxed)
    }

    pub fn is_uplink_connected(&self) -> bool {
        self.uplink_connected.load(Ordering::Acquire)
    }

    pub fn set_uplink_connected(
        &self,
        tx: Option<mpsc::Sender<UpstreamCommand>>,
    ) -> (Vec<(String, String)>, Vec<PendingPublish>) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let is_up = tx.is_some();
        guard.uplink_tx = tx;
        self.uplink_connected.store(is_up, Ordering::Release);

        if is_up {
            let subs = guard.upstream_sub_refs.keys().cloned().collect();
            let pending = guard.offline_queue.drain(..).collect();
            (subs, pending)
        } else {
            (Vec::new(), Vec::new())
        }
    }

    pub fn register_subscription(
        &self,
        client_id: u64,
        queue: String,
        pattern: String,
        tx: mpsc::Sender<AxonFrame>,
    ) {
        let maybe_tx = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if pattern.is_empty() {
                let already_registered = guard
                    .work_consumers
                    .iter()
                    .any(|w| w.client_id == client_id && w.queue == queue);
                if !already_registered {
                    guard.work_consumers.push(WorkConsumer {
                        client_id,
                        queue: queue.clone(),
                        tx,
                    });
                    let count = guard
                        .upstream_sub_refs
                        .entry((queue.clone(), String::new()))
                        .or_insert(0);
                    *count += 1;
                    if *count == 1 {
                        guard.uplink_tx.clone()
                    } else {
                        None
                    }
                } else {
                    None
                }
            } else {
                let already_subscribed = guard
                    .subscribers
                    .iter()
                    .any(|s| s.client_id == client_id && s.queue == queue && s.pattern == pattern);
                if !already_subscribed {
                    guard.subscribers.push(LocalSubscriber {
                        client_id,
                        queue: queue.clone(),
                        pattern: pattern.clone(),
                        tx,
                    });
                    let count = guard
                        .upstream_sub_refs
                        .entry((queue.clone(), pattern.clone()))
                        .or_insert(0);
                    *count += 1;
                    if *count == 1 {
                        guard.uplink_tx.clone()
                    } else {
                        None
                    }
                } else {
                    None
                }
            }
        };

        if let Some(uplink_tx) = maybe_tx {
            let _ = uplink_tx.try_send(UpstreamCommand::Subscribe { queue, pattern });
        }
    }

    pub fn register_work_consumer(
        &self,
        client_id: u64,
        queue: String,
        tx: mpsc::Sender<AxonFrame>,
    ) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let already_registered = guard
            .work_consumers
            .iter()
            .any(|w| w.client_id == client_id && w.queue == queue);
        if !already_registered {
            guard.work_consumers.push(WorkConsumer {
                client_id,
                queue: queue.clone(),
                tx,
            });
            let count = guard
                .upstream_sub_refs
                .entry((queue, String::new()))
                .or_insert(0);
            *count += 1;
        }
    }

    pub fn unregister_subscription(&self, client_id: u64, queue: &str, pattern: &str) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let mut removed = false;
        if pattern.is_empty() {
            guard.work_consumers.retain(|w| {
                if w.client_id == client_id && w.queue == queue {
                    removed = true;
                    false
                } else {
                    true
                }
            });
        } else {
            guard.subscribers.retain(|s| {
                if s.client_id == client_id && s.queue == queue && s.pattern == pattern {
                    removed = true;
                    false
                } else {
                    true
                }
            });
        }

        if removed {
            let key = (queue.to_string(), pattern.to_string());
            if let Some(count) = guard.upstream_sub_refs.get_mut(&key) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    guard.upstream_sub_refs.remove(&key);
                }
            }
        }
    }

    pub fn unregister_client(&self, client_id: u64) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let mut removed = Vec::new();
        guard.subscribers.retain(|s| {
            if s.client_id == client_id {
                removed.push((s.queue.clone(), s.pattern.clone()));
                false
            } else {
                true
            }
        });
        guard.work_consumers.retain(|w| {
            if w.client_id == client_id {
                removed.push((w.queue.clone(), String::new()));
                false
            } else {
                true
            }
        });

        for key in removed {
            if let Some(count) = guard.upstream_sub_refs.get_mut(&key) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    guard.upstream_sub_refs.remove(&key);
                }
            }
        }
    }

    pub fn proxy_request(
        &self,
        opcode: StandardOpcode,
        flags: FrameFlags,
        payload: Bytes,
        reply_tx: mpsc::Sender<AxonFrame>,
        client_corr: u32,
    ) -> bool {
        let maybe_tx = {
            let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            guard.uplink_tx.clone()
        };

        let Some(tx) = maybe_tx else {
            return false;
        };

        tx.try_send(UpstreamCommand::ProxyRequest {
            opcode,
            flags,
            payload,
            reply_tx,
            client_corr,
        })
        .is_ok()
    }

    pub fn forward_publish(&self, flags: FrameFlags, payload: Bytes) {
        let maybe_tx = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(ref tx) = guard.uplink_tx {
                Some(tx.clone())
            } else {
                if guard.offline_queue.len() >= self.max_offline_queue {
                    guard.offline_queue.pop_front();
                }
                guard
                    .offline_queue
                    .push_back(PendingPublish { flags, payload });
                self.buffered_offline.fetch_add(1, Ordering::Relaxed);
                return;
            }
        };

        if let Some(tx) = maybe_tx {
            if let Err(err) = tx.try_send(UpstreamCommand::Publish {
                flags,
                payload: payload.clone(),
            }) {
                let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                if guard.offline_queue.len() >= self.max_offline_queue {
                    guard.offline_queue.pop_front();
                }
                let cmd = err.0;
                if let UpstreamCommand::Publish { flags, payload } = cmd {
                    guard
                        .offline_queue
                        .push_back(PendingPublish { flags, payload });
                    self.buffered_offline.fetch_add(1, Ordering::Relaxed);
                }
            } else {
                self.published_upstream.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    pub fn route_deliver(&self, raw_payload: Bytes, flags: FrameFlags) {
        let Some(queue_name) = decode_queue_prefix(&raw_payload) else {
            return;
        };

        // Check if this queue is consumed by local WorkQueue workers (competing round-robin).
        let work_targets: Vec<mpsc::Sender<AxonFrame>> = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let mut matching: Vec<mpsc::Sender<AxonFrame>> = guard
                .work_consumers
                .iter()
                .filter(|w| w.queue == queue_name)
                .map(|w| w.tx.clone())
                .collect();
            if !matching.is_empty() {
                let start = guard.work_rr % matching.len();
                guard.work_rr = guard.work_rr.wrapping_add(1);
                matching.rotate_left(start);
            }
            matching
        };

        if !work_targets.is_empty() {
            let frame = AxonFrame::Standard(
                StandardFrame::new(StandardOpcode::Deliver, 0, raw_payload).with_flags(flags),
            );
            for tx in work_targets {
                if tx.try_send(frame.clone()).is_ok() {
                    self.delivered_work.fetch_add(1, Ordering::Relaxed);
                    break;
                }
            }
            return;
        }

        // Otherwise route as PubSub multicast.
        let Some((queue, topic)) = decode_deliver_header(&raw_payload) else {
            return;
        };

        let targets: Vec<mpsc::Sender<AxonFrame>> = {
            let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            guard
                .subscribers
                .iter()
                .filter(|s| s.queue == queue && matches_topic(&s.pattern, topic))
                .map(|s| s.tx.clone())
                .collect()
        };

        if targets.is_empty() {
            return;
        }

        let frame = AxonFrame::Standard(
            StandardFrame::new(StandardOpcode::Deliver, 0, raw_payload).with_flags(flags),
        );
        for tx in targets {
            if tx.try_send(frame.clone()).is_ok() {
                self.delivered_multicast.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    pub fn multicast_deliver(&self, raw_payload: Bytes, flags: FrameFlags) {
        self.route_deliver(raw_payload, flags);
    }

    pub fn offline_queue_len(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .offline_queue
            .len()
    }

    pub fn subscriber_count(&self) -> usize {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.subscribers.len() + guard.work_consumers.len()
    }
}

pub fn decode_queue_prefix(payload: &[u8]) -> Option<&str> {
    if payload.len() < 2 {
        return None;
    }
    let q_len = u16::from_be_bytes([payload[0], payload[1]]) as usize;
    if payload.len() < 2 + q_len {
        return None;
    }
    std::str::from_utf8(&payload[2..2 + q_len]).ok()
}

pub fn decode_deliver_header(payload: &[u8]) -> Option<(&str, &str)> {
    if payload.len() < 4 {
        return None;
    }
    let q_len = u16::from_be_bytes([payload[0], payload[1]]) as usize;
    if payload.len() < 2 + q_len + 2 {
        return None;
    }
    let queue = std::str::from_utf8(&payload[2..2 + q_len]).ok()?;
    let t_start = 2 + q_len;
    let t_len = u16::from_be_bytes([payload[t_start], payload[t_start + 1]]) as usize;
    if payload.len() < t_start + 2 + t_len {
        return None;
    }
    let topic = std::str::from_utf8(&payload[t_start + 2..t_start + 2 + t_len]).ok()?;
    Some((queue, topic))
}

pub fn encode_publish_payload(queue: &str, topic: &str, data: &[u8]) -> Bytes {
    let q_bytes = queue.as_bytes();
    let t_bytes = topic.as_bytes();
    let mut buf = BytesMut::with_capacity(4 + q_bytes.len() + t_bytes.len() + data.len());
    buf.put_u16(q_bytes.len() as u16);
    buf.put_slice(q_bytes);
    buf.put_u16(t_bytes.len() as u16);
    buf.put_slice(t_bytes);
    buf.put_slice(data);
    buf.freeze()
}

pub fn encode_subscribe_payload(queue: &str, pattern: &str) -> Bytes {
    let q_bytes = queue.as_bytes();
    let p_bytes = pattern.as_bytes();
    let mut buf = BytesMut::with_capacity(4 + q_bytes.len() + p_bytes.len());
    buf.put_u16(q_bytes.len() as u16);
    buf.put_slice(q_bytes);
    buf.put_u16(p_bytes.len() as u16);
    buf.put_slice(p_bytes);
    buf.freeze()
}
