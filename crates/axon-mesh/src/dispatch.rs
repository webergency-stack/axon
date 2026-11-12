use std::collections::HashMap;
use std::sync::Arc;
use std::sync::RwLock;
use std::sync::atomic::{AtomicU64, Ordering};

use axon_engine::processor::pubsub::MatchedSubscribers;
use webergency_stack_core::codec::Bytes;
use webergency_stack_core::rt::mpsc;

pub const DISPATCH_SHARDS: usize = 64;

#[derive(Debug, Clone)]
pub enum ServerPush {
    PubSub {
        queue: Arc<str>,
        topic: Arc<str>,
        message_id: u64,
        payload: Bytes,
        retain: bool,
    },
    WorkQueueDeliver {
        queue: Arc<str>,
        message_id: u64,
        payload: Bytes,
        attempts: u32,
    },
    StreamAvailable {
        queue: Arc<str>,
    },
    WorkQueueAvailable {
        queue: Arc<str>,
    },
}

type ConnList = Vec<(u64, mpsc::Sender<ServerPush>)>;
type ShardMap = RwLock<HashMap<Arc<str>, ConnList>>;

#[inline]
fn shard_index(key: &str) -> usize {
    (webergency_stack_core::codec::crc32::crc32(key.as_bytes()) as usize) & (DISPATCH_SHARDS - 1)
}

/// Sharded, non-blocking outbound connection dispatcher replacing global `broadcast::channel`.
///
/// - `session_shards`: maps `session_id -> [(conn_id, push_tx)]` for direct `PubSub` and `WorkQueueDeliver` fanout.
/// - `watcher_shards`: maps `queue_name -> [(conn_id, push_tx)]` ONLY for active `Stream` / `WorkQueue` subscribers.
/// - Pure publishers register zero watchers and never poll broadcast channels.
pub struct SessionDispatcher {
    session_shards: [ShardMap; DISPATCH_SHARDS],
    watcher_shards: [ShardMap; DISPATCH_SHARDS],
    next_conn_id: AtomicU64,
}

impl std::fmt::Debug for SessionDispatcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionDispatcher").finish_non_exhaustive()
    }
}

impl Default for SessionDispatcher {
    fn default() -> Self {
        Self::new()
    }
}

impl SessionDispatcher {
    pub fn new() -> Self {
        Self {
            session_shards: std::array::from_fn(|_| RwLock::new(HashMap::new())),
            watcher_shards: std::array::from_fn(|_| RwLock::new(HashMap::new())),
            next_conn_id: AtomicU64::new(1),
        }
    }

    #[inline]
    pub fn alloc_conn_id(&self) -> u64 {
        self.next_conn_id.fetch_add(1, Ordering::Relaxed)
    }

    pub fn register_session(&self, session_id: &str, conn_id: u64, tx: mpsc::Sender<ServerPush>) {
        let idx = shard_index(session_id);
        let mut shard = self.session_shards[idx]
            .write()
            .unwrap_or_else(|p| p.into_inner());
        if let Some(list) = shard.get_mut(session_id) {
            if let Some(existing) = list.iter_mut().find(|(cid, _)| *cid == conn_id) {
                existing.1 = tx;
            } else {
                list.push((conn_id, tx));
            }
            return;
        }
        shard.insert(Arc::from(session_id), vec![(conn_id, tx)]);
    }

    pub fn unregister_session(&self, session_id: &str, conn_id: u64) {
        let idx = shard_index(session_id);
        let mut shard = self.session_shards[idx]
            .write()
            .unwrap_or_else(|p| p.into_inner());
        let remove_key = if let Some(list) = shard.get_mut(session_id) {
            list.retain(|(cid, _)| *cid != conn_id);
            list.is_empty()
        } else {
            false
        };
        if remove_key {
            shard.remove(session_id);
        }
    }

    pub fn watch_queue(&self, queue: &str, conn_id: u64, tx: mpsc::Sender<ServerPush>) {
        let idx = shard_index(queue);
        let mut shard = self.watcher_shards[idx]
            .write()
            .unwrap_or_else(|p| p.into_inner());
        if let Some(list) = shard.get_mut(queue) {
            if let Some(existing) = list.iter_mut().find(|(cid, _)| *cid == conn_id) {
                existing.1 = tx;
            } else {
                list.push((conn_id, tx));
            }
            return;
        }
        shard.insert(Arc::from(queue), vec![(conn_id, tx)]);
    }

    pub fn unwatch_queue(&self, queue: &str, conn_id: u64) {
        let idx = shard_index(queue);
        let mut shard = self.watcher_shards[idx]
            .write()
            .unwrap_or_else(|p| p.into_inner());
        let remove_key = if let Some(list) = shard.get_mut(queue) {
            list.retain(|(cid, _)| *cid != conn_id);
            list.is_empty()
        } else {
            false
        };
        if remove_key {
            shard.remove(queue);
        }
    }

    pub fn unwatch_queues<I, S>(&self, queues: I, conn_id: u64)
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        for q in queues {
            self.unwatch_queue(q.as_ref(), conn_id);
        }
    }

    #[inline]
    pub fn deliver_to_session(&self, session_id: &str, msg: ServerPush) -> usize {
        let idx = shard_index(session_id);
        let shard = self.session_shards[idx]
            .read()
            .unwrap_or_else(|p| p.into_inner());
        let Some(list) = shard.get(session_id) else {
            return 0;
        };
        match list.as_slice() {
            [] => 0,
            [(_, tx)] => usize::from(tx.try_send(msg).is_ok()),
            many => {
                let mut sent = 0usize;
                let last_idx = many.len() - 1;
                for (_, tx) in &many[..last_idx] {
                    if tx.try_send(msg.clone()).is_ok() {
                        sent += 1;
                    }
                }
                if many[last_idx].1.try_send(msg).is_ok() {
                    sent += 1;
                }
                sent
            }
        }
    }

    #[inline]
    pub fn deliver_pubsub_matched(
        &self,
        matched: &MatchedSubscribers,
        queue: &Arc<str>,
        topic: &Arc<str>,
        message_id: u64,
        payload: &Bytes,
        retain: bool,
    ) -> usize {
        let subs = matched.as_slice();
        if subs.is_empty() {
            return 0;
        }
        let mut delivered = 0usize;
        for session_id in subs {
            let msg = ServerPush::PubSub {
                queue: Arc::clone(queue),
                topic: Arc::clone(topic),
                message_id,
                payload: payload.clone(),
                retain,
            };
            delivered += self.deliver_to_session(session_id, msg);
        }
        delivered
    }

    #[inline]
    pub fn notify_queue_watchers(&self, queue: &str, msg: ServerPush) -> usize {
        let idx = shard_index(queue);
        let shard = self.watcher_shards[idx]
            .read()
            .unwrap_or_else(|p| p.into_inner());
        let Some(list) = shard.get(queue) else {
            return 0;
        };
        match list.as_slice() {
            [] => 0,
            [(_, tx)] => usize::from(tx.try_send(msg).is_ok()),
            many => {
                let mut sent = 0usize;
                let last_idx = many.len() - 1;
                for (_, tx) in &many[..last_idx] {
                    if tx.try_send(msg.clone()).is_ok() {
                        sent += 1;
                    }
                }
                if many[last_idx].1.try_send(msg).is_ok() {
                    sent += 1;
                }
                sent
            }
        }
    }

    pub fn registered_session_count(&self) -> usize {
        self.session_shards
            .iter()
            .map(|s| s.read().unwrap_or_else(|p| p.into_inner()).len())
            .sum()
    }

    pub fn watched_queue_count(&self) -> usize {
        self.watcher_shards
            .iter()
            .map(|s| s.read().unwrap_or_else(|p| p.into_inner()).len())
            .sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::network::{
        MeshNetworkHub, decode_ephemeral_pubsub_frame, encode_ephemeral_pubsub_frame,
    };
    use crate::state_machine::AxonStateMachine;
    use crate::types::MeshCommand;
    use axon_engine::processor::pubsub::PubSubProcessor;
    use webergency_stack_core::rt::block_on;

    #[test]
    fn test_session_dispatcher_64_shard_fanout_and_slow_consumer_isolation() {
        let dispatcher = SessionDispatcher::new();
        let mut ps = PubSubProcessor::new();

        // Register 1 slow subscriber (cap=1, pre-filled) + 250 healthy subscribers across shards
        let (slow_tx, mut slow_rx) = mpsc::channel(1);
        let slow_cid = dispatcher.alloc_conn_id();
        dispatcher.register_session("slow-sub", slow_cid, slow_tx.clone());
        ps.subscribe("slow-sub", "market/ticks");
        // Fill slow subscriber buffer completely
        slow_tx
            .try_send(ServerPush::StreamAvailable {
                queue: Arc::from("prefill"),
            })
            .unwrap();

        let mut healthy_rxs = Vec::with_capacity(250);
        for i in 0..250 {
            let sid = format!("fast-sub-{i}");
            let (tx, rx) = mpsc::channel(8);
            let cid = dispatcher.alloc_conn_id();
            dispatcher.register_session(&sid, cid, tx);
            ps.subscribe(&sid, "market/ticks");
            healthy_rxs.push((sid, cid, rx));
        }

        let matched = ps.match_subscribers("market/ticks");
        assert_eq!(matched.len(), 251);

        let q_arc: Arc<str> = Arc::from("q.market");
        let t_arc: Arc<str> = Arc::from("market/ticks");
        let payload = Bytes::from("AAPL=212.50");
        let delivered =
            dispatcher.deliver_pubsub_matched(&matched, &q_arc, &t_arc, 42, &payload, false);

        // Exactly the 250 healthy subscribers receive immediately; slow-sub drops non-blockingly
        assert_eq!(delivered, 250);
        for (_sid, _cid, rx) in &mut healthy_rxs {
            match rx.try_recv().expect("healthy subscriber received push") {
                ServerPush::PubSub {
                    queue,
                    topic,
                    message_id,
                    payload: p,
                    retain,
                } => {
                    assert_eq!(queue.as_ref(), "q.market");
                    assert_eq!(topic.as_ref(), "market/ticks");
                    assert_eq!(message_id, 42);
                    assert_eq!(p, payload);
                    assert!(!retain);
                }
                other => panic!("unexpected ServerPush: {other:?}"),
            }
        }
        // Slow subscriber still only has its prefilled item
        assert!(matches!(
            slow_rx.try_recv().unwrap(),
            ServerPush::StreamAvailable { .. }
        ));
        assert!(slow_rx.try_recv().is_none());

        // Cleanup all registrations
        dispatcher.unregister_session("slow-sub", slow_cid);
        for (sid, cid, _) in healthy_rxs {
            dispatcher.unregister_session(&sid, cid);
        }
        assert_eq!(dispatcher.registered_session_count(), 0);
    }

    #[test]
    fn test_state_machine_subscribe_prefix_unsubscribe_and_ephemeral_peer_fanout() {
        block_on(async {
            let hub = MeshNetworkHub::new();
            let sm1 = AxonStateMachine::default();
            let sm2 = AxonStateMachine::default();
            hub.register_state_machine(1, sm1.clone()).await;
            hub.register_state_machine(2, sm2.clone()).await;

            for sm in [&sm1, &sm2] {
                sm.apply_command(MeshCommand::UpsertQueue {
                    name: "chat".to_string(),
                    queue_type: "pubsub".to_string(),
                    max_messages: 1000,
                    max_bytes: 1024 * 1024,
                    overflow_policy: "drop_oldest".to_string(),
                    dlq: None,
                    partitions: None,
                })
                .await;
            }

            // Subscribe on node 1 using prefixed "chat:rooms/+" (regression test for prefix bug)
            sm1.apply_command(MeshCommand::Subscribe {
                queue: "chat".to_string(),
                session_id: "local-user".to_string(),
                pattern: "chat:rooms/+".to_string(),
            })
            .await;
            // Subscribe on node 2 using raw "rooms/general"
            sm2.apply_command(MeshCommand::Subscribe {
                queue: "chat".to_string(),
                session_id: "peer-user".to_string(),
                pattern: "rooms/general".to_string(),
            })
            .await;

            let (tx1, mut rx1) = mpsc::channel(16);
            let (tx2, mut rx2) = mpsc::channel(16);
            sm1.dispatcher().register_session("local-user", 1, tx1);
            sm2.dispatcher().register_session("peer-user", 2, tx2);

            // Publish ephemeral message on node 1 -> delivers locally AND fans out to peer sm2
            let (msg_id, local_cnt) = sm1
                .publish_pubsub_ephemeral(
                    1,
                    "chat",
                    "rooms/general",
                    Bytes::from("hello-mesh"),
                    &hub,
                    &[],
                )
                .await
                .unwrap();
            assert_eq!(msg_id, 0);
            assert_eq!(local_cnt, 1);

            match rx1.recv().await.unwrap() {
                ServerPush::PubSub { payload, .. } => {
                    assert_eq!(payload, Bytes::from("hello-mesh"))
                }
                other => panic!("unexpected local push: {other:?}"),
            }
            match rx2.recv().await.unwrap() {
                ServerPush::PubSub { payload, .. } => {
                    assert_eq!(payload, Bytes::from("hello-mesh"))
                }
                other => panic!("unexpected peer push: {other:?}"),
            }

            // Unsubscribe local-user -> subsequent publish does not deliver to local-user
            sm1.apply_command(MeshCommand::Unsubscribe {
                queue: "chat".to_string(),
                session_id: "local-user".to_string(),
                pattern: "chat:rooms/+".to_string(),
            })
            .await;
            let (_, local_cnt_after) = sm1
                .publish_pubsub_ephemeral(
                    1,
                    "chat",
                    "rooms/general",
                    Bytes::from("after-unsub"),
                    &hub,
                    &[],
                )
                .await
                .unwrap();
            assert_eq!(local_cnt_after, 0);
            assert!(rx1.try_recv().is_none());

            // Verify RPC_EPHEMERAL_PUBSUB binary wire roundtrip
            let wire = encode_ephemeral_pubsub_frame("chat", "rooms/general", 99, b"wire-test");
            let (dq, dt, dmid, dp) = decode_ephemeral_pubsub_frame(&wire).unwrap();
            assert_eq!(dq, "chat");
            assert_eq!(dt, "rooms/general");
            assert_eq!(dmid, 99);
            assert_eq!(dp, Bytes::from("wire-test"));
        });
    }
}
