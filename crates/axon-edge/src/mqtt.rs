use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicU16, Ordering};

use axon_engine::processor::pubsub::matches_topic;
use axon_protocol::bytes::BytesMut;
use axon_protocol::codec::{AsyncStream, Decoder, Encoder, Framed};
use axon_protocol::frame::{AxonFrame, FrameFlags};
use axon_protocol::opcodes::StandardOpcode;
use axon_protocol::sync::CancellationToken;
use webergency_stack_core::net::{
    MqttConnAck, MqttPacket, MqttProperties, MqttPubAck, MqttPublish, MqttQoS, MqttSubAck,
    MqttUnsubAck, MqttVersion, TopicAliasTable,
};
use webergency_stack_core::rt::{mpsc, select, spawn};
use webergency_stack_core::security::auth::VerifiedAegisToken;

use crate::config::EdgeConfig;
use crate::connector::{ClientAuthState, authenticate_token_candidate, is_edge_aegis_active};
use crate::state::{EdgeRouter, decode_deliver_header, encode_publish_payload};

#[derive(Debug, Clone)]
pub struct MqttCodec {
    version: MqttVersion,
    max_frame_size: usize,
}

impl MqttCodec {
    pub fn new(max_frame_size: usize) -> Self {
        Self {
            version: MqttVersion::V5,
            max_frame_size,
        }
    }
}

impl Decoder for MqttCodec {
    type Item = (MqttPacket, MqttVersion);
    type Error = io::Error;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        if src.len() > self.max_frame_size {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "MQTT frame exceeds max_frame_size",
            ));
        }

        match MqttPacket::decode_frame(src, self.version) {
            Ok(Some((pkt, consumed, effective_ver))) => {
                self.version = effective_ver;
                let _ = src.split_to(consumed);
                Ok(Some((pkt, self.version)))
            }
            Ok(None) => Ok(None),
            Err(e) => Err(io::Error::new(io::ErrorKind::InvalidData, e.to_string())),
        }
    }
}

impl Encoder<(MqttPacket, MqttVersion)> for MqttCodec {
    type Error = io::Error;

    fn encode(
        &mut self,
        item: (MqttPacket, MqttVersion),
        dst: &mut BytesMut,
    ) -> Result<(), Self::Error> {
        let encoded = item.0.encode(item.1);
        dst.extend_from_slice(&encoded);
        Ok(())
    }
}

pub async fn handle_mqtt_client<S: AsyncStream>(
    stream: S,
    config: Arc<EdgeConfig>,
    router: Arc<EdgeRouter>,
    cancel: CancellationToken,
) {
    let client_id = router.alloc_client_id();
    let framed = Framed::new(stream, MqttCodec::new(config.max_frame_size));
    let Ok((mut sink, mut stream_rx)) = framed.try_split() else {
        return;
    };

    let (direct_tx, mut direct_rx) = mpsc::channel::<(MqttPacket, MqttVersion)>(512);
    let (deliver_tx, mut deliver_rx) = mpsc::channel::<AxonFrame>(1024);

    let shared_subs: Arc<std::sync::RwLock<Vec<(String, String, u8)>>> =
        Arc::new(std::sync::RwLock::new(Vec::new()));
    let negotiated_ver = Arc::new(AtomicU8::new(5));
    let next_pkt_id = Arc::new(AtomicU16::new(1));
    let conn_cancel = CancellationToken::new();
    let active_aegis: Arc<std::sync::RwLock<Option<VerifiedAegisToken>>> =
        Arc::new(std::sync::RwLock::new(None));

    let writer_subs = Arc::clone(&shared_subs);
    let writer_ver = Arc::clone(&negotiated_ver);
    let writer_pkt_id = Arc::clone(&next_pkt_id);
    let writer_cancel = conn_cancel.clone();
    let writer_global_cancel = cancel.clone();
    let writer_aegis = Arc::clone(&active_aegis);
    let writer_verifier = Arc::clone(&config.aegis_verifier);

    let writer_handle = spawn(async move {
        enum Outbound {
            Cancel,
            Direct(Option<(MqttPacket, MqttVersion)>),
            Deliver(Option<AxonFrame>),
        }
        loop {
            let item = select! {
                _ = writer_global_cancel.cancelled() => Outbound::Cancel,
                d = direct_rx.recv() => Outbound::Direct(d),
                p = deliver_rx.recv() => Outbound::Deliver(p),
            };
            match item {
                Outbound::Cancel => break,
                Outbound::Direct(Some(pkt)) => {
                    if sink.send(pkt).await.is_err() {
                        break;
                    }
                }
                Outbound::Deliver(Some(frame)) => {
                    if !is_edge_aegis_active(&writer_aegis, &writer_verifier) {
                        writer_cancel.cancel();
                        break;
                    }
                    if let Some(mp) =
                        deliver_frame_to_mqtt(frame, &writer_subs, &writer_ver, &writer_pkt_id)
                        && sink.send(mp).await.is_err()
                    {
                        break;
                    }
                }
                Outbound::Direct(None) | Outbound::Deliver(None) => break,
            }
        }
    });

    let mut connected = false;
    let mut auth_state = ClientAuthState::initial(&config);
    let mut topic_aliases = TopicAliasTable::new(64);

    loop {
        select! {
            _ = cancel.cancelled() => break,
            _ = conn_cancel.cancelled() => break,
            next = stream_rx.next() => {
                let Some(Ok((pkt, version))) = next else {
                    break;
                };
                negotiated_ver.store(mqtt_ver_to_u8(version), Ordering::Release);

                match pkt {
                    MqttPacket::Connect(conn) => {
                        let auth_res: Result<ClientAuthState, String> =
                            if let Some(ref pw_bytes) = conn.password {
                                match std::str::from_utf8(pw_bytes) {
                                    Ok(pw) if !pw.is_empty() => {
                                        authenticate_token_candidate(pw, &config)
                                    }
                                    _ => Err("Unauthorized: invalid password".to_string()),
                                }
                            } else if let Some(ref user) = conn.username {
                                if !user.is_empty() {
                                    authenticate_token_candidate(user, &config)
                                } else {
                                    Err("Unauthorized: empty username".to_string())
                                }
                            } else if config.allow_anonymous {
                                Ok(ClientAuthState::Anonymous)
                            } else {
                                Err("Unauthorized".to_string())
                            };
                        let auth_ok = match auth_res {
                            Ok(state) => {
                                if let ClientAuthState::Aegis(ref id) = state
                                    && let Some(ref user) = conn.username
                                    && !user.is_empty()
                                    && user != "aegis"
                                    && user != &id.subject
                                {
                                    false
                                } else {
                                    auth_state = state;
                                    *active_aegis.write().unwrap_or_else(|e| e.into_inner()) =
                                        auth_state.active_aegis().cloned();
                                    true
                                }
                            }
                            Err(_) => false,
                        };

                        if !auth_ok {
                            let ack = MqttPacket::ConnAck(MqttConnAck {
                                session_present: false,
                                reason_code: if version == MqttVersion::V5 {
                                    0x87
                                } else {
                                    0x05
                                },
                                properties: MqttProperties::default(),
                            });
                            let _ = direct_tx.send((ack, version)).await;
                            break;
                        }

                        connected = true;
                        let mut ack_props = MqttProperties::default();
                        if version == MqttVersion::V5 {
                            ack_props.topic_alias_maximum = Some(64);
                            if conn.client_id.is_empty() {
                                ack_props.assigned_client_identifier =
                                    Some(format!("edge-mqtt-{}", client_id));
                            }
                        }

                        let ack = MqttPacket::ConnAck(MqttConnAck {
                            session_present: false,
                            reason_code: 0x00,
                            properties: ack_props,
                        });
                        if direct_tx.send((ack, version)).await.is_err() {
                            break;
                        }
                    }

                    MqttPacket::Publish(pub_pkt) => {
                        if !connected {
                            break;
                        }

                        let resolved_topic = if let Some(alias) = pub_pkt.properties.topic_alias {
                            if !pub_pkt.topic.is_empty() {
                                if !topic_aliases.register_remote(alias, pub_pkt.topic.clone()) {
                                    break;
                                }
                                pub_pkt.topic.clone()
                            } else if let Some(existing) = topic_aliases.resolve(alias) {
                                existing.to_string()
                            } else {
                                break;
                            }
                        } else {
                            pub_pkt.topic.clone()
                        };

                        let explicit_q = pub_pkt.properties.get_user_property("queue");
                        let (raw_queue, topic) = resolve_queue_and_topic(
                            &resolved_topic,
                            explicit_q,
                            &config.mqtt_default_queue,
                        );
                        let scoped_q = auth_state.scoped_queue(raw_queue);

                        if !auth_state.is_authorized(
                            &config.aegis_verifier,
                            "publish",
                            &scoped_q,
                            Some(topic),
                        ) {
                            if pub_pkt.qos != MqttQoS::AtMostOnce
                                && let Some(pid) = pub_pkt.packet_id
                            {
                                let nack = MqttPacket::PubAck(MqttPubAck {
                                    packet_id: pid,
                                    reason_code: 0x87,
                                });
                                if direct_tx.send((nack, version)).await.is_err() {
                                    break;
                                }
                            }
                            continue;
                        }

                        let bin_payload = encode_publish_payload(&scoped_q, topic, &pub_pkt.payload);
                        let flags = FrameFlags {
                            retain: pub_pkt.retain,
                            ..Default::default()
                        };
                        router.forward_publish(flags, bin_payload);

                        if pub_pkt.qos != MqttQoS::AtMostOnce
                            && let Some(pid) = pub_pkt.packet_id
                        {
                            let puback = MqttPacket::PubAck(MqttPubAck {
                                packet_id: pid,
                                reason_code: 0x00,
                            });
                            if direct_tx.send((puback, version)).await.is_err() {
                                break;
                            }
                        }
                    }

                    MqttPacket::Subscribe(sub_pkt) => {
                        if !connected {
                            break;
                        }

                        let explicit_q = sub_pkt.properties.get_user_property("queue");
                        let mut return_codes = Vec::with_capacity(sub_pkt.subscriptions.len());

                        for sub in &sub_pkt.subscriptions {
                            let (raw_queue, pattern) = resolve_queue_and_topic(
                                &sub.topic_filter,
                                explicit_q,
                                &config.mqtt_default_queue,
                            );
                            let scoped_q = auth_state.scoped_queue(raw_queue);
                            if !auth_state.is_authorized(
                                &config.aegis_verifier,
                                "subscribe",
                                &scoped_q,
                                Some(pattern),
                            ) {
                                return_codes.push(if version == MqttVersion::V5 {
                                    0x87
                                } else {
                                    0x80
                                });
                                continue;
                            }
                            let qos_u8 = sub.qos as u8;
                            {
                                let mut guard =
                                    shared_subs.write().unwrap_or_else(|e| e.into_inner());
                                if let Some(existing) = guard
                                    .iter_mut()
                                    .find(|(q, p, _)| q == &scoped_q && p == pattern)
                                {
                                    existing.2 = qos_u8;
                                } else {
                                    guard.push((scoped_q.clone(), pattern.to_string(), qos_u8));
                                }
                            }
                            router.register_subscription(
                                client_id,
                                scoped_q,
                                pattern.to_string(),
                                deliver_tx.clone(),
                            );
                            return_codes.push(qos_u8.min(1));
                        }

                        let suback = MqttPacket::SubAck(MqttSubAck {
                            packet_id: sub_pkt.packet_id,
                            return_codes,
                        });
                        if direct_tx.send((suback, version)).await.is_err() {
                            break;
                        }
                    }

                    MqttPacket::Unsubscribe(unsub_pkt) => {
                        if !connected {
                            break;
                        }

                        let mut reason_codes = Vec::with_capacity(unsub_pkt.topic_filters.len());
                        for tf in &unsub_pkt.topic_filters {
                            let (raw_queue, pattern) = resolve_queue_and_topic(
                                tf,
                                None,
                                &config.mqtt_default_queue,
                            );
                            let scoped_q = auth_state.scoped_queue(raw_queue);
                            shared_subs
                                .write()
                                .unwrap_or_else(|e| e.into_inner())
                                .retain(|(q, p, _)| !(q == &scoped_q && p == pattern));
                            router.unregister_subscription(client_id, &scoped_q, pattern);
                            reason_codes.push(0x00);
                        }

                        let unsuback = MqttPacket::UnsubAck(MqttUnsubAck {
                            packet_id: unsub_pkt.packet_id,
                            reason_codes,
                        });
                        if direct_tx.send((unsuback, version)).await.is_err() {
                            break;
                        }
                    }

                    MqttPacket::PingReq => {
                        if direct_tx
                            .send((MqttPacket::PingResp, version))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }

                    MqttPacket::Disconnect(_) => break,
                    _ => {}
                }
            }
        }
    }

    router.unregister_client(client_id);
    drop(direct_tx);
    drop(deliver_tx);
    let _ = writer_handle.await;
}

fn deliver_frame_to_mqtt(
    frame: AxonFrame,
    subs: &std::sync::RwLock<Vec<(String, String, u8)>>,
    ver_atom: &AtomicU8,
    pkt_id_seq: &AtomicU16,
) -> Option<(MqttPacket, MqttVersion)> {
    let AxonFrame::Standard(sf) = frame else {
        return None;
    };
    if sf.opcode != StandardOpcode::Deliver {
        return None;
    }
    let (queue, topic) = decode_deliver_header(&sf.payload)?;
    let header_len = 4 + queue.len() + topic.len();
    let payload = sf.payload[header_len..].to_vec();

    let matched_qos = {
        let guard = subs.read().unwrap_or_else(|e| e.into_inner());
        let mut best: Option<u8> = None;
        for (sub_q, pattern, qos) in guard.iter() {
            if sub_q == queue && matches_topic(pattern, topic) {
                best = Some(best.map_or(*qos, |prev| prev.max(*qos)));
            }
        }
        best
    }?;

    let qos = MqttQoS::from_u8(matched_qos.min(1)).unwrap_or(MqttQoS::AtMostOnce);
    let packet_id = if qos != MqttQoS::AtMostOnce {
        Some(alloc_packet_id(pkt_id_seq))
    } else {
        None
    };
    let ver = u8_to_mqtt_ver(ver_atom.load(Ordering::Acquire));

    Some((
        MqttPacket::Publish(MqttPublish {
            dup: false,
            qos,
            retain: sf.flags.retain,
            topic: topic.to_string(),
            packet_id,
            properties: MqttProperties::default(),
            payload,
        }),
        ver,
    ))
}

fn alloc_packet_id(seq: &AtomicU16) -> u16 {
    loop {
        let cur = seq.load(Ordering::Relaxed);
        let next = cur.wrapping_add(1).max(1);
        if seq
            .compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            return cur.max(1);
        }
    }
}

fn resolve_queue_and_topic<'a>(
    raw_topic: &'a str,
    explicit_queue: Option<&'a str>,
    default_queue: &'a str,
) -> (&'a str, &'a str) {
    if let Some(q) = explicit_queue {
        return (q, raw_topic);
    }
    if let Some((q, t)) = raw_topic.split_once(':')
        && !q.is_empty()
        && !t.is_empty()
    {
        return (q, t);
    }
    (default_queue, raw_topic)
}

fn mqtt_ver_to_u8(ver: MqttVersion) -> u8 {
    match ver {
        MqttVersion::V311 => 4,
        MqttVersion::V5 => 5,
    }
}

fn u8_to_mqtt_ver(raw: u8) -> MqttVersion {
    if raw == 4 {
        MqttVersion::V311
    } else {
        MqttVersion::V5
    }
}
