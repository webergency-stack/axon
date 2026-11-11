use std::collections::HashSet;
use std::io;
use std::time::{SystemTime, UNIX_EPOCH};

use axon_protocol::bytes::{Bytes, BytesMut};
use axon_protocol::codec::{AsyncStream, Decoder, Encoder, Framed};
use webergency_stack_core::net::{
    MqttConnAck, MqttPacket, MqttProperties, MqttPubAck, MqttPublish, MqttQoS, MqttSubAck,
    MqttUnsubAck, MqttVersion, TopicAliasTable,
};
use webergency_stack_core::rt::select;

use axon_engine::Permission;
use axon_engine::processor::pubsub::matches_topic;
use axon_mesh::types::{MeshCommand, MeshResponse};
use axon_mesh::write_or_forward;

use crate::connector::connection::{BrokerEvent, ConnectionContext};

/// Codec for OASIS MQTT v3.1.1 and v5.0 packets backed by `webergency_stack_core::net::wire::mqtt`.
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

    pub fn version(&self) -> MqttVersion {
        self.version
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

fn current_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Runs an MQTT v3.1.1 / v5.0 client session over any async stream (`TcpStream` or `AsyncTlsStream`).
pub async fn run_mqtt_stream<S>(
    stream: S,
    ctx: ConnectionContext,
    default_queue: String,
    max_frame_size: usize,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
where
    S: AsyncStream,
{
    let framed = Framed::new(stream, MqttCodec::new(max_frame_size));
    let (mut sink, mut stream_rx) = framed.try_split()?;
    let mut event_rx = ctx.event_tx.subscribe();

    let mut version = MqttVersion::V5;
    let mut client_id: Option<String> = None;
    let mut authenticated_tenant = "default".to_string();
    let mut authenticated_roles = vec!["admin".to_string()];
    let mut grace_ms = 0u64;
    let mut topic_aliases = TopicAliasTable::new(64);
    // (scoped_queue, topic_filter, qos)
    let mut subscriptions: HashSet<(String, String, u8)> = HashSet::new();
    let mut next_out_packet_id: u16 = 1;

    loop {
        select! {
            inbound = stream_rx.next() => {
                let Some(frame_res) = inbound else {
                    break;
                };
                let (pkt, pkt_ver) = match frame_res {
                    Ok(v) => v,
                    Err(_) => break,
                };
                version = pkt_ver;

                match pkt {
                    MqttPacket::Connect(conn) => {
                        if ctx.is_draining.load(std::sync::atomic::Ordering::Relaxed) {
                            let ack = MqttPacket::ConnAck(MqttConnAck {
                                session_present: false,
                                reason_code: 0x89, // Server Busy
                                properties: MqttProperties::default(),
                            });
                            let _ = sink.send((ack, version)).await;
                            break;
                        }

                        // Authenticate if credentials are provided
                        let token_candidate = conn
                            .password
                            .as_ref()
                            .and_then(|p| std::str::from_utf8(p).ok())
                            .or(conn.username.as_deref());

                        if let Some(token) = token_candidate {
                            let resolved = match ctx
                                .auth_provider
                                .authenticate_token(token)
                                .or_else(|_| ctx.auth_provider.authenticate_jwt(token))
                            {
                                Ok(id) => Some(id),
                                Err(_) => ctx
                                    .state_machine
                                    .acls()
                                    .read()
                                    .await
                                    .authenticate_dynamic(token, conn.username.as_deref()),
                            };
                            match resolved {
                                Some(identity) => {
                                    authenticated_tenant = identity.tenant_id.clone();
                                    authenticated_roles = identity.get_roles();
                                }
                                None => {
                                    let ack = MqttPacket::ConnAck(MqttConnAck {
                                        session_present: false,
                                        reason_code: if version == MqttVersion::V5 { 0x87 } else { 0x05 },
                                        properties: MqttProperties::default(),
                                    });
                                    let _ = sink.send((ack, version)).await;
                                    break;
                                }
                            }
                        }

                        let cid = if conn.client_id.is_empty() {
                            format!("mqtt-auto-{}", current_time_ms())
                        } else {
                            conn.client_id.clone()
                        };

                        grace_ms = conn
                            .properties
                            .session_expiry_interval
                            .map(|secs| (secs as u64) * 1000)
                            .unwrap_or(if conn.clean_start { 0 } else { ctx.default_grace_period_ms });

                        let reg_cmd = MeshCommand::RegisterSession {
                            session_id: cid.clone(),
                            requested_grace_ms: grace_ms,
                            max_grace_ms: ctx.max_grace_period_ms,
                        };
                        let _ = write_or_forward(&ctx.raft, &ctx.network_hub, reg_cmd).await;

                        let mut ack_props = MqttProperties::default();
                        if version == MqttVersion::V5 {
                            ack_props.topic_alias_maximum = Some(64);
                            if conn.client_id.is_empty() {
                                ack_props.assigned_client_identifier = Some(cid.clone());
                            }
                        }

                        client_id = Some(cid);

                        let ack = MqttPacket::ConnAck(MqttConnAck {
                            session_present: false,
                            reason_code: 0x00,
                            properties: ack_props,
                        });
                        if sink.send((ack, version)).await.is_err() {
                            break;
                        }
                    }

                    MqttPacket::Publish(pub_pkt) => {
                        if client_id.is_none() {
                            break;
                        }

                        // Resolve MQTT v5 topic alias
                        let resolved_topic = if let Some(alias) = pub_pkt.properties.topic_alias {
                            if !pub_pkt.topic.is_empty() {
                                let _ = topic_aliases.register_remote(alias, pub_pkt.topic.clone());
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
                        let (raw_q, topic_str) =
                            resolve_queue_and_topic(&resolved_topic, explicit_q, &default_queue);

                        let scoped_q = if authenticated_tenant == "default"
                            || authenticated_tenant == "*"
                            || raw_q.contains('/')
                        {
                            raw_q.to_string()
                        } else {
                            format!("{}/{}", authenticated_tenant, raw_q)
                        };

                        // Verify ACL
                        let allowed = {
                            let acl = ctx.state_machine.acls().read().await;
                            acl.is_authorized_tenant(
                                &authenticated_tenant,
                                &authenticated_roles,
                                Permission::Publish,
                                &scoped_q,
                            )
                        };
                        if !allowed {
                            if let Some(pid) = pub_pkt.packet_id {
                                let nack = MqttPacket::PubAck(MqttPubAck {
                                    packet_id: pid,
                                    reason_code: 0x87, // Not Authorized
                                });
                                let _ = sink.send((nack, version)).await;
                            }
                            continue;
                        }

                        // Ensure target PubSub queue exists if using default_queue
                        {
                            let router_exists = ctx
                                .state_machine
                                .router()
                                .read()
                                .await
                                .get_queue(&scoped_q)
                                .is_some();
                            if !router_exists {
                                let upsert = MeshCommand::UpsertQueue {
                                    name: scoped_q.clone(),
                                    queue_type: "pubsub".to_string(),
                                    max_messages: 10_000,
                                    max_bytes: 64 * 1024 * 1024,
                                    overflow_policy: "drop-oldest".to_string(),
                                    dlq: None,
                                    partitions: None,
                                };
                                let _ = write_or_forward(&ctx.raft, &ctx.network_hub, upsert).await;
                            }
                        }

                        let cmd = MeshCommand::Publish {
                            queue: scoped_q.clone(),
                            topic: topic_str.to_string(),
                            payload: pub_pkt.payload.clone(),
                            retain: pub_pkt.retain,
                            deliver_at_ms: None,
                            job_id: None,
                            priority: None,
                            partition: None,
                            repeat_every_ms: None,
                            now_ms: current_time_ms(),
                        };

                        if let Ok(MeshResponse::Published { .. }) =
                            write_or_forward(&ctx.raft, &ctx.network_hub, cmd).await
                        {
                            let _ = ctx.event_tx.send(BrokerEvent::PubSubMessage {
                                queue: scoped_q,
                                topic: topic_str.to_string(),
                                payload: Bytes::from(pub_pkt.payload),
                                retain: pub_pkt.retain,
                            });

                            if pub_pkt.qos != MqttQoS::AtMostOnce
                                && let Some(pid) = pub_pkt.packet_id
                            {
                                let puback = MqttPacket::PubAck(MqttPubAck {
                                    packet_id: pid,
                                    reason_code: 0x00,
                                });
                                if sink.send((puback, version)).await.is_err() {
                                    break;
                                }
                            }
                        }
                    }

                    MqttPacket::Subscribe(sub_pkt) => {
                        let Some(ref cid) = client_id else {
                            break;
                        };

                        let explicit_q = sub_pkt.properties.get_user_property("queue");
                        let mut return_codes = Vec::with_capacity(sub_pkt.subscriptions.len());
                        let mut retained_to_deliver = Vec::new();

                        for sub in &sub_pkt.subscriptions {
                            let (raw_q, pattern) = resolve_queue_and_topic(
                                &sub.topic_filter,
                                explicit_q,
                                &default_queue,
                            );
                            let scoped_q = if authenticated_tenant == "default"
                                || authenticated_tenant == "*"
                                || raw_q.contains('/')
                            {
                                raw_q.to_string()
                            } else {
                                format!("{}/{}", authenticated_tenant, raw_q)
                            };

                            // Ensure queue exists
                            {
                                let router_exists = ctx
                                    .state_machine
                                    .router()
                                    .read()
                                    .await
                                    .get_queue(&scoped_q)
                                    .is_some();
                                if !router_exists {
                                    let upsert = MeshCommand::UpsertQueue {
                                        name: scoped_q.clone(),
                                        queue_type: "pubsub".to_string(),
                                        max_messages: 10_000,
                                        max_bytes: 64 * 1024 * 1024,
                                        overflow_policy: "drop-oldest".to_string(),
                                        dlq: None,
                                        partitions: None,
                                    };
                                    let _ = write_or_forward(&ctx.raft, &ctx.network_hub, upsert).await;
                                }
                            }

                            let cmd = MeshCommand::Subscribe {
                                queue: scoped_q.clone(),
                                session_id: cid.clone(),
                                pattern: pattern.to_string(),
                            };
                            let _ = write_or_forward(&ctx.raft, &ctx.network_hub, cmd).await;
                            subscriptions.insert((
                                scoped_q.clone(),
                                pattern.to_string(),
                                sub.qos as u8,
                            ));
                            return_codes.push(sub.qos as u8);

                            // Collect matching retained messages
                            let router = ctx.state_machine.router().read().await;
                            if let Some(axon_engine::QueueInstance::PubSub { processor, .. }) =
                                router.get_queue(&scoped_q)
                            {
                                for (ret_topic, ret_bytes) in processor.export_retained() {
                                    if matches_topic(pattern, &ret_topic) {
                                        retained_to_deliver.push((
                                            ret_topic,
                                            ret_bytes.to_vec(),
                                            sub.qos,
                                        ));
                                    }
                                }
                            }
                        }

                        let suback = MqttPacket::SubAck(MqttSubAck {
                            packet_id: sub_pkt.packet_id,
                            return_codes,
                        });
                        if sink.send((suback, version)).await.is_err() {
                            break;
                        }

                        for (ret_topic, ret_payload, qos) in retained_to_deliver {
                            let pid = if qos != MqttQoS::AtMostOnce {
                                let id = next_out_packet_id;
                                next_out_packet_id = next_out_packet_id.wrapping_add(1).max(1);
                                Some(id)
                            } else {
                                None
                            };
                            let pkt = MqttPacket::Publish(MqttPublish {
                                dup: false,
                                qos,
                                retain: true,
                                topic: ret_topic,
                                packet_id: pid,
                                properties: MqttProperties::default(),
                                payload: ret_payload,
                            });
                            if sink.send((pkt, version)).await.is_err() {
                                break;
                            }
                        }
                    }

                    MqttPacket::Unsubscribe(unsub_pkt) => {
                        let Some(ref cid) = client_id else {
                            break;
                        };
                        let mut reason_codes = Vec::with_capacity(unsub_pkt.topic_filters.len());
                        for tf in &unsub_pkt.topic_filters {
                            let (raw_q, pattern) =
                                resolve_queue_and_topic(tf, None, &default_queue);
                            let scoped_q = if authenticated_tenant == "default"
                                || authenticated_tenant == "*"
                                || raw_q.contains('/')
                            {
                                raw_q.to_string()
                            } else {
                                format!("{}/{}", authenticated_tenant, raw_q)
                            };
                            let cmd = MeshCommand::Unsubscribe {
                                queue: scoped_q.clone(),
                                session_id: cid.clone(),
                                pattern: pattern.to_string(),
                            };
                            let _ = write_or_forward(&ctx.raft, &ctx.network_hub, cmd).await;
                            subscriptions.retain(|(q, p, _)| !(q == &scoped_q && p == pattern));
                            reason_codes.push(0x00);
                        }
                        let unsuback = MqttPacket::UnsubAck(MqttUnsubAck {
                            packet_id: unsub_pkt.packet_id,
                            reason_codes,
                        });
                        if sink.send((unsuback, version)).await.is_err() {
                            break;
                        }
                    }

                    MqttPacket::PingReq => {
                        if sink.send((MqttPacket::PingResp, version)).await.is_err() {
                            break;
                        }
                    }

                    MqttPacket::Disconnect(_) => {
                        grace_ms = 0; // Clean disconnect
                        break;
                    }

                    _ => {}
                }
            },

            ev_res = event_rx.recv() => {
                if let Ok(BrokerEvent::PubSubMessage {
                    queue,
                    topic,
                    payload,
                    retain,
                }) = ev_res
                {
                    let mut matched_qos: Option<u8> = None;
                    for (sub_q, pattern, qos) in &subscriptions {
                        if sub_q == &queue && matches_topic(pattern, &topic) {
                            matched_qos = Some(matched_qos.map_or(*qos, |prev| prev.max(*qos)));
                        }
                    }

                    if let Some(qos_val) = matched_qos {
                        let qos = MqttQoS::from_u8(qos_val).unwrap_or(MqttQoS::AtMostOnce);
                        let pid = if qos != MqttQoS::AtMostOnce {
                            let id = next_out_packet_id;
                            next_out_packet_id = next_out_packet_id.wrapping_add(1).max(1);
                            Some(id)
                        } else {
                            None
                        };
                        let out_pkt = MqttPacket::Publish(MqttPublish {
                            dup: false,
                            qos,
                            retain,
                            topic,
                            packet_id: pid,
                            properties: MqttProperties::default(),
                            payload: payload.to_vec(),
                        });
                        if sink.send((out_pkt, version)).await.is_err() {
                            break;
                        }
                    }
                }
            }
        }
    }

    if let Some(cid) = client_id
        && grace_ms > 0
    {
        let cmd = MeshCommand::DisconnectSession {
            session_id: cid,
            now_ms: current_time_ms(),
        };
        let _ = write_or_forward(&ctx.raft, &ctx.network_hub, cmd).await;
    }

    Ok(())
}
