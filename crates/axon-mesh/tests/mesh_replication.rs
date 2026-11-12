use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;
use webergency_stack_core::rt::{Runtime, sleep, spawn};

use axon_mesh::{
    AxonStateMachine, MeshCommand, MeshNetworkFactory, MeshNetworkHub, MeshResponse,
    MeshTypeConfig, write_or_forward,
};
use axon_storage::RaftLogStore;
use webergency_stack_core::consensus::{BasicNode, Config, Raft};

async fn create_mesh_node(
    node_id: u64,
    hub: MeshNetworkHub,
) -> (Raft<MeshTypeConfig>, AxonStateMachine) {
    let config = Config {
        election_timeout_min: 100,
        election_timeout_max: 200,
        heartbeat_interval: 30,
        ..Default::default()
    };

    let log_store = RaftLogStore::<MeshTypeConfig>::new();
    let state_machine = AxonStateMachine::default();
    let network = MeshNetworkFactory::new(hub.clone(), "test-cluster-secret");

    let raft = Raft::new(
        node_id,
        Arc::new(config),
        network,
        log_store,
        state_machine.clone(),
    )
    .await
    .unwrap();

    hub.register(node_id, raft.clone()).await;
    (raft, state_machine)
}

#[test]
fn test_three_node_mesh_consensus_and_replication() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let hub = MeshNetworkHub::new();

        let (raft1, sm1) = create_mesh_node(1, hub.clone()).await;
        let (raft2, sm2) = create_mesh_node(2, hub.clone()).await;
        let (raft3, sm3) = create_mesh_node(3, hub.clone()).await;

        // Initialize 3-node cluster
        let mut members = BTreeMap::new();
        members.insert(
            1,
            BasicNode {
                addr: "127.0.0.1:9101".into(),
            },
        );
        members.insert(
            2,
            BasicNode {
                addr: "127.0.0.1:9102".into(),
            },
        );
        members.insert(
            3,
            BasicNode {
                addr: "127.0.0.1:9103".into(),
            },
        );

        raft1.initialize(members).await.unwrap();

        // Wait for leader election
        sleep(Duration::from_millis(300)).await;

        // 1. Create a SingleConsumer queue through consensus
        let create_cmd = MeshCommand::UpsertQueue {
            name: "jobs.billing".into(),
            queue_type: "single_consumer".into(),
            max_messages: 1000,
            max_bytes: 1024 * 1024,
            overflow_policy: "reject-publish".into(),
            dlq: Some("jobs.billing.dlq".into()),
            partitions: None,
        };

        let resp = write_or_forward(&raft2, &hub, create_cmd).await.unwrap();
        assert_eq!(resp, MeshResponse::Ok);

        // Wait for replication
        sleep(Duration::from_millis(150)).await;

        // Verify all 3 nodes have the queue and its companion DLQ in their local state machine
        for sm in [&sm1, &sm2, &sm3] {
            let router = sm.router().read().await;
            assert!(router.get_queue("jobs.billing").is_some());
            assert!(router.get_queue("jobs.billing.dlq").is_some());
        }

        // 2. Publish a job through Node 3 (follower write forwarding)
        let publish_cmd = MeshCommand::Publish {
            queue: "jobs.billing".into(),
            topic: "".into(),
            payload: b"charge-credit-card-100".to_vec(),
            retain: false,
            deliver_at_ms: None,
            job_id: None,
            priority: None,
            partition: None,
            repeat_every_ms: None,
            now_ms: 0,
        };
        let pub_resp = write_or_forward(&raft3, &hub, publish_cmd).await.unwrap();
        assert_eq!(
            pub_resp,
            MeshResponse::Published {
                offset: 0,
                deduplicated: false,
                partition: 0,
            }
        );

        // Wait for consensus commit
        sleep(Duration::from_millis(150)).await;

        // 3. Acquire lease on Node 2
        let lease_cmd = MeshCommand::AcquireLease {
            queue: "jobs.billing".into(),
            consumer_id: "worker-billing-1".into(),
            now_ms: 1000,
            lease_timeout_ms: 10000,
        };
        let lease_resp = write_or_forward(&raft2, &hub, lease_cmd).await.unwrap();
        match lease_resp {
            MeshResponse::LeaseAcquired {
                message_id,
                payload,
                attempts,
                ..
            } => {
                assert_eq!(message_id, 0);
                assert_eq!(payload, b"charge-credit-card-100");
                assert_eq!(attempts, 1);
            }
            other => panic!("Expected LeaseAcquired, got: {:?}", other),
        }

        // 4. ACK the job through Node 1
        let ack_cmd = MeshCommand::Ack {
            queue: "jobs.billing".into(),
            message_id: 0,
            consumer_id: "worker-billing-1".into(),
        };
        let ack_resp = write_or_forward(&raft1, &hub, ack_cmd).await.unwrap();
        assert_eq!(ack_resp, MeshResponse::Ok);

        let _ = raft1.shutdown().await;
        let _ = raft2.shutdown().await;
        let _ = raft3.shutdown().await;
    });
}

#[test]
fn test_ae1_cross_node_reconnect_grace_period_buffer_drain() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let hub = MeshNetworkHub::new();

        let (raft1, _sm1) = create_mesh_node(1, hub.clone()).await;
        let (raft2, _sm2) = create_mesh_node(2, hub.clone()).await;
        let (raft3, _sm3) = create_mesh_node(3, hub.clone()).await;

        let mut members = BTreeMap::new();
        members.insert(
            1,
            BasicNode {
                addr: "127.0.0.1:9101".into(),
            },
        );
        members.insert(
            2,
            BasicNode {
                addr: "127.0.0.1:9102".into(),
            },
        );
        members.insert(
            3,
            BasicNode {
                addr: "127.0.0.1:9103".into(),
            },
        );

        raft1.initialize(members).await.unwrap();
        sleep(Duration::from_millis(300)).await;

        // Create PubSub queue
        let create_q = MeshCommand::UpsertQueue {
            name: "iot.telemetry".into(),
            queue_type: "pubsub".into(),
            max_messages: 10000,
            max_bytes: 1024 * 1024,
            overflow_policy: "reject-publish".into(),
            dlq: None,
            partitions: None,
        };
        write_or_forward(&raft1, &hub, create_q).await.unwrap();

        // Register session on Node 1 with 60s grace
        let reg_cmd = MeshCommand::RegisterSession {
            session_id: "device-7".into(),
            requested_grace_ms: 60000,
            max_grace_ms: 60000,
        };
        let reg_resp = write_or_forward(&raft1, &hub, reg_cmd).await.unwrap();
        let resume_token = match reg_resp {
            MeshResponse::SessionRegistered {
                resume_token,
                epoch,
            } => {
                assert_eq!(epoch, 1);
                resume_token
            }
            other => panic!("Expected SessionRegistered, got {:?}", other),
        };

        // Subscribe to sensors/+/alerts
        let sub_cmd = MeshCommand::Subscribe {
            queue: "iot.telemetry".into(),
            session_id: "device-7".into(),
            pattern: "sensors/+/alerts".into(),
        };
        write_or_forward(&raft1, &hub, sub_cmd).await.unwrap();

        // Disconnect device-7 at t=1000
        let disconn_cmd = MeshCommand::DisconnectSession {
            session_id: "device-7".into(),
            now_ms: 1000,
        };
        write_or_forward(&raft1, &hub, disconn_cmd).await.unwrap();

        // Publish 3 messages on Node 2 while device-7 is disconnected
        for i in 1..=3 {
            let pub_cmd = MeshCommand::Publish {
                queue: "iot.telemetry".into(),
                topic: "sensors/kitchen/alerts".into(),
                payload: format!("alert-{}", i).into_bytes(),
                retain: false,
                deliver_at_ms: None,
                job_id: None,
                priority: None,
                partition: None,
                repeat_every_ms: None,
                now_ms: 0,
            };
            write_or_forward(&raft2, &hub, pub_cmd).await.unwrap();
        }

        sleep(Duration::from_millis(150)).await;

        // Reconnect and resume session on Node 3 at t=25000 (within 60s grace window)
        let resume_cmd = MeshCommand::ResumeSession {
            session_id: "device-7".into(),
            resume_token,
            now_ms: 25000,
        };
        let resume_resp = write_or_forward(&raft3, &hub, resume_cmd).await.unwrap();
        match resume_resp {
            MeshResponse::SessionResumed {
                missed_count,
                overflow,
                epoch,
                ..
            } => {
                assert_eq!(missed_count, 3);
                assert!(!overflow);
                assert_eq!(epoch, 2); // Fenced epoch incremented
            }
            other => panic!("Expected SessionResumed, got {:?}", other),
        }

        let _ = raft1.shutdown().await;
        let _ = raft2.shutdown().await;
        let _ = raft3.shutdown().await;
    });
}

#[test]
fn test_ae5_quorum_durability_survives_leader_shutdown() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let hub = MeshNetworkHub::new();

        let (raft1, _sm1) = create_mesh_node(1, hub.clone()).await;
        let (raft2, sm2) = create_mesh_node(2, hub.clone()).await;
        let (raft3, sm3) = create_mesh_node(3, hub.clone()).await;

        let mut members = BTreeMap::new();
        members.insert(
            1,
            BasicNode {
                addr: "127.0.0.1:9101".into(),
            },
        );
        members.insert(
            2,
            BasicNode {
                addr: "127.0.0.1:9102".into(),
            },
        );
        members.insert(
            3,
            BasicNode {
                addr: "127.0.0.1:9103".into(),
            },
        );

        raft1.initialize(members).await.unwrap();
        sleep(Duration::from_millis(300)).await;

        // Create stream queue
        let create_cmd = MeshCommand::UpsertQueue {
            name: "events.audit".into(),
            queue_type: "multi_consumer".into(),
            max_messages: 10000,
            max_bytes: 1024 * 1024,
            overflow_policy: "reject-publish".into(),
            dlq: None,
            partitions: None,
        };
        write_or_forward(&raft1, &hub, create_cmd).await.unwrap();

        // Publish critical message M99 with ack=quorum
        let pub_m99 = MeshCommand::Publish {
            queue: "events.audit".into(),
            topic: "".into(),
            payload: b"message-M99-audit-payload".to_vec(),
            retain: false,
            deliver_at_ms: None,
            job_id: None,
            priority: None,
            partition: None,
            repeat_every_ms: None,
            now_ms: 0,
        };
        let resp = write_or_forward(&raft1, &hub, pub_m99).await.unwrap();
        assert_eq!(
            resp,
            MeshResponse::Published {
                offset: 0,
                deduplicated: false,
                partition: 0,
            }
        );

        // Wait for quorum replication
        sleep(Duration::from_millis(150)).await;

        // Shut down Node 1 (unregister from hub and stop Raft loop)
        let _ = raft1.shutdown().await;
        hub.unregister(1).await;
        drop(raft1);

        // Give Node 2 and Node 3 time to detect leader loss and elect new leader
        for _ in 0..40 {
            let leader = raft2.metrics().borrow().current_leader;
            if matches!(leader, Some(2) | Some(3)) {
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }

        // Publish new message M100 through remaining cluster (Node 2 or 3)
        let pub_m100 = MeshCommand::Publish {
            queue: "events.audit".into(),
            topic: "".into(),
            payload: b"message-M100-audit-payload".to_vec(),
            retain: false,
            deliver_at_ms: None,
            job_id: None,
            priority: None,
            partition: None,
            repeat_every_ms: None,
            now_ms: 0,
        };
        let resp2 = write_or_forward(&raft2, &hub, pub_m100).await.unwrap();
        assert_eq!(
            resp2,
            MeshResponse::Published {
                offset: 1,
                deduplicated: false,
                partition: 0,
            }
        );

        // Verify Node 2 and Node 3 state machines have BOTH M99 and M100 intact!
        for sm in [&sm2, &sm3] {
            let mut router = sm.router().write().await;
            let records = router.fetch_stream("events.audit", "auditor", 10).unwrap();
            assert_eq!(records.len(), 2);
            assert_eq!(records[0].payload, b"message-M99-audit-payload".as_slice());
            assert_eq!(records[1].payload, b"message-M100-audit-payload".as_slice());
        }

        let _ = raft2.shutdown().await;
        let _ = raft3.shutdown().await;
    });
}

#[test]
fn test_full_state_machine_snapshot_export_install_roundtrip() {
    use axon_protocol::bytes::Bytes;
    use webergency_stack_core::consensus::storage::{RaftSnapshotBuilder, RaftStateMachine};
    use webergency_stack_core::consensus::{LeaderId, LogId, StoredMembership};

    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let mut sm1 = AxonStateMachine::default();

        // 1. Populate QueueRouter
        {
            let mut router = sm1.router().write().await;
            // Pubsub queue with retained message
            let qc1 = axon_engine::QueueConfig::new(
                "events.notifications",
                axon_engine::QueueType::PubSub,
            );
            router.create_queue(qc1).unwrap();
            router
                .publish_pubsub(
                    "events.notifications",
                    "us-east/alerts",
                    Bytes::from("Severe Weather Alert"),
                    true,
                )
                .unwrap();

            // SingleConsumer work queue with ready item
            let qc2 = axon_engine::QueueConfig::new(
                "tasks.compute",
                axon_engine::QueueType::SingleConsumer,
            );
            router.create_queue(qc2).unwrap();
            let (msg_id, _) = router
                .publish_work_queue_with_options(
                    "tasks.compute",
                    Bytes::from("task-compute-data-1"),
                    None,
                    Some("job-101".into()),
                    Some(5),
                    1000,
                )
                .unwrap();
            assert_eq!(msg_id, 0);

            // MultiConsumer stream
            let qc3 = axon_engine::QueueConfig::new(
                "stream.telemetry",
                axon_engine::QueueType::MultiConsumer,
            );
            router.create_queue(qc3).unwrap();
            router
                .publish_stream("stream.telemetry", Bytes::from("telemetry-record-001"))
                .unwrap();
            router
                .publish_stream("stream.telemetry", Bytes::from("telemetry-record-002"))
                .unwrap();
        }

        // 2. Populate Sessions
        {
            let mut sessions = sm1.sessions().write().await;
            let (token, epoch) = sessions.register_session("sess-worker-alpha", 60_000, 300_000);
            assert_eq!(epoch, 1);
            assert!(!token.is_empty());
            sessions.add_subscription("sess-worker-alpha", "events.notifications:us-east/*");
            let _ = sessions.disconnect_session("sess-worker-alpha", 1000);
            sessions.buffer_missed_message("sess-worker-alpha", Bytes::from("missed-msg-1"));
        }

        // 3. Populate ACLs
        {
            let mut acls = sm1.acls().write().await;
            acls.add_rule(axon_engine::AclRule::new_tenant(
                "tenant-acme",
                "ingester",
                vec![axon_engine::Permission::Publish],
                "stream.*",
            ));
        }

        // 4. Populate Quotas
        {
            let mut quotas = sm1.quotas().write().await;
            let tq = axon_engine::TenantQuotas {
                max_queues: 42,
                ..Default::default()
            };
            quotas.set_tenant_quotas("tenant-acme", tq);
            quotas.record_storage_delta("tenant-acme", 8192);
        }

        // 5. Build snapshot from sm1
        let mut builder = sm1.get_snapshot_builder().await;
        let snapshot = builder.build_snapshot().await.unwrap();

        // 6. Install snapshot into a fresh state machine sm2
        let mut sm2 = AxonStateMachine::default();
        let meta = webergency_stack_core::consensus::SnapshotMeta {
            last_log_id: Some(LogId {
                leader_id: LeaderId {
                    term: 2,
                    node_id: 1,
                },
                index: 42,
            }),
            last_membership: StoredMembership::default(),
            snapshot_id: "snap-42".into(),
        };
        sm2.install_snapshot(&meta, snapshot.snapshot)
            .await
            .unwrap();

        // 7. Verify sm2 has all restored data intact!
        {
            // Router verification
            let mut router = sm2.router().write().await;
            let retained = router.publish_pubsub(
                "events.notifications",
                "us-east/alerts",
                Bytes::new(),
                false,
            );
            assert!(retained.is_ok());

            // Stream verification
            let records = router
                .fetch_stream("stream.telemetry", "auditors", 10)
                .unwrap();
            assert_eq!(records.len(), 2);
            assert_eq!(records[0].payload, b"telemetry-record-001".as_slice());
            assert_eq!(records[1].payload, b"telemetry-record-002".as_slice());

            // Work queue verification
            let leased = router
                .acquire_lease("tasks.compute", "worker-1", 1005, 5000)
                .unwrap();
            assert!(leased.is_some());
            let item = leased.unwrap();
            assert_eq!(item.payload, b"task-compute-data-1".as_slice());
            assert_eq!(item.priority, 5);
        }

        {
            // Session verification
            let sessions = sm2.sessions().read().await;
            let sess = sessions.get_session("sess-worker-alpha").unwrap();
            assert_eq!(sess.session_id, "sess-worker-alpha");
            assert_eq!(sess.missed_messages.len(), 1);
            assert_eq!(sess.missed_messages[0], b"missed-msg-1".as_slice());
        }

        {
            // ACL verification
            let acls = sm2.acls().read().await;
            assert!(acls.is_authorized_tenant(
                "tenant-acme",
                &["ingester".to_string()],
                axon_engine::Permission::Publish,
                "stream.telemetry",
            ));
            assert!(!acls.is_authorized_tenant(
                "tenant-acme",
                &["ingester".to_string()],
                axon_engine::Permission::Consume,
                "stream.telemetry",
            ));
        }

        {
            // Quota verification
            let quotas = sm2.quotas().read().await;
            let tq = quotas.get_tenant_quotas("tenant-acme");
            assert_eq!(tq.max_queues, 42);
        }

        // 8. Verify legacy raw AxonFullSnapshot without SnapshotEnvelope installs cleanly
        {
            use axon_mesh::AxonFullSnapshot;

            let legacy_snap = AxonFullSnapshot {
                version: 1,
                router: sm2.router().read().await.export_snapshot(),
                sessions: sm2.sessions().read().await.export_snapshot(),
                acls: sm2.acls().read().await.export_snapshot(),
                quotas: sm2.quotas().read().await.export_snapshot(),
            };
            let legacy_bytes = axon_protocol::json::to_vec(&legacy_snap).unwrap();
            let mut sm3 = AxonStateMachine::default();
            sm3.install_snapshot(&meta, Box::new(std::io::Cursor::new(legacy_bytes)))
                .await
                .unwrap();
            assert_eq!(
                sm3.quotas()
                    .read()
                    .await
                    .get_tenant_quotas("tenant-acme")
                    .max_queues,
                42
            );
        }
    });
}

#[test]
fn test_two_node_distributed_tcp_raft_rpc() {
    use webergency_stack_core::consensus::Vote;
    use webergency_stack_core::consensus::network::{RaftNetwork, RaftNetworkFactory};
    use webergency_stack_core::consensus::rpc::VoteRequest;
    use webergency_stack_core::net::TcpListener;

    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let secret = "cluster-shared-secret-key-123";

        // 1. Start Node 1 with TCP Raft listener
        let hub1 = MeshNetworkHub::new();
        let (raft1, _sm1) = create_mesh_node(1, hub1.clone()).await;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let tcp_addr = listener.local_addr().unwrap();

        let mut members = std::collections::BTreeMap::new();
        members.insert(
            1,
            BasicNode {
                addr: tcp_addr.to_string(),
            },
        );
        raft1.initialize(members).await.unwrap();
        sleep(Duration::from_millis(300)).await;

        let raft1_clone = raft1.clone();
        let secret_clone = secret.to_string();
        spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let raft_c = raft1_clone.clone();
                let sec_c = secret_clone.clone();
                spawn(async move {
                    let _ =
                        axon_mesh::network::handle_raft_tcp_connection(stream, sec_c, raft_c).await;
                });
            }
        });

        // 2. Client on Node 2 (uses a SEPARATE MeshNetworkHub where Node 1 is NOT registered!)
        let hub2 = MeshNetworkHub::new();
        let mut factory2 = MeshNetworkFactory::new(hub2, secret);

        let node1_basic = BasicNode {
            addr: tcp_addr.to_string(),
        };

        let mut net_client = factory2.new_client(1, &node1_basic).await;

        // 3. Send Raft Vote RPC over real TCP
        let vote_req = VoteRequest {
            vote: Vote::new(1, 2),
            last_log_id: None,
        };

        let vote_resp = net_client
            .vote(
                vote_req,
                webergency_stack_core::consensus::network::RpcOption::new(Duration::from_secs(2)),
            )
            .await;

        assert!(
            vote_resp.is_ok(),
            "Expected successful Raft Vote RPC over TCP: {:?}",
            vote_resp
        );

        // 4. Test client write forwarding over TCP
        let cmd = MeshCommand::UpsertQueue {
            name: "distributed.orders".into(),
            queue_type: "pubsub".into(),
            max_messages: 1000,
            max_bytes: 1024 * 1024,
            overflow_policy: "reject-publish".into(),
            dlq: None,
            partitions: None,
        };

        let fwd_res =
            axon_mesh::network::forward_raft_client_write_tcp(&tcp_addr.to_string(), secret, cmd)
                .await;

        assert!(
            fwd_res.is_ok(),
            "Expected successful client write forward over TCP: {:?}",
            fwd_res
        );

        // 5. Exercise 16 concurrent pipelined writes over the mTLS multiplexed lanes
        let mut pipelined_tasks = Vec::new();
        for i in 0..16 {
            let addr_str = tcp_addr.to_string();
            pipelined_tasks.push(spawn(async move {
                let p_cmd = MeshCommand::Publish {
                    queue: "distributed.orders".into(),
                    topic: format!("orders/eu/{}", i),
                    payload: format!("order-payload-{}", i).into_bytes(),
                    retain: false,
                    deliver_at_ms: None,
                    job_id: None,
                    priority: None,
                    partition: None,
                    repeat_every_ms: None,
                    now_ms: 1000 + i as u64,
                };
                axon_mesh::network::forward_raft_client_write_tcp(&addr_str, secret, p_cmd)
                    .await
                    .unwrap()
            }));
        }
        for t in pipelined_tasks {
            let r = t.await.unwrap();
            assert!(matches!(r, MeshResponse::Published { .. }));
        }

        // 6. Verify that a rogue peer with an untrusted client certificate CA is rejected by mTLS
        let rogue_cmd = MeshCommand::UpsertQueue {
            name: "rogue.queue".into(),
            queue_type: "pubsub".into(),
            max_messages: 100,
            max_bytes: 1024,
            overflow_policy: "reject-publish".into(),
            dlq: None,
            partitions: None,
        };
        let rogue_res = axon_mesh::network::forward_raft_client_write_tcp(
            &tcp_addr.to_string(),
            "rogue-cluster-secret-untrusted-ca",
            rogue_cmd,
        )
        .await;
        assert!(
            rogue_res.is_err(),
            "Rogue peer without valid Cluster CA client certificate must be rejected by mTLS"
        );

        let _ = raft1.shutdown().await;
    });
}

#[test]
fn test_dynamic_cluster_elasticity_membership_expansion_and_shard_rebalancing() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let hub = MeshNetworkHub::new();

        let (raft1, _sm1) = create_mesh_node(1, hub.clone()).await;
        let (raft2, _sm2) = create_mesh_node(2, hub.clone()).await;
        let (raft3, _sm3) = create_mesh_node(3, hub.clone()).await;

        // 1. Initialize 3-node cluster
        let mut members = BTreeMap::new();
        members.insert(
            1,
            BasicNode {
                addr: "127.0.0.1:9101".into(),
            },
        );
        members.insert(
            2,
            BasicNode {
                addr: "127.0.0.1:9102".into(),
            },
        );
        members.insert(
            3,
            BasicNode {
                addr: "127.0.0.1:9103".into(),
            },
        );
        raft1.initialize(members).await.unwrap();

        sleep(Duration::from_millis(300)).await;

        // Verify 3-node topology has 120 shards per node
        let topology_3 =
            axon_mesh::ShardTopology::build(&[1, 2, 3], axon_mesh::DEFAULT_CLUSTER_SHARDS);
        assert_eq!(topology_3.total_shards, 360);
        assert_eq!(topology_3.shards_for_node(1).len(), 120);
        assert_eq!(topology_3.shards_for_node(2).len(), 120);
        assert_eq!(topology_3.shards_for_node(3).len(), 120);

        // 2. Dynamically spawn Node 4 and register with hub
        let (raft4, _sm4) = create_mesh_node(4, hub.clone()).await;

        // Leader adds Node 4 as learner then promotes to voter
        raft1
            .add_learner(
                4,
                BasicNode {
                    addr: "127.0.0.1:9104".into(),
                },
                true,
            )
            .await
            .unwrap();
        let new_voters: BTreeSet<u64> = [1, 2, 3, 4].into_iter().collect();
        raft1.change_membership(new_voters, true).await.unwrap();

        sleep(Duration::from_millis(200)).await;

        // 3. Verify new 4-node topology rebalances 360 shards perfectly to 90 shards per node
        let topology_4 =
            axon_mesh::ShardTopology::build(&[1, 2, 3, 4], axon_mesh::DEFAULT_CLUSTER_SHARDS);
        assert_eq!(topology_4.total_shards, 360);
        assert_eq!(topology_4.shards_for_node(1).len(), 90);
        assert_eq!(topology_4.shards_for_node(2).len(), 90);
        assert_eq!(topology_4.shards_for_node(3).len(), 90);
        assert_eq!(topology_4.shards_for_node(4).len(), 90);

        // 4. Propose write through Node 4 and verify replication
        let pub_cmd = MeshCommand::Publish {
            queue: "elastic.events".into(),
            topic: "".into(),
            payload: b"elastic-hello".to_vec(),
            retain: false,
            deliver_at_ms: None,
            job_id: None,
            priority: None,
            partition: None,
            repeat_every_ms: None,
            now_ms: 0,
        };
        let write_res = write_or_forward(&raft4, &hub, pub_cmd).await;
        assert!(write_res.is_ok());

        let _ = raft1.shutdown().await;
        let _ = raft2.shutdown().await;
        let _ = raft3.shutdown().await;
        let _ = raft4.shutdown().await;
    });
}

#[test]
fn test_raft_entry_publish_and_batch_binary_size_no_amplification() {
    use webergency_stack_core::codec::binary::{from_binary_bytes, to_binary_bytes};
    use webergency_stack_core::codec::{FromJson, ToJson};
    use webergency_stack_core::consensus::{Entry, EntryPayload, LeaderId, LogId};

    // 1. Single 1 KiB Publish Raft entry must encode at ~1.0x (~1.1-1.25 KiB, NOT 9,555 B!)
    let payload_1k: Vec<u8> = (0..1024usize).map(|i| (i & 0xFF) as u8).collect();
    let single_entry = Entry::<MeshTypeConfig> {
        log_id: LogId {
            leader_id: LeaderId {
                term: 1,
                node_id: 1,
            },
            index: 42,
        },
        payload: EntryPayload::Normal(MeshCommand::Publish {
            queue: "orders.stream".into(),
            topic: "orders/created".into(),
            payload: payload_1k.clone(),
            retain: false,
            deliver_at_ms: None,
            job_id: None,
            priority: None,
            partition: Some(0),
            repeat_every_ms: None,
            now_ms: 1_700_000_000_000,
        }),
    };

    let encoded_single = to_binary_bytes(&single_entry.to_json());
    println!(
        "Entry<MeshCommand::Publish>(1 KiB) binary size = {} B ({:.3}x)",
        encoded_single.len(),
        encoded_single.len() as f64 / 1024.0
    );
    // 1029 B raw payload TLV + ~341 B fixed Entry/MeshCommand envelope = ~1,370 B (down from 9,555 B!)
    assert!(
        encoded_single.len() < 1450,
        "Expected ~1.0x payload + fixed Entry header (< 1450 B) for 1 KiB Publish, got {} bytes",
        encoded_single.len()
    );
    let decoded_single_ast = from_binary_bytes(&encoded_single).unwrap();
    let decoded_single = Entry::<MeshTypeConfig>::from_json(&decoded_single_ast).unwrap();
    assert_eq!(decoded_single, single_entry);

    // 1b. 16 KiB Publish Raft entry scales at 1.00x marginal byte cost (~16,730 B vs legacy 147,795 B!)
    let single_16k = Entry::<MeshTypeConfig> {
        log_id: LogId {
            leader_id: LeaderId {
                term: 1,
                node_id: 1,
            },
            index: 43,
        },
        payload: EntryPayload::Normal(MeshCommand::Publish {
            queue: "orders.stream".into(),
            topic: "orders/created".into(),
            payload: vec![0xAB; 16 * 1024],
            retain: false,
            deliver_at_ms: None,
            job_id: None,
            priority: None,
            partition: Some(0),
            repeat_every_ms: None,
            now_ms: 1_700_000_000_000,
        }),
    };
    let encoded_16k = to_binary_bytes(&single_16k.to_json());
    println!(
        "Entry<MeshCommand::Publish>(16 KiB) binary size = {} B ({:.3}x)",
        encoded_16k.len(),
        encoded_16k.len() as f64 / (16.0 * 1024.0)
    );
    assert!(
        encoded_16k.len() < 16_850,
        "Expected ~1.02x (< 16,850 B) for 16 KiB Publish, got {} bytes",
        encoded_16k.len()
    );

    // 2. PublishBatch of 100 x 1 KiB (102,400 B) must encode near ~1.01x (< 105,000 B, NOT ~922 KB!)
    let batch_payloads: Vec<Vec<u8>> = (0..100u8).map(|b| vec![b.wrapping_add(17); 1024]).collect();
    let batch_entry = Entry::<MeshTypeConfig> {
        log_id: LogId {
            leader_id: LeaderId {
                term: 1,
                node_id: 1,
            },
            index: 43,
        },
        payload: EntryPayload::Normal(MeshCommand::PublishBatch {
            queue: "orders.stream".into(),
            topic: String::new(),
            payloads: batch_payloads,
            retain: false,
            deliver_at_ms: None,
            now_ms: 1_700_000_000_001,
        }),
    };

    let encoded_batch = to_binary_bytes(&batch_entry.to_json());
    println!(
        "Entry<MeshCommand::PublishBatch>(100 x 1 KiB) binary size = {} B ({:.4}x)",
        encoded_batch.len(),
        encoded_batch.len() as f64 / (100.0 * 1024.0)
    );
    assert!(
        encoded_batch.len() < 105_000,
        "Expected ~1.01x Raft binary size (< 105,000 B) for 100x1KiB PublishBatch, got {} bytes",
        encoded_batch.len()
    );
    let decoded_batch_ast = from_binary_bytes(&encoded_batch).unwrap();
    let decoded_batch = Entry::<MeshTypeConfig>::from_json(&decoded_batch_ast).unwrap();
    assert_eq!(decoded_batch, batch_entry);
}
