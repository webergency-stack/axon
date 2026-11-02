use std::collections::BTreeMap;
use std::sync::Arc;
use tokio::time::{Duration, sleep};

use axon_mesh::{
    AxonStateMachine, MeshCommand, MeshNetworkFactory, MeshNetworkHub, MeshResponse,
    MeshTypeConfig, write_or_forward,
};
use axon_storage::RaftLogStore;
use openraft::{BasicNode, Config, Raft};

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

#[tokio::test]
async fn test_three_node_mesh_consensus_and_replication() {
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
        now_ms: 0,
    };
    let pub_resp = write_or_forward(&raft3, &hub, publish_cmd).await.unwrap();
    assert_eq!(
        pub_resp,
        MeshResponse::Published {
            offset: 0,
            deduplicated: false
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
}

#[tokio::test]
async fn test_ae1_cross_node_reconnect_grace_period_buffer_drain() {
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
}

#[tokio::test]
async fn test_ae5_quorum_durability_survives_leader_shutdown() {
    let hub = MeshNetworkHub::new();

    let (raft1, _sm1) = create_mesh_node(1, hub.clone()).await;
    let (raft2, sm2) = create_mesh_node(2, hub.clone()).await;
    let (_raft3, sm3) = create_mesh_node(3, hub.clone()).await;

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
        now_ms: 0,
    };
    let resp = write_or_forward(&raft1, &hub, pub_m99).await.unwrap();
    assert_eq!(
        resp,
        MeshResponse::Published {
            offset: 0,
            deduplicated: false
        }
    );

    // Wait for quorum replication
    sleep(Duration::from_millis(150)).await;

    // Shut down Node 1 (unregister from hub and drop)
    hub.unregister(1).await;
    drop(raft1);

    // Give Node 2 and Node 3 time to detect leader loss and elect new leader
    sleep(Duration::from_millis(400)).await;

    // Publish new message M100 through remaining cluster (Node 2 or 3)
    let pub_m100 = MeshCommand::Publish {
        queue: "events.audit".into(),
        topic: "".into(),
        payload: b"message-M100-audit-payload".to_vec(),
        retain: false,
        deliver_at_ms: None,
        job_id: None,
        priority: None,
        now_ms: 0,
    };
    let resp2 = write_or_forward(&raft2, &hub, pub_m100).await.unwrap();
    assert_eq!(
        resp2,
        MeshResponse::Published {
            offset: 1,
            deduplicated: false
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
}
