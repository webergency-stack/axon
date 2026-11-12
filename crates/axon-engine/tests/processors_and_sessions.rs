use webergency_stack_core::codec::Bytes;

use axon_engine::processor::pubsub::OverflowPolicy;
use axon_engine::processor::work_queue::NackOutcome;
use axon_engine::{
    AclEngine, AclRule, AuthIdentity, AuthProvider, Permission, PubSubProcessor, QueueConfig,
    QueueRouter, QueueRouterError, QueueType, SessionRegistry,
};

#[test]
fn test_pubsub_wildcard_routing() {
    let mut ps = PubSubProcessor::new();

    ps.subscribe("sub-1", "sensors/+/temp");
    ps.subscribe("sub-2", "sensors/#");
    ps.subscribe("sub-3", "alerts/#");

    let matched = ps.publish("sensors/kitchen/temp", Bytes::from("22.5C"), false);

    assert!(matched.contains("sub-1"));
    assert!(matched.contains("sub-2"));
    assert!(!matched.contains("sub-3"));

    // Deeper sub-topic: "sensors/kitchen/fridge/temp"
    // "sensors/+/temp" should NOT match, but "sensors/#" SHOULD match
    let matched_deep = ps.publish("sensors/kitchen/fridge/temp", Bytes::from("-4C"), false);
    assert!(!matched_deep.contains("sub-1"));
    assert!(matched_deep.contains("sub-2"));
}

#[test]
fn test_pubsub_retained_messages() {
    let mut ps = PubSubProcessor::new();

    ps.publish("config/network", Bytes::from("dhcp=enabled"), true);

    // Late subscriber subscribing to config/+ should immediately get the retained message
    let retained = ps.subscribe("late-sub", "config/+");
    assert_eq!(retained.len(), 1);
    assert_eq!(retained[0].0, "config/network");
    assert_eq!(retained[0].1, Bytes::from("dhcp=enabled"));
}

#[test]
fn test_single_consumer_lease_ack_nack_and_requeue() {
    let mut router = QueueRouter::new();
    let config = QueueConfig::new("jobs.orders", QueueType::SingleConsumer);
    router.create_queue(config).unwrap();

    // Publish 5 jobs
    for i in 0..5 {
        router
            .publish_work_queue("jobs.orders", Bytes::from(format!("job-{}", i)))
            .unwrap();
    }

    // Worker 1 claims 4 jobs
    let mut leased = Vec::new();
    for _ in 0..4 {
        let item = router
            .acquire_lease("jobs.orders", "worker-1", 1000, 5000)
            .unwrap()
            .unwrap();
        leased.push(item);
    }
    assert_eq!(leased.len(), 4);

    // ACK jobs 0, 1, 2
    for item in &leased[0..3] {
        assert!(
            router
                .ack("jobs.orders", item.message_id, "worker-1")
                .unwrap()
        );
    }

    // NACK job 3 (max_retries = 2, first attempt -> requeued)
    let nack_res = router
        .nack("jobs.orders", leased[3].message_id, "worker-1", 2)
        .unwrap();
    assert_eq!(nack_res, Some(NackOutcome::Requeued));

    // Next worker should immediately acquire job 3 at the head of the queue
    let reacquired = router
        .acquire_lease("jobs.orders", "worker-2", 1050, 5000)
        .unwrap()
        .unwrap();
    assert_eq!(reacquired.message_id, leased[3].message_id);
    assert_eq!(reacquired.attempts, 2);
}

#[test]
fn test_single_consumer_dlq_auto_routing() {
    let mut router = QueueRouter::new();
    let config =
        QueueConfig::new("jobs.billing", QueueType::SingleConsumer).with_dlq("jobs.billing.dlq");
    router.create_queue(config).unwrap();

    // DLQ companion queue was auto-created
    assert!(router.get_queue("jobs.billing.dlq").is_some());

    // Publish a fragile job
    router
        .publish_work_queue("jobs.billing", Bytes::from("bad-payment-charge"))
        .unwrap();

    let job = router
        .acquire_lease("jobs.billing", "worker-1", 1000, 5000)
        .unwrap()
        .unwrap();

    // NACK with max_retries = 1 -> DeadLetter
    let outcome = router
        .nack("jobs.billing", job.message_id, "worker-1", 1)
        .unwrap();
    assert!(matches!(outcome, Some(NackOutcome::DeadLetter(_))));

    // Verify job landed in companion DLQ
    let dlq_job = router
        .acquire_lease("jobs.billing.dlq", "dlq-inspector", 1010, 5000)
        .unwrap()
        .unwrap();
    assert_eq!(dlq_job.payload, Bytes::from("bad-payment-charge"));
}

#[test]
fn test_multi_consumer_stream_independent_cursors_and_replay() {
    let mut router = QueueRouter::new();
    let config = QueueConfig::new("events.orders", QueueType::MultiConsumer);
    router.create_queue(config).unwrap();

    // Publish 100 events
    for i in 0..100 {
        router
            .publish_stream("events.orders", Bytes::from(format!("order-{}", i)))
            .unwrap();
    }

    // Group A reads 50 messages
    let batch_a1 = router.fetch_stream("events.orders", "group-a", 50).unwrap();
    assert_eq!(batch_a1.len(), 50);
    assert_eq!(batch_a1[0].offset, 0);
    assert_eq!(batch_a1[49].offset, 49);

    // Group B reads 100 messages independently
    let batch_b = router
        .fetch_stream("events.orders", "group-b", 100)
        .unwrap();
    assert_eq!(batch_b.len(), 100);
    assert_eq!(batch_b[99].offset, 99);

    // Group A replays from offset 0
    let replay_a = router
        .fetch_stream_offset("events.orders", "group-a", 0, 10)
        .unwrap();
    assert_eq!(replay_a.len(), 10);
    assert_eq!(replay_a[0].offset, 0);

    // Group A continues live stream from cursor (offset 50)
    let batch_a2 = router.fetch_stream("events.orders", "group-a", 50).unwrap();
    assert_eq!(batch_a2.len(), 50);
    assert_eq!(batch_a2[0].offset, 50);
}

#[test]
fn test_queue_overflow_policies() {
    // 1. RejectPublish
    {
        let mut router = QueueRouter::new();
        let config = QueueConfig::new("q.reject", QueueType::SingleConsumer)
            .with_capacity(3, OverflowPolicy::RejectPublish);
        router.create_queue(config).unwrap();

        for i in 0..3 {
            router
                .publish_work_queue("q.reject", Bytes::from(format!("m-{}", i)))
                .unwrap();
        }

        let err = router
            .publish_work_queue("q.reject", Bytes::from("m-4"))
            .unwrap_err();
        assert_eq!(err, QueueRouterError::CapacityReached { max: 3 });
    }

    // 2. DropNewest
    {
        let mut router = QueueRouter::new();
        let config = QueueConfig::new("q.dropnew", QueueType::SingleConsumer)
            .with_capacity(3, OverflowPolicy::DropNewest);
        router.create_queue(config).unwrap();

        for i in 0..3 {
            router
                .publish_work_queue("q.dropnew", Bytes::from(format!("m-{}", i)))
                .unwrap();
        }

        let dropped = router
            .publish_work_queue("q.dropnew", Bytes::from("m-4"))
            .unwrap();
        assert_eq!(dropped, u64::MAX);
    }

    // 3. DropOldest
    {
        let mut router = QueueRouter::new();
        let config = QueueConfig::new("q.dropold", QueueType::SingleConsumer)
            .with_capacity(3, OverflowPolicy::DropOldest);
        router.create_queue(config).unwrap();

        for i in 0..3 {
            router
                .publish_work_queue("q.dropold", Bytes::from(format!("m-{}", i)))
                .unwrap();
        }

        // 4th message should evict message 0
        router
            .publish_work_queue("q.dropold", Bytes::from("m-3"))
            .unwrap();

        let item = router
            .acquire_lease("q.dropold", "w1", 1000, 5000)
            .unwrap()
            .unwrap();
        assert_eq!(item.payload, Bytes::from("m-1")); // m-0 was evicted!
    }
}

#[test]
fn test_auth_and_acl_enforcement() {
    let mut auth = AuthProvider::new();
    auth.add_static_token(
        "admin-secret-token",
        AuthIdentity::new("admin-user", "admin"),
    );
    auth.add_static_token("sensor-token", AuthIdentity::new("sensor-01", "device"));

    let id = auth.authenticate_token("sensor-token").unwrap();
    assert_eq!(id.subject, "sensor-01");
    assert_eq!(id.role, "device");

    let mut acl = AclEngine::new();
    acl.add_rule(AclRule::new("admin", vec![Permission::Admin], "*"));
    acl.add_rule(AclRule::new(
        "device",
        vec![Permission::Publish],
        "sensors/#",
    ));
    acl.add_rule(AclRule::new("worker", vec![Permission::Consume], "jobs/*"));

    assert!(acl.is_authorized("admin", Permission::Publish, "anything"));
    assert!(acl.is_authorized("device", Permission::Publish, "sensors/kitchen/temp"));
    assert!(!acl.is_authorized("device", Permission::Consume, "sensors/kitchen/temp"));
    assert!(!acl.is_authorized("device", Permission::Publish, "jobs/billing"));
    assert!(acl.is_authorized("worker", Permission::Consume, "jobs/billing"));
}

#[test]
fn test_jwt_authentication_valid_and_expired() {
    let mut auth = AuthProvider::new();
    let secret = b"my-secure-jwt-secret-at-least-32-bytes";
    auth.set_jwt_secret(secret);

    // Create valid JWT with exp in the future
    let claims = axon_engine::auth::Claims {
        sub: "device-9".to_string(),
        role: Some("sensor".to_string()),
        roles: None,
        tenant_id: None,
        exp: Some(2500000000), // Far in future
        iss: Some("axon-auth".to_string()),
    };
    let token = webergency_stack_core::security::auth::jwt::encode_hs256(
        &webergency_stack_core::codec::json::to_string(&claims),
        secret,
    );

    let id = auth.authenticate_jwt(&token).unwrap();
    assert_eq!(id.subject, "device-9");
    assert_eq!(id.role, "sensor");

    // Create expired JWT
    let expired_claims = axon_engine::auth::Claims {
        sub: "device-old".to_string(),
        role: Some("sensor".to_string()),
        roles: None,
        tenant_id: None,
        exp: Some(1000000000), // Far in past
        iss: Some("axon-auth".to_string()),
    };
    let expired_token = webergency_stack_core::security::auth::jwt::encode_hs256(
        &webergency_stack_core::codec::json::to_string(&expired_claims),
        secret,
    );

    let err = auth.authenticate_jwt(&expired_token).unwrap_err();
    assert!(matches!(err, axon_engine::AuthError::Jwt(_)));
}

#[test]
fn test_session_grace_period_missed_message_drain_and_expiry() {
    let mut registry = SessionRegistry::new();

    // Register session with 5000ms grace
    let (token, epoch1) = registry.register_session("device-7", 5000, 10000);
    assert_eq!(epoch1, 1);

    // Client disconnects at t=1000
    registry.disconnect_session("device-7", 1000).unwrap();

    // Broker buffers 3 missed messages while disconnected
    registry.buffer_missed_message("device-7", Bytes::from("msg-1"));
    registry.buffer_missed_message("device-7", Bytes::from("msg-2"));
    registry.buffer_missed_message("device-7", Bytes::from("msg-3"));

    // Client reconnects at t=3000 (within grace period)
    let (missed, overflow, new_token, epoch2) =
        registry.resume_session("device-7", &token, 3000).unwrap();

    assert_eq!(missed.len(), 3);
    assert_eq!(missed[0], Bytes::from("msg-1"));
    assert_eq!(missed[2], Bytes::from("msg-3"));
    assert!(!overflow);
    assert_eq!(epoch2, 2); // Monotonic epoch incremented

    // Client disconnects again at t=4000
    registry.disconnect_session("device-7", 4000).unwrap();

    // 6000ms elapse -> deadline was 9000ms, current is 10500ms
    let expired = registry.expire_sessions(10500);
    assert_eq!(expired, vec!["device-7"]);

    // Attempting to resume after expiry returns SessionExpired
    let err = registry
        .resume_session("device-7", &new_token, 10600)
        .unwrap_err();
    assert_eq!(err, axon_engine::SessionError::SessionExpired);
}

#[test]
fn test_work_queue_priority_ordering() {
    let mut router = QueueRouter::new();
    let config = QueueConfig::new("jobs.priority", QueueType::SingleConsumer);
    router.create_queue(config).unwrap();

    // Publish jobs with different priorities:
    // Low priority (0), normal (10), high (50), urgent (255)
    // Also publish two normal jobs to verify FIFO on equal priority
    router
        .publish_work_queue_with_options(
            "jobs.priority",
            Bytes::from("low-1"),
            None,
            None,
            Some(0),
            1000,
        )
        .unwrap();

    router
        .publish_work_queue_with_options(
            "jobs.priority",
            Bytes::from("normal-1"),
            None,
            None,
            Some(10),
            1000,
        )
        .unwrap();

    router
        .publish_work_queue_with_options(
            "jobs.priority",
            Bytes::from("urgent-1"),
            None,
            None,
            Some(255),
            1000,
        )
        .unwrap();

    router
        .publish_work_queue_with_options(
            "jobs.priority",
            Bytes::from("normal-2"),
            None,
            None,
            Some(10),
            1000,
        )
        .unwrap();

    router
        .publish_work_queue_with_options(
            "jobs.priority",
            Bytes::from("high-1"),
            None,
            None,
            Some(50),
            1000,
        )
        .unwrap();

    // Acquire in order:
    // 1st: urgent-1 (prio 255)
    let item1 = router
        .acquire_lease("jobs.priority", "worker", 1000, 5000)
        .unwrap()
        .unwrap();
    assert_eq!(item1.payload, Bytes::from("urgent-1"));
    assert_eq!(item1.priority, 255);

    // 2nd: high-1 (prio 50)
    let item2 = router
        .acquire_lease("jobs.priority", "worker", 1000, 5000)
        .unwrap()
        .unwrap();
    assert_eq!(item2.payload, Bytes::from("high-1"));
    assert_eq!(item2.priority, 50);

    // 3rd: normal-1 (prio 10, published earlier)
    let item3 = router
        .acquire_lease("jobs.priority", "worker", 1000, 5000)
        .unwrap()
        .unwrap();
    assert_eq!(item3.payload, Bytes::from("normal-1"));
    assert_eq!(item3.priority, 10);

    // 4th: normal-2 (prio 10, published later)
    let item4 = router
        .acquire_lease("jobs.priority", "worker", 1000, 5000)
        .unwrap()
        .unwrap();
    assert_eq!(item4.payload, Bytes::from("normal-2"));
    assert_eq!(item4.priority, 10);

    // 5th: low-1 (prio 0)
    let item5 = router
        .acquire_lease("jobs.priority", "worker", 1000, 5000)
        .unwrap()
        .unwrap();
    assert_eq!(item5.payload, Bytes::from("low-1"));
    assert_eq!(item5.priority, 0);
}

#[test]
fn test_multitenant_acl_isolation() {
    let mut acl = AclEngine::new();

    // 1. Acme tenant rules
    acl.add_rule(AclRule::new_tenant(
        "acme",
        "worker",
        vec![Permission::Consume, Permission::Acknowledge],
        "jobs/*",
    ));
    acl.add_rule(AclRule::new_tenant(
        "acme",
        "producer",
        vec![Permission::Publish],
        "events/*",
    ));

    // 2. Globex tenant rules
    acl.add_rule(AclRule::new_tenant(
        "globex",
        "worker",
        vec![Permission::Consume],
        "alerts/*",
    ));

    // 3. SuperAdmin rule
    acl.add_rule(AclRule::new_tenant(
        "*",
        "admin",
        vec![Permission::Admin],
        "*",
    ));

    let acme_worker = vec!["worker".to_string()];
    let acme_producer = vec!["producer".to_string()];
    let globex_worker = vec!["worker".to_string()];
    let super_admin = vec!["admin".to_string()];

    // Acme worker can consume Acme jobs
    assert!(acl.is_authorized_tenant(
        "acme",
        &acme_worker,
        Permission::Consume,
        "acme/jobs/billing"
    ));
    assert!(acl.is_authorized_tenant("acme", &acme_worker, Permission::Consume, "jobs/billing"));

    // Acme worker CANNOT consume Globex alerts
    assert!(!acl.is_authorized_tenant(
        "acme",
        &acme_worker,
        Permission::Consume,
        "globex/alerts/fire"
    ));

    // Acme worker CANNOT publish to Acme events (only producer can)
    assert!(!acl.is_authorized_tenant(
        "acme",
        &acme_worker,
        Permission::Publish,
        "acme/events/order"
    ));
    assert!(acl.is_authorized_tenant(
        "acme",
        &acme_producer,
        Permission::Publish,
        "acme/events/order"
    ));

    // Globex worker CANNOT access Acme jobs
    assert!(!acl.is_authorized_tenant(
        "globex",
        &globex_worker,
        Permission::Consume,
        "acme/jobs/billing"
    ));
    assert!(acl.is_authorized_tenant(
        "globex",
        &globex_worker,
        Permission::Consume,
        "globex/alerts/fire"
    ));

    // SuperAdmin can access any resource in any tenant
    assert!(acl.is_authorized_tenant("*", &super_admin, Permission::Publish, "acme/jobs/billing"));
    assert!(acl.is_authorized_tenant("*", &super_admin, Permission::Consume, "globex/alerts/fire"));
}

#[test]
fn test_quota_manager_enforcement() {
    use axon_engine::quotas::{QuotaError, QuotaManager, TenantQuotas};

    let mut qm = QuotaManager::new();
    qm.set_tenant_quotas(
        "tenant-a",
        TenantQuotas {
            max_queues: 2,
            max_storage_bytes: 500,
            max_publish_rate_bytes_per_sec: 1000,
            max_connections: 2,
            max_inflight_leases: 10,
        },
    );

    // 1. Connection limit
    assert!(qm.check_connection_limit("tenant-a").is_ok());
    qm.record_connection_opened("tenant-a");
    assert!(qm.check_connection_limit("tenant-a").is_ok());
    qm.record_connection_opened("tenant-a");
    // 3rd connection exceeds limit of 2
    assert_eq!(
        qm.check_connection_limit("tenant-a"),
        Err(QuotaError::ConnectionLimitExceeded {
            tenant: "tenant-a".into(),
            max: 2,
        })
    );
    qm.record_connection_closed("tenant-a");
    assert!(qm.check_connection_limit("tenant-a").is_ok());

    // 2. Storage quota
    assert!(qm.check_storage_quota("tenant-a", 300).is_ok());
    qm.record_storage_delta("tenant-a", 400);
    // 400 + 200 = 600 > 500 max
    assert_eq!(
        qm.check_storage_quota("tenant-a", 200),
        Err(QuotaError::StorageQuotaExceeded {
            tenant: "tenant-a".into(),
            max_bytes: 500,
        })
    );
    qm.record_storage_delta("tenant-a", -200); // usage down to 200
    assert!(qm.check_storage_quota("tenant-a", 200).is_ok());

    // 3. Queue count limit
    assert!(qm.check_queue_limit("tenant-a", 1).is_ok());
    assert_eq!(
        qm.check_queue_limit("tenant-a", 2),
        Err(QuotaError::QueueLimitReached {
            tenant: "tenant-a".into(),
            max: 2,
        })
    );

    // 4. Rate limiter (burst limit)
    // 1000 bytes available in bucket initially
    assert!(qm.check_publish_rate("tenant-a", 600).is_ok());
    // 400 remaining, trying to consume 500 fails
    assert_eq!(
        qm.check_publish_rate("tenant-a", 500),
        Err(QuotaError::RateLimitExceeded {
            tenant: "tenant-a".into(),
            max_bytes_per_sec: 1000,
        })
    );
}

#[test]
fn test_stream_key_compaction_and_materialized_view() {
    use axon_engine::MultiConsumerProcessor;
    use webergency_stack_core::codec::Bytes;

    let mut stream = MultiConsumerProcessor::new();

    // 1. Publish keyed changelog updates
    stream.publish_keyed("account:1", Bytes::from("{\"balance\": 100}"), 1000);
    stream.publish_keyed("account:2", Bytes::from("{\"balance\": 250}"), 1050);
    stream.publish_keyed("account:1", Bytes::from("{\"balance\": 150}"), 1100); // Supersedes first
    stream.publish_keyed("account:3", Bytes::from("{\"balance\": 500}"), 1150);
    stream.publish_keyed("account:2", Bytes::new(), 1200); // Tombstone deleting account:2

    assert_eq!(stream.len(), 5);

    // 2. Materialized view before compaction
    let view = stream.materialized_view();
    assert_eq!(view.len(), 2);
    assert_eq!(
        view.get("account:1").unwrap(),
        &Bytes::from("{\"balance\": 150}")
    );
    assert_eq!(
        view.get("account:3").unwrap(),
        &Bytes::from("{\"balance\": 500}")
    );
    assert!(!view.contains_key("account:2")); // Deleted by tombstone

    // 3. Compact at now_ms = 1300 with tombstone_grace_ms = 500
    // Both account:1 v1 and account:2 v1 are superseded -> 2 records removed.
    // account:2 tombstone was created at 1200, so 1200 + 500 = 1700 > 1300 -> retained.
    let pruned1 = stream.compact(500, 1300);
    assert_eq!(pruned1, 2); // 2 superseded records removed
    assert_eq!(stream.len(), 3);

    // 4. Compact at now_ms = 1800 (tombstone grace has expired)
    let pruned2 = stream.compact(500, 1800);
    assert_eq!(pruned2, 1); // tombstone purged
    assert_eq!(stream.len(), 2);

    // Live point lookup by key
    let acc1 = stream.get_latest_by_key("account:1").unwrap();
    assert_eq!(acc1.payload, Bytes::from("{\"balance\": 150}"));
    assert!(stream.get_latest_by_key("account:2").is_none());
}

#[test]
fn test_work_queue_job_dag_flows_and_recurring_schedule() {
    use axon_engine::SingleConsumerProcessor;
    use webergency_stack_core::codec::Bytes;

    let mut q = SingleConsumerProcessor::new();

    // 1. Parent-child Job DAG / Flow (Celery Chord / BullMQ Flow)
    // Job A and Job B run first
    let (id_a, _) = q.publish_advanced(
        Bytes::from("download-dataset"),
        None,
        Some("job-download".into()),
        None,
        None,
        vec![],
        1000,
    );
    let (id_b, _) = q.publish_advanced(
        Bytes::from("preprocess-features"),
        None,
        Some("job-preprocess".into()),
        None,
        None,
        vec![],
        1000,
    );

    // Job C depends on both Job A and Job B
    let (id_c, _) = q.publish_advanced(
        Bytes::from("train-model-aggregator"),
        None,
        Some("job-aggregate".into()),
        None,
        None,
        vec!["job-download".into(), "job-preprocess".into()],
        1000,
    );

    assert_eq!(q.ready_len(), 2);
    assert_eq!(q.waiting_deps_len(), 1);

    // Lease 1st available job (either A or B)
    let lease1 = q.acquire_lease("worker-1", 1000, 5000).unwrap();
    assert!(lease1.message_id == id_a || lease1.message_id == id_b);
    let first_id = lease1.message_id;

    // Lease 2nd available job
    let lease2 = q.acquire_lease("worker-2", 1000, 5000).unwrap();
    assert!(lease2.message_id == id_a || lease2.message_id == id_b);
    assert_ne!(lease2.message_id, first_id);

    // No other ready jobs: Job C is still blocked on its dependencies!
    assert!(q.acquire_lease("worker-3", 1000, 5000).is_none());

    // ACK 1st job
    assert!(q.ack_with_time(lease1.message_id, "worker-1", 1100));
    // Job C is still waiting for 2nd job
    assert!(q.acquire_lease("worker-3", 1100, 5000).is_none());
    assert_eq!(q.waiting_deps_len(), 1);

    // ACK 2nd job -> All prerequisites for Job C resolved!
    assert!(q.ack_with_time(lease2.message_id, "worker-2", 1200));
    assert_eq!(q.waiting_deps_len(), 0);
    assert_eq!(q.ready_len(), 1);

    // Worker can now lease Job C!
    let lease_c = q.acquire_lease("worker-aggregator", 1200, 5000).unwrap();
    assert_eq!(lease_c.message_id, id_c);

    // 2. Dynamic Lease Renewal / Worker Heartbeat
    // Progress update extends lease deadline by 10,000ms
    assert!(q.update_progress_and_renew(id_c, "worker-aggregator", 50, None, Some(10_000), 1500));
    // At original deadline (6200), it should NOT expire because it was renewed until 11500
    let expired = q.expire_leases(6200, 3);
    assert!(expired.is_empty());

    // Complete Job C
    assert!(q.ack_with_time(id_c, "worker-aggregator", 7000));

    // 3. Repeatable recurring task (cron/interval)
    let (id_r, _) = q.publish_advanced(
        Bytes::from("recurring-backup"),
        None,
        Some("backup-job".into()),
        None,
        Some(60_000), // repeats every 60s
        vec![],
        10000,
    );

    let lease_r = q.acquire_lease("backup-worker", 10000, 5000).unwrap();
    assert_eq!(lease_r.message_id, id_r);

    // When ACKed at t=10100, next instance is automatically scheduled at 10100 + 60000 = 70100
    assert!(q.ack_with_time(id_r, "backup-worker", 10100));
    assert_eq!(q.delayed_len(), 1);

    // At t=50000, not ready yet
    assert_eq!(q.promote_delayed(50000), 0);
    // At t=70100, promoted to ready!
    assert_eq!(q.promote_delayed(70100), 1);
    assert_eq!(q.ready_len(), 1);
}

#[test]
fn test_stream_12_partitions_keyed_routing_and_independent_partition_cursors() {
    let mut router = QueueRouter::new();
    let config = QueueConfig::new("events.orders", QueueType::MultiConsumer);
    assert_eq!(config.partitions, 12);
    router.create_queue(config).unwrap();

    // 1. Keyed publishes route deterministically to one of the 12 partitions
    let (p1, off1) = router
        .publish_stream_keyed("events.orders", "order:101", Bytes::from("item-1"), 1000)
        .unwrap();
    assert!(p1 < 12);
    assert_eq!(off1, 0);

    let (p2, _off2) = router
        .publish_stream_keyed("events.orders", "order:205", Bytes::from("item-2"), 1001)
        .unwrap();
    assert!(p2 < 12);

    // Second event for order:101 MUST land on the exact same partition p1!
    let (p1_again, off1_2) = router
        .publish_stream_keyed(
            "events.orders",
            "order:101",
            Bytes::from("item-1-update"),
            1002,
        )
        .unwrap();
    assert_eq!(p1_again, p1);
    assert_eq!(off1_2, 1);

    // 2. Fetch specifically from partition p1
    let records = router
        .fetch_stream_partition("events.orders", p1, "processor-alpha", 10)
        .unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].payload, Bytes::from("item-1"));
    assert_eq!(records[1].payload, Bytes::from("item-1-update"));

    // 3. Commit offset on partition p1
    router
        .commit_stream_partition_offset("events.orders", p1, "processor-alpha", 2)
        .unwrap();

    // Subsequent fetch on partition p1 returns empty
    let empty_records = router
        .fetch_stream_partition("events.orders", p1, "processor-alpha", 10)
        .unwrap();
    assert!(empty_records.is_empty());
}

#[test]
fn test_pubsub_1000_fanout_slot_interning_dedup_and_slot_reuse() {
    use axon_engine::processor::pubsub::MatchedSubscribers;

    let mut ps = PubSubProcessor::new();

    // 1. Subscribe 1,000 sessions to an exact topic -> Shared(Arc<[Arc<str>]>) zero-alloc snapshot
    for i in 0..1_000 {
        ps.subscribe(&format!("sub-{i}"), "telemetry/fleet/gps");
    }
    // Duplicate subscription by existing session must be idempotent
    ps.subscribe("sub-0", "telemetry/fleet/gps");
    assert_eq!(ps.active_subscriber_slots(), 1_000);
    assert_eq!(ps.wildcard_subscription_count(), 0);

    let exact_match = ps.match_subscribers("telemetry/fleet/gps");
    assert_eq!(exact_match.len(), 1_000);
    assert!(matches!(exact_match, MatchedSubscribers::Shared(_)));
    assert!(exact_match.contains("sub-0"));
    assert!(exact_match.contains("sub-999"));

    // 2. Overlapping wildcards for the same & new sessions deduplicate cleanly via generation bitset
    ps.subscribe("sub-0", "telemetry/+/gps");
    ps.subscribe("sub-0", "telemetry/#");
    ps.subscribe("sub-0", "#");
    ps.subscribe("wildcard-only", "telemetry/+/gps");
    ps.subscribe("wildcard-only", "telemetry/#");
    assert_eq!(ps.active_subscriber_slots(), 1_001);
    assert_eq!(ps.wildcard_subscription_count(), 5);

    let multi_match = ps.match_subscribers("telemetry/fleet/gps");
    assert_eq!(multi_match.len(), 1_001);
    assert!(matches!(multi_match, MatchedSubscribers::Owned(_)));
    assert!(multi_match.contains("sub-0"));
    assert!(multi_match.contains("wildcard-only"));

    // Single wildcard branch match (different leaf topic) still returns Shared without allocation
    let single_wc = ps.match_subscribers("other/root/topic");
    assert_eq!(single_wc.len(), 1);
    assert!(matches!(single_wc, MatchedSubscribers::Shared(_)));
    assert!(single_wc.contains("sub-0"));

    // 3. Unsubscribe everything -> all slots & wildcard counters drop to 0 and free_slots are reused
    ps.unsubscribe("sub-0", "telemetry/+/gps");
    ps.unsubscribe("sub-0", "telemetry/#");
    ps.unsubscribe("sub-0", "#");
    ps.unsubscribe("wildcard-only", "telemetry/+/gps");
    ps.unsubscribe("wildcard-only", "telemetry/#");
    assert_eq!(ps.wildcard_subscription_count(), 0);
    assert_eq!(ps.active_subscriber_slots(), 1_000);

    for i in 0..1_000 {
        ps.unsubscribe(&format!("sub-{i}"), "telemetry/fleet/gps");
    }
    assert_eq!(ps.active_subscriber_slots(), 0);
    assert!(ps.match_subscribers("telemetry/fleet/gps").is_empty());

    // Re-subscribing 50 new sessions reuses recycled SubscriberSlot indices
    for i in 0..50 {
        ps.subscribe(&format!("recycled-{i}"), "telemetry/fleet/gps");
    }
    assert_eq!(ps.active_subscriber_slots(), 50);
    assert_eq!(ps.match_subscribers("telemetry/fleet/gps").len(), 50);
}

#[test]
fn test_router_ephemeral_pubsub_and_session_grace_atomic_flag() {
    let mut router = QueueRouter::new();
    router
        .create_queue(QueueConfig::new("live.events", QueueType::PubSub))
        .unwrap();
    router
        .subscribe_pubsub("live.events", "s1", "orders/+")
        .unwrap();
    router
        .subscribe_pubsub("live.events", "s2", "orders/eu")
        .unwrap();

    let (id1, matched1) = router
        .match_pubsub_ephemeral("live.events", "orders/eu")
        .unwrap();
    let (id2, matched2) = router
        .match_pubsub_ephemeral("live.events", "orders/us")
        .unwrap();
    assert_eq!(id2, id1 + 1);
    assert_eq!(matched1.len(), 2);
    assert_eq!(matched2.len(), 1);
    assert!(matched2.contains("s1"));

    router
        .unsubscribe_pubsub("live.events", "s1", "orders/+")
        .unwrap();
    let (_, matched3) = router
        .match_pubsub_ephemeral("live.events", "orders/us")
        .unwrap();
    assert!(matched3.is_empty());

    // SessionRegistry atomic disconnected-grace tracking
    let mut reg = SessionRegistry::new();
    assert!(!reg.has_disconnected_grace_sessions());

    // Zero-grace session disconnect terminates immediately -> counter stays 0
    reg.register_session("ephemeral-client", 0, 10_000);
    reg.disconnect_session("ephemeral-client", 100).unwrap();
    assert!(!reg.has_disconnected_grace_sessions());

    // Grace > 0 session disconnect increments counter; resume and expiry decrement it back to 0
    let (tok, _) = reg.register_session("durable-client", 5_000, 10_000);
    assert!(!reg.has_disconnected_grace_sessions());
    reg.disconnect_session("durable-client", 200).unwrap();
    assert!(reg.has_disconnected_grace_sessions());
    assert_eq!(reg.disconnected_grace_count(), 1);

    let (_, _, tok2, _) = reg.resume_session("durable-client", &tok, 500).unwrap();
    assert!(!reg.has_disconnected_grace_sessions());

    reg.disconnect_session("durable-client", 1_000).unwrap();
    assert!(reg.has_disconnected_grace_sessions());
    let snap = reg.export_snapshot();

    let expired = reg.expire_sessions(7_000);
    assert_eq!(expired.len(), 2);
    assert!(expired.contains(&"durable-client".to_string()));
    assert!(expired.contains(&"ephemeral-client".to_string()));
    assert!(!reg.has_disconnected_grace_sessions());

    // Snapshot import accurately reconstructs disconnected_grace_count
    let mut reg_restored = SessionRegistry::new();
    reg_restored.import_snapshot(snap);
    assert!(reg_restored.has_disconnected_grace_sessions());
    let _ = reg_restored
        .resume_session("durable-client", &tok2, 2_000)
        .unwrap();
    assert!(!reg_restored.has_disconnected_grace_sessions());
}

#[test]
fn test_quota_manager_lock_free_concurrent_default_and_named_tenants() {
    use axon_engine::quotas::{QuotaManager, TenantQuotas};
    use std::sync::Arc;

    let mut qm_init = QuotaManager::new();
    qm_init.set_tenant_quotas(
        "default",
        TenantQuotas {
            max_queues: 100,
            max_storage_bytes: 1_000_000,
            max_publish_rate_bytes_per_sec: 10_000,
            max_connections: 16,
            max_inflight_leases: 1_000,
        },
    );
    let qm = Arc::new(qm_init);

    let mut handles = Vec::new();
    for _ in 0..8 {
        let q = Arc::clone(&qm);
        handles.push(std::thread::spawn(move || {
            q.record_connection_opened("default");
            let mut ok_count = 0usize;
            for _ in 0..25 {
                if q.check_publish_rate("default", 100).is_ok() {
                    ok_count += 1;
                    q.record_storage_delta("default", 100);
                }
            }
            q.record_connection_closed("default");
            ok_count
        }));
    }

    let total_allowed: usize = handles.into_iter().map(|h| h.join().unwrap()).sum();
    // Initial burst bucket holds 10,000 B (= 100 x 100B publishes; tiny elapsed time may refill at most a couple)
    assert!(
        (100..=105).contains(&total_allowed),
        "expected ~100 token-bucket admits across 8 concurrent threads, got {total_allowed}"
    );
    assert!(qm.check_connection_limit("default").is_ok());

    let snap = qm.export_snapshot();
    let mut restored = QuotaManager::new();
    restored.import_snapshot(snap);
    assert_eq!(
        restored
            .get_tenant_quotas("default")
            .max_publish_rate_bytes_per_sec,
        10_000
    );
}

#[test]
fn test_wal_backed_12_partition_concurrent_stream_zero_ram_and_replay_idempotency() {
    use axon_engine::{QueueInstance, StorageTier};
    use std::sync::Arc;
    use std::time::{SystemTime, UNIX_EPOCH};

    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let tmp_dir = std::env::temp_dir().join(format!(
        "axon_engine_tier3_wal_test_{}_{}",
        std::process::id(),
        nanos
    ));
    let _ = std::fs::remove_dir_all(&tmp_dir);

    // 1. 12-thread concurrent writes + pread fetches with 0 B payload retention in RAM
    {
        let mut router = QueueRouter::with_data_dir(tmp_dir.clone(), true);
        router
            .create_queue(QueueConfig::new(
                "events.telemetry",
                QueueType::MultiConsumer,
            ))
            .unwrap();
        router
            .set_queue_storage_tier("events.telemetry", StorageTier::PageCache)
            .unwrap();
        let router = Arc::new(router);

        let mut writers = Vec::new();
        for pid in 0..12usize {
            let r = Arc::clone(&router);
            writers.push(std::thread::spawn(move || {
                let batch: Vec<Bytes> = (0..50u64)
                    .map(|i| Bytes::from(format!("p{pid}-msg-{i}")))
                    .collect();
                let offsets = r
                    .publish_stream_batch_partition_concurrent(
                        "events.telemetry",
                        pid,
                        batch,
                        1_000,
                    )
                    .unwrap();
                assert_eq!(offsets.len(), 50);
                assert_eq!(offsets[0], 0);
                assert_eq!(offsets[49], 49);
            }));
        }
        for w in writers {
            w.join().unwrap();
        }

        // Verify 0 records retained in Vec<StreamRecord> RAM while 600 records live in SegmentWalStore
        if let Some(QueueInstance::MultiConsumer { processor, .. }) =
            router.get_queue("events.telemetry")
        {
            assert_eq!(processor.in_memory_record_count(), 0);
            assert_eq!(processor.len(), 600);
        } else {
            panic!("expected MultiConsumer queue");
        }

        // Concurrent pread FetchOffset across all 12 partitions simultaneously
        let mut readers = Vec::new();
        for pid in 0..12usize {
            let r = Arc::clone(&router);
            readers.push(std::thread::spawn(move || {
                let recs = r
                    .fetch_stream_partition_offset_concurrent("events.telemetry", pid, "g1", 10, 25)
                    .unwrap();
                assert_eq!(recs.len(), 25);
                assert_eq!(recs[0].offset, 10);
                assert_eq!(recs[0].payload, Bytes::from(format!("p{pid}-msg-10")));
                assert_eq!(recs[24].offset, 34);
                assert_eq!(recs[24].payload, Bytes::from(format!("p{pid}-msg-34")));
            }));
        }
        for rd in readers {
            rd.join().unwrap();
        }

        router.sync_all_stream_wals().unwrap();
    }

    // 2. Cold-restart crash-recovery replay idempotency:
    // Re-applying offsets 0..50 during Raft replay MUST NOT duplicate records in SegmentWalStore,
    // while offsets 50..55 append cleanly!
    {
        let mut router = QueueRouter::with_data_dir(tmp_dir.clone(), true);
        router.set_replaying(true);
        router
            .create_queue(QueueConfig::new(
                "events.telemetry",
                QueueType::MultiConsumer,
            ))
            .unwrap();

        // Replay 0..50 (already on disk) + 50..55 (new tail from Raft WAL) on partition 0
        for i in 0..55u64 {
            let off = router
                .publish_stream_partition_concurrent(
                    "events.telemetry",
                    0,
                    Bytes::from(format!("p0-msg-{i}")),
                    None,
                    2_000,
                )
                .unwrap();
            assert_eq!(off, i);
        }
        router.set_replaying(false);

        let p0_all = router
            .fetch_stream_partition_offset_concurrent("events.telemetry", 0, "g1", 0, 100)
            .unwrap();
        assert_eq!(p0_all.len(), 55);
        assert_eq!(p0_all[0].payload, Bytes::from("p0-msg-0"));
        assert_eq!(p0_all[49].payload, Bytes::from("p0-msg-49"));
        assert_eq!(p0_all[54].payload, Bytes::from("p0-msg-54"));

        // Partition 11 had 0 Raft entries replayed (standalone page_cache recovery) -> still has all 50!
        let p11_all = router
            .fetch_stream_partition_offset_concurrent("events.telemetry", 11, "g1", 0, 100)
            .unwrap();
        assert_eq!(p11_all.len(), 50);
        assert_eq!(p11_all[49].payload, Bytes::from("p11-msg-49"));
    }

    // 3. Keyed stream compaction & materialized view on WAL-backed stream
    {
        let mut router = QueueRouter::with_data_dir(tmp_dir.clone(), false);
        router
            .create_queue(QueueConfig::new(
                "changelog.accounts",
                QueueType::MultiConsumer,
            ))
            .unwrap();
        router
            .publish_stream_keyed_concurrent("changelog.accounts", "k1", Bytes::from("v1"), 1000)
            .unwrap();
        router
            .publish_stream_keyed_concurrent("changelog.accounts", "k2", Bytes::from("a1"), 1050)
            .unwrap();
        router
            .publish_stream_keyed_concurrent("changelog.accounts", "k1", Bytes::from("v2"), 1100)
            .unwrap();
        router
            .publish_stream_keyed_concurrent("changelog.accounts", "k2", Bytes::new(), 1200)
            .unwrap();

        let pruned1 = router
            .compact_stream_concurrent("changelog.accounts", 500, 1300)
            .unwrap();
        assert_eq!(pruned1, 2);
        let pruned2 = router
            .compact_stream_concurrent("changelog.accounts", 500, 1800)
            .unwrap();
        assert_eq!(pruned2, 1);

        if let Some(QueueInstance::MultiConsumer { processor, .. }) =
            router.get_queue("changelog.accounts")
        {
            assert_eq!(processor.len(), 1);
            let view = processor.materialized_view();
            assert_eq!(view.len(), 1);
            assert_eq!(view.get("k1").unwrap(), &Bytes::from("v2"));
            assert_eq!(
                processor.get_latest_by_key("k1").unwrap().payload,
                Bytes::from("v2")
            );
            assert!(processor.get_latest_by_key("k2").is_none());
        }
    }

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn test_work_queue_8_worker_round_robin_fairness_and_prefetch_batch_ack_refill() {
    use axon_engine::{QueueInstance, QueueRouterSnapshot, StorageTier};
    use std::collections::HashMap;
    use webergency_stack_core::codec::{FromJson, ToJson};

    let mut router = QueueRouter::new();
    router
        .create_queue(QueueConfig::new("jobs.compute", QueueType::SingleConsumer))
        .unwrap();
    router
        .set_queue_storage_tier("jobs.compute", StorageTier::Memory)
        .unwrap();
    assert_eq!(
        router.get_queue_storage_tier("jobs.compute").unwrap(),
        StorageTier::Memory
    );

    // 1. Register 8 competing workers, each with max_prefetch = 64 (total window = 512)
    for w in 0..8 {
        let initial = router
            .register_work_consumer_concurrent("jobs.compute", &format!("w-{w}"), 64, 5_000, 1_000)
            .unwrap();
        assert!(initial.is_empty());
    }

    // 2. Batch-publish 1,024 jobs -> exactly 512 assigned in O(1) round-robin (64 per worker)
    let payloads: Vec<Bytes> = (0..1_024)
        .map(|i| Bytes::from(format!("task-{i}")))
        .collect();
    let (published, assigned) = router
        .publish_work_queue_batch_and_assign_concurrent("jobs.compute", payloads, None, 1_000)
        .unwrap();
    assert_eq!(published, 1_024);
    assert_eq!(assigned.len(), 512);

    let mut per_worker: HashMap<String, Vec<u64>> = HashMap::new();
    for (idx, item) in assigned.iter().enumerate() {
        assert_eq!(item.consumer_id, format!("w-{}", idx % 8));
        assert_eq!(item.attempts, 1);
        per_worker
            .entry(item.consumer_id.clone())
            .or_default()
            .push(item.message_id);
    }
    for w in 0..8 {
        assert_eq!(per_worker[&format!("w-{w}")].len(), 64);
    }

    // 3. All 8 workers have 0 remaining credits -> publishing another job leaves it in ready
    let (_, saturated_assigned) = router
        .publish_work_queue_batch_and_assign_concurrent(
            "jobs.compute",
            vec![Bytes::from("task-1024")],
            None,
            1_001,
        )
        .unwrap();
    assert!(saturated_assigned.is_empty());

    // 4. Worker w-3 batch-acks all 64 of its jobs -> immediately refilled with 64 backlog jobs
    let w3_ids = per_worker.remove("w-3").unwrap();
    let (acked, refilled) = router
        .ack_work_batch_concurrent("jobs.compute", &w3_ids, "w-3", 1_010)
        .unwrap();
    assert_eq!(acked, 64);
    assert_eq!(refilled.len(), 64);
    assert!(refilled.iter().all(|a| a.consumer_id == "w-3"));

    // 5. Snapshot JSON roundtrip preserves consumers, consumer_ring, and storage_tier
    router
        .ack_work_and_assign_concurrent("jobs.compute", refilled[0].message_id, "w-3", 1_020)
        .unwrap();
    let snap_val = router.export_snapshot().to_json();
    let snap_decoded = QueueRouterSnapshot::from_json(&snap_val).unwrap();
    let mut restored = QueueRouter::new();
    restored.import_snapshot(snap_decoded);
    assert_eq!(
        restored.get_queue_storage_tier("jobs.compute").unwrap(),
        StorageTier::Memory
    );
    if let Some(QueueInstance::SingleConsumer { processor, .. }) =
        restored.get_queue("jobs.compute")
    {
        assert_eq!(processor.consumer_count(), 8);
    } else {
        panic!("expected SingleConsumer");
    }
}

#[test]
fn test_work_queue_expire_leases_evicts_crashed_worker_and_auto_assigns_dlq() {
    use axon_engine::{LeaseExpiryOutcome, QueueInstance};

    let mut router = QueueRouter::new();
    router
        .create_queue(
            QueueConfig::new("jobs.failover", QueueType::SingleConsumer)
                .with_dlq("jobs.failover.dlq"),
        )
        .unwrap();

    // Register worker-1 (short 1s lease), worker-2 (5s lease), and dlq-worker on companion DLQ
    router
        .register_work_consumer_concurrent("jobs.failover", "worker-1", 4, 1_000, 100)
        .unwrap();
    router
        .register_work_consumer_concurrent("jobs.failover", "worker-2", 4, 5_000, 100)
        .unwrap();
    router
        .register_work_consumer_concurrent("jobs.failover.dlq", "dlq-worker", 4, 5_000, 100)
        .unwrap();

    // 1. Publish M1 -> assigned to worker-1 (attempts = 1)
    let (msg_id, dedup, assigned1) = router
        .publish_work_queue_and_assign_concurrent(
            "jobs.failover",
            Bytes::from("critical-payment-M1"),
            None,
            None,
            None,
            None,
            vec![],
            100,
        )
        .unwrap();
    assert!(!dedup);
    assert_eq!(assigned1.len(), 1);
    assert_eq!(assigned1[0].consumer_id, "worker-1");
    assert_eq!(assigned1[0].message_id, msg_id);
    assert_eq!(assigned1[0].attempts, 1);

    // 2. worker-1 crashes (WITHOUT calling unregister_work_consumer first, simulating delayed TCP FIN!).
    // At t=1_200, expire_work_leases_and_assign_concurrent MUST evict worker-1 first and assign M1 to worker-2!
    let (outcomes1, reassigned1) = router
        .expire_work_leases_and_assign_concurrent("jobs.failover", 1_200, 2)
        .unwrap();
    assert_eq!(outcomes1.len(), 1);
    assert_eq!(outcomes1[0].1, LeaseExpiryOutcome::Requeued);
    assert_eq!(reassigned1.len(), 1);
    assert_eq!(reassigned1[0].queue, "jobs.failover");
    assert_eq!(reassigned1[0].assignment.consumer_id, "worker-2");
    assert_eq!(reassigned1[0].assignment.message_id, msg_id);
    assert_eq!(reassigned1[0].assignment.attempts, 2);

    if let Some(QueueInstance::SingleConsumer { processor, .. }) = router.get_queue("jobs.failover")
    {
        assert!(processor.get_consumer("worker-1").is_none());
        assert!(processor.get_consumer("worker-2").is_some());
    }

    // 3. worker-2 also times out at t=7_000 -> max_retries=2 reached -> DeadLetter -> auto-assigned to dlq-worker!
    let (outcomes2, reassigned2) = router
        .expire_work_leases_and_assign_concurrent("jobs.failover", 7_000, 2)
        .unwrap();
    assert_eq!(outcomes2.len(), 1);
    assert!(matches!(outcomes2[0].1, LeaseExpiryOutcome::DeadLetter(_)));
    assert_eq!(reassigned2.len(), 1);
    assert_eq!(reassigned2[0].queue, "jobs.failover.dlq");
    assert_eq!(reassigned2[0].assignment.consumer_id, "dlq-worker");
    assert_eq!(
        reassigned2[0].assignment.payload,
        Bytes::from("critical-payment-M1")
    );

    // 4. Standalone lease rollback helper decrements attempts back and reassigns to next healthy worker
    router
        .register_work_consumer_concurrent("jobs.failover", "dead-sock", 2, 5_000, 8_000)
        .unwrap();
    router
        .register_work_consumer_concurrent("jobs.failover", "healthy-sock", 2, 5_000, 8_000)
        .unwrap();
    let (m2_id, _, m2_assigned) = router
        .publish_work_queue_and_assign_concurrent(
            "jobs.failover",
            Bytes::from("job-M2"),
            None,
            None,
            None,
            None,
            vec![],
            8_000,
        )
        .unwrap();
    assert_eq!(m2_assigned[0].consumer_id, "dead-sock");
    assert_eq!(m2_assigned[0].attempts, 1);

    let (rolled_back, fallback) = router
        .rollback_work_lease_and_assign_concurrent("jobs.failover", m2_id, "dead-sock", 8_001)
        .unwrap();
    assert!(rolled_back);
    assert_eq!(fallback.len(), 1);
    assert_eq!(fallback[0].consumer_id, "healthy-sock");
    assert_eq!(fallback[0].attempts, 1);
}

#[test]
fn test_work_queue_concurrent_memory_tier_router_operations() {
    use axon_engine::{QueueInstance, StorageTier};
    use std::collections::HashSet;
    use std::sync::{Arc, Mutex};

    let mut router = QueueRouter::new();
    router
        .create_queue(QueueConfig::new("jobs.ram", QueueType::SingleConsumer))
        .unwrap();
    router
        .set_queue_storage_tier("jobs.ram", StorageTier::Memory)
        .unwrap();

    for w in 0..4 {
        router
            .register_work_consumer_concurrent("jobs.ram", &format!("worker-{w}"), 32, 30_000, 100)
            .unwrap();
    }

    let router = Arc::new(router);
    let inboxes: Arc<Vec<Mutex<Vec<u64>>>> =
        Arc::new((0..4).map(|_| Mutex::new(Vec::new())).collect());

    let route_assignments = |items: Vec<axon_engine::AssignedWorkItem>,
                             inboxes: &Arc<Vec<Mutex<Vec<u64>>>>| {
        for item in items {
            let idx: usize = item
                .consumer_id
                .strip_prefix("worker-")
                .unwrap()
                .parse()
                .unwrap();
            inboxes[idx].lock().unwrap().push(item.message_id);
        }
    };

    // Spawn 4 producer threads publishing 500 jobs each (= 2,000 jobs total) concurrently
    let mut producers = Vec::new();
    for p in 0..4 {
        let r = Arc::clone(&router);
        let ib = Arc::clone(&inboxes);
        producers.push(std::thread::spawn(move || {
            for b in 0..10 {
                let batch: Vec<Bytes> = (0..50)
                    .map(|i| Bytes::from(format!("p{p}-b{b}-{i}")))
                    .collect();
                let (cnt, assigned) = r
                    .publish_work_queue_batch_and_assign_concurrent("jobs.ram", batch, None, 200)
                    .unwrap();
                assert_eq!(cnt, 50);
                route_assignments(assigned, &ib);
            }
        }));
    }

    // Spawn 4 worker threads batch-acking their inboxes concurrently until all 2,000 jobs complete
    let completed = Arc::new(Mutex::new(Vec::with_capacity(2_000)));
    let mut workers = Vec::new();
    for w in 0..4 {
        let r = Arc::clone(&router);
        let ib = Arc::clone(&inboxes);
        let done = Arc::clone(&completed);
        workers.push(std::thread::spawn(move || {
            let cid = format!("worker-{w}");
            loop {
                let batch: Vec<u64> = {
                    let mut guard = ib[w].lock().unwrap();
                    std::mem::take(&mut *guard)
                };
                if !batch.is_empty() {
                    let (acked, more) = r
                        .ack_work_batch_concurrent("jobs.ram", &batch, &cid, 300)
                        .unwrap();
                    assert_eq!(acked, batch.len());
                    route_assignments(more, &ib);
                    let mut c = done.lock().unwrap();
                    c.extend(batch);
                    if c.len() >= 2_000 {
                        break;
                    }
                } else {
                    if done.lock().unwrap().len() >= 2_000 {
                        break;
                    }
                    std::thread::yield_now();
                }
            }
        }));
    }

    for p in producers {
        p.join().unwrap();
    }
    for w in workers {
        w.join().unwrap();
    }

    let done_ids = completed.lock().unwrap();
    assert_eq!(done_ids.len(), 2_000);
    let unique: HashSet<u64> = done_ids.iter().copied().collect();
    assert_eq!(unique.len(), 2_000);

    if let Some(QueueInstance::SingleConsumer { processor, .. }) = router.get_queue("jobs.ram") {
        assert_eq!(processor.total_messages(), 0);
    }
    assert_eq!(router.unregister_work_consumer_all("worker-0"), 1);
}
