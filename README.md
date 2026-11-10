# Axon (`axon`)

**Multi-Tenant Universal Message Queue, Pub/Sub, Work Queue, Partitioned Stream & Multi-Raft Event Mesh** for the Webergency Stack.

Built in pure Rust with **0 external `crates.io` dependencies** on top of `webergency-stack-core`.

---

## Workspace Architecture (6 Zero-Dependency Crates)

| Crate | Type | Role & Capabilities |
| :--- | :--- | :--- |
| **`crates/axon-protocol`** | Library | Binary wire protocol (`MAGIC = 0xA801`, 16-byte `StandardFrame` header + CRC32c, 2-byte compact keepalive frames), opcodes (`Handshake`, `Auth`, `Publish`, `Subscribe`, `Deliver`, `Ack`, `Nack`, `FetchOffset`, `CommitOffset`, `Admin`), error codes, and structured logger. |
| **`crates/axon-storage`** | Library | Crash-safe segmented Write-Ahead Log (`segment`), sparse offset indexing, CRC32 integrity verification, retention compaction, format inspection (`inspect_storage`), and atomic storage migration (`migrate_storage`). |
| **`crates/axon-engine`** | Library | Core multi-tenant broker state machine supporting 3 queue paradigms (`PubSub`, `WorkQueue` with priority/delayed jobs/DAG `depends_on`/recurring schedules & Dead-Letter Queues, and `MultiConsumer` partitioned streams), consumer groups, tenant rate/connection quotas, ACL pattern matching, Argon2id user auth, and scoped API keys. |
| **`crates/axon-mesh`** | Library | Distributed **Multi-Raft** consensus and shard routing layer built on `webergency_stack_core::consensus::Raft`. Replicates queue mutations across cluster peers (`127.0.0.1:9001`) with HMAC-authenticated inter-node transport, automatic leader election, and snapshot installation. |
| **`crates/axon-server`** | Binary (`axon-server`) | Multi-protocol broker daemon hosting concurrent high-throughput TCP, low-bandwidth TCP, RFC 6455 WebSocket, MQTT v3.1.1/v5.0, and HTTP/1.1 REST/Prometheus endpoints. |
| **`crates/axon-cli`** | Binary (`axon`) | Declarative CLI (`CliApp`) with `--output json\|yaml\|table` / `--format` support and a 60fps 5-view interactive Terminal User Interface (`cli::tui`). |

---

## Multi-Protocol Connectors & Default Ports

| Connector | Default Address | Protocol Details |
| :--- | :--- | :--- |
| **High-Throughput TCP** | `127.0.0.1:8883` | Pipelined binary framing (`0xA801`), up to 16 MiB frames, optional payload CRC32 verification |
| **Low-Bandwidth TCP** | `127.0.0.1:8884` | Compact binary framing (`0xA801`) for IoT, edge links, and `axon-cli` administration |
| **WebSocket** | `127.0.0.1:8885` | RFC 6455 WebSocket transport for browser and serverless clients |
| **MQTT Bridge** | `127.0.0.1:1883` | MQTT packet parser/serializer mapping MQTT topics directly into Axon queues |
| **HTTP Management & REST** | `127.0.0.1:8886` | `/healthz`, `/readyz`, `/metrics`, `/api/state`, `/api/publish`, and administrative JSON endpoints |
| **Multi-Raft Cluster Mesh** | `127.0.0.1:9001` | Inter-broker Raft log replication, heartbeats, and shard leadership coordination |

---

## Interactive 5-View TUI (`axon`)

Running `axon` with no arguments launches the full-screen interactive TUI built on `webergency_stack_core::cli::tui`:

1. **`[1] Queues & Streams`**: Live queue table (`pubsub`, `work_queue`, `multi_consumer`), message depth, partition count, overflow policy (`drop-oldest` / `reject`), and interactive queue creation/deletion modals (`FormModalSpec`).
2. **`[2] Work Queue & DLQ`**: Inspect pending, claimed, delayed, and dead-lettered jobs; publish new priority/delayed jobs; or replay dead-letter queue (`DLQ`) messages back to their source queue.
3. **`[3] Tenants & Quotas`**: Multi-tenant isolation dashboard showing per-tenant queue limits, concurrent connection quotas, max publish throughput (`bytes/sec`), and topic/queue glob ACL rules.
4. **`[4] Users & API Keys`**: Manage Argon2id-authenticated users (`admin`, `publisher`, `consumer`) and create or revoke scoped API keys (`apikey`).
5. **`[5] Cluster & Raft`**: Real-time Multi-Raft shard leadership table, term counters, committed log indices, storage segment health, and live broker event log (`LogViewer` with `/` regex filter).

Global TUI shortcuts: `1`–`5` or `Tab` (switch views), `Ctrl+P` or `:` (Command Palette), `?` (Help Modal), `/` (Regex Filter), `n` (Create/Action Form), `r` (Refresh), `q` (Quit).

---

## CLI Reference (`axon`)

All `axon` subcommands support structured output via `--json`, `--yaml`, `--format <table|json|yaml|quiet>`, or `-q` / `--quiet`:

### Lifecycle & Storage Administration

```bash
# Install Axon service, directories, and default config (/etc/axon/axon.toml)
axon install --start

# Manage the background daemon service
axon service status
axon service restart
axon service logs -n 100

# Inspect or atomically migrate on-disk WAL storage segments
axon-server --check-storage
axon-server --migrate

# Create, verify, list, prune, or restore encrypted state backups
axon backup create --passphrase "cluster-secret"
axon backup list
axon backup verify /var/backups/axon/axon-backup.tar.gz
axon restore /var/backups/axon/axon-backup.tar.gz --passphrase "cluster-secret"
```

### Broker, Queue & Stream Operations

```bash
# Cluster status, health probes, and Prometheus metrics
axon status --json
axon health
axon metrics

# Manage queues (pubsub, work_queue, multi_consumer)
axon queue list --format table
axon queue create orders.work --queue-type work_queue --max-messages 100000 --dlq orders.dlq
axon queue create events.stream --queue-type multi_consumer --partitions 4
axon queue delete orders.work

# Pub/Sub publish & subscribe
axon pubsub pub telemetry.iot sensors/temp '{"celsius":22.4}' --retain
axon pubsub sub telemetry.iot "sensors/#" --count 10

# Work Queue publish (with priority, delay, deduplication, and DAG dependencies) & claim
axon work-queue pub orders.work '{"order_id":901}' --priority 10 --delay-ms 500 --job-id ord-901
axon work-queue claim orders.work --auto-ack

# Partitioned Stream append, fetch, and consumer-group offset commit
axon stream append events.stream '{"type":"signup"}' --key user-42
axon stream fetch events.stream analytics-cg --start-offset 0 --limit 50
axon stream commit events.stream analytics-cg 50

# Dead-Letter Queue (DLQ) inspection and replay
axon dlq inspect orders.dlq
axon dlq replay orders.dlq orders.work

# Multi-tenant quotas, ACLs, users, and API keys
axon tenant list --yaml
axon tenant set-quota acme --max-queues 50 --max-connections 500 --max-rate 10485760
axon tenant set-acl acme publisher --pattern "acme.*"
axon user create alice S3cretP@ss! --role admin
axon apikey create ci-publisher --role publisher --permissions publish,consume

# Built-in throughput & latency benchmark
axon bench --queue bench.q --messages 10000 --payload-size 256
```
