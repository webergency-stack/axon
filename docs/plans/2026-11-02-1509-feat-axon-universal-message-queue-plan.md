---
title: Axon Universal Message Queue - Plan
type: feat
date: 2026-11-02
topic: axon-universal-message-queue
artifact_contract: ce-unified-plan/v1
artifact_readiness: implementation-ready
product_contract_source: ce-brainstorm
execution: code
---

# Axon Universal Message Queue - Plan

## Goal Capsule

- **Objective:** Operators and Node.js services run IoT pub/sub telemetry, multi-consumer event streams, and single-consumer background job queues on one self-hosted broker with zero-downtime node failover and end-to-end access control.
- **Means:** Build Axon as a multi-crate Rust broker workspace implementing three specialized queue processors over a shared `openraft` full-replica mesh and a big-endian binary wire protocol supporting High-Throughput and Low-Bandwidth socket connectors (KTD1, KTD2, KTD3, KTD4).
- **Product authority:** `ce-brainstorm` Product Contract in this document.
- **Product Contract preservation:** Product Contract unchanged — R1 through R20, A1 through A4, F1 through F4, and AE1 through AE6 preserved; deferred planning questions resolved in Planning Contract.
- **Execution profile:** Test-first unit and protocol verification per crate followed by multi-node in-process mesh integration tests.
- **Stop conditions:** Hold execution if `openraft` quorum state transitions violate determinism or if low-bandwidth control frames can be starved by data bursts.
- **Tail ownership:** Caller or operator (`ce-work` or interactive review).
- **Open blockers:** None.

---

## Product Contract

### Summary

Axon is a Rust universal message broker that unifies three specialized queue processors — EMQX-style IoT Pub/Sub, Redpanda/Kafka-style Multi-Consumer Offset Streams, and RabbitMQ-style Single-Consumer Work Queues — over a shared full-replica mesh. JavaScript/Node.js services and edge clients connect through configurable High-Throughput or Low-Bandwidth socket connectors speaking a single Axon binary protocol guarded by session authentication, per-queue ACLs, and stateful reconnect grace periods.

### Problem Frame

Running IoT telemetry alongside backend microservices and background workers today forces teams to deploy, secure, and operate multiple distinct brokers such as EMQX for device pub/sub, Kafka or Redpanda for replayable event streams, and RabbitMQ for competing task queues. Each system brings its own wire protocol, authentication model, clustering topology, and operational failure modes, while still requiring custom bridge services whenever edge messages must feed backend workers or event streams. Within the Webergency stack, relying on third-party broker silos increases infrastructure overhead and fragments reliability guarantees across incompatible clustering engines.

### Key Decisions

- **Three specialized queue processors over a shared mesh** (session-settled: user-directed — chosen over a single append-only log for all queue modes: preserves the fastest native data structure per workload while sharing one mesh replication layer). Governs R1, R2, R3, R4, R16.
- **Unified Axon native binary protocol across both socket profiles** (session-settled: user-approved — chosen over native MQTT, AMQP, and Kafka wire parsers: keeps one framing and authentication model across the stack with configurable real-time flushing on low-bandwidth sockets). Governs R7, R8, R9.
- **Majority-quorum mesh durability by default** (session-settled: user-directed — chosen over speed-first eventual consistency: guarantees zero message loss on node crash while keeping replication pipelined for speed). Governs R16, R17.
- **Configurable per-queue storage tier** — allows ephemeral in-memory fan-out for transient pub/sub topics while backing durable queues, streams, and reconnect buffers with disk persistence. Governs R18, R19.
- **Stateful session reconnect grace periods across the mesh** — preserves subscriptions and buffers missed messages during transient network drops so low-bandwidth clients can resume on any mesh node. Governs R11, R12.
- **Out-of-band control lane and bounded queue overflow policies** — isolates heartbeat and auth frames from data bursts so slow consumers never suffer false keepalive disconnects or exhaust broker memory. Governs R6, R10.
- **Handshake authentication with per-queue ACL enforcement** — verifies identity once per socket connection and enforces publish/consume permissions in session state without per-packet credential overhead. Governs R13, R14, R15.
- **Static startup configuration plus authenticated runtime administration** — supports reproducible declarative bootstrap alongside live queue and ACL provisioning without broker restarts. Governs R20.

```mermaid
flowchart TB
  subgraph Clients["Node.js & Edge Client Connections"]
    HT["High-Throughput Socket Connector"]
    LB["Low-Bandwidth Socket Connector"]
  end

  subgraph SessionLayer["Session & Security Layer"]
    CTRL["Priority Control Lane: Auth, Ping/Pong, Admin"]
    SESS["Session Manager: ACLs & Reconnect Grace Buffer"]
  end

  subgraph Processors["Specialized Queue Processors"]
    PS["PubSub Processor: Wildcard Topic Tree"]
    WQ["SingleConsumer Processor: FIFO Lease & DLQ"]
    ST["MultiConsumer Processor: Offset Append Log"]
  end

  subgraph MeshCore["Shared Full-Replica Mesh & Storage"]
    RAFT["Full-Replica Mesh Consensus & State Sync"]
    STORE["Storage Engine: Ephemeral RAM & Disk WAL"]
  end

  HT --> CTRL
  LB --> CTRL
  CTRL --> SESS
  SESS --> PS
  SESS --> WQ
  SESS --> ST
  PS --> RAFT
  WQ --> RAFT
  ST --> RAFT
  RAFT --> STORE
```

### Actors

- A1. **Low-Bandwidth Client** — IoT device or Node.js edge agent connecting over constrained or flaky networks that requires compact framing, periodic `ping`/`pong` keepalives, near-real-time message flushing, and session resumption after drops.
- A2. **High-Throughput Service** — Backend Node.js producer or consumer service exchanging high-volume message streams or work items over persistent connections.
- A3. **Axon Mesh Node** — A broker instance participating in the full-replica cluster that accepts client connections, executes queue processors, and replicates state across peer nodes.
- A4. **Stack Operator** — Administrator or automation service that configures queues, connectors, authentication credentials, and ACL policies via configuration files or runtime admin commands.

### Requirements

**Queue Processors and Delivery Modes**

- R1. Each queue definition MUST declare one of three processor types: `PubSub`, `MultiConsumerStream`, or `SingleConsumerQueue`.
- R2. The `PubSub` processor MUST route published messages across a hierarchical topic tree supporting single-level and multi-level wildcards to all active subscribers, with optional per-topic retained last-value messages.
- R3. The `MultiConsumerStream` processor MUST append messages sequentially to an ordered log and allow multiple independent consumer groups to read batches from their own tracked numeric offset and replay historical offsets within the queue's retention window.
- R4. The `SingleConsumerQueue` processor MUST deliver each message to at most one active consumer at a time under a configurable visibility lease, deleting the message immediately upon `ACK` and re-queuing it upon `NACK` or lease expiration.
- R5. When a message in a `SingleConsumerQueue` exceeds the queue's configured maximum delivery attempts, the processor MUST move that message to a designated Dead-Letter Queue with its failure metadata preserved.
- R6. Every queue definition MUST enforce a bounded memory/storage capacity and apply a configured overflow policy (`reject-publish`, `drop-oldest`, or `drop-newest`) when capacity is reached.

**Socket Connectors and Wire Framing**

- R7. All client connectors MUST communicate using Axon's unified binary frame protocol supporting publish, subscribe, stream offset fetch, work-queue lease ack/nack, heartbeat `ping`/`pong`, and administrative control operations.
- R8. The **High-Throughput Connector** MUST support configurable frame batching, pipelined acknowledgments, and concurrent stream multiplexing tuned for high-volume service-to-service traffic.
- R9. The **Low-Bandwidth Connector** MUST support compact frame headers, configurable `ping`/`pong` heartbeat intervals, and a configurable flush threshold that defaults to immediate (`TCP_NODELAY`) transmission so active messages arrive in near real-time.
- R10. Both connector types MUST process control frames (`AUTH`, `PING`, `PONG`, `DISCONNECT`) on a prioritized lane ahead of queued data frames so heavy payload traffic never delays heartbeat responses.

**Session Lifecycle and Reconnect Grace Period**

- R11. Client sessions MUST support a configurable reconnect grace period (`0` for ephemeral sessions, or a positive duration for persistent sessions) that keeps subscriptions and session state alive after an unexpected disconnect or missed heartbeat.
- R12. During an active reconnect grace period, Axon MUST buffer missed `PubSub` messages up to a bounded per-session limit and deliver them in order when the client reconnects with its session token to any node in the mesh.

**Authentication and Authorization**

- R13. Connectors MUST authenticate every client connection during the initial socket handshake using a pluggable credential verifier supporting API tokens and signed JWTs before allowing any queue operation.
- R14. Session state MUST enforce per-queue and per-topic Access Control Lists (ACLs) governing `publish`, `consume`, and `admin` permissions for the authenticated identity.
- R15. Mesh nodes MUST mutually authenticate all inter-node replication links using a shared cluster secret or mutual TLS so unauthorized nodes cannot join the replica set or read replicated traffic.

**Full-Replica Mesh and Storage Durability**

- R16. Axon nodes MUST form a full-replica mesh where every node stores the complete set of durable queues, consumer offsets, work-queue leases, and persistent session states without requiring external coordination services.
- R17. By default, durable writes and state transitions (`publish`, `ack`, `nack`, `offset-commit`) MUST replicate to a majority quorum of mesh nodes before acknowledging success to the client, while allowing per-queue override to local-ack with asynchronous mesh broadcast for low-latency topics.
- R18. Each queue MUST support a configurable storage tier of either ephemeral in-memory storage or disk-backed persistent storage.
- R19. When a mesh node crashes or disconnects, surviving nodes MUST elect a coordinator and continue serving all queues with zero downtime, and a rejoining node MUST automatically catch up from the mesh log before serving traffic.

**Configuration and Administration**

- R20. Axon MUST load initial connectors, mesh peers, authentication providers, ACLs, and queue definitions from a declarative startup configuration file and allow authorized `admin` sessions to create, update, or delete queues and ACLs at runtime.

### Key Flows

- F1. **Authenticated Session Handshake and Low-Bandwidth Keepalive**
  - **Trigger:** A1 opens a socket to an Axon Low-Bandwidth Connector.
  - **Actors:** A1, A3
  - **Steps:** A1 sends an `AUTH` frame with credentials and a requested reconnect grace period; A3 verifies credentials against the auth provider, replicates the persistent session registration to the mesh, and returns a session resume token; A1 and A3 exchange `PING`/`PONG` frames at the configured interval over the priority control lane while flushing data frames immediately.
  - **Outcome:** A1 has an authenticated, low-overhead real-time session protected against heartbeat starvation.
  - **Covered by:** R7, R9, R10, R11, R13, R16

- F2. **Disconnect and Cross-Node Reconnect Within Grace Period**
  - **Trigger:** A1 loses network connectivity or misses a heartbeat deadline on Node 1.
  - **Actors:** A1, A3
  - **Steps:** Node 1 marks A1's session as disconnected and starts the reconnect grace timer across the mesh; incoming messages matching A1's subscriptions are appended to A1's bounded session buffer; A1 reconnects to Node 2 within the grace window and presents its session resume token; Node 2 validates the token, resumes the session, flushes the buffered missed messages in order, and continues live delivery.
  - **Outcome:** A1 recovers from a flaky network drop and switches mesh nodes with zero lost messages and without re-subscribing.
  - **Covered by:** R2, R11, R12, R16, R19

- F3. **Single-Consumer Job Lease, Retry, and Dead-Lettering**
  - **Trigger:** A2 publishes a job to a durable `SingleConsumerQueue` and competing workers subscribe.
  - **Actors:** A2, A3
  - **Steps:** A3 replicates the job across the mesh quorum and acknowledges the producer; A3 assigns the job to one available worker with a visibility lease timer; if the worker sends `ACK`, A3 replicates the deletion and frees the message immediately; if the worker sends `NACK` or the lease expires, A3 increments the delivery counter and re-queues the job, moving it to the Dead-Letter Queue once maximum retries are exceeded.
  - **Outcome:** Each job is processed by one worker with crash-safe retry and dead-letter isolation.
  - **Covered by:** R1, R4, R5, R17, R18

- F4. **Multi-Consumer Stream Publish and Independent Offset Replay**
  - **Trigger:** A2 publishes event batches over a High-Throughput Connector to a `MultiConsumerStream`.
  - **Actors:** A2, A3
  - **Steps:** A3 writes the batch to the stream's persistent append log, commits across the mesh quorum, and acknowledges the batch; Consumer Group Alpha reads live tail batches from offset `N`, while Consumer Group Beta independently requests historical replay starting from offset `0` without affecting Group Alpha's cursor.
  - **Outcome:** Multiple backend services consume the same durable stream at independent speeds with full replay support.
  - **Covered by:** R1, R3, R8, R17, R18

### Acceptance Examples

- AE1. **Reconnect within grace period drains missed messages across nodes**
  - **Covers R11, R12, R16, R19.**
  - **Given:** Client `device-7` is subscribed to `sensors/+/alerts` with a `60s` reconnect grace period on Node A.
  - **When:** `device-7` disconnects at `t=0s`, three alert messages are published at `t=10s`, and `device-7` reconnects with its session token to Node B at `t=25s`.
  - **Then:** Node B accepts the session token, delivers the three missed alert messages in publish order, and keeps the `sensors/+/alerts` subscription active.

- AE2. **Expired reconnect grace period cleans up session state**
  - **Covers R11, R12.**
  - **Given:** Client `device-7` has a `60s` reconnect grace period and disconnects at `t=0s`.
  - **When:** `61s` elapse without a reconnect and `device-7` connects at `t=65s` with the old session token.
  - **Then:** Axon rejects the expired resume token, discards any buffered messages from the prior session, and requires a fresh session subscription.

- AE3. **Single-consumer lease expiry and dead-letter transition**
  - **Covers R4, R5, R17.**
  - **Given:** Queue `jobs.billing` is a `SingleConsumerQueue` with `lease_timeout=10s`, `max_retries=2`, and `dlq=jobs.billing.dlq`.
  - **When:** Worker 1 claims message `M1` and crashes without sending `ACK`, and Worker 2 subsequently claims `M1` after `10s` and sends `NACK`.
  - **Then:** After the second failed attempt, Axon moves `M1` into `jobs.billing.dlq` with its failure count and removes `M1` from `jobs.billing`.

- AE4. **High-throughput burst does not starve low-bandwidth ping/pong**
  - **Covers R6, R9, R10.**
  - **Given:** A low-bandwidth client is subscribed to a queue with `heartbeat_interval=5s` while a high-throughput publisher floods the queue to its capacity limit.
  - **When:** The low-bandwidth client sends a `PING` frame while its outbound data buffer is full.
  - **Then:** Axon processes the `PING` on the priority control lane and replies with `PONG` within the heartbeat window while applying the queue's configured overflow policy to excess data frames.

- AE5. **Quorum durability survives single-node crash**
  - **Covers R16, R17, R18, R19.**
  - **Given:** A 3-node Axon mesh running a durable queue with default quorum replication (`ack=quorum`).
  - **When:** A producer receives an acknowledgment for message `M99` on Node 1 and Node 1 immediately powers off.
  - **Then:** Node 2 and Node 3 continue serving the queue without interruption and deliver `M99` to consumers without loss or duplication.

- AE6. **ACL blocks unauthorized queue publish**
  - **Covers R13, R14.**
  - **Given:** Authenticated session `worker-readonly` holds `consume` permission on `orders.stream` but not `publish`.
  - **When:** `worker-readonly` sends a `PUBLISH` frame targeting `orders.stream`.
  - **Then:** Axon rejects the frame with an authorization error code and keeps the session open for permitted operations.

### Scope Boundaries

**Deferred for later**

- Horizontal data sharding across subsets of mesh nodes (every mesh node stores the full replica set in v1).
- Native wire-protocol adapters for legacy third-party MQTT v5, AMQP 0-9-1, and Apache Kafka client libraries (can be added later via the connector abstraction).
- Graphical web management dashboard (v1 management uses configuration files and authenticated admin protocol commands).

**Outside this product's identity**

- Stateful SQL stream processing, cross-stream joins, or arbitrary ETL compute pipelines inside the broker.
- Multi-tenant cloud billing or external identity-provider user management UI.

**Deferred to Follow-Up Work**

- Standalone JavaScript / Node.js npm client wrapper package (`@webergency/axon-client`) in its own repository consuming the documented Axon binary wire protocol.

### Dependencies / Assumptions

- **Full-replica capacity fit** — v1 deployments fit within the aggregate RAM and disk capacity of each replica node in the mesh.
- **Rust 1.96+ async ecosystem** — builds on `tokio`, `tokio-util`, `bytes`, `openraft`, `jsonwebtoken`, and `crc32fast`.
- **Node.js client consumers** — external producers and consumers connect from JavaScript/Node.js over TCP/TLS sockets and encode/decode Axon's big-endian binary wire frames directly using Node.js `Buffer` primitives.

---

## Planning Contract

### Key Technical Decisions

- KTD1. **Five-crate broker-only Cargo workspace without a Rust client SDK** (session-settled: user-directed — chosen over bundling an `axon-client` Rust crate: all application producers and consumers connect from JavaScript/Node.js). Partition the repository into `axon-protocol`, `axon-storage`, `axon-engine`, `axon-mesh`, and `axon-server` so wire framing, disk persistence, queue state machines, Raft replication, and socket listeners have strict compile-time boundaries. Governs U1, U2, U3, U4, U5, U6.
- KTD2. **Big-endian binary wire frame with CRC32 checksums and dual-mode header encoding** (session-settled: user-approved — chosen over Rust-specific `bincode` framing or legacy MQTT/AMQP/Kafka wire parsers: maps directly to Node.js `Buffer.readUInt*BE` and `Buffer.writeUInt*BE` methods while supporting both High-Throughput and Low-Bandwidth socket profiles). Use a 2-byte frame for `PING`/`PONG` (`[opcode: u8, flags: u8]`). Use a 16-byte fixed big-endian header (`magic: u16`, `version: u8`, `opcode: u8`, `flags: u16`, `correlation_id: u32`, `payload_len: u32`, `header_crc16: u16`) followed by length-prefixed UTF-8 strings and payload bytes for data and control frames. Governs R7, R8, R9, U1, U6.
- KTD3. **Biased dual-channel per-connection writer task for priority control frames**. Each connected socket spawns a reader task that routes `AUTH`, `PING`, `PONG`, and `DISCONNECT` frames to a bounded `control_tx` channel and data frames to `data_tx`, while the writer task polls `tokio::select! { biased; ... }` with `control_rx` first and configures `TCP_NODELAY` according to the connector's flush policy. Governs R8, R9, R10, U6.
- KTD4. **Three specialized queue processors behind a deterministic `QueueProcessor` trait** (session-settled: user-directed — chosen over a single append-only log for all queue modes: gives each queue type its fastest native data structure). Implement `PubSubProcessor` with a hierarchical radix topic tree (`+` and `#` wildcards plus retained-value map), `SingleConsumerProcessor` with an indexed `VecDeque` FIFO queue plus `HashMap<MessageId, LeaseEntry>` for out-of-order `ACK` deletion and DLQ routing, and `MultiConsumerProcessor` with sequential offset-indexed log segments and per-group offset cursors. Governs R1, R2, R3, R4, R5, R6, U3.
- KTD5. **Single shared `openraft` v0.9 consensus group with leader-proposed timer transitions** (session-settled: user-directed — chosen over speed-first eventual consistency and per-queue Raft groups: guarantees majority-quorum durability across the full-replica mesh without multiplying Raft heartbeat traffic across queues). All durable `Publish`, `Ack`, `Nack`, `OffsetCommit`, `SessionRegister`, `SessionResume`, and `AdminConfig` mutations serialize as deterministic `MeshCommand` entries in one `openraft` state machine; lease timeouts and session grace-period expirations are proposed by the active Raft leader as explicit `ExpireLease` and `ExpireSession` commands rather than reading local wall-clock time inside `apply_to_state_machine`. Governs R16, R17, R19, U5.
- KTD6. **Pure-Rust append-only segment WAL and separated Raft log store**. Implement `axon-storage` in pure Rust using length-prefixed, CRC32-checksummed segment files with an in-memory offset/message-ID index, keeping `RaftLogStorage` separate from queue payload segments so log compaction and snapshot streaming never block queue reads. Governs R6, R18, R19, U2, U5.
- KTD7. **Monotonic session epoch fencing and pluggable Token/JWT verifier**. Authenticate socket handshakes once via an `AuthProvider` supporting constant-time API token verification and HMAC/RSA JWTs (`jsonwebtoken`). Cache compiled topic/queue ACL patterns in the session handle and increment a Raft-replicated `session_epoch: u64` on every grace-period resume so any stale half-open socket on a prior node is immediately fenced and closed before buffered messages drain. Governs R11, R12, R13, R14, R15, R20, U4.

### High-Level Technical Design

#### 1. Workspace Crate Topology and Internal Data Flow

```mermaid
flowchart TB
  subgraph ServerCrate["axon-server (Binary & Socket Listeners)"]
    HTConn["High-Throughput Listener (Batching + Pipelined ACKs)"]
    LBConn["Low-Bandwidth Listener (Compact Ping/Pong + TCP_NODELAY)"]
    ConnLoop["Biased Connection Task (control_rx prioritized over data_rx)"]
    AdminH["Admin Command Handler (Queue & ACL Provisioning)"]
  end

  subgraph ProtocolCrate["axon-protocol (Big-Endian Wire Codec)"]
    Codec["AxonFrameCodec (2B Ping/Pong & 16B Big-Endian Header)"]
  end

  subgraph EngineCrate["axon-engine (Auth, Sessions & Queue Processors)"]
    AuthP["AuthProvider & Topic/Queue ACL Matcher"]
    SessM["SessionRegistry (Epoch Fencing & Grace Buffer)"]
    Router["QueueRouter"]
    PSProc["PubSubProcessor (Radix Topic Tree)"]
    WQProc["SingleConsumerProcessor (FIFO + O(1) Lease Table + DLQ)"]
    STProc["MultiConsumerProcessor (Offset Log + Group Cursors)"]
  end

  subgraph MeshCrate["axon-mesh (openraft Full-Replica Consensus)"]
    RaftNode["Openraft Node & Leader TimerProposer"]
    PeerNet["Authenticated Mesh RPC Transport (HMAC/TLS + Side-Channel Snapshots)"]
  end

  subgraph StorageCrate["axon-storage (Pure-Rust Persistence)"]
    RaftLog["RaftLogStore (Vote Cache + Command Log Segments)"]
    SegWAL["QueueSegmentStore (Append-Only CRC32 WAL & Index)"]
  end

  HTConn --> ConnLoop
  LBConn --> ConnLoop
  ConnLoop --> Codec
  ConnLoop --> AuthP
  ConnLoop --> AdminH
  ConnLoop --> RaftNode
  AdminH --> RaftNode
  RaftNode --> PeerNet
  RaftNode --> RaftLog
  RaftNode --> SessM
  RaftNode --> Router
  Router --> PSProc
  Router --> WQProc
  Router --> STProc
  PSProc --> SegWAL
  WQProc --> SegWAL
  STProc --> SegWAL
```

#### 2. Node.js-Compatible Big-Endian Wire Frame Specification

Directional guidance for `axon-protocol`: frames use network byte order (big-endian) so Node.js clients can encode and decode packets with standard `Buffer` methods without native C++ addons.

| Frame Class | Byte Offset | Field | Type | Description |
|---|---|---|---|---|
| **Compact Heartbeat (`PING` / `PONG`)** | `0` | `opcode` | `u8` | `0x01` = `PING`, `0x02` = `PONG` (high bit `0` identifies 2-byte compact frame) |
| **Compact Heartbeat (`PING` / `PONG`)** | `1` | `flags` | `u8` | Bit `0`: `urgent_flush`, Bits `1..7`: reserved (`0`) |
| **Standard Frame (All Other Opcodes)** | `0..2` | `magic` | `u16 BE` | `0xA801` (high bit `1` distinguishes standard header from 2-byte compact heartbeat) |
| **Standard Frame** | `2` | `version` | `u8` | Protocol version (`0x01`) |
| **Standard Frame** | `3` | `opcode` | `u8` | `0x10` `AUTH`, `0x11` `AUTH_OK`, `0x20` `PUBLISH`, `0x21` `PUB_ACK`, `0x30` `SUBSCRIBE`, `0x31` `DELIVER`, `0x40` `ACK`, `0x41` `NACK`, `0x50` `FETCH_OFFSET`, `0x51` `COMMIT_OFFSET`, `0x60` `ADMIN`, `0x7F` `ERROR` |
| **Standard Frame** | `4..6` | `flags` | `u16 BE` | Bitflags: `batch` (`0x01`), `ack_quorum` (`0x02`), `ack_local` (`0x04`), `retain` (`0x08`), `missed_overflow` (`0x10`) |
| **Standard Frame** | `6..10` | `correlation_id` | `u32 BE` | Client-assigned request ID echoed in `PUB_ACK`, `AUTH_OK`, `DELIVER`, and `ERROR` for pipelining |
| **Standard Frame** | `10..14` | `payload_len` | `u32 BE` | Byte length of the variable body following byte `16` (capped by connector `max_frame_size`) |
| **Standard Frame** | `14..16` | `header_crc16` | `u16 BE` | CRC16 check over bytes `0..14` (payload carries trailing `crc32: u32 BE` when integrity flag is set) |

#### 3. Handshake, Priority Heartbeat, and Quorum Publish Sequence

```mermaid
sequenceDiagram
  participant JS as Node.js Client
  participant N1 as Axon Node 1 (Leader)
  participant N2 as Axon Node 2 (Peer)
  participant N3 as Axon Node 3 (Peer)

  JS->>N1: Standard Frame [AUTH: token, grace_ms=60000, resume_token=None]
  N1->>N2: Raft AppendEntries [SessionRegister(session_id, epoch=1)]
  N2-->>N1: AppendAck
  N1-->>JS: Standard Frame [AUTH_OK: session_id, resume_token, epoch=1]

  par Heavy Data Stream & Out-of-Band Ping
    JS->>N1: Standard Frame [PUBLISH: queue="jobs.billing", corr_id=42, payload]
    JS->>N1: Compact Frame [PING: 0x01, 0x00]
    N1-->>JS: Compact Frame [PONG: 0x02, 0x00] (via biased control_rx lane)
    N1->>N2: Raft AppendEntries [Publish(queue="jobs.billing", msg_id)]
    N1->>N3: Raft AppendEntries [Publish(queue="jobs.billing", msg_id)]
    N2-->>N1: AppendAck (Quorum Reached)
    N1-->>JS: Standard Frame [PUB_ACK: corr_id=42, status=OK]
  end
```

#### 4. Session Grace-Period & Single-Consumer Lease State Machines

```mermaid
stateDiagram-v2
  state "Session Lifecycle (Replicated)" as SessState {
    [*] --> Connected: AUTH Handshake (epoch = 1)
    Connected --> DisconnectedInGrace: Socket Drop / Heartbeat Timeout (grace_ms > 0)
    Connected --> Terminated: Socket Drop (grace_ms == 0)
    DisconnectedInGrace --> Connected: AUTH Resume on Any Node (epoch += 1, fence old socket, drain buffer)
    DisconnectedInGrace --> Terminated: Leader Proposes ExpireSession (grace timer elapsed)
  }

  state "Single-Consumer Message Lifecycle" as MsgState {
    [*] --> Queued: Publish Committed
    Queued --> Leased: Assigned to Worker (lease_deadline set)
    Leased --> Deleted: Worker sends ACK (O(1) removal)
    Leased --> Queued: Worker sends NACK or Leader Proposes ExpireLease (attempts < max_retries)
    Leased --> DeadLettered: NACK or ExpireLease (attempts >= max_retries -> moved to DLQ)
  }
```

#### 5. Inbound Publish Routing and Overflow Decision Gate

```mermaid
flowchart TB
  Start["Inbound PUBLISH Frame"] --> ACL{"Session ACL Permits Publish?"}
  ACL -->|No| ErrACL["Reply ERROR (Unauthorized) on control_tx"]
  ACL -->|Yes| Cap{"Queue at Max Capacity?"}
  Cap -->|Yes: reject-publish| ErrCap["Reply ERROR (CapacityReached)"]
  Cap -->|Yes: drop-newest| DropNew["Drop Incoming Message & Reply PUB_ACK (Dropped)"]
  Cap -->|Yes: drop-oldest| EvictOld["Evict Oldest Unleased Entry"]
  Cap -->|No| RepCheck{"Queue Replication Mode?"}
  EvictOld --> RepCheck
  RepCheck -->|ack=quorum (Default)| RaftCommit["Propose MeshCommand::Publish to Openraft Quorum"]
  RepCheck -->|ack=local (Low-Latency Override)| LocalApply["Apply to Local Processor + Async Broadcast to Mesh Peers"]
  RaftCommit --> ApplySM["Apply to QueueProcessor & Storage Tier (Memory or Disk WAL)"]
  LocalApply --> ApplySM
  ApplySM --> FanOut["Deliver to Active Subscribers / Waiting Workers / Grace Buffers"]
```

### Output Structure

```text
Cargo.toml
config/
  axon.example.toml
crates/
  axon-protocol/
    Cargo.toml
    src/
      lib.rs
      frame.rs
      codec.rs
      opcodes.rs
      error.rs
    tests/
      codec_roundtrip.rs
  axon-storage/
    Cargo.toml
    src/
      lib.rs
      wal.rs
      segment.rs
      memory_store.rs
      raft_store.rs
    tests/
      wal_recovery.rs
  axon-engine/
    Cargo.toml
    src/
      lib.rs
      auth.rs
      acl.rs
      session.rs
      processor/
        mod.rs
        pubsub.rs
        work_queue.rs
        stream.rs
      router.rs
    tests/
      processors_and_sessions.rs
  axon-mesh/
    Cargo.toml
    src/
      lib.rs
      types.rs
      state_machine.rs
      network.rs
      leader_timers.rs
    tests/
      mesh_replication.rs
  axon-server/
    Cargo.toml
    src/
      lib.rs
      main.rs
      config.rs
      connector/
        mod.rs
        high_throughput.rs
        low_bandwidth.rs
        connection.rs
      admin.rs
    tests/
      e2e_mesh_broker.rs
```

### Alternative Approaches Considered

- **Per-queue Raft consensus groups vs. Single shared cluster Raft group (chosen in KTD5):** Running an independent Raft group per queue helps when sharding partitions across dozens of nodes, but since v1 is a MongoDB-style full-replica mesh where every node stores all messages, per-queue Raft groups would multiply election timers and heartbeat traffic by the number of queues with zero sharding benefit. A single shared Raft group with batched log entries keeps mesh traffic constant regardless of queue count.
- **Embedded RocksDB storage vs. Pure-Rust segment WAL + memory index (chosen in KTD6):** RocksDB adds a heavy C++ build dependency and LSM write-amplification overhead; a pure-Rust append-only segment WAL with `crc32fast` frame verification and an in-memory index matches the sequential write pattern of streams and work queues with instantaneous startup and zero FFI complexity.

### System-Wide Impact

- **Authentication & security boundary:** Credentials are verified once during the socket `AUTH` handshake per R13. Subsequent frames carry no token bytes and rely on the connection's server-side `AuthenticatedSession` state and pre-compiled ACL matchers per R14. Inter-node mesh RPCs verify a shared HMAC cluster signature or mutual TLS certificate before accepting `openraft` frames per R15.
- **Memory & backpressure isolation:** Every queue, outbound client channel, and disconnected session grace buffer has an explicit capacity bound (`max_messages` and `max_bytes`). Biased polling on `control_rx` guarantees `PING`/`PONG` and `AUTH` frames bypass congested `data_rx` channels per R6 and R10.
- **Deterministic cluster state transitions:** Wall-clock timeouts for single-consumer visibility leases and disconnected session grace periods are tracked by the active Raft leader's `LeaderTimerLoop` and committed as explicit Raft log entries so follower state machines remain deterministic across failovers (KTD5).

### Risks & Dependencies

| Risk | Impact | Mitigation |
|---|---|---|
| Non-deterministic clock reads inside `openraft` state machine cause replica divergence on lease or session expiry | High (split state across mesh nodes) | Prohibit `Instant::now()` / `SystemTime::now()` inside `RaftStateMachine::apply`; only transition leases and sessions when applying leader-proposed `MeshCommand::ExpireLease` or `MeshCommand::ExpireSession` entries (KTD5). |
| Stale half-open TCP socket on Node 1 continues delivering messages after client resumes session on Node 2 | High (duplicate or out-of-order delivery) | Increment `session_epoch` in Raft on `SessionResume`; when Node 1 applies the higher epoch, it immediately sends a fencing close signal to the local socket handle (KTD7). |
| Large Raft snapshot transfer blocks regular Raft heartbeat frames on slow inter-node links | Medium (false leader elections) | Use a dedicated TCP stream for snapshot chunk transfers separate from the persistent `AppendEntries` / `Vote` RPC stream in `axon-mesh` (KTD5). |
| High-throughput publisher floods a queue subscribed to by a low-bandwidth client | Medium (OOM or heartbeat drop) | Enforce bounded per-client outbound data ring buffers alongside the queue's overflow policy while keeping `PING`/`PONG` on the separate `control_tx` channel (KTD3). |

---

## Implementation Units

### U1. Workspace Scaffolding, Configuration Schema, and Binary Wire Protocol (`axon-protocol`)

- **Goal:** Establish the Cargo workspace and implement the Node.js-compatible big-endian binary wire protocol codec (`axon-protocol`) plus the declarative broker example configuration file (`config/axon.example.toml`).
- **Requirements:** R1, R6, R7, R8, R9, R20 (Governs KTD1, KTD2).
- **Dependencies:** None.
- **Files:**
  - `Cargo.toml`
  - `config/axon.example.toml`
  - `crates/axon-protocol/Cargo.toml`
  - `crates/axon-protocol/src/lib.rs`
  - `crates/axon-protocol/src/opcodes.rs`
  - `crates/axon-protocol/src/frame.rs`
  - `crates/axon-protocol/src/codec.rs`
  - `crates/axon-protocol/src/error.rs`
  - `crates/axon-protocol/tests/codec_roundtrip.rs`
- **Approach:**
  1. Create the root `Cargo.toml` workspace defining shared dependencies (`tokio`, `tokio-util`, `bytes`, `serde`, `toml`, `thiserror`, `tracing`, `crc32fast`, `openraft`, `jsonwebtoken`) and workspace lints.
  2. Define all client-to-broker and broker-to-client frame variants in `crates/axon-protocol/src/frame.rs` per KTD2, distinguishing 2-byte compact `PING`/`PONG` frames with high bit `0` from 16-byte standard big-endian frames with `0xA801` magic.
  3. Implement `tokio_util::codec::{Decoder, Encoder}` in `crates/axon-protocol/src/codec.rs` using zero-copy `bytes::Bytes` slices, validating `header_crc16`, enforcing configurable `max_frame_size`, and supporting batched message envelopes for the High-Throughput profile.
  4. Provide a sample declarative configuration file at `config/axon.example.toml` demonstrating High-Throughput and Low-Bandwidth connectors, mesh peers, auth providers, ACL rules, and the three queue types.
- **Execution note:** Implement wire framing test-first, verifying exact byte layouts against byte arrays that mirror Node.js `Buffer` big-endian layout.
- **Patterns to follow:** `tokio_util::codec::{Encoder, Decoder}` with `bytes::BytesMut` cursor advancement only after full frame validation.
- **Test scenarios:**
  - **Happy path:** Encode and decode a 2-byte compact `PING` `[0x01, 0x00]` and `PONG` `[0x02, 0x00]` frame with zero heap allocations.
  - **Happy path:** Encode and decode every standard opcode (`AUTH`, `AUTH_OK`, `PUBLISH`, `PUB_ACK`, `SUBSCRIBE`, `DELIVER`, `ACK`, `NACK`, `FETCH_OFFSET`, `COMMIT_OFFSET`, `ADMIN`, `ERROR`) and verify big-endian byte offsets match the wire table in KTD2.
  - **Happy path:** Encode and decode a batched `PUBLISH` frame containing 100 messages with pipelined correlation IDs.
  - **Edge case:** Decode partial frames split across arbitrary 1-byte and 7-byte TCP read boundaries, followed by back-to-back coalesced frames in a single buffer.
  - **Error path:** Reject a frame whose `header_crc16` is corrupted or whose `payload_len` exceeds `max_frame_size` with a typed `ProtocolError`.
- **Verification:** `axon-protocol` compiles cleanly and all byte-level roundtrip, fragmentation, and corruption tests pass.

### U2. Pure-Rust Storage Engine: Ephemeral Memory Store and Append-Only Disk WAL (`axon-storage`)

- **Goal:** Implement the configurable per-queue storage engine (`InMemory` vs. `DiskWal`) and the separated `RaftLogStore` persistence backend in pure Rust.
- **Requirements:** R6, R16, R18, R19 (Governs KTD6).
- **Dependencies:** U1.
- **Files:**
  - `crates/axon-storage/Cargo.toml`
  - `crates/axon-storage/src/lib.rs`
  - `crates/axon-storage/src/wal.rs`
  - `crates/axon-storage/src/segment.rs`
  - `crates/axon-storage/src/memory_store.rs`
  - `crates/axon-storage/src/raft_store.rs`
  - `crates/axon-storage/tests/wal_recovery.rs`
- **Approach:**
  1. Define the `QueueStorage` trait supporting append, random-access read by numeric offset or `MessageId`, tombstone/delete marking for ACKed work-queue items, and capacity tracking (`max_messages`, `max_bytes`).
  2. Implement `MemoryStore` for ephemeral low-latency queues and `SegmentWalStore` for disk-backed queues using numbered `.wal` segment files with CRC32-verified records and an in-memory offset/ID index rebuilt on startup.
  3. Implement segment compaction and deletion for `SingleConsumerQueue` segments once all messages in a closed segment are marked `ACK`ed, and retention-window pruning for `MultiConsumerStream` segments.
  4. Implement `RaftLogStore` in `crates/axon-storage/src/raft_store.rs` with in-memory cached `Vote` metadata and atomic batched log appends separate from queue payload segments per KTD6.
- **Execution note:** Write crash-recovery tests that truncate trailing bytes of a WAL segment to simulate an unclean power loss and verify clean startup recovery.
- **Patterns to follow:** Sequential file appends with explicit `sync_data()` batching and CRC32 record headers.
- **Test scenarios:**
  - **Happy path:** Append 1,000 messages to `SegmentWalStore`, reopen the store from disk, and verify all 1,000 messages and their numeric offsets are recovered identically.
  - **Happy path:** Mark out-of-order messages as deleted in a work-queue WAL segment and verify closed segments with 100% deleted records are unlinked from disk during compaction.
  - **Edge case:** Simulate a torn write at the end of a `.wal` file after a crash and verify recovery truncates the corrupted tail while preserving all prior committed records.
  - **Error path:** Trigger queue capacity limits (`max_messages` and `max_bytes`) on both `MemoryStore` and `SegmentWalStore` and verify the storage layer reports capacity full so the processor can apply its overflow policy.
- **Verification:** All storage unit and crash-recovery tests pass with deterministic disk reload behavior.

### U3. Specialized Queue Processors: PubSub Radix Tree, Single-Consumer Lease Queue, and Multi-Consumer Stream (`axon-engine`)

- **Goal:** Build the three specialized queue processors (`PubSubProcessor`, `SingleConsumerProcessor`, `MultiConsumerProcessor`) and the central `QueueRouter` with bounded overflow policies.
- **Requirements:** R1, R2, R3, R4, R5, R6, R18 (Governs KTD4; Covers F3, F4, AE3).
- **Dependencies:** U1, U2.
- **Files:**
  - `crates/axon-engine/Cargo.toml`
  - `crates/axon-engine/src/lib.rs`
  - `crates/axon-engine/src/processor/mod.rs`
  - `crates/axon-engine/src/processor/pubsub.rs`
  - `crates/axon-engine/src/processor/work_queue.rs`
  - `crates/axon-engine/src/processor/stream.rs`
  - `crates/axon-engine/src/router.rs`
  - `crates/axon-engine/tests/processors_and_sessions.rs`
- **Approach:**
  1. Implement `PubSubProcessor` in `crates/axon-engine/src/processor/pubsub.rs` using a segment-based radix trie supporting exact topic matches, single-level `+` wildcards, and multi-level `#` wildcards, plus a retained-message table that delivers the latest retained message immediately upon new subscription.
  2. Implement `SingleConsumerProcessor` in `crates/axon-engine/src/processor/work_queue.rs` with a ready `VecDeque`, an active `HashMap<MessageId, LeaseState>` tracking assigned consumer, lease deadline, and delivery attempt count, `O(1)` removal on `ACK`, immediate re-queue on `NACK` or deterministic `ExpireLease`, and automatic transfer to the configured Dead-Letter Queue when `attempts >= max_retries`.
  3. Implement `MultiConsumerProcessor` in `crates/axon-engine/src/processor/stream.rs` backed by `QueueStorage` sequential offsets and a `HashMap<ConsumerGroupId, u64>` tracking committed offsets, supporting independent batch reads and historical offset replay (`offset >= 0`).
  4. Enforce the queue's configured overflow policy (`reject-publish`, `drop-oldest`, `drop-newest`) in `QueueRouter` before committing writes.
- **Execution note:** Test all three processors deterministically in-memory and with `SegmentWalStore` before wiring networking.
- **Patterns to follow:** Pure state-transition methods accepting explicit logical timestamps (`now_ms: u64`) so both local execution and Raft state-machine replay remain deterministic.
- **Test scenarios:**
  - **Happy path:** Publish to `sensors/kitchen/temp` and `sensors/living/humidity` on `PubSubProcessor` and verify subscribers on `sensors/+/temp`, `sensors/#`, and exact topics receive matching messages, plus a late subscriber receives the retained message.
  - **Happy path:** Publish 5 jobs with 2 competing workers on `SingleConsumerProcessor`, verify each job is leased to at most one worker at a time, and verify out-of-order `ACK`s (`job #4` before `job #1`) delete `job #4` immediately without blocking `job #1`.
  - **Error path:** Covers F3 / AE3. Lease message `M1` with `lease_timeout=10s` and `max_retries=2` to Worker 1, trigger lease expiry at `t=10s`, lease `M1` to Worker 2, send `NACK`, and verify `M1` is moved to `jobs.billing.dlq` with `failure_count=2` and removed from `jobs.billing`.
  - **Happy path:** Covers F4. Append 50 messages to a `MultiConsumerStream`, advance Consumer Group Alpha to offset 50, and simultaneously fetch from offset 0 with Consumer Group Beta, verifying independent cursors and identical payload replay.
  - **Edge case:** Fill a bounded queue of capacity 3 and verify `reject-publish` returns a capacity error, `drop-newest` discards the 4th message, and `drop-oldest` evicts the 1st unleased message to admit the 4th.
- **Verification:** All processor unit and integration tests in `axon-engine` pass across all three queue modes and overflow policies.

### U4. Authentication, Per-Queue ACLs, and Reconnect Grace-Period Session Manager (`axon-engine`)

- **Goal:** Implement handshake authentication, per-queue/topic ACL authorization, and stateful session management with reconnect grace periods, missed-message buffering, and monotonic epoch fencing.
- **Requirements:** R11, R12, R13, R14, R20 (Governs KTD7; Covers F1, F2, AE1, AE2, AE6).
- **Dependencies:** U1, U3.
- **Files:**
  - `crates/axon-engine/src/auth.rs`
  - `crates/axon-engine/src/acl.rs`
  - `crates/axon-engine/src/session.rs`
  - `crates/axon-engine/tests/processors_and_sessions.rs`
- **Approach:**
  1. Implement `AuthProvider` in `crates/axon-engine/src/auth.rs` verifying static API tokens via constant-time byte comparison and signed JWTs (`jsonwebtoken` with configurable HS256/RS256 keys and `sub`/role claims) during the `AUTH` handshake.
  2. Implement `AclEngine` in `crates/axon-engine/src/acl.rs` evaluating `publish`, `consume`, and `admin` permissions against exact queue names and wildcard topic patterns, caching resolved permissions in the session state.
  3. Implement `SessionRegistry` in `crates/axon-engine/src/session.rs` managing session states (`Connected`, `DisconnectedInGrace`, `Terminated`), opaque `resume_token` generation, monotonic `session_epoch: u64` fencing, and a bounded per-session ring buffer for missed `PubSub` messages during the grace window.
  4. When a disconnected session's missed-message buffer reaches its per-session cap, apply the queue's overflow policy and set the `missed_overflow` flag on the `AUTH_OK` resume frame.
- **Patterns to follow:** Deterministic state transitions driven by explicit `now_ms: u64` and `session_epoch: u64` counters so `SessionRegistry` replicates cleanly through Raft.
- **Test scenarios:**
  - **Happy path:** Covers F1. Authenticate a client with a valid API token and a valid JWT, verifying session creation, resume token issuance, and cached ACL permissions.
  - **Happy path:** Covers F2 / AE1. Subscribe `device-7` to `sensors/+/alerts` with a `60s` grace period, mark disconnected at `t=0s`, publish 3 matching alerts at `t=10s`, resume with the session token at `t=25s`, and verify all 3 buffered alerts drain in order and the subscription stays active.
  - **Edge case:** Covers AE2. Disconnect `device-7` with a `60s` grace period at `t=0s`, advance logical time to `t=61s` to trigger `ExpireSession`, attempt resume at `t=65s`, and verify the expired resume token is rejected and buffered messages are cleared.
  - **Edge case:** Resume an active session on Node B while its prior connection handle on Node A is still marked `Connected`, and verify `session_epoch` increments from `1` to `2` and triggers the fencing disconnect callback for Node A's stale socket.
  - **Error path:** Covers AE6. Authenticate `worker-readonly` with `consume`-only ACL on `orders.stream`, attempt a `PUBLISH` check, and verify `AclEngine` returns `Unauthorized` while keeping the session valid for `consume` operations.
- **Verification:** All authentication, ACL, session grace-period, epoch-fencing, and expiry tests pass.

### U5. Full-Replica Mesh Consensus, Peer Transport, and State Synchronization (`axon-mesh`)

- **Goal:** Implement the `openraft`-backed full-replica mesh layer (`axon-mesh`), authenticated inter-node RPC transport with side-channel snapshot streaming, configurable `ack=quorum` vs. `ack=local` replication, and the leader timer loop.
- **Requirements:** R15, R16, R17, R19, R20 (Governs KTD5, KTD6; Covers F2, AE1, AE5).
- **Dependencies:** U1, U2, U3, U4.
- **Files:**
  - `crates/axon-mesh/Cargo.toml`
  - `crates/axon-mesh/src/lib.rs`
  - `crates/axon-mesh/src/types.rs`
  - `crates/axon-mesh/src/state_machine.rs`
  - `crates/axon-mesh/src/network.rs`
  - `crates/axon-mesh/src/leader_timers.rs`
  - `crates/axon-mesh/tests/mesh_replication.rs`
- **Approach:**
  1. Define `MeshCommand` and `MeshResponse` in `crates/axon-mesh/src/types.rs` covering all replicated state transitions (`Publish`, `Ack`, `Nack`, `CommitOffset`, `RegisterSession`, `DisconnectSession`, `ResumeSession`, `ExpireSession`, `ExpireLease`, `UpsertQueue`, `DeleteQueue`, `UpsertAcl`, `DeleteAcl`).
  2. Implement `openraft::storage::RaftStateMachine` in `crates/axon-mesh/src/state_machine.rs` wrapping `QueueRouter` and `SessionRegistry`, ensuring `apply` is deterministic and produces streamable state snapshots for rejoining nodes.
  3. Implement `openraft::network::RaftNetworkFactory` and `RaftNetwork` in `crates/axon-mesh/src/network.rs` over persistent TCP connections authenticated with the cluster shared secret (HMAC-SHA256 handshake) or mTLS, using a separate TCP stream for snapshot installation chunks so heartbeats are never blocked.
  4. Support per-queue `ack=quorum` via `openraft::Raft::client_write` majority commit and `ack=local` via local application plus asynchronous peer broadcast.
  5. Implement `LeaderTimerLoop` in `crates/axon-mesh/src/leader_timers.rs` that runs only on the active Raft leader and proposes `ExpireLease` and `ExpireSession` commands when deadlines pass.
- **Execution note:** Test a 3-node in-process mesh cluster with simulated node kills and network partitions to prove zero-downtime leader failover and deterministic follower catch-up.
- **Patterns to follow:** `openraft` v0.9 `RaftLogStorage` and `RaftStateMachine` trait separation with non-blocking snapshot streaming.
- **Test scenarios:**
  - **Happy path:** Boot a 3-node full-replica mesh, elect a leader, publish messages to all three queue types, and verify every node's state machine holds the identical messages, offsets, leases, and sessions.
  - **Happy path:** Covers AE5. Publish message `M99` with `ack=quorum` on Node 1, receive commit confirmation, immediately shut down Node 1, and verify Node 2 and Node 3 elect a new leader and deliver `M99` to a consumer with zero data loss or duplication.
  - **Integration:** Covers AE1. Register a persistent session with a `60s` grace period on Node 1, disconnect the client, publish 3 messages on Node 2, and resume the session on Node 3, verifying Node 3 drains the 3 missed messages from the replicated session buffer.
  - **Edge case:** Stop Node 3, publish 500 messages across Node 1 and Node 2, compact logs into a snapshot, restart Node 3, and verify Node 3 installs the snapshot and catches up to the live log without stalling Raft heartbeats.
  - **Error path:** Attempt to connect a rogue mesh node with an invalid cluster secret and verify `network.rs` rejects the inter-node handshake immediately.
- **Verification:** Multi-node consensus, leader failover, cross-node session resume, snapshot catch-up, and peer authentication tests pass reliably.

### U6. Socket Connectors, Runtime Admin Commands, and End-to-End Mesh Integration Suite (`axon-server`)

- **Goal:** Assemble the `axon-server` binary with the High-Throughput and Low-Bandwidth socket connectors, the biased priority control lane, runtime `ADMIN` protocol commands, and full end-to-end TCP socket integration tests simulating Node.js client workloads.
- **Requirements:** R1–R20 (Governs KTD1, KTD2, KTD3; Covers F1, F2, F3, F4, AE1, AE2, AE3, AE4, AE5, AE6).
- **Dependencies:** U1, U2, U3, U4, U5.
- **Files:**
  - `crates/axon-server/Cargo.toml`
  - `crates/axon-server/src/lib.rs`
  - `crates/axon-server/src/main.rs`
  - `crates/axon-server/src/config.rs`
  - `crates/axon-server/src/connector/mod.rs`
  - `crates/axon-server/src/connector/high_throughput.rs`
  - `crates/axon-server/src/connector/low_bandwidth.rs`
  - `crates/axon-server/src/connector/connection.rs`
  - `crates/axon-server/src/admin.rs`
  - `crates/axon-server/tests/e2e_mesh_broker.rs`
- **Approach:**
  1. Implement the `Connector` abstraction and two concrete listeners in `crates/axon-server/src/connector/`: `HighThroughputConnector` with framed batching and pipelined correlation IDs, and `LowBandwidthConnector` with 2-byte compact `PING`/`PONG` heartbeat enforcement, configurable flush threshold defaulting to `TCP_NODELAY` immediate flush, and per-session grace-period tracking.
  2. Implement the per-connection actor in `crates/axon-server/src/connector/connection.rs` with dual outbound channels (`control_tx` and `data_tx`) polled via biased `tokio::select!` so `PONG`, `AUTH_OK`, and `ERROR` frames always preempt queued data deliveries per KTD3.
  3. Implement `crates/axon-server/src/admin.rs` handling authenticated `ADMIN` frames (`CreateQueue`, `UpdateQueue`, `DeleteQueue`, `SetAcl`, `DeleteAcl`, `ClusterStatus`) and proposing changes through `axon-mesh` so runtime provisioning replicates across all nodes.
  4. Wire `crates/axon-server/src/main.rs` to load the TOML configuration file, initialize `axon-storage`, `axon-engine`, and `axon-mesh`, start configured connectors, and handle graceful `SIGINT`/`SIGTERM` shutdown.
  5. Build a raw-TCP end-to-end test suite in `crates/axon-server/tests/e2e_mesh_broker.rs` that encodes big-endian frames directly (matching how a Node.js client communicates over `net.Socket`) to verify all six Acceptance Examples against a live 3-node broker cluster.
- **Patterns to follow:** `tokio::select! { biased; ... }` for control-plane priority and graceful shutdown broadcast channels across listener loops.
- **Test scenarios:**
  - **Integration:** Covers F1, AE4. Connect a Low-Bandwidth socket (`heartbeat_interval=100ms`, `TCP_NODELAY=true`) and a High-Throughput socket to a bounded queue, flood the queue from the High-Throughput socket to trigger overflow handling, send compact `PING` frames on the Low-Bandwidth socket during the flood, and verify `PONG` replies arrive within `<20ms` with zero missed heartbeats.
  - **Integration:** Covers F2, AE1, AE2. Connect a client to Node 1's Low-Bandwidth connector with a `500ms` reconnect grace period, subscribe to `iot/+/telemetry`, drop the TCP socket, publish 3 messages via Node 2, reconnect a new TCP socket to Node 3 within `200ms` using the `resume_token`, and verify the 3 missed messages arrive immediately; repeat with a `700ms` delay and verify the expired token is rejected.
  - **Integration:** Covers F3, AE3. Provision `jobs.billing` (`SingleConsumerQueue`, `lease_timeout=200ms`, `max_retries=2`, `dlq=jobs.billing.dlq`) via a runtime `ADMIN` frame, publish a job, drop Worker 1's socket while holding the lease, let Worker 2 send `NACK` after lease expiry, and consume the dead-lettered job from `jobs.billing.dlq`.
  - **Integration:** Covers F4. Publish 200 batched events over the High-Throughput connector to a `MultiConsumerStream` and verify two independent consumer groups read and replay offsets concurrently over TCP.
  - **Integration:** Covers AE5. Run a 3-node broker cluster, publish a quorum-acknowledged message to Node 1, abort Node 1's server task, and verify a client connected to Node 2 consumes the message without interruption.
  - **Integration:** Covers AE6. Authenticate a TCP client with a `consume`-only token and verify sending a `PUBLISH` or `ADMIN` frame returns an `ERROR (Unauthorized)` frame while subsequent `SUBSCRIBE` deliveries succeed.
- **Verification:** `cargo test --workspace` passes all unit and multi-node end-to-end TCP integration tests with zero warnings.

---

## Verification Contract

| Verification Gate | Command | Applicability | Expected Signal |
|---|---|---|---|
| **Workspace compilation & typecheck** | `cargo check --workspace --all-targets` | U1–U6 | Exits `0` with no compiler errors |
| **Protocol byte-layout & codec tests** | `cargo test -p axon-protocol` | U1 | All big-endian frame roundtrip, fragmentation, and CRC tests pass |
| **Storage & WAL crash-recovery tests** | `cargo test -p axon-storage` | U2 | All memory store, disk WAL recovery, and compaction tests pass |
| **Queue processors, auth, ACL & session tests** | `cargo test -p axon-engine` | U3, U4 | All `PubSub`, `SingleConsumerQueue`, `MultiConsumerStream`, ACL, and grace-period tests pass |
| **Multi-node Raft mesh & failover tests** | `cargo test -p axon-mesh` | U5 | All 3-node quorum replication, leader failover, epoch fencing, and snapshot tests pass |
| **End-to-end TCP broker acceptance suite** | `cargo test -p axon-server` | U6 | All end-to-end socket tests covering `AE1`–`AE6` pass |
| **Full workspace test suite** | `cargo test --workspace` | All units | 100% of unit and integration tests pass |
| **Lint & static analysis** | `cargo clippy --workspace --all-targets -- -D warnings` | All units | Exits `0` with zero clippy warnings |
| **Formatting check** | `cargo fmt --all -- --check` | All units | Exits `0` with clean rustfmt formatting |

---

## Definition of Done

- **All Requirements and Acceptance Examples Verified:** Every requirement `R1`–`R20`, flow `F1`–`F4`, and acceptance example `AE1`–`AE6` is implemented and covered by passing automated tests in `cargo test --workspace`.
- **Unit Completion:** Implementation units `U1` through `U6` are complete, dependency-ordered, and pass `cargo clippy --workspace --all-targets -- -D warnings` and `cargo fmt --all -- --check`.
- **Node.js Wire Compatibility:** All client-facing socket frames strictly honor the big-endian byte layout specified in `KTD2` and `axon-protocol`, verified by raw-byte assertions in `crates/axon-protocol/tests/codec_roundtrip.rs` and `crates/axon-server/tests/e2e_mesh_broker.rs`.
- **Clean Diff & No Abandoned Code:** All experimental, dead-end, or temporary scaffolding code created during implementation is removed before declaring completion.
