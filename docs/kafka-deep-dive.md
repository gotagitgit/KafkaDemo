# Apache Kafka Deep Dive

> **Purpose:** Personal reference documentation for understanding Apache Kafka — its architecture, internals, and the problems it solves.
>
> **Source:** Based on [Hello Interview - Kafka Deep Dive](https://www.hellointerview.com/learn/system-design/deep-dives/kafka) and supplementary research.

---

## Table of Contents

1. [What Problem Does Kafka Solve?](#what-problem-does-kafka-solve)
2. [Core Concepts & Terminology](#core-concepts--terminology)
3. [Architecture Overview](#architecture-overview)
4. [How Messages Flow](#how-messages-flow)
5. [Partitioning Strategy](#partitioning-strategy)
6. [Replication & Fault Tolerance](#replication--fault-tolerance)
7. [Consumer Groups & Offset Management](#consumer-groups--offset-management)
8. [Why Kafka is Fast (Performance Internals)](#why-kafka-is-fast)
9. [When to Use Kafka](#when-to-use-kafka)
10. [Scalability & Hot Partitions](#scalability--hot-partitions)
11. [Handling Retries & Dead Letter Queues](#handling-retries--dead-letter-queues)
12. [Retention Policies](#retention-policies)
13. [Kafka vs Other Queues (SQS, RabbitMQ)](#kafka-vs-other-queues)
14. [Quick Reference Cheat Sheet](#quick-reference-cheat-sheet)

---

## What Problem Does Kafka Solve?

### The Core Problems

```mermaid
graph LR
    subgraph "Problem: Tight Coupling"
        P1[Service A] -->|direct call| C1[Service B]
        P1 -->|direct call| C2[Service C]
        P1 -->|direct call| C3[Service D]
    end
```

**Without Kafka**, services are tightly coupled. If Service B is slow or down, Service A blocks or fails. Adding new consumers requires changing the producer.

```mermaid
graph LR
    subgraph "Solution: Kafka as Decoupling Layer"
        PA[Service A] -->|publish| K[Kafka]
        K -->|subscribe| CB[Service B]
        K -->|subscribe| CC[Service C]
        K -->|subscribe| CD[Service D]
    end
```

**With Kafka**, the producer doesn't know or care who consumes the messages. Services scale independently. If a consumer dies, messages are retained safely until it comes back.

### Scenarios Kafka Solves

| Scenario | Problem | How Kafka Helps |
|----------|---------|-----------------|
| **Asynchronous Processing** | Expensive work blocks the user (e.g., video transcoding) | Producer writes a pointer to Kafka; workers process later |
| **Spike Absorption** | Traffic bursts overwhelm downstream services | Kafka buffers messages; consumers drain at their own pace |
| **Ordered Processing** | Events must be processed in sequence (e.g., financial transactions) | Partition key guarantees ordering within a partition |
| **Fan-out / Pub-Sub** | One event needs to reach multiple independent systems | Multiple consumer groups each get a full copy of the stream |
| **Event Sourcing** | Need a replayable log of all state changes | Kafka's append-only log retains events for replay |
| **Decoupling Microservices** | Producer and consumer evolve at different rates | Kafka acts as a contract boundary between teams |

---

## Core Concepts & Terminology

```mermaid
graph TB
    subgraph "Kafka Cluster"
        subgraph "Broker 1"
            TP1[Topic A - Partition 0<br/>Leader]
            TP4[Topic B - Partition 1<br/>Follower]
        end
        subgraph "Broker 2"
            TP2[Topic A - Partition 1<br/>Leader]
            TP5[Topic B - Partition 0<br/>Follower]
        end
        subgraph "Broker 3"
            TP3[Topic A - Partition 0<br/>Follower]
            TP6[Topic B - Partition 0<br/>Leader]
        end
    end

    Producer1[Producer] --> TP1
    Producer1 --> TP2
    Consumer1[Consumer Group] --> TP1
    Consumer1 --> TP2
```

| Term | Definition |
|------|-----------|
| **Broker** | A single Kafka server. Stores data, serves clients. A cluster has many brokers. |
| **Topic** | A logical category/feed name. You publish to and subscribe from topics. |
| **Partition** | A physical, ordered, append-only log within a topic. The unit of parallelism. |
| **Offset** | A unique sequential ID for each message within a partition. Consumers track progress via offsets. |
| **Producer** | A client that writes (publishes) messages to topics. |
| **Consumer** | A client that reads (subscribes to) messages from topics. |
| **Consumer Group** | A set of consumers that cooperate to consume a topic. Each partition → exactly one consumer in the group. |
| **Leader Replica** | The primary copy of a partition that handles all reads/writes. |
| **Follower Replica** | A backup copy of a partition that passively replicates from the leader. |
| **ISR (In-Sync Replicas)** | The set of replicas that are fully caught up with the leader. |
| **Controller** | A broker elected to manage partition leadership and cluster metadata. |
| **Replication Factor** | How many total copies of each partition exist (e.g., 3 = 1 leader + 2 followers). |

---

## Architecture Overview

```mermaid
graph TB
    subgraph "Producers"
        P1[Web Server]
        P2[Mobile API]
        P3[IoT Device]
    end

    subgraph "Kafka Cluster (Brokers)"
        subgraph "Topic: user-events (3 partitions)"
            Part0["Partition 0<br/>msg0 | msg1 | msg2 | ..."]
            Part1["Partition 1<br/>msg0 | msg1 | msg2 | ..."]
            Part2["Partition 2<br/>msg0 | msg1 | msg2 | ..."]
        end
    end

    subgraph "Consumer Group A (Analytics)"
        CA1[Consumer 1] 
        CA2[Consumer 2]
        CA3[Consumer 3]
    end

    subgraph "Consumer Group B (Notifications)"
        CB1[Consumer 1]
        CB2[Consumer 2]
    end

    P1 --> Part0
    P2 --> Part1
    P3 --> Part2

    Part0 --> CA1
    Part1 --> CA2
    Part2 --> CA3

    Part0 --> CB1
    Part1 --> CB1
    Part2 --> CB2
```

### Key Architecture Principles

1. **Topics are logical, Partitions are physical** — A topic is just a name; partitions are where data actually lives on disk.
2. **Partitions are the unit of parallelism** — More partitions = more consumers can work in parallel.
3. **Messages are immutable** — Once written, they are never modified (only eventually deleted by retention policy).
4. **Pull-based consumers** — Consumers poll Kafka for messages at their own pace (unlike push-based systems like RabbitMQ).
5. **Append-only writes** — Kafka only writes to the end of the log, making disk I/O sequential and fast.

---

## How Messages Flow

### Message Structure

```
┌─────────────────────────────────────────────────┐
│                  Kafka Message                   │
├─────────────┬───────────────────────────────────┤
│  Key        │  Used for partition routing        │
│  (optional) │  e.g., "user-123" or "game-456"   │
├─────────────┼───────────────────────────────────┤
│  Value      │  The actual payload (bytes)        │
│  (optional) │  e.g., JSON, Avro, Protobuf       │
├─────────────┼───────────────────────────────────┤
│  Timestamp  │  When message was created/ingested │
├─────────────┼───────────────────────────────────┤
│  Headers    │  Key-value metadata pairs          │
│  (optional) │  e.g., content-type, trace-id     │
└─────────────┴───────────────────────────────────┘
```

### End-to-End Flow

```mermaid
sequenceDiagram
    participant P as Producer
    participant K as Kafka Broker (Leader)
    participant F as Follower Replica
    participant C as Consumer

    P->>K: 1. Send message (key="game-42", value="{goal scored}")
    Note over K: 2. Hash key → determine partition<br/>partition = hash("game-42") % num_partitions
    K->>K: 3. Append to partition log (assign offset)
    K->>F: 4. Replicate to followers
    F-->>K: 5. Acknowledge replication
    K-->>P: 6. Acknowledge write (based on acks setting)
    C->>K: 7. Poll for new messages (from last committed offset)
    K-->>C: 8. Return batch of messages
    C->>C: 9. Process message
    C->>K: 10. Commit offset
```

### Partition Selection Algorithm

```
if (key != null) {
    partition = hash(key) % numberOfPartitions    // murmur2 hash by default
} else {
    partition = stickyPartitioner()               // batches to one partition, then rotates
}
```

**Critical Insight:** Messages with the same key ALWAYS go to the same partition → guarantees ordering for that key.

---

## Partitioning Strategy

This is THE most important design decision when using Kafka. The partition key determines:
- **Ordering guarantees** (same key = same partition = ordered)
- **Load distribution** (bad key = hot partitions)
- **Parallelism** (more partitions = more concurrent consumers)

### Choosing a Good Partition Key

```mermaid
graph TD
    A[Choose Partition Key] --> B{Need ordering?}
    B -->|Yes| C{What entities need ordering?}
    B -->|No| D[No key - let Kafka distribute evenly]
    C --> E[Use entity ID as key]
    E --> F{High cardinality?}
    F -->|Yes - many unique values| G[✅ Good! Even distribution]
    F -->|No - few unique values| H[⚠️ Risk of hot partitions]
    H --> I[Use compound key<br/>e.g., entity_id + region]
```

### Examples of Good vs Bad Keys

| Use Case | ❌ Bad Key | ✅ Good Key | Why |
|----------|-----------|------------|-----|
| Ad click tracking | `ad_id` (Nike ad gets millions of clicks) | `ad_id + user_region` | Distributes hot ads across partitions |
| E-commerce orders | `store_id` (Amazon store gets 90% of orders) | `order_id` | High cardinality, even distribution |
| Chat messages | `chat_room_id` (viral room gets all traffic) | `chat_room_id` (acceptable if rooms are roughly equal) | Depends on distribution |
| IoT sensor data | `sensor_type` (only 3 types) | `sensor_id` | Thousands of sensors = even spread |
| World Cup events | No key (loses ordering!) | `match_id` | All events for one match stay ordered |

---

## Replication & Fault Tolerance

```mermaid
graph LR
    subgraph "Replication Factor = 3"
        subgraph "Broker 1"
            L["Partition 0<br/>LEADER<br/>offset: 0,1,2,3,4"]
        end
        subgraph "Broker 2"
            F1["Partition 0<br/>FOLLOWER (ISR)<br/>offset: 0,1,2,3,4"]
        end
        subgraph "Broker 3"
            F2["Partition 0<br/>FOLLOWER (ISR)<br/>offset: 0,1,2,3"]
        end
    end

    Producer -->|writes to| L
    L -->|replicates| F1
    L -->|replicates| F2
    Consumer -->|reads from| L
```

### Leader-Follower Model

1. **All writes go to the leader** — The leader is the single source of truth for a partition.
2. **Followers passively replicate** — They pull data from the leader to stay in sync.
3. **ISR (In-Sync Replicas)** — Followers that are fully caught up. Only ISR members can become the new leader.
4. **If leader dies** — Controller promotes an ISR follower to leader. Minimal downtime.

### Producer Acknowledgment Levels (`acks`)

```mermaid
graph TD
    subgraph "acks=0 (Fire & Forget)"
        P0[Producer] -->|send| B0[Broker]
        P0 -.->|no wait| P0
    end

    subgraph "acks=1 (Leader Only)"
        P1[Producer] -->|send| B1[Leader]
        B1 -->|ack| P1
    end

    subgraph "acks=all (All ISR)"
        P2[Producer] -->|send| B2[Leader]
        B2 -->|replicate| F2a[Follower 1]
        B2 -->|replicate| F2b[Follower 2]
        F2a -->|ack| B2
        F2b -->|ack| B2
        B2 -->|ack| P2
    end
```

| Setting | Durability | Latency | Use When |
|---------|-----------|---------|----------|
| `acks=0` | Lowest (may lose messages) | Lowest | Metrics/logs where loss is acceptable |
| `acks=1` | Medium (leader confirmed) | Medium | Balance of speed and safety |
| `acks=all` | Highest (all ISR confirmed) | Highest | Financial data, critical events |

### What Happens When a Broker Fails?

```mermaid
sequenceDiagram
    participant Controller
    participant Broker1 as Broker 1 (Leader)
    participant Broker2 as Broker 2 (Follower/ISR)
    participant Broker3 as Broker 3 (Follower/ISR)

    Note over Broker1: ❌ Broker 1 crashes!
    Controller->>Controller: Detect broker failure via heartbeat timeout
    Controller->>Broker2: Promote to Leader (was in ISR)
    Broker2->>Broker2: Now accepting reads/writes
    Note over Broker3: Continues replicating from new leader
    Note over Broker1: When recovered, rejoins as follower
```

---

## Consumer Groups & Offset Management

### How Consumer Groups Work

```mermaid
graph TB
    subgraph "Topic: orders (4 partitions)"
        P0[Partition 0]
        P1[Partition 1]
        P2[Partition 2]
        P3[Partition 3]
    end

    subgraph "Consumer Group: order-processing"
        C1[Consumer 1]
        C2[Consumer 2]
    end

    subgraph "Consumer Group: analytics"
        C3[Consumer 3]
    end

    P0 --> C1
    P1 --> C1
    P2 --> C2
    P3 --> C2

    P0 --> C3
    P1 --> C3
    P2 --> C3
    P3 --> C3
```

**Rules:**
- Each partition is assigned to **exactly one** consumer within a consumer group.
- If consumers > partitions → some consumers sit idle.
- If consumers < partitions → some consumers handle multiple partitions.
- Different consumer groups are **independent** — each gets ALL messages (pub/sub behavior).

### Offset Tracking

```
Partition 0:  [msg0] [msg1] [msg2] [msg3] [msg4] [msg5] [msg6] [msg7]
                                     ^                              ^
                              committed offset              log end offset
                              (consumer resumes here)       (latest message)

              ← already processed →  ← lag (unconsumed) →
```

**Offset commit strategies:**

| Strategy | Pros | Cons |
|----------|------|------|
| Auto-commit (periodic) | Simple, low overhead | May reprocess messages after crash |
| Sync commit (after each message) | Minimal reprocessing | High latency, slow throughput |
| Async commit (batch) | Good throughput | Small window of reprocessing |
| Manual store + auto-commit | Fine control + batched commits | More complex code |

### Rebalancing

When a consumer joins or leaves a group, Kafka **rebalances** partition assignments:

```mermaid
sequenceDiagram
    participant K as Kafka Coordinator
    participant C1 as Consumer 1 (P0, P1, P2)
    participant C2 as Consumer 2 (new)

    Note over C2: Consumer 2 joins group
    K->>C1: Revoke partitions P1, P2
    K->>C2: Assign partitions P1, P2
    Note over C1: Now handles only P0
    Note over C2: Starts from last committed offset for P1, P2
```

---

## Why Kafka is Fast

Kafka achieves extremely high throughput (millions of messages/sec per broker) through several design choices:

### 1. Sequential I/O (Append-Only Log)

```
Traditional DB:          Kafka:
Random writes            Sequential appends
  ┌───┐                    ┌───┬───┬───┬───┬───┬───┐
  │ x │ ← seek             │ 0 │ 1 │ 2 │ 3 │ 4 │ 5 │ ← always append to end
  ├───┤                    └───┴───┴───┴───┴───┴───┘
  │   │ ← seek
  ├───┤                  No disk seeks needed!
  │ x │                  Sequential I/O on modern disks: 600+ MB/s
  └───┘
```

Disk seeks are slow (~10ms). By only appending, Kafka avoids seeks entirely and leverages the OS page cache for reads.

### 2. Zero-Copy Transfer

```
Traditional path (4 copies):              Kafka's Zero-Copy (2 copies):
┌──────────┐                              ┌──────────┐
│   Disk   │ ─── read ──→ Kernel Buffer   │   Disk   │ ─── read ──→ Kernel Buffer
│          │              │               │          │              │
│          │     copy     ▼               │          │    sendfile()▼
│          │         App Buffer            │          │         (direct transfer)
│          │              │               │          │              │
│          │     copy     ▼               │          │              ▼
│          │         Kernel Socket Buf     │          │         Network Card (DMA)
│          │              │               └──────────┘
│          │     copy     ▼
│          │         Network Card
└──────────┘

4 copies, 2 context switches               2 copies, 0 context switches
```

Kafka uses the `sendfile()` system call to transfer data directly from the page cache to the network socket, bypassing user-space entirely. This eliminates redundant memory copies and CPU overhead.

### 3. Batching

Producers batch multiple messages into a single network request. Consumers receive batches of messages per poll. This amortizes network overhead across many messages.

### 4. Compression

Messages can be compressed (GZIP, Snappy, LZ4, Zstandard) at the batch level, reducing network bandwidth and disk storage.

### 5. Page Cache

Kafka delegates caching to the OS page cache rather than managing its own. Recently written messages are served from RAM without hitting disk.

---

## When to Use Kafka

### As a Message Queue

```mermaid
graph LR
    P[Video Upload Service] -->|"video_id=abc, s3://bucket/abc.mp4"| Q[Kafka Topic: transcode-jobs]
    Q --> W1[Transcode Worker 1]
    Q --> W2[Transcode Worker 2]
    Q --> W3[Transcode Worker 3]
```

**Use when:**
- Processing can be done **asynchronously** (video transcoding, email sending, image resizing)
- You need **ordering** of related messages (partition key guarantees this)
- You need to **decouple** producers and consumers for independent scaling
- You need to **absorb spikes** — Kafka buffers messages during traffic bursts

### As an Event Stream

```mermaid
graph LR
    P[Ad Click Events] -->|continuous flow| S[Kafka Topic: ad-clicks]
    S --> A[Analytics Aggregator<br/>Consumer Group A]
    S --> B[Fraud Detection<br/>Consumer Group B]
    S --> C[Real-time Dashboard<br/>Consumer Group C]
```

**Use when:**
- You need **real-time continuous processing** of incoming data
- **Multiple independent consumers** need to process the same data
- You need **replay capability** — go back in time and reprocess events
- Building **event-driven architectures** or event sourcing

### When NOT to Use Kafka

| Scenario | Better Alternative |
|----------|-------------------|
| Simple task queue with retries/DLQ built-in | AWS SQS |
| Request-reply (RPC) pattern | gRPC, REST |
| Storing large files (>1MB) | S3 + Kafka pointer |
| Simple pub/sub with small scale | Redis Pub/Sub |
| Need exactly-once with minimal config | Database + outbox pattern |

---

## Scalability & Hot Partitions

### Scaling Mental Model

```
Single Broker Capacity (rough estimates):
├── Storage: ~1 TB
├── Throughput: ~1M messages/second (small messages)
└── Network: depends on hardware

Need more? → Add brokers + increase partitions
```

### The Hot Partition Problem

```mermaid
graph TD
    subgraph "Hot Partition Problem"
        direction LR
        AE[Ad Click Events] --> P0["Partition 0 (Nike Ad)<br/>🔥🔥🔥 OVERLOADED"]
        AE --> P1["Partition 1<br/>normal load"]
        AE --> P2["Partition 2<br/>normal load"]
    end
```

**When one key has disproportionate traffic**, all its messages go to one partition, creating a bottleneck.

### Solutions to Hot Partitions

| Strategy | How it Works | Trade-off |
|----------|-------------|-----------|
| **No key** | Kafka distributes evenly (sticky partitioner) | Lose ordering guarantees |
| **Random salting** | Append random suffix to key: `nike-ad-{rand(0,10)}` | Complicates downstream aggregation |
| **Compound key** | Combine with another attribute: `nike-ad-us-west` | Better distribution if attributes vary |
| **Back pressure** | Slow down producer when partition lag is high | Adds latency to producers |
| **Pre-split** | Create more partitions for known hot topics | Over-provisioning cost |

### Scaling Checklist

1. ✅ Ensure enough **partitions** to utilize all brokers (can't parallelize beyond partition count)
2. ✅ Choose a **high-cardinality key** for even distribution
3. ✅ Match **consumer count** to partition count (more consumers than partitions = idle consumers)
4. ✅ Monitor **consumer lag** — if growing, add consumers or optimize processing
5. ✅ Keep messages **small** (<1MB) — store large payloads in S3, reference via pointer

---

## Handling Retries & Dead Letter Queues

### Producer Retries

```javascript
// KafkaJS producer with retries and idempotency
const producer = kafka.producer({
  retry: {
    retries: 5,               // Retry up to 5 times
    initialRetryTime: 100,    // Start with 100ms backoff
  },
  idempotent: true,           // Prevents duplicate messages on retry
});
```

**Idempotent producers** ensure that even if a retry happens (network timeout after broker received the message), the message is only written once.

### Consumer Retry Pattern (Kafka has no built-in retry)

```mermaid
graph LR
    MT[Main Topic] --> C[Consumer]
    C -->|"processing fails"| RT[Retry Topic<br/>(with delay)]
    RT --> RC[Retry Consumer]
    RC -->|"still fails after N retries"| DLQ[Dead Letter Queue]
    RC -->|"succeeds"| Done[✅ Processed]
    DLQ --> Manual[Manual Investigation]
```

**Pattern:**
1. Consumer reads from main topic
2. If processing fails → publish to retry topic (with retry count in headers)
3. Retry consumer picks up after a delay
4. If max retries exceeded → move to Dead Letter Queue (DLQ)
5. DLQ messages are investigated manually or by alerting systems

> **Tip:** If you need built-in retry + DLQ with minimal code, consider **AWS SQS** instead of Kafka.

---

## Retention Policies

Kafka is **not a permanent store** by default. Messages are retained based on configured policies:

| Setting | Default | Purpose |
|---------|---------|---------|
| `retention.ms` | 7 days (604800000 ms) | Time-based retention |
| `retention.bytes` | -1 (unlimited) | Size-based retention per partition |
| `cleanup.policy=delete` | Default | Delete old segments |
| `cleanup.policy=compact` | Optional | Keep only latest value per key |

### Log Compaction

```
Before compaction:           After compaction:
Key  Offset  Value          Key  Offset  Value
A    0       v1             A    2       v3    ← latest for A
B    1       v1             B    3       v2    ← latest for B
A    2       v3             C    4       v1    ← latest for C
B    3       v2
C    4       v1
A    5       (tombstone)    (A is deleted)
```

**Log compaction** keeps only the most recent value for each key. Useful for:
- Change Data Capture (CDC)
- Maintaining a "snapshot" of current state
- KTable in Kafka Streams

---

## Kafka vs Other Queues

| Feature | **Kafka** | **AWS SQS** | **RabbitMQ** |
|---------|-----------|-------------|--------------|
| **Model** | Distributed log (pull) | Message queue (pull) | Message broker (push) |
| **Ordering** | Per-partition guaranteed | FIFO queues only | Per-queue |
| **Replay** | ✅ Yes (offset reset) | ❌ No (deleted after processing) | ❌ No |
| **Throughput** | Very high (millions/sec) | Moderate | Moderate |
| **Retention** | Configurable (days/weeks) | 14 days max | Until consumed |
| **Built-in retry/DLQ** | ❌ No (build yourself) | ✅ Yes | ✅ Yes |
| **Multiple consumers** | ✅ Consumer groups | ❌ Single consumer per message | ✅ Exchanges/bindings |
| **Delivery** | At-least-once (default) | At-least-once | At-least-once |
| **Exactly-once** | ✅ (with transactions) | ❌ (FIFO dedup window) | ❌ |
| **Operational burden** | High (or use managed: MSK, Confluent) | None (fully managed) | Medium |
| **Best for** | High-throughput streaming, event sourcing | Simple async tasks, decoupling | Complex routing, RPC |

### Decision Flowchart

```mermaid
graph TD
    A[Need a message queue?] --> B{High throughput needed?<br/>Millions msg/sec?}
    B -->|Yes| C{Need replay / event sourcing?}
    B -->|No| D{Need built-in retry/DLQ?}
    C -->|Yes| E[✅ Kafka]
    C -->|No| F{Multiple consumer groups<br/>for same data?}
    F -->|Yes| E
    F -->|No| G{Complex routing needed?}
    G -->|Yes| H[✅ RabbitMQ]
    G -->|No| E
    D -->|Yes| I[✅ AWS SQS]
    D -->|No| J{Need ordering guarantees?}
    J -->|Yes| E
    J -->|No| I
```

---

## Quick Reference Cheat Sheet

### Producer Configuration (Important Settings)

```properties
# Durability
acks=all                          # Wait for all ISR replicas
retries=5                         # Auto-retry on failure
enable.idempotence=true           # Prevent duplicates on retry

# Performance
batch.size=16384                  # Batch size in bytes
linger.ms=5                       # Wait up to 5ms to fill batch
compression.type=lz4              # Compress batches

# Message size
max.request.size=1048576          # Max message size (1MB)
```

### Consumer Configuration (Important Settings)

```properties
# Consumer group
group.id=my-consumer-group
auto.offset.reset=earliest        # Start from beginning if no committed offset

# Offset management
enable.auto.commit=true           # Auto-commit offsets
auto.commit.interval.ms=5000     # Commit every 5 seconds

# Performance
fetch.min.bytes=1                 # Min data per fetch
fetch.max.wait.ms=500            # Max wait if min bytes not met
max.poll.records=500             # Max records per poll
```

### Common CLI Commands

```bash
# Create a topic
kafka-topics --create --topic my-topic --partitions 6 --replication-factor 3 \
  --bootstrap-server localhost:9092

# List topics
kafka-topics --list --bootstrap-server localhost:9092

# Describe a topic (see partitions, replicas, ISR)
kafka-topics --describe --topic my-topic --bootstrap-server localhost:9092

# Produce messages
kafka-console-producer --topic my-topic --bootstrap-server localhost:9092

# Consume messages (from beginning)
kafka-console-consumer --topic my-topic --from-beginning --bootstrap-server localhost:9092

# Check consumer group lag
kafka-consumer-groups --describe --group my-group --bootstrap-server localhost:9092
```

### Mental Model Summary

```
┌─────────────────────────────────────────────────────────────────────┐
│                        KAFKA IN ONE PICTURE                         │
│                                                                     │
│  Producers ──→ [Topic: "orders"]                                    │
│                  ├── Partition 0: [m0][m1][m2][m3]... → Consumer A1 │
│                  ├── Partition 1: [m0][m1][m2]...     → Consumer A2 │
│                  └── Partition 2: [m0][m1][m2][m3]... → Consumer A3 │
│                                                                     │
│                  Same topic, different consumer group:               │
│                  ├── Partition 0 ─────────────────────→ Consumer B1 │
│                  ├── Partition 1 ─────────────────────→ Consumer B1 │
│                  └── Partition 2 ─────────────────────→ Consumer B2 │
│                                                                     │
│  Key Guarantees:                                                    │
│  • Same key → same partition → ordered                              │
│  • Each partition → one consumer per group                          │
│  • Messages are immutable, append-only                              │
│  • Pull-based: consumers control their pace                         │
│  • Durable: replicated across brokers                               │
└─────────────────────────────────────────────────────────────────────┘
```

### Key Numbers to Remember

| Metric | Approximate Value |
|--------|------------------|
| Single broker throughput | ~1M messages/sec (small msgs) |
| Single broker storage | ~1 TB |
| Recommended message size | < 1 MB |
| Default retention | 7 days |
| Common replication factor | 3 |
| Typical partition count | 6-12 per topic (adjust to load) |

---

## Delivery Semantics Summary

| Semantic | How | Trade-off |
|----------|-----|-----------|
| **At-most-once** | Commit offset before processing | May lose messages |
| **At-least-once** (default) | Commit offset after processing | May duplicate messages |
| **Exactly-once** | Idempotent producer + transactions + consumer `read_committed` | Highest latency, complex config |

> **"Kafka is always available, sometimes consistent."** — It prioritizes availability. Consumer-side failures are far more common than Kafka cluster failures.

---

## Key Takeaways for System Design

1. **Start with the partition key** — This is your #1 design decision. It determines ordering and load distribution.
2. **Don't store blobs in Kafka** — Store large files in S3/GCS, put a reference in Kafka.
3. **Consumer lag is your health metric** — If lag grows, you need more consumers or faster processing.
4. **Kafka is not a database** — It's a durable transport layer. Don't query it like a DB.
5. **Multiple consumer groups = pub/sub** — Each group independently reads all messages.
6. **Replication factor of 3 + acks=all** — Standard durability configuration for production.
7. **Idempotent consumers** — Design consumers to handle duplicate messages gracefully.

---