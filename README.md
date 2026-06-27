# KafkaDemo — Consumer Groups with Multiple Instances

A .NET 10 demo illustrating Apache Kafka consumer groups with multiple instances, using .NET Aspire for orchestration and Docker Compose for infrastructure.

## What This Demo Shows

- **Partition assignment**: How Kafka distributes partitions across consumer instances within a group
- **Consumer group independence**: Two groups consuming the same topic independently (pub/sub pattern)
- **Rebalancing**: What happens when consumer instances join or leave a group
- **Partition key routing**: How messages with the same key always go to the same partition

## Architecture

```
docker-compose (infrastructure)        Aspire AppHost (.NET services)
+-------------+  +-------------+       +------------------+
| Kafka Broker|  |  Kafka UI   |       |    Producer      |
| :9092       |  |  :8080      |       | (API + Timer)    |
+------+------+  +------+------+       +--------+---------+
       |                 |                       |
       +---------+-------+            Publishes to "orders" topic
                 |                               |
                 v                               v
       +-------------------+          +-------------------+
       | Topic: "orders"   |          | 3 partitions      |
       | 3 partitions      |          +---+-------+---+---+
       +-------------------+              |       |   |
                                          v       v   v
                                  ConsumerGroupA (x2 replicas)
                                  group: "order-processing"
                                          +
                                  ConsumerGroupB (x2 replicas)
                                  group: "analytics"
```

## Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (for Kafka + Kafka UI)
- [.NET 10 SDK](https://dotnet.microsoft.com/download/dotnet/10.0)
- Visual Studio 2022 17.14+ or VS Code with C# Dev Kit

## Quick Start

### 1. Start Kafka Infrastructure

```bash
docker-compose up -d
```

This starts:
- **Kafka broker** on `localhost:9092`
- **Kafka UI** on `http://localhost:8080`

### 2. Run the .NET Services (Aspire)

```bash
dotnet run --project src/KafkaDemo.AppHost
```

Or press **F5** in Visual Studio with `KafkaDemo.AppHost` as the startup project.

This starts:
- 1x Producer (with HTTP API + background message generation)
- 2x ConsumerGroupA instances (order-processing)
- 2x ConsumerGroupB instances (analytics)

### 3. Observe

- **Aspire Dashboard**: Opens automatically — see distributed traces and structured logs
- **Kafka UI**: `http://localhost:8080` — browse topics, consumer groups, partition assignment
- **Producer API**: `POST http://localhost:5000/orders` — send an order on demand

## What to Look For

1. **Partition assignment in logs**: Each consumer instance logs which partition(s) it's handling
2. **Same message, two groups**: Both `order-processing` and `analytics` groups receive every message
3. **Even distribution**: With 3 partitions and 2 consumers per group, one consumer handles 2 partitions and the other handles 1
4. **Message ordering**: Messages with the same OrderId always arrive at the same consumer instance

## Project Structure

```
KafkaDemo.slnx
├── docker-compose.yml                    # Kafka + Kafka UI
├── src/
│   ├── KafkaDemo.AppHost/               # Aspire orchestrator
│   ├── KafkaDemo.ServiceDefaults/       # Shared OpenTelemetry, health, Kafka config
│   ├── KafkaDemo.Producer/              # Publishes orders (timer + HTTP API)
│   ├── KafkaDemo.ConsumerGroupA/        # Consumes orders (order-processing group)
│   └── KafkaDemo.ConsumerGroupB/        # Consumes orders (analytics group)
└── docs/
    └── kafka-deep-dive.md               # Kafka reference documentation
```

## Stopping

```bash
# Stop .NET services
Ctrl+C in the terminal (or stop debugging in VS)

# Stop Kafka infrastructure
docker-compose down
```

## Key Configuration

| Setting | Default | Description |
|---------|---------|-------------|
| `Kafka:BootstrapServers` | `localhost:9092` | Kafka broker address |
| `Kafka:Topic` | `orders` | Topic name |
| `Kafka:TopicPartitions` | `3` | Number of partitions (set on topic creation) |
