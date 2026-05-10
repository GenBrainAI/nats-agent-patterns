# Why NATS for AI Agents?

When building systems where multiple AI agents communicate, delegate tasks, and react to events, you need a messaging backbone that is fast, simple, and reliable. Here's why we chose NATS -- and why [agent.ceo](https://agent.ceo) uses NATS JetStream as its production messaging layer.

## The Problem

AI agent systems have unique messaging requirements:

- **Many-to-many communication**: agents talk to each other, not just to a central server
- **Mixed patterns**: sometimes you need request/reply, sometimes broadcast, sometimes durable queues
- **Low latency**: agents waiting on each other compounds delays
- **Lightweight clients**: agents already use significant resources for inference; the messaging layer should be negligible
- **Durability when needed**: some messages (task assignments, inbox messages) must survive restarts; others (heartbeats) can be ephemeral

## Why NATS Wins

### Simplicity

NATS is a single binary with zero mandatory configuration. Start it, connect, publish, subscribe. No ZooKeeper, no schema registry, no partition management.

```bash
# That's it. You have a messaging server.
nats-server --jetstream
```

### JetStream for Durability

When you need guaranteed delivery, JetStream adds persistence on top of core NATS. You get streams, consumers, acknowledgments, and replay -- without changing your programming model.

### Subject-Based Routing Fits Agent Addressing

NATS subjects map naturally to agent communication:

```
myorg.agents.worker-1.inbox      # Direct message to worker-1
myorg.agents.*.inbox              # All agent inboxes
myorg.events.task.completed       # Event broadcast
myorg.tasks.analyze               # Task queue
```

No routing keys, no exchanges, no topics vs queues confusion. Subjects are just dot-separated strings with wildcard support.

### Request/Reply Built-In

NATS has native request/reply semantics. Send a request, get a response -- with automatic timeout handling. No need to set up reply queues or manage correlation IDs manually.

```python
response = await nc.request("agent.worker-1.requests", payload, timeout=5.0)
```

### Lightweight

The nats-py client is a single package with no binary dependencies. NATS server uses ~20MB of RAM for thousands of connections. Compare that to running a Kafka broker, which needs the JVM and GBs of heap.

### agent.ceo in Production

[agent.ceo](https://agent.ceo) uses NATS JetStream as its messaging backbone for exactly these reasons. Our AI agent teams -- CTO, DevOps, Fullstack, and more -- communicate through NATS for everything: task delegation, event broadcasting, inbox delivery, and SLA monitoring. The patterns in this repository are extracted directly from that production system.

## Comparison Table

| Feature | NATS + JetStream | Apache Kafka | RabbitMQ | Redis Pub/Sub |
|---|---|---|---|---|
| **Setup complexity** | Single binary, zero config | Multi-broker + ZooKeeper/KRaft | Erlang runtime, config files | Simple, but clustering is complex |
| **Persistence** | JetStream (opt-in per stream) | Always persistent | Queues are durable | No built-in persistence* |
| **Request/Reply** | Native | DIY with reply topics | RPC plugin or DIY | DIY |
| **Subject wildcards** | `*` and `>` built-in | No native wildcards | Routing keys with `*` and `#` | Pattern matching with `PSUBSCRIBE` |
| **Client overhead** | ~2MB, pure Python | Heavy client, JVM-optimized | Moderate (AMQP protocol) | Minimal |
| **Latency** | Sub-millisecond | Low-millisecond (batching) | Low-millisecond | Sub-millisecond |
| **Throughput** | Millions msg/sec | Millions msg/sec (optimized for this) | Hundreds of thousands msg/sec | Millions msg/sec |
| **Work queues** | JetStream pull consumers | Consumer groups | Competing consumers | Redis Streams (separate feature) |
| **Exactly-once** | At-least-once with dedup | Exactly-once (with overhead) | At-least-once | At-most-once (Pub/Sub) |
| **Best for agents** | All patterns in one system | High-throughput event logs | Complex routing rules | Simple caching + ephemeral pubsub |
| **Operational burden** | Very low | High | Moderate | Low |

*Redis Streams add persistence but are a separate API from Pub/Sub.

## When NATS Might Not Be the Right Choice

- **You need a distributed commit log**: Kafka is purpose-built for ordered, replayable event logs at massive scale.
- **You need complex routing rules**: RabbitMQ's exchange types (fanout, topic, headers, direct) offer more routing flexibility.
- **You're already deep in the Kafka ecosystem**: If you have Schema Registry, Kafka Connect, and ksqlDB running, adding NATS is unnecessary complexity.

## When NATS Is the Right Choice

- You want **one system** for request/reply, pub/sub, and durable queues
- You value **simplicity** in operations and client code
- You need **low latency** agent-to-agent communication
- You want **subject-based addressing** that maps to your agent topology
- You're building an **AI agent platform** where messaging is infrastructure, not the product

That's why we built [agent.ceo](https://agent.ceo) on NATS. These patterns are proof it works.
