# Patterns Guide

This guide explains when to use each messaging pattern and how they compose for real AI agent systems.

## Pattern Overview

| Pattern | Use Case | Durability | Latency |
|---|---|---|---|
| **Request/Reply** | Agent-to-agent synchronous calls | No (ephemeral) | Lowest |
| **Task Queue** | Async work distribution with load balancing | Yes (JetStream) | Medium |
| **Pub/Sub (EventBus)** | Event broadcasting, decoupled reactions | Yes (JetStream) | Low |
| **Inbox** | Guaranteed per-agent message delivery | Yes (JetStream) | Low |
| **SLA Tracking** | Monitor response time compliance | In-memory | N/A |
| **Dead Letter Queue** | Handle persistent processing failures | Yes (JetStream) | N/A |

## Decision Flowchart

```mermaid
flowchart TD
    A[Agent needs to communicate] --> B{Need a response?}
    B -->|Yes, immediately| C{Can caller wait?}
    B -->|No, fire-and-forget| D{Who receives?}

    C -->|Yes, sync| E[Request/Reply]
    C -->|No, async| F[Task Queue + callback]

    D -->|One specific agent| G[Inbox]
    D -->|Multiple agents| H{Need durability?}

    H -->|Yes| I[EventBus with JetStream]
    H -->|No| J[Core NATS pub/sub]

    E --> K{Need retry?}
    K -->|Yes| L[Add SLA Tracking + DLQ]
    K -->|No| M[Done]

    F --> L
    G --> L
    I --> L
```

## Patterns in Detail

### Request/Reply

**When to use**: One agent needs an answer from another agent right now.

**Examples**:
- Manager asks worker: "What's your current status?"
- Agent asks tool-runner: "Execute this code and return the result"
- Coordinator asks planner: "Break this task into subtasks"

**Characteristics**:
- Synchronous (caller blocks until reply or timeout)
- No persistence -- if the target agent is down, the request fails
- Built on NATS native request/reply (uses inbox subjects internally)
- Best for low-latency, real-time coordination

```python
client = RequestReplyClient(nc, agent_id="manager")
reply = await client.request("worker-1", {"action": "status"}, timeout=5.0)
print(reply.payload)  # {"status": "idle", "tasks_completed": 42}
```

### Task Queue

**When to use**: Work needs to be distributed across multiple workers with guaranteed processing.

**Examples**:
- Distribute code review tasks across available reviewers
- Queue API requests for rate-limited services
- Fan out document analysis across worker agents

**Characteristics**:
- Asynchronous (producer and consumer are decoupled)
- Durable (JetStream stores tasks until acknowledged)
- Load-balanced (multiple workers share a queue)
- Automatic retry with exponential backoff (up to 3 retries)
- Pull-based consumers (workers fetch when ready)

```python
queue = TaskQueue(nc, stream_name="CODE_REVIEWS")
await queue.setup()
await queue.enqueue(Task(type="review", payload={"pr": 42}))

worker = await queue.worker(handler, durable_name="reviewer-1")
await worker.process_batch()
```

### Pub/Sub (EventBus)

**When to use**: Multiple agents need to react to events without tight coupling.

**Examples**:
- Deployment completed -- notify monitoring, logging, and alerting agents
- Task finished -- update dashboard, trigger dependent tasks
- System alert -- multiple responders react independently

**Characteristics**:
- One-to-many (one publisher, multiple subscribers)
- Durable with JetStream (subscribers can catch up on missed events)
- Subject-based filtering (subscribe to `deployment.*` or `system.alert`)
- Decoupled (publisher doesn't know who subscribes)

```python
bus = EventBus(nc, org="myorg", source_agent="deployer")
await bus.setup()
await bus.publish_event("deployment.completed", {"service": "api", "version": "2.1"})
```

### Inbox

**When to use**: Reliable delivery of messages to a specific agent that might be offline.

**Examples**:
- CEO assigns a task to the CTO agent
- System sends a notification to a specific agent
- Inter-agent messages that must survive restarts

**Characteristics**:
- Point-to-point (one sender to one specific receiver)
- Durable (messages persist in JetStream until acknowledged)
- Per-agent stream (each agent has its own inbox)
- Supports peek (read without consuming)
- Priority levels (normal, high, urgent)

```python
inbox = AgentInbox(nc, agent_id="cto", org="myorg")
await inbox.setup()
await inbox.send("cto", subject="New directive", body={"task": "review architecture"})
messages = await inbox.peek(limit=5)
```

### SLA Tracking

**When to use**: You need to monitor whether agents respond within acceptable timeframes.

**Examples**:
- Track request-to-reply latency across agent calls
- Alert when task processing exceeds deadline
- Report p50/p95/p99 delivery metrics

**Characteristics**:
- In-memory (no NATS dependency)
- Tracks individual request lifecycles
- Detects deadline violations in real time
- Computes percentile metrics over completion history
- Configurable history limit and cleanup

```python
tracker = SLATracker()
tracker.track_request("req-123", deadline_seconds=30.0)
# ... later ...
tracker.record_completion("req-123")
violations = tracker.check_violations()
metrics = tracker.get_metrics()
```

### Dead Letter Queue

**When to use**: Messages that fail processing need to be captured for debugging and replay.

**Examples**:
- Task handler crashes on malformed input
- External API call fails permanently
- Agent can't process a message type it doesn't understand

**Characteristics**:
- Durable (separate JetStream stream)
- Stores original message + error context
- Supports inspection (view contents without consuming)
- Replay capability (re-process after fixing the bug)
- Configurable purge (clean old entries)

```python
dlq = DeadLetterQueue(nc, org="myorg")
await dlq.setup()
await dlq.on_failure(message=original_data, error="Parse error", retry_count=3)
entries = await dlq.inspect(limit=10)
successes, failures = await dlq.replay(fixed_handler)
```

## Composing Patterns

Real agent systems combine multiple patterns. Here are common compositions:

### Task Queue + Request/Reply + DLQ

A manager enqueues tasks. Workers process them and reply with results. Failed tasks go to DLQ.

### EventBus + Inbox

Events trigger actions, but some actions require guaranteed delivery to specific agents. The event handler uses Inbox to send follow-up messages.

### SLA Tracking + Any Pattern

Wrap any request/task/message with SLA tracking to monitor system health.

```python
tracker.track_request(task.id, deadline_seconds=60.0)
await queue.enqueue(task)
# In worker:
await handler(task)
tracker.record_completion(task.id)
```

## Subject Namespace Design

A well-designed subject namespace makes the system easy to understand and debug:

```
{org}.agents.{agent_id}.inbox       # Agent inbox
{org}.agents.{agent_id}.requests    # Request/reply endpoint
{org}.events.{event_type}           # Event broadcasting
{org}.tasks.{task_type}             # Task queue
{org}.dlq.entries                   # Dead letter queue
```

Use dots for hierarchy and wildcards for flexible subscriptions:
- `myorg.events.>` -- all events
- `myorg.agents.*.inbox` -- all agent inboxes
- `myorg.tasks.*` -- all task types
