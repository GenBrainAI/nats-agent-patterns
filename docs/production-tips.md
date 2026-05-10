# Production Deployment Tips

Practical advice for running NATS JetStream in production with AI agent workloads. These recommendations come from operating [agent.ceo](https://agent.ceo), where NATS powers communication between production AI agent teams.

## NATS Cluster Sizing

### Development / Single Agent Team

- 1 NATS server, JetStream enabled
- Memory storage is fine for streams under 1GB
- Default configuration works out of the box

```bash
nats-server --jetstream
```

### Production / Multiple Agent Teams

- 3-node NATS cluster for high availability
- File-based JetStream storage for durability
- Dedicated storage volumes for JetStream data

```bash
nats-server --config nats-server.conf
```

```
# nats-server.conf
jetstream {
    store_dir: /data/jetstream
    max_mem: 1G
    max_file: 50G
}

cluster {
    name: agents-cluster
    listen: 0.0.0.0:6222
    routes: [
        nats://nats-1:6222
        nats://nats-2:6222
        nats://nats-3:6222
    ]
}
```

### Resource Guidelines

| Agents | Messages/sec | NATS Nodes | RAM per Node | Storage per Node |
|---|---|---|---|---|
| 1-10 | < 1,000 | 1 | 512MB | 5GB |
| 10-50 | 1,000-10,000 | 3 | 2GB | 50GB |
| 50-200 | 10,000-100,000 | 3-5 | 4GB | 100GB |
| 200+ | 100,000+ | 5+ | 8GB+ | 500GB+ |

## JetStream Storage

### Memory vs File

- **Memory storage**: fastest, but data lost on restart. Use for ephemeral event streams, short-lived task queues, and anything where replay is not important.
- **File storage**: persists across restarts. Use for agent inboxes, task queues with SLA requirements, and dead letter queues.

```python
# Memory storage -- fast, ephemeral
StreamConfig(name="EVENTS", storage=StorageType.MEMORY, ...)

# File storage -- durable, survives restarts
StreamConfig(name="INBOX", storage=StorageType.FILE, ...)
```

### Stream Limits

Set retention limits to prevent unbounded growth:

```python
StreamConfig(
    name="EVENTS",
    max_age=604800,       # 7 days in seconds
    max_bytes=1073741824, # 1GB
    max_msgs=1000000,     # 1M messages
    discard=DiscardPolicy.OLD,  # Drop oldest when full
)
```

### Replicas

For production durability, replicate streams across cluster nodes:

```python
StreamConfig(
    name="CRITICAL_INBOX",
    num_replicas=3,  # Survive loss of 1 node
)
```

## Subject Namespace Design

### Recommended Hierarchy

```
{org}.agents.{agent_id}.inbox         # Per-agent inbox
{org}.agents.{agent_id}.requests      # Request/reply endpoint
{org}.agents.{agent_id}.status        # Agent status/heartbeat
{org}.events.{domain}.{event_type}    # Domain events
{org}.tasks.{task_type}               # Task queues
{org}.dlq.{source_stream}             # Dead letter queues
{org}.system.{component}              # System-level messages
```

### Naming Conventions

- Use lowercase with dots as separators
- Agent IDs: lowercase alphanumeric with hyphens (`worker-1`, `cto`, `devops`)
- Event types: domain-scoped with dots (`deployment.started`, `task.completed`)
- Keep subjects readable -- someone debugging should understand the message flow from subjects alone

### Wildcard Subscriptions

- `org.events.>` -- subscribe to all events (monitoring, logging)
- `org.agents.*.inbox` -- subscribe to all inboxes (audit, compliance)
- `org.tasks.*` -- subscribe to all task types (global worker)

## Authentication and TLS

### TLS

Always use TLS in production:

```
tls {
    cert_file: /etc/nats/server-cert.pem
    key_file: /etc/nats/server-key.pem
    ca_file: /etc/nats/ca.pem
}
```

```python
nc = await nats.connect(
    "tls://nats.example.com:4222",
    tls=ssl_context,
)
```

### Authentication

Use NKeys or JWT-based auth for agents:

```python
# NKey authentication
nc = await nats.connect(
    "nats://nats.example.com:4222",
    nkeys_seed="./agent.nk",
)
```

### Authorization

Use NATS accounts to isolate agent organizations:

```
accounts {
    ORGX {
        users: [{user: agent-cto, password: "..."}]
        jetstream: enabled
    }
    ORGY {
        users: [{user: agent-worker, password: "..."}]
        jetstream: enabled
    }
}
```

Restrict publish/subscribe permissions per agent:

```
authorization {
    users: [
        {
            user: worker-1
            permissions: {
                publish: ["myorg.agents.worker-1.>", "myorg.tasks.>"]
                subscribe: ["myorg.agents.worker-1.>", "myorg.events.>"]
            }
        }
    ]
}
```

## Monitoring

### NATS Prometheus Exporter

NATS has a built-in HTTP monitoring endpoint and a Prometheus exporter:

```bash
# Enable monitoring endpoint
nats-server --jetstream --http_port 8222

# Scrape metrics
curl http://localhost:8222/varz    # Server stats
curl http://localhost:8222/jsz     # JetStream stats
curl http://localhost:8222/connz   # Connection stats
```

Use the [nats-exporter](https://github.com/nats-io/prometheus-nats-exporter) for Prometheus/Grafana:

```bash
prometheus-nats-exporter -varz -jsz -connz http://localhost:8222
```

### Key Metrics to Watch

| Metric | What It Tells You | Alert Threshold |
|---|---|---|
| `jetstream_consumer_num_pending` | Messages waiting to be consumed | > 1000 for inbox streams |
| `jetstream_consumer_num_ack_pending` | Messages delivered but not yet acknowledged | > 100 |
| `jetstream_stream_bytes` | Storage usage per stream | > 80% of max_bytes |
| `nats_server_connections` | Active agent connections | Sudden drops = agent crashes |
| `nats_server_slow_consumers` | Subscribers falling behind | Any non-zero value |

### Application-Level Monitoring

Use the SLA Tracking pattern to monitor agent-to-agent latency:

```python
tracker = SLATracker()
# Wrap every outbound request
tracker.track_request(request.id, deadline_seconds=30.0)
# In the reply handler
tracker.record_completion(request.id)
# Periodically export metrics
metrics = tracker.get_metrics()
```

## Connection Management

### Reconnection

Configure automatic reconnection for agent resilience:

```python
async def disconnected_cb():
    print("Agent disconnected from NATS")

async def reconnected_cb():
    print("Agent reconnected to NATS")

nc = await nats.connect(
    servers=["nats://nats-1:4222", "nats://nats-2:4222", "nats://nats-3:4222"],
    reconnected_cb=reconnected_cb,
    disconnected_cb=disconnected_cb,
    max_reconnect_attempts=-1,  # Reconnect forever
    reconnect_time_wait=2,      # Wait 2s between attempts
)
```

### Graceful Shutdown

Always drain connections when an agent shuts down:

```python
# Drain ensures in-flight messages are processed before closing
await nc.drain()
```

## Production Checklist

- [ ] NATS cluster with 3+ nodes
- [ ] TLS enabled for all connections
- [ ] Authentication configured per agent
- [ ] JetStream file storage on dedicated volumes
- [ ] Stream retention limits configured
- [ ] Monitoring with Prometheus + Grafana
- [ ] Reconnection logic in agent clients
- [ ] Dead letter queues for critical streams
- [ ] SLA tracking for agent-to-agent calls
- [ ] Graceful shutdown with drain

---

For a production-ready implementation of all these patterns, see [agent.ceo](https://agent.ceo) -- where AI agent teams collaborate at scale using NATS JetStream.
