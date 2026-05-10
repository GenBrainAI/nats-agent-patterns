"""Event-driven agents: monitor publishes events, responder reacts.

A "monitor" agent watches system metrics and publishes events when
thresholds are crossed. A "responder" agent subscribes to specific
event types and takes automated action.

Usage:
    # Start a NATS server first:
    #   nats-server --jetstream

    python examples/event_driven_agents.py
"""

import asyncio
import random
import sys
import os

import nats

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from patterns.pub_sub import EventBus, Event


async def run_event_driven():
    nc = await nats.connect("nats://localhost:4222")
    print("Connected to NATS")

    # --- Monitor agent: publishes system events ---
    monitor_bus = EventBus(
        nc, org="infra", source_agent="monitor", stream_name="SYS_EVENTS"
    )
    await monitor_bus.setup()

    # --- Responder agent: subscribes and reacts ---
    responder_bus = EventBus(
        nc, org="infra", source_agent="responder", stream_name="SYS_EVENTS"
    )

    actions_taken = []

    async def handle_alert(event: Event):
        """Respond to system alerts."""
        severity = event.data.get("severity", "info")
        metric = event.data.get("metric", "unknown")
        value = event.data.get("value", 0)

        if severity == "critical":
            action = f"SCALING UP service due to {metric}={value}"
        elif severity == "warning":
            action = f"Notifying on-call for {metric}={value}"
        else:
            action = f"Logging {metric}={value}"

        actions_taken.append(action)
        print(f"  [responder] {action}")

    async def handle_deployment(event: Event):
        """Respond to deployment events."""
        service = event.data.get("service", "unknown")
        version = event.data.get("version", "?")
        action = f"Running health check on {service} v{version}"
        actions_taken.append(action)
        print(f"  [responder] {action}")

    # Subscribe to different event types
    await responder_bus.subscribe_events(
        ["system.alert"],
        handler=handle_alert,
        durable_name="responder-alerts",
    )
    await responder_bus.subscribe_events(
        ["deployment.completed"],
        handler=handle_deployment,
        durable_name="responder-deploys",
    )
    print("Responder subscribed to system.alert and deployment.completed")

    # --- Monitor generates events ---
    print("\nMonitor generating events...")

    # CPU spike
    await monitor_bus.publish_event("system.alert", {
        "metric": "cpu_usage",
        "value": 95.2,
        "severity": "critical",
        "host": "worker-node-3",
    })
    print("  [monitor] published: CPU critical alert")

    # Memory warning
    await monitor_bus.publish_event("system.alert", {
        "metric": "memory_usage",
        "value": 82.1,
        "severity": "warning",
        "host": "api-node-1",
    })
    print("  [monitor] published: memory warning")

    # Deployment event
    await monitor_bus.publish_event("deployment.completed", {
        "service": "agent-api",
        "version": "2.4.1",
        "environment": "production",
    })
    print("  [monitor] published: deployment completed")

    # Normal metric (info level)
    await monitor_bus.publish_event("system.alert", {
        "metric": "disk_usage",
        "value": 45.0,
        "severity": "info",
        "host": "storage-1",
    })
    print("  [monitor] published: disk usage info")

    # Wait for all events to be processed
    await asyncio.sleep(2)

    print(f"\nResponder took {len(actions_taken)} actions total.")
    await nc.drain()


if __name__ == "__main__":
    asyncio.run(run_event_driven())
