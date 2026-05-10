"""Event broadcasting pattern for AI agents using NATS JetStream.

Publish events to topic-based subjects and subscribe with filtering.
Ideal for decoupled agent-to-agent communication where multiple
agents need to react to the same events.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Awaitable

from nats.aio.client import Client as NATSClient
from nats.js.api import StreamConfig, RetentionPolicy, ConsumerConfig, DeliverPolicy


@dataclass
class Event:
    """An event published on the event bus."""

    type: str
    source_agent: str
    data: dict[str, Any]
    id: str = field(default_factory=lambda: str(uuid.uuid4()))
    timestamp: str = field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )

    def serialize(self) -> bytes:
        return json.dumps(asdict(self)).encode()

    @classmethod
    def deserialize(cls, data: bytes) -> Event:
        d = json.loads(data.decode())
        return cls(**d)


class EventBus:
    """Publish/subscribe event bus backed by NATS JetStream.

    Events are published to subjects following the pattern:
        {org}.events.{event_type}

    Subscribers can listen to specific event types or use wildcards.

    Usage:
        bus = EventBus(nc, org="myorg", source_agent="monitor")
        await bus.setup()

        # Publish
        await bus.publish_event("deployment.started", {"service": "api"})

        # Subscribe
        await bus.subscribe_events(
            ["deployment.*"],
            handler=my_handler,
            durable_name="responder-1",
        )
    """

    def __init__(
        self,
        nc: NATSClient,
        org: str = "default",
        source_agent: str = "unknown",
        stream_name: str = "EVENTS",
    ) -> None:
        self._nc = nc
        self._org = org
        self._source_agent = source_agent
        self._stream_name = stream_name
        self._js = None

    def _subject(self, event_type: str) -> str:
        """Build the subject for an event type."""
        return f"{self._org}.events.{event_type}"

    async def setup(self) -> None:
        """Initialize JetStream and create the events stream."""
        self._js = self._nc.jetstream()
        await self._js.add_stream(
            StreamConfig(
                name=self._stream_name,
                subjects=[f"{self._org}.events.>"],
                retention=RetentionPolicy.LIMITS,
                max_age=86400 * 7,  # 7 days
            )
        )

    async def publish_event(
        self,
        event_type: str,
        data: dict[str, Any],
    ) -> Event:
        """Publish an event to the bus.

        Args:
            event_type: Dotted event type (e.g. "task.completed").
            data: Event payload (must be JSON-serializable).

        Returns:
            The published Event.
        """
        if self._js is None:
            raise RuntimeError("EventBus not set up. Call setup() first.")

        event = Event(
            type=event_type,
            source_agent=self._source_agent,
            data=data,
        )
        subject = self._subject(event_type)
        await self._js.publish(subject, event.serialize())
        return event

    async def subscribe_events(
        self,
        event_types: list[str],
        handler: Callable[[Event], Awaitable[None]],
        durable_name: str | None = None,
    ):
        """Subscribe to one or more event types.

        Args:
            event_types: List of event type patterns (supports NATS wildcards).
            handler: Async function called for each event.
            durable_name: Optional durable consumer name for persistent subscriptions.

        Returns:
            List of subscriptions (one per event type).
        """
        if self._js is None:
            raise RuntimeError("EventBus not set up. Call setup() first.")

        subscriptions = []
        for event_type in event_types:
            subject = self._subject(event_type)

            async def _on_message(msg, _handler=handler):
                event = Event.deserialize(msg.data)
                try:
                    await _handler(event)
                    await msg.ack()
                except Exception:
                    await msg.nak()

            config = ConsumerConfig(
                deliver_policy=DeliverPolicy.NEW,
            )
            if durable_name:
                type_suffix = event_type.replace(".", "_").replace("*", "all")
                config.durable_name = f"{durable_name}-{type_suffix}"

            sub = await self._js.subscribe(
                subject,
                cb=_on_message,
                config=config,
            )
            subscriptions.append(sub)

        return subscriptions

    async def subscribe_all(
        self,
        handler: Callable[[Event], Awaitable[None]],
        durable_name: str | None = None,
    ):
        """Subscribe to all events on the bus.

        Args:
            handler: Async function called for each event.
            durable_name: Optional durable consumer name.

        Returns:
            The subscription.
        """
        return await self.subscribe_events([">"], handler, durable_name)
