"""Dead letter queue for failed message handling using NATS JetStream.

Messages that fail processing after retries are routed to a dead letter
queue (DLQ) for inspection, replay, or purging. Essential for debugging
and recovering from persistent failures in agent communication.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone, timedelta
from typing import Any, Callable, Awaitable

from nats.aio.client import Client as NATSClient
from nats.js.api import (
    StreamConfig,
    RetentionPolicy,
    ConsumerConfig,
    DeliverPolicy,
    AckPolicy,
)


@dataclass
class DeadLetterEntry:
    """A message that has been routed to the dead letter queue."""

    original_subject: str
    original_data: dict[str, Any]
    error: str
    retry_count: int
    id: str = field(default_factory=lambda: str(uuid.uuid4()))
    failed_at: str = field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )

    def serialize(self) -> bytes:
        return json.dumps(asdict(self)).encode()

    @classmethod
    def deserialize(cls, data: bytes) -> DeadLetterEntry:
        d = json.loads(data.decode())
        return cls(**d)


class DeadLetterQueue:
    """Dead letter queue backed by a dedicated NATS JetStream stream.

    Failed messages are captured with their error context and original
    payload. They can be inspected for debugging, replayed through
    a handler (e.g., after fixing the bug), or purged when no longer needed.

    Usage:
        dlq = DeadLetterQueue(nc, org="myorg")
        await dlq.setup()

        # Route a failed message to the DLQ
        await dlq.on_failure(
            message={"task": "analyze", "data": "..."},
            error="Model timeout after 30s",
            retry_count=3,
            original_subject="myorg.tasks.analyze",
        )

        # Inspect what's in the DLQ
        entries = await dlq.inspect(limit=10)

        # Replay after fixing the handler
        await dlq.replay(fixed_handler)
    """

    def __init__(
        self,
        nc: NATSClient,
        org: str = "default",
        stream_name: str = "DLQ",
    ) -> None:
        self._nc = nc
        self._org = org
        self._stream_name = stream_name
        self._js = None

    @property
    def subject(self) -> str:
        return f"{self._org}.dlq.>"

    @property
    def _entry_subject(self) -> str:
        return f"{self._org}.dlq.entries"

    async def setup(self) -> None:
        """Initialize JetStream and create the DLQ stream."""
        self._js = self._nc.jetstream()
        await self._js.add_stream(
            StreamConfig(
                name=self._stream_name,
                subjects=[self.subject],
                retention=RetentionPolicy.LIMITS,
                max_age=86400 * 30,  # keep for 30 days
            )
        )

    async def on_failure(
        self,
        message: dict[str, Any],
        error: str,
        retry_count: int,
        original_subject: str = "unknown",
    ) -> DeadLetterEntry:
        """Route a failed message to the dead letter queue.

        Args:
            message: The original message data.
            error: Description of the error that caused the failure.
            retry_count: How many times delivery was attempted.
            original_subject: The NATS subject the message was originally published to.

        Returns:
            The DeadLetterEntry that was stored.
        """
        if self._js is None:
            raise RuntimeError("DeadLetterQueue not set up. Call setup() first.")

        entry = DeadLetterEntry(
            original_subject=original_subject,
            original_data=message,
            error=error,
            retry_count=retry_count,
        )
        await self._js.publish(self._entry_subject, entry.serialize())
        return entry

    async def inspect(self, limit: int = 20) -> list[DeadLetterEntry]:
        """View the contents of the dead letter queue.

        Creates an ephemeral consumer to read entries without consuming them.

        Args:
            limit: Maximum number of entries to return.

        Returns:
            List of DeadLetterEntry objects.
        """
        if self._js is None:
            raise RuntimeError("DeadLetterQueue not set up. Call setup() first.")

        consumer_name = f"dlq-inspect-{uuid.uuid4().hex[:8]}"
        sub = await self._js.pull_subscribe(
            self._entry_subject,
            durable=consumer_name,
            config=ConsumerConfig(
                durable_name=consumer_name,
                ack_policy=AckPolicy.NONE,
                deliver_policy=DeliverPolicy.ALL,
            ),
        )

        entries = []
        try:
            messages = await sub.fetch(batch=limit, timeout=2.0)
            for msg in messages:
                entries.append(DeadLetterEntry.deserialize(msg.data))
        except Exception:
            pass

        try:
            await self._js.delete_consumer(self._stream_name, consumer_name)
        except Exception:
            pass

        return entries

    async def replay(
        self,
        handler: Callable[[DeadLetterEntry], Awaitable[None]],
        batch_size: int = 50,
    ) -> tuple[int, int]:
        """Replay all DLQ entries through a handler.

        Each entry is passed to the handler. If the handler succeeds,
        the entry is acknowledged (removed from DLQ). If it fails again,
        the entry remains in the DLQ.

        Args:
            handler: Async function to process each dead letter entry.
            batch_size: Number of entries to fetch per batch.

        Returns:
            Tuple of (successes, failures).
        """
        if self._js is None:
            raise RuntimeError("DeadLetterQueue not set up. Call setup() first.")

        consumer_name = f"dlq-replay-{uuid.uuid4().hex[:8]}"
        sub = await self._js.pull_subscribe(
            self._entry_subject,
            durable=consumer_name,
            config=ConsumerConfig(
                durable_name=consumer_name,
                ack_policy=AckPolicy.EXPLICIT,
                deliver_policy=DeliverPolicy.ALL,
            ),
        )

        successes = 0
        failures = 0

        try:
            messages = await sub.fetch(batch=batch_size, timeout=5.0)
        except Exception:
            messages = []

        for msg in messages:
            entry = DeadLetterEntry.deserialize(msg.data)
            try:
                await handler(entry)
                await msg.ack()
                successes += 1
            except Exception:
                await msg.nak()
                failures += 1

        try:
            await self._js.delete_consumer(self._stream_name, consumer_name)
        except Exception:
            pass

        return successes, failures

    async def purge(self, older_than_hours: float = 24.0) -> int:
        """Remove old entries from the DLQ.

        Note: JetStream doesn't support selective purge by timestamp natively,
        so this purges the entire stream if older_than_hours covers the stream's
        max_age. For fine-grained purging, inspect and selectively ack entries.

        Args:
            older_than_hours: Purge entries older than this many hours.

        Returns:
            Approximate number of entries purged.
        """
        if self._js is None:
            raise RuntimeError("DeadLetterQueue not set up. Call setup() first.")

        # Get stream info to know how many messages exist
        try:
            info = await self._js.stream_info(self._stream_name)
            count = info.state.messages
        except Exception:
            count = 0

        # Read entries and ack those older than the threshold
        if count == 0:
            return 0

        cutoff = datetime.now(timezone.utc) - timedelta(hours=older_than_hours)
        consumer_name = f"dlq-purge-{uuid.uuid4().hex[:8]}"
        sub = await self._js.pull_subscribe(
            self._entry_subject,
            durable=consumer_name,
            config=ConsumerConfig(
                durable_name=consumer_name,
                ack_policy=AckPolicy.EXPLICIT,
                deliver_policy=DeliverPolicy.ALL,
            ),
        )

        purged = 0
        try:
            messages = await sub.fetch(batch=min(count, 1000), timeout=5.0)
            for msg in messages:
                entry = DeadLetterEntry.deserialize(msg.data)
                entry_time = datetime.fromisoformat(entry.failed_at)
                if entry_time < cutoff:
                    await msg.ack()
                    purged += 1
                else:
                    await msg.nak()
        except Exception:
            pass

        try:
            await self._js.delete_consumer(self._stream_name, consumer_name)
        except Exception:
            pass

        return purged
