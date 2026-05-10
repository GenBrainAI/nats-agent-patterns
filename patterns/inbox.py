"""Agent inbox pattern -- durable per-agent message queue using NATS JetStream.

Each agent gets its own durable stream that acts as a personal inbox.
Messages are delivered reliably and persist until the agent processes them.
Supports priority levels and peek (read-without-consume) operations.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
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
class InboxMessage:
    """A message in an agent's inbox."""

    from_agent: str
    to_agent: str
    subject: str
    body: dict[str, Any]
    id: str = field(default_factory=lambda: str(uuid.uuid4()))
    priority: int = 0  # 0=normal, 1=high, 2=urgent
    timestamp: str = field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )

    def serialize(self) -> bytes:
        return json.dumps(asdict(self)).encode()

    @classmethod
    def deserialize(cls, data: bytes) -> InboxMessage:
        d = json.loads(data.decode())
        return cls(**d)


class AgentInbox:
    """Durable inbox for a single agent, backed by NATS JetStream.

    Each agent gets a dedicated stream with the subject pattern:
        {org}.agents.{agent_id}.inbox

    Messages are consumed with explicit acknowledgment, ensuring
    reliable delivery even if the agent restarts.

    Usage:
        inbox = AgentInbox(nc, agent_id="worker-1", org="myorg")
        await inbox.setup()

        # Send a message to this agent
        await inbox.send(
            to_agent="worker-1",
            message=InboxMessage(
                from_agent="manager",
                to_agent="worker-1",
                subject="New assignment",
                body={"task": "review PR #42"},
            ),
        )

        # Process inbox
        await inbox.receive(handler=my_handler, batch_size=5)
    """

    def __init__(
        self,
        nc: NATSClient,
        agent_id: str,
        org: str = "default",
    ) -> None:
        self._nc = nc
        self._agent_id = agent_id
        self._org = org
        self._js = None
        self._stream_name = f"INBOX_{agent_id.replace('-', '_').upper()}"

    @property
    def subject(self) -> str:
        """The NATS subject for this agent's inbox."""
        return f"{self._org}.agents.{self._agent_id}.inbox"

    async def setup(self) -> None:
        """Initialize JetStream and create the inbox stream."""
        self._js = self._nc.jetstream()
        await self._js.add_stream(
            StreamConfig(
                name=self._stream_name,
                subjects=[self.subject],
                retention=RetentionPolicy.WORK_QUEUE,
                max_age=86400 * 30,  # 30 days
            )
        )

    async def send(
        self,
        to_agent: str,
        message: InboxMessage | None = None,
        *,
        subject: str = "",
        body: dict[str, Any] | None = None,
        priority: int = 0,
        from_agent: str | None = None,
    ) -> InboxMessage:
        """Deliver a message to an agent's inbox.

        Can either pass a fully constructed InboxMessage, or use keyword
        args for convenience.

        Args:
            to_agent: Target agent ID.
            message: A pre-built InboxMessage (optional).
            subject: Message subject (if not using message).
            body: Message body dict (if not using message).
            priority: 0=normal, 1=high, 2=urgent.
            from_agent: Sender ID (defaults to this inbox's agent).

        Returns:
            The sent InboxMessage.
        """
        if self._js is None:
            raise RuntimeError("AgentInbox not set up. Call setup() first.")

        if message is None:
            message = InboxMessage(
                from_agent=from_agent or self._agent_id,
                to_agent=to_agent,
                subject=subject,
                body=body or {},
                priority=priority,
            )

        inbox_subject = f"{self._org}.agents.{to_agent}.inbox"
        await self._js.publish(inbox_subject, message.serialize())
        return message

    async def receive(
        self,
        handler: Callable[[InboxMessage], Awaitable[None]],
        batch_size: int = 10,
        timeout: float = 5.0,
        durable_name: str | None = None,
    ) -> int:
        """Process messages from the inbox.

        Fetches a batch of messages and processes them one at a time.
        Each message is acknowledged after successful processing;
        failed messages are nak'd for redelivery.

        Args:
            handler: Async function that processes an InboxMessage.
            batch_size: Max messages to fetch per batch.
            timeout: Fetch timeout in seconds.
            durable_name: Durable consumer name (defaults to agent_id).

        Returns:
            Number of messages processed in this batch.
        """
        if self._js is None:
            raise RuntimeError("AgentInbox not set up. Call setup() first.")

        consumer_name = durable_name or f"{self._agent_id}-consumer"
        sub = await self._js.pull_subscribe(
            self.subject,
            durable=consumer_name,
            config=ConsumerConfig(
                durable_name=consumer_name,
                ack_policy=AckPolicy.EXPLICIT,
            ),
        )

        try:
            messages = await sub.fetch(batch=batch_size, timeout=timeout)
        except Exception:
            return 0

        processed = 0
        for msg in messages:
            inbox_msg = InboxMessage.deserialize(msg.data)
            try:
                await handler(inbox_msg)
                await msg.ack()
                processed += 1
            except Exception:
                await msg.nak()

        return processed

    async def peek(self, limit: int = 10) -> list[InboxMessage]:
        """Read inbox messages without consuming them.

        Creates an ephemeral consumer that reads messages from the
        beginning without acknowledging them, so they remain in the stream.

        Args:
            limit: Maximum number of messages to peek at.

        Returns:
            List of InboxMessage objects currently in the inbox.
        """
        if self._js is None:
            raise RuntimeError("AgentInbox not set up. Call setup() first.")

        peek_consumer = f"{self._agent_id}-peek-{uuid.uuid4().hex[:8]}"
        sub = await self._js.pull_subscribe(
            self.subject,
            durable=peek_consumer,
            config=ConsumerConfig(
                durable_name=peek_consumer,
                ack_policy=AckPolicy.NONE,
                deliver_policy=DeliverPolicy.ALL,
            ),
        )

        messages = []
        try:
            fetched = await sub.fetch(batch=limit, timeout=2.0)
            for msg in fetched:
                messages.append(InboxMessage.deserialize(msg.data))
        except Exception:
            pass

        # Clean up the ephemeral consumer
        try:
            await self._js.delete_consumer(self._stream_name, peek_consumer)
        except Exception:
            pass

        return messages
