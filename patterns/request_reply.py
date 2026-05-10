"""Agent-to-agent request/reply pattern using NATS.

Wraps NATS built-in request/reply with JSON serialization,
correlation IDs, and agent-aware addressing.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Awaitable

import nats
from nats.aio.client import Client as NATSClient
from nats.aio.msg import Msg


@dataclass
class AgentRequest:
    """A request from one agent to another."""

    from_agent: str
    payload: dict[str, Any]
    id: str = field(default_factory=lambda: str(uuid.uuid4()))
    timestamp: str = field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )

    def serialize(self) -> bytes:
        return json.dumps(asdict(self)).encode()

    @classmethod
    def deserialize(cls, data: bytes) -> AgentRequest:
        d = json.loads(data.decode())
        return cls(**d)


@dataclass
class AgentReply:
    """A reply from an agent back to the requester."""

    from_agent: str
    payload: dict[str, Any]
    id: str = field(default_factory=lambda: str(uuid.uuid4()))
    timestamp: str = field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )

    def serialize(self) -> bytes:
        return json.dumps(asdict(self)).encode()

    @classmethod
    def deserialize(cls, data: bytes) -> AgentReply:
        d = json.loads(data.decode())
        return cls(**d)


class RequestReplyClient:
    """Sends requests to agents and awaits replies.

    Usage:
        client = RequestReplyClient(nc, agent_id="manager")
        reply = await client.request("worker-1", {"action": "process", "data": ...})
    """

    def __init__(self, nc: NATSClient, agent_id: str, org: str = "default") -> None:
        self._nc = nc
        self._agent_id = agent_id
        self._org = org

    def _subject(self, target_agent: str) -> str:
        """Build the subject for a target agent's request inbox."""
        return f"{self._org}.agents.{target_agent}.requests"

    async def request(
        self,
        target_agent: str,
        payload: dict[str, Any],
        timeout: float = 5.0,
    ) -> AgentReply:
        """Send a request to another agent and await the reply.

        Args:
            target_agent: The agent ID to send the request to.
            payload: The request payload (must be JSON-serializable).
            timeout: How long to wait for a reply, in seconds.

        Returns:
            The AgentReply from the target agent.

        Raises:
            nats.errors.TimeoutError: If no reply within timeout.
        """
        req = AgentRequest(from_agent=self._agent_id, payload=payload)
        subject = self._subject(target_agent)
        response = await self._nc.request(subject, req.serialize(), timeout=timeout)
        return AgentReply.deserialize(response.data)


class RequestReplyServer:
    """Subscribes to a subject and processes incoming requests.

    Usage:
        server = RequestReplyServer(nc, agent_id="worker-1")

        async def handle(request: AgentRequest) -> dict:
            return {"result": "done", "processed_by": "worker-1"}

        sub = await server.serve(handle)
    """

    def __init__(self, nc: NATSClient, agent_id: str, org: str = "default") -> None:
        self._nc = nc
        self._agent_id = agent_id
        self._org = org
        self._sub = None

    @property
    def subject(self) -> str:
        return f"{self._org}.agents.{self._agent_id}.requests"

    async def serve(
        self,
        handler: Callable[[AgentRequest], Awaitable[dict[str, Any]]],
    ):
        """Start serving requests.

        The handler receives an AgentRequest and must return a dict
        that will become the reply payload.

        Args:
            handler: Async function that processes requests and returns a payload dict.

        Returns:
            The NATS subscription (can be used to unsubscribe).
        """

        async def _on_message(msg: Msg) -> None:
            request = AgentRequest.deserialize(msg.data)
            try:
                result = await handler(request)
                reply = AgentReply(from_agent=self._agent_id, payload=result)
                await msg.respond(reply.serialize())
            except Exception as exc:
                error_reply = AgentReply(
                    from_agent=self._agent_id,
                    payload={"error": str(exc), "request_id": request.id},
                )
                await msg.respond(error_reply.serialize())

        self._sub = await self._nc.subscribe(self.subject, cb=_on_message)
        return self._sub

    async def stop(self) -> None:
        """Stop serving requests."""
        if self._sub:
            await self._sub.unsubscribe()
            self._sub = None
