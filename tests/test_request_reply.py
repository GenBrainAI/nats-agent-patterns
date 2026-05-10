"""Tests for the request/reply pattern."""

import asyncio
import json
import pytest
from unittest.mock import AsyncMock, MagicMock, patch
from dataclasses import asdict

from patterns.request_reply import (
    AgentRequest,
    AgentReply,
    RequestReplyClient,
    RequestReplyServer,
)


class TestAgentRequest:
    def test_serialize_deserialize(self):
        req = AgentRequest(
            from_agent="agent-a",
            payload={"action": "process", "value": 42},
        )
        data = req.serialize()
        restored = AgentRequest.deserialize(data)

        assert restored.from_agent == "agent-a"
        assert restored.payload == {"action": "process", "value": 42}
        assert restored.id == req.id
        assert restored.timestamp == req.timestamp

    def test_auto_id_generation(self):
        r1 = AgentRequest(from_agent="a", payload={})
        r2 = AgentRequest(from_agent="a", payload={})
        assert r1.id != r2.id

    def test_serialize_is_valid_json(self):
        req = AgentRequest(from_agent="test", payload={"key": "value"})
        parsed = json.loads(req.serialize().decode())
        assert parsed["from_agent"] == "test"
        assert parsed["payload"]["key"] == "value"


class TestAgentReply:
    def test_serialize_deserialize(self):
        reply = AgentReply(
            from_agent="agent-b",
            payload={"result": "done"},
        )
        data = reply.serialize()
        restored = AgentReply.deserialize(data)

        assert restored.from_agent == "agent-b"
        assert restored.payload == {"result": "done"}


class TestRequestReplyClient:
    @pytest.mark.asyncio
    async def test_request_sends_to_correct_subject(self):
        nc = AsyncMock()
        reply_data = AgentReply(
            from_agent="worker-1",
            payload={"result": "ok"},
        )
        mock_response = MagicMock()
        mock_response.data = reply_data.serialize()
        nc.request = AsyncMock(return_value=mock_response)

        client = RequestReplyClient(nc, agent_id="manager", org="testorg")
        result = await client.request("worker-1", {"action": "do_thing"})

        nc.request.assert_called_once()
        call_args = nc.request.call_args
        assert call_args[0][0] == "testorg.agents.worker-1.requests"
        assert result.from_agent == "worker-1"
        assert result.payload == {"result": "ok"}

    @pytest.mark.asyncio
    async def test_request_uses_custom_timeout(self):
        nc = AsyncMock()
        reply_data = AgentReply(from_agent="w", payload={})
        mock_response = MagicMock()
        mock_response.data = reply_data.serialize()
        nc.request = AsyncMock(return_value=mock_response)

        client = RequestReplyClient(nc, agent_id="m", org="org")
        await client.request("w", {}, timeout=10.0)

        call_args = nc.request.call_args
        assert call_args[1].get("timeout", call_args[0][2] if len(call_args[0]) > 2 else None) == 10.0

    @pytest.mark.asyncio
    async def test_request_serializes_payload(self):
        nc = AsyncMock()
        reply_data = AgentReply(from_agent="w", payload={})
        mock_response = MagicMock()
        mock_response.data = reply_data.serialize()
        nc.request = AsyncMock(return_value=mock_response)

        client = RequestReplyClient(nc, agent_id="sender", org="org")
        await client.request("target", {"complex": {"nested": True}})

        sent_data = nc.request.call_args[0][1]
        parsed = json.loads(sent_data.decode())
        assert parsed["from_agent"] == "sender"
        assert parsed["payload"]["complex"]["nested"] is True


class TestRequestReplyServer:
    @pytest.mark.asyncio
    async def test_serve_subscribes_to_correct_subject(self):
        nc = AsyncMock()
        nc.subscribe = AsyncMock(return_value=MagicMock())

        server = RequestReplyServer(nc, agent_id="worker-1", org="testorg")
        handler = AsyncMock(return_value={"result": "ok"})
        await server.serve(handler)

        nc.subscribe.assert_called_once()
        call_args = nc.subscribe.call_args
        assert call_args[0][0] == "testorg.agents.worker-1.requests"

    @pytest.mark.asyncio
    async def test_serve_processes_request_and_replies(self):
        nc = AsyncMock()
        captured_cb = None

        async def mock_subscribe(subject, cb=None):
            nonlocal captured_cb
            captured_cb = cb
            return MagicMock()

        nc.subscribe = mock_subscribe

        server = RequestReplyServer(nc, agent_id="worker-1", org="org")

        async def handler(request: AgentRequest):
            return {"processed": request.payload["data"]}

        await server.serve(handler)

        # Simulate incoming message
        request = AgentRequest(from_agent="manager", payload={"data": "test123"})
        mock_msg = AsyncMock()
        mock_msg.data = request.serialize()
        mock_msg.respond = AsyncMock()

        await captured_cb(mock_msg)

        mock_msg.respond.assert_called_once()
        reply_data = json.loads(mock_msg.respond.call_args[0][0].decode())
        assert reply_data["from_agent"] == "worker-1"
        assert reply_data["payload"]["processed"] == "test123"

    @pytest.mark.asyncio
    async def test_serve_handles_handler_error(self):
        nc = AsyncMock()
        captured_cb = None

        async def mock_subscribe(subject, cb=None):
            nonlocal captured_cb
            captured_cb = cb
            return MagicMock()

        nc.subscribe = mock_subscribe

        server = RequestReplyServer(nc, agent_id="worker", org="org")

        async def bad_handler(request: AgentRequest):
            raise ValueError("something went wrong")

        await server.serve(bad_handler)

        request = AgentRequest(from_agent="sender", payload={})
        mock_msg = AsyncMock()
        mock_msg.data = request.serialize()
        mock_msg.respond = AsyncMock()

        await captured_cb(mock_msg)

        reply_data = json.loads(mock_msg.respond.call_args[0][0].decode())
        assert "error" in reply_data["payload"]
        assert "something went wrong" in reply_data["payload"]["error"]

    @pytest.mark.asyncio
    async def test_stop_unsubscribes(self):
        nc = AsyncMock()
        mock_sub = AsyncMock()
        nc.subscribe = AsyncMock(return_value=mock_sub)

        server = RequestReplyServer(nc, agent_id="w", org="o")
        await server.serve(AsyncMock(return_value={}))
        await server.stop()

        mock_sub.unsubscribe.assert_called_once()
