"""Tests for the agent inbox pattern."""

import json
import pytest
from unittest.mock import AsyncMock, MagicMock

from patterns.inbox import AgentInbox, InboxMessage


class TestInboxMessage:
    def test_serialize_deserialize(self):
        msg = InboxMessage(
            from_agent="manager",
            to_agent="worker-1",
            subject="New task",
            body={"task": "review PR #42"},
            priority=1,
        )
        data = msg.serialize()
        restored = InboxMessage.deserialize(data)

        assert restored.from_agent == "manager"
        assert restored.to_agent == "worker-1"
        assert restored.subject == "New task"
        assert restored.body == {"task": "review PR #42"}
        assert restored.priority == 1

    def test_default_priority(self):
        msg = InboxMessage(
            from_agent="a", to_agent="b", subject="test", body={}
        )
        assert msg.priority == 0

    def test_auto_id(self):
        m1 = InboxMessage(from_agent="a", to_agent="b", subject="", body={})
        m2 = InboxMessage(from_agent="a", to_agent="b", subject="", body={})
        assert m1.id != m2.id


class TestAgentInbox:
    @pytest.mark.asyncio
    async def test_setup_creates_stream(self):
        nc = AsyncMock()
        js = AsyncMock()
        nc.jetstream = MagicMock(return_value=js)

        inbox = AgentInbox(nc, agent_id="worker-1", org="testorg")
        await inbox.setup()

        js.add_stream.assert_called_once()
        config = js.add_stream.call_args[0][0]
        assert "INBOX_WORKER_1" in config.name
        assert "testorg.agents.worker-1.inbox" in config.subjects

    @pytest.mark.asyncio
    async def test_subject_property(self):
        nc = AsyncMock()
        inbox = AgentInbox(nc, agent_id="agent-x", org="myorg")
        assert inbox.subject == "myorg.agents.agent-x.inbox"

    @pytest.mark.asyncio
    async def test_send_with_message_object(self):
        nc = AsyncMock()
        js = AsyncMock()
        nc.jetstream = MagicMock(return_value=js)

        inbox = AgentInbox(nc, agent_id="sender", org="org")
        await inbox.setup()

        msg = InboxMessage(
            from_agent="sender",
            to_agent="receiver",
            subject="Hello",
            body={"text": "Hi there"},
        )
        result = await inbox.send("receiver", message=msg)

        js.publish.assert_called_once()
        subject = js.publish.call_args[0][0]
        assert subject == "org.agents.receiver.inbox"
        assert result.from_agent == "sender"

    @pytest.mark.asyncio
    async def test_send_with_kwargs(self):
        nc = AsyncMock()
        js = AsyncMock()
        nc.jetstream = MagicMock(return_value=js)

        inbox = AgentInbox(nc, agent_id="manager", org="org")
        await inbox.setup()

        result = await inbox.send(
            "worker-1",
            subject="Task assignment",
            body={"task": "review"},
            priority=2,
        )

        assert result.from_agent == "manager"
        assert result.to_agent == "worker-1"
        assert result.subject == "Task assignment"
        assert result.priority == 2

        published = json.loads(js.publish.call_args[0][1].decode())
        assert published["priority"] == 2

    @pytest.mark.asyncio
    async def test_send_without_setup_raises(self):
        nc = AsyncMock()
        inbox = AgentInbox(nc, agent_id="a", org="org")

        with pytest.raises(RuntimeError, match="not set up"):
            await inbox.send("b", subject="test", body={})

    @pytest.mark.asyncio
    async def test_receive_processes_messages(self):
        nc = AsyncMock()
        js = AsyncMock()
        nc.jetstream = MagicMock(return_value=js)

        msg = InboxMessage(
            from_agent="sender",
            to_agent="receiver",
            subject="Test",
            body={"data": "hello"},
        )
        mock_nats_msg = AsyncMock()
        mock_nats_msg.data = msg.serialize()

        mock_sub = AsyncMock()
        mock_sub.fetch = AsyncMock(return_value=[mock_nats_msg])
        js.pull_subscribe = AsyncMock(return_value=mock_sub)

        inbox = AgentInbox(nc, agent_id="receiver", org="org")
        await inbox.setup()

        handler = AsyncMock()
        processed = await inbox.receive(handler=handler, batch_size=5)

        assert processed == 1
        handler.assert_called_once()
        received = handler.call_args[0][0]
        assert received.from_agent == "sender"
        assert received.body == {"data": "hello"}
        mock_nats_msg.ack.assert_called_once()

    @pytest.mark.asyncio
    async def test_receive_naks_on_handler_error(self):
        nc = AsyncMock()
        js = AsyncMock()
        nc.jetstream = MagicMock(return_value=js)

        msg = InboxMessage(from_agent="a", to_agent="b", subject="", body={})
        mock_nats_msg = AsyncMock()
        mock_nats_msg.data = msg.serialize()

        mock_sub = AsyncMock()
        mock_sub.fetch = AsyncMock(return_value=[mock_nats_msg])
        js.pull_subscribe = AsyncMock(return_value=mock_sub)

        inbox = AgentInbox(nc, agent_id="b", org="org")
        await inbox.setup()

        handler = AsyncMock(side_effect=ValueError("oops"))
        processed = await inbox.receive(handler=handler)

        assert processed == 0
        mock_nats_msg.nak.assert_called_once()

    @pytest.mark.asyncio
    async def test_receive_returns_zero_on_empty(self):
        nc = AsyncMock()
        js = AsyncMock()
        nc.jetstream = MagicMock(return_value=js)

        mock_sub = AsyncMock()
        mock_sub.fetch = AsyncMock(side_effect=TimeoutError("no messages"))
        js.pull_subscribe = AsyncMock(return_value=mock_sub)

        inbox = AgentInbox(nc, agent_id="lonely", org="org")
        await inbox.setup()

        processed = await inbox.receive(handler=AsyncMock())
        assert processed == 0

    @pytest.mark.asyncio
    async def test_peek_returns_messages_without_consuming(self):
        nc = AsyncMock()
        js = AsyncMock()
        nc.jetstream = MagicMock(return_value=js)

        msg1 = InboxMessage(from_agent="a", to_agent="b", subject="1", body={"n": 1})
        msg2 = InboxMessage(from_agent="c", to_agent="b", subject="2", body={"n": 2})

        mock_msg1 = MagicMock()
        mock_msg1.data = msg1.serialize()
        mock_msg2 = MagicMock()
        mock_msg2.data = msg2.serialize()

        mock_sub = AsyncMock()
        mock_sub.fetch = AsyncMock(return_value=[mock_msg1, mock_msg2])
        js.pull_subscribe = AsyncMock(return_value=mock_sub)
        js.delete_consumer = AsyncMock()

        inbox = AgentInbox(nc, agent_id="b", org="org")
        await inbox.setup()

        messages = await inbox.peek(limit=10)

        assert len(messages) == 2
        assert messages[0].subject == "1"
        assert messages[1].subject == "2"
        # Peek uses AckPolicy.NONE, so no ack/nak calls
        js.delete_consumer.assert_called_once()

    @pytest.mark.asyncio
    async def test_peek_without_setup_raises(self):
        nc = AsyncMock()
        inbox = AgentInbox(nc, agent_id="a", org="org")

        with pytest.raises(RuntimeError, match="not set up"):
            await inbox.peek()
