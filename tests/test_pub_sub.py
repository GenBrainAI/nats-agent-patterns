"""Tests for the pub/sub event bus pattern."""

import json
import pytest
from unittest.mock import AsyncMock, MagicMock

from patterns.pub_sub import Event, EventBus


class TestEvent:
    def test_serialize_deserialize(self):
        event = Event(
            type="task.completed",
            source_agent="worker-1",
            data={"task_id": "abc", "result": "success"},
        )
        data = event.serialize()
        restored = Event.deserialize(data)

        assert restored.type == "task.completed"
        assert restored.source_agent == "worker-1"
        assert restored.data == {"task_id": "abc", "result": "success"}
        assert restored.id == event.id

    def test_auto_id(self):
        e1 = Event(type="a", source_agent="x", data={})
        e2 = Event(type="a", source_agent="x", data={})
        assert e1.id != e2.id

    def test_timestamp_set(self):
        event = Event(type="test", source_agent="a", data={})
        assert event.timestamp is not None
        assert len(event.timestamp) > 0


class TestEventBus:
    @pytest.mark.asyncio
    async def test_setup_creates_stream(self):
        nc = AsyncMock()
        js = AsyncMock()
        nc.jetstream = MagicMock(return_value=js)

        bus = EventBus(nc, org="testorg", source_agent="agent-1", stream_name="TEST_EVENTS")
        await bus.setup()

        js.add_stream.assert_called_once()
        config = js.add_stream.call_args[0][0]
        assert config.name == "TEST_EVENTS"
        assert "testorg.events.>" in config.subjects

    @pytest.mark.asyncio
    async def test_publish_event_to_correct_subject(self):
        nc = AsyncMock()
        js = AsyncMock()
        nc.jetstream = MagicMock(return_value=js)

        bus = EventBus(nc, org="myorg", source_agent="monitor")
        await bus.setup()

        event = await bus.publish_event("system.alert", {"level": "critical"})

        js.publish.assert_called_once()
        subject = js.publish.call_args[0][0]
        assert subject == "myorg.events.system.alert"

        # Check the published data
        published = json.loads(js.publish.call_args[0][1].decode())
        assert published["type"] == "system.alert"
        assert published["source_agent"] == "monitor"
        assert published["data"]["level"] == "critical"

    @pytest.mark.asyncio
    async def test_publish_returns_event(self):
        nc = AsyncMock()
        js = AsyncMock()
        nc.jetstream = MagicMock(return_value=js)

        bus = EventBus(nc, org="org", source_agent="a")
        await bus.setup()

        event = await bus.publish_event("test.event", {"key": "val"})

        assert isinstance(event, Event)
        assert event.type == "test.event"
        assert event.source_agent == "a"
        assert event.data == {"key": "val"}

    @pytest.mark.asyncio
    async def test_publish_without_setup_raises(self):
        nc = AsyncMock()
        bus = EventBus(nc, org="org", source_agent="a")

        with pytest.raises(RuntimeError, match="not set up"):
            await bus.publish_event("test", {})

    @pytest.mark.asyncio
    async def test_subscribe_events_creates_subscriptions(self):
        nc = AsyncMock()
        js = AsyncMock()
        nc.jetstream = MagicMock(return_value=js)
        js.subscribe = AsyncMock(return_value=MagicMock())

        bus = EventBus(nc, org="org", source_agent="sub")
        await bus.setup()

        handler = AsyncMock()
        subs = await bus.subscribe_events(
            ["system.alert", "deployment.*"],
            handler=handler,
            durable_name="my-sub",
        )

        assert js.subscribe.call_count == 2
        subjects = [call[0][0] for call in js.subscribe.call_args_list]
        assert "org.events.system.alert" in subjects
        assert "org.events.deployment.*" in subjects

    @pytest.mark.asyncio
    async def test_subscribe_callback_acks_on_success(self):
        nc = AsyncMock()
        js = AsyncMock()
        nc.jetstream = MagicMock(return_value=js)

        captured_cb = None

        async def mock_subscribe(subject, cb=None, config=None):
            nonlocal captured_cb
            captured_cb = cb
            return MagicMock()

        js.subscribe = mock_subscribe

        bus = EventBus(nc, org="org", source_agent="sub")
        await bus.setup()

        handler = AsyncMock()
        await bus.subscribe_events(["test"], handler=handler)

        # Simulate a message
        event = Event(type="test", source_agent="pub", data={"k": "v"})
        mock_msg = AsyncMock()
        mock_msg.data = event.serialize()

        await captured_cb(mock_msg)

        handler.assert_called_once()
        received_event = handler.call_args[0][0]
        assert received_event.type == "test"
        mock_msg.ack.assert_called_once()

    @pytest.mark.asyncio
    async def test_subscribe_callback_naks_on_failure(self):
        nc = AsyncMock()
        js = AsyncMock()
        nc.jetstream = MagicMock(return_value=js)

        captured_cb = None

        async def mock_subscribe(subject, cb=None, config=None):
            nonlocal captured_cb
            captured_cb = cb
            return MagicMock()

        js.subscribe = mock_subscribe

        bus = EventBus(nc, org="org", source_agent="sub")
        await bus.setup()

        handler = AsyncMock(side_effect=ValueError("fail"))
        await bus.subscribe_events(["test"], handler=handler)

        event = Event(type="test", source_agent="pub", data={})
        mock_msg = AsyncMock()
        mock_msg.data = event.serialize()

        await captured_cb(mock_msg)

        mock_msg.nak.assert_called_once()

    @pytest.mark.asyncio
    async def test_subscribe_all(self):
        nc = AsyncMock()
        js = AsyncMock()
        nc.jetstream = MagicMock(return_value=js)
        js.subscribe = AsyncMock(return_value=MagicMock())

        bus = EventBus(nc, org="org", source_agent="sub")
        await bus.setup()

        handler = AsyncMock()
        await bus.subscribe_all(handler=handler, durable_name="catch-all")

        js.subscribe.assert_called_once()
        subject = js.subscribe.call_args[0][0]
        assert subject == "org.events.>"
