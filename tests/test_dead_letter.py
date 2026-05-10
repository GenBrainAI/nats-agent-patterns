"""Tests for the dead letter queue pattern."""

import json
import pytest
from datetime import datetime, timezone, timedelta
from unittest.mock import AsyncMock, MagicMock

from patterns.dead_letter import DeadLetterQueue, DeadLetterEntry


class TestDeadLetterEntry:
    def test_serialize_deserialize(self):
        entry = DeadLetterEntry(
            original_subject="org.tasks.analyze",
            original_data={"task": "process", "input": "data"},
            error="Timeout after 30s",
            retry_count=3,
        )
        data = entry.serialize()
        restored = DeadLetterEntry.deserialize(data)

        assert restored.original_subject == "org.tasks.analyze"
        assert restored.original_data == {"task": "process", "input": "data"}
        assert restored.error == "Timeout after 30s"
        assert restored.retry_count == 3
        assert restored.id == entry.id

    def test_auto_id(self):
        e1 = DeadLetterEntry(
            original_subject="s", original_data={}, error="e", retry_count=0
        )
        e2 = DeadLetterEntry(
            original_subject="s", original_data={}, error="e", retry_count=0
        )
        assert e1.id != e2.id

    def test_failed_at_timestamp(self):
        entry = DeadLetterEntry(
            original_subject="s", original_data={}, error="e", retry_count=1
        )
        assert entry.failed_at is not None
        # Should be parseable as ISO format
        dt = datetime.fromisoformat(entry.failed_at)
        assert dt.tzinfo is not None


class TestDeadLetterQueue:
    @pytest.mark.asyncio
    async def test_setup_creates_stream(self):
        nc = AsyncMock()
        js = AsyncMock()
        nc.jetstream = MagicMock(return_value=js)

        dlq = DeadLetterQueue(nc, org="testorg", stream_name="TEST_DLQ")
        await dlq.setup()

        js.add_stream.assert_called_once()
        config = js.add_stream.call_args[0][0]
        assert config.name == "TEST_DLQ"
        assert "testorg.dlq.>" in config.subjects

    @pytest.mark.asyncio
    async def test_on_failure_publishes_entry(self):
        nc = AsyncMock()
        js = AsyncMock()
        nc.jetstream = MagicMock(return_value=js)

        dlq = DeadLetterQueue(nc, org="myorg", stream_name="DLQ")
        await dlq.setup()

        entry = await dlq.on_failure(
            message={"task_id": "123", "type": "analyze"},
            error="Model timeout",
            retry_count=3,
            original_subject="myorg.tasks.analyze",
        )

        js.publish.assert_called_once()
        subject = js.publish.call_args[0][0]
        assert subject == "myorg.dlq.entries"

        published = json.loads(js.publish.call_args[0][1].decode())
        assert published["error"] == "Model timeout"
        assert published["retry_count"] == 3
        assert published["original_subject"] == "myorg.tasks.analyze"

        assert isinstance(entry, DeadLetterEntry)
        assert entry.error == "Model timeout"

    @pytest.mark.asyncio
    async def test_on_failure_without_setup_raises(self):
        nc = AsyncMock()
        dlq = DeadLetterQueue(nc)

        with pytest.raises(RuntimeError, match="not set up"):
            await dlq.on_failure({}, "err", 1)

    @pytest.mark.asyncio
    async def test_inspect_returns_entries(self):
        nc = AsyncMock()
        js = AsyncMock()
        nc.jetstream = MagicMock(return_value=js)

        entry1 = DeadLetterEntry(
            original_subject="s1", original_data={"a": 1}, error="e1", retry_count=1
        )
        entry2 = DeadLetterEntry(
            original_subject="s2", original_data={"b": 2}, error="e2", retry_count=2
        )

        mock_msg1 = MagicMock()
        mock_msg1.data = entry1.serialize()
        mock_msg2 = MagicMock()
        mock_msg2.data = entry2.serialize()

        mock_sub = AsyncMock()
        mock_sub.fetch = AsyncMock(return_value=[mock_msg1, mock_msg2])
        js.pull_subscribe = AsyncMock(return_value=mock_sub)
        js.delete_consumer = AsyncMock()

        dlq = DeadLetterQueue(nc, org="org", stream_name="DLQ")
        await dlq.setup()

        entries = await dlq.inspect(limit=10)

        assert len(entries) == 2
        assert entries[0].error == "e1"
        assert entries[1].error == "e2"
        js.delete_consumer.assert_called_once()

    @pytest.mark.asyncio
    async def test_inspect_empty(self):
        nc = AsyncMock()
        js = AsyncMock()
        nc.jetstream = MagicMock(return_value=js)

        mock_sub = AsyncMock()
        mock_sub.fetch = AsyncMock(side_effect=TimeoutError("empty"))
        js.pull_subscribe = AsyncMock(return_value=mock_sub)
        js.delete_consumer = AsyncMock()

        dlq = DeadLetterQueue(nc, org="org", stream_name="DLQ")
        await dlq.setup()

        entries = await dlq.inspect()
        assert len(entries) == 0

    @pytest.mark.asyncio
    async def test_replay_success(self):
        nc = AsyncMock()
        js = AsyncMock()
        nc.jetstream = MagicMock(return_value=js)

        entry = DeadLetterEntry(
            original_subject="s", original_data={"x": 1}, error="e", retry_count=3
        )
        mock_msg = AsyncMock()
        mock_msg.data = entry.serialize()

        mock_sub = AsyncMock()
        mock_sub.fetch = AsyncMock(return_value=[mock_msg])
        js.pull_subscribe = AsyncMock(return_value=mock_sub)
        js.delete_consumer = AsyncMock()

        dlq = DeadLetterQueue(nc, org="org", stream_name="DLQ")
        await dlq.setup()

        handler = AsyncMock()
        successes, failures = await dlq.replay(handler)

        assert successes == 1
        assert failures == 0
        handler.assert_called_once()
        mock_msg.ack.assert_called_once()

    @pytest.mark.asyncio
    async def test_replay_failure(self):
        nc = AsyncMock()
        js = AsyncMock()
        nc.jetstream = MagicMock(return_value=js)

        entry = DeadLetterEntry(
            original_subject="s", original_data={}, error="e", retry_count=3
        )
        mock_msg = AsyncMock()
        mock_msg.data = entry.serialize()

        mock_sub = AsyncMock()
        mock_sub.fetch = AsyncMock(return_value=[mock_msg])
        js.pull_subscribe = AsyncMock(return_value=mock_sub)
        js.delete_consumer = AsyncMock()

        dlq = DeadLetterQueue(nc, org="org", stream_name="DLQ")
        await dlq.setup()

        handler = AsyncMock(side_effect=ValueError("still broken"))
        successes, failures = await dlq.replay(handler)

        assert successes == 0
        assert failures == 1
        mock_msg.nak.assert_called_once()

    @pytest.mark.asyncio
    async def test_replay_mixed(self):
        nc = AsyncMock()
        js = AsyncMock()
        nc.jetstream = MagicMock(return_value=js)

        entry1 = DeadLetterEntry(
            original_subject="s", original_data={"ok": True}, error="e", retry_count=1
        )
        entry2 = DeadLetterEntry(
            original_subject="s", original_data={"ok": False}, error="e", retry_count=2
        )

        mock_msg1 = AsyncMock()
        mock_msg1.data = entry1.serialize()
        mock_msg2 = AsyncMock()
        mock_msg2.data = entry2.serialize()

        mock_sub = AsyncMock()
        mock_sub.fetch = AsyncMock(return_value=[mock_msg1, mock_msg2])
        js.pull_subscribe = AsyncMock(return_value=mock_sub)
        js.delete_consumer = AsyncMock()

        dlq = DeadLetterQueue(nc, org="org", stream_name="DLQ")
        await dlq.setup()

        call_count = 0

        async def selective_handler(entry: DeadLetterEntry):
            nonlocal call_count
            call_count += 1
            if not entry.original_data.get("ok"):
                raise ValueError("nope")

        successes, failures = await dlq.replay(selective_handler)

        assert successes == 1
        assert failures == 1

    @pytest.mark.asyncio
    async def test_purge_old_entries(self):
        nc = AsyncMock()
        js = AsyncMock()
        nc.jetstream = MagicMock(return_value=js)

        old_time = (datetime.now(timezone.utc) - timedelta(hours=48)).isoformat()
        new_time = datetime.now(timezone.utc).isoformat()

        old_entry = DeadLetterEntry(
            original_subject="s", original_data={}, error="old", retry_count=1
        )
        old_entry.failed_at = old_time

        new_entry = DeadLetterEntry(
            original_subject="s", original_data={}, error="new", retry_count=1
        )
        new_entry.failed_at = new_time

        mock_msg_old = AsyncMock()
        mock_msg_old.data = old_entry.serialize()
        mock_msg_new = AsyncMock()
        mock_msg_new.data = new_entry.serialize()

        mock_sub = AsyncMock()
        mock_sub.fetch = AsyncMock(return_value=[mock_msg_old, mock_msg_new])
        js.pull_subscribe = AsyncMock(return_value=mock_sub)
        js.delete_consumer = AsyncMock()

        stream_info = MagicMock()
        stream_info.state.messages = 2
        js.stream_info = AsyncMock(return_value=stream_info)

        dlq = DeadLetterQueue(nc, org="org", stream_name="DLQ")
        await dlq.setup()

        purged = await dlq.purge(older_than_hours=24.0)

        assert purged == 1
        mock_msg_old.ack.assert_called_once()
        mock_msg_new.nak.assert_called_once()

    @pytest.mark.asyncio
    async def test_purge_empty_stream(self):
        nc = AsyncMock()
        js = AsyncMock()
        nc.jetstream = MagicMock(return_value=js)

        stream_info = MagicMock()
        stream_info.state.messages = 0
        js.stream_info = AsyncMock(return_value=stream_info)

        dlq = DeadLetterQueue(nc, org="org", stream_name="DLQ")
        await dlq.setup()

        purged = await dlq.purge()
        assert purged == 0
