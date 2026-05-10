"""Tests for the task queue pattern."""

import json
import pytest
from unittest.mock import AsyncMock, MagicMock, PropertyMock

from patterns.task_queue import Task, TaskQueue


class TestTask:
    def test_serialize_deserialize(self):
        task = Task(
            type="analyze",
            payload={"url": "https://example.com"},
            priority=1,
        )
        data = task.serialize()
        restored = Task.deserialize(data)

        assert restored.type == "analyze"
        assert restored.payload == {"url": "https://example.com"}
        assert restored.priority == 1
        assert restored.id == task.id
        assert restored.retry_count == 0

    def test_auto_id(self):
        t1 = Task(type="a", payload={})
        t2 = Task(type="a", payload={})
        assert t1.id != t2.id

    def test_default_values(self):
        task = Task(type="test", payload={})
        assert task.priority == 0
        assert task.retry_count == 0
        assert task.created_at is not None


class TestTaskQueue:
    @pytest.mark.asyncio
    async def test_setup_creates_stream(self):
        nc = AsyncMock()
        js = AsyncMock()
        nc.jetstream = MagicMock(return_value=js)

        queue = TaskQueue(nc, stream_name="TEST_TASKS", org="testorg")
        await queue.setup()

        js.add_stream.assert_called_once()
        config = js.add_stream.call_args[0][0]
        assert config.name == "TEST_TASKS"
        assert "testorg.tasks.>" in config.subjects

    @pytest.mark.asyncio
    async def test_enqueue_publishes_to_correct_subject(self):
        nc = AsyncMock()
        js = AsyncMock()
        nc.jetstream = MagicMock(return_value=js)

        queue = TaskQueue(nc, stream_name="TASKS", org="myorg")
        await queue.setup()

        task = Task(type="process", payload={"item": "test"})
        await queue.enqueue(task)

        js.publish.assert_called_once()
        subject = js.publish.call_args[0][0]
        assert subject == "myorg.tasks.process"

    @pytest.mark.asyncio
    async def test_enqueue_with_custom_subject(self):
        nc = AsyncMock()
        js = AsyncMock()
        nc.jetstream = MagicMock(return_value=js)

        queue = TaskQueue(nc, stream_name="TASKS", org="org")
        await queue.setup()

        task = Task(type="x", payload={})
        await queue.enqueue(task, task_subject="org.tasks.custom.sub")

        subject = js.publish.call_args[0][0]
        assert subject == "org.tasks.custom.sub"

    @pytest.mark.asyncio
    async def test_enqueue_without_setup_raises(self):
        nc = AsyncMock()
        queue = TaskQueue(nc)

        with pytest.raises(RuntimeError, match="not set up"):
            await queue.enqueue(Task(type="x", payload={}))

    @pytest.mark.asyncio
    async def test_worker_creates_pull_subscription(self):
        nc = AsyncMock()
        js = AsyncMock()
        nc.jetstream = MagicMock(return_value=js)
        js.pull_subscribe = AsyncMock(return_value=MagicMock())

        queue = TaskQueue(nc, stream_name="TASKS", org="org")
        await queue.setup()

        handler = AsyncMock()
        await queue.worker(handler, durable_name="w1", task_type="analyze")

        js.pull_subscribe.assert_called_once()
        call_args = js.pull_subscribe.call_args
        assert call_args[0][0] == "org.tasks.analyze"
        assert call_args[1]["durable"] == "w1"

    @pytest.mark.asyncio
    async def test_worker_process_batch_acks_on_success(self):
        nc = AsyncMock()
        js = AsyncMock()
        nc.jetstream = MagicMock(return_value=js)

        task = Task(type="test", payload={"data": "hello"})
        mock_msg = AsyncMock()
        mock_msg.data = task.serialize()
        mock_msg.metadata = MagicMock()
        mock_msg.metadata.num_delivered = 1

        mock_sub = AsyncMock()
        mock_sub.fetch = AsyncMock(return_value=[mock_msg])
        js.pull_subscribe = AsyncMock(return_value=mock_sub)

        queue = TaskQueue(nc, stream_name="TASKS", org="org")
        await queue.setup()

        handler = AsyncMock()
        worker = await queue.worker(handler, durable_name="w1")
        processed = await worker.process_batch(batch_size=5, timeout=1.0)

        assert processed == 1
        handler.assert_called_once()
        mock_msg.ack.assert_called_once()

    @pytest.mark.asyncio
    async def test_worker_process_batch_naks_on_failure(self):
        nc = AsyncMock()
        js = AsyncMock()
        nc.jetstream = MagicMock(return_value=js)

        task = Task(type="test", payload={})
        mock_msg = AsyncMock()
        mock_msg.data = task.serialize()
        mock_msg.metadata = MagicMock()
        mock_msg.metadata.num_delivered = 1

        mock_sub = AsyncMock()
        mock_sub.fetch = AsyncMock(return_value=[mock_msg])
        js.pull_subscribe = AsyncMock(return_value=mock_sub)

        queue = TaskQueue(nc, stream_name="TASKS", org="org")
        await queue.setup()

        handler = AsyncMock(side_effect=ValueError("oops"))
        worker = await queue.worker(handler, durable_name="w1")
        processed = await worker.process_batch()

        assert processed == 0
        mock_msg.nak.assert_called_once()

    @pytest.mark.asyncio
    async def test_worker_terminates_after_max_retries(self):
        nc = AsyncMock()
        js = AsyncMock()
        nc.jetstream = MagicMock(return_value=js)

        task = Task(type="test", payload={})
        mock_msg = AsyncMock()
        mock_msg.data = task.serialize()
        mock_msg.metadata = MagicMock()
        mock_msg.metadata.num_delivered = 4  # > MAX_RETRIES (3)

        mock_sub = AsyncMock()
        mock_sub.fetch = AsyncMock(return_value=[mock_msg])
        js.pull_subscribe = AsyncMock(return_value=mock_sub)

        queue = TaskQueue(nc, stream_name="TASKS", org="org")
        await queue.setup()

        handler = AsyncMock(side_effect=ValueError("persistent error"))
        worker = await queue.worker(handler, durable_name="w1")
        await worker.process_batch()

        mock_msg.term.assert_called_once()

    @pytest.mark.asyncio
    async def test_worker_stop(self):
        nc = AsyncMock()
        js = AsyncMock()
        nc.jetstream = MagicMock(return_value=js)
        js.pull_subscribe = AsyncMock(return_value=AsyncMock())

        queue = TaskQueue(nc, stream_name="T", org="o")
        await queue.setup()

        worker = await queue.worker(AsyncMock(), durable_name="w")
        assert worker._running is False  # Not started yet
        worker._running = True
        worker.stop()
        assert worker._running is False
