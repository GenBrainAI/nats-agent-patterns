"""Resilient delivery: retry with dead letter queue fallback.

Tasks that fail processing are retried up to 3 times. If all retries
fail, the task is routed to the dead letter queue. After fixing the
issue, the DLQ entries can be replayed.

Usage:
    # Start a NATS server first:
    #   nats-server --jetstream

    python examples/resilient_delivery.py
"""

import asyncio
import json
import sys
import os

import nats

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from patterns.task_queue import TaskQueue, Task
from patterns.dead_letter import DeadLetterQueue, DeadLetterEntry


async def run_resilient():
    nc = await nats.connect("nats://localhost:4222")
    print("Connected to NATS")

    # --- Set up task queue and DLQ ---
    queue = TaskQueue(nc, stream_name="RESILIENT_TASKS", org="myorg")
    await queue.setup()

    dlq = DeadLetterQueue(nc, org="myorg", stream_name="RESILIENT_DLQ")
    await dlq.setup()
    print("Task queue and DLQ ready")

    # --- Simulate a buggy handler ---
    failure_count = 0
    BUG_FIXED = False

    async def buggy_handler(task: Task) -> None:
        nonlocal failure_count

        if task.payload.get("format") == "xml":
            failure_count += 1
            raise ValueError(f"XML parsing not supported (attempt #{failure_count})")

        print(f"  [worker] processed task {task.id[:8]}: {task.payload}")

    # --- Enqueue some tasks (one will fail) ---
    good_task = Task(
        type="transform",
        payload={"data": "hello world", "format": "json"},
    )
    bad_task = Task(
        type="transform",
        payload={"data": "<root>value</root>", "format": "xml"},
    )

    await queue.enqueue(good_task)
    await queue.enqueue(bad_task)
    print("Enqueued 2 tasks (1 good, 1 will fail)")

    # --- Worker processes tasks ---
    # Wrap the handler to catch terminal failures and route to DLQ
    processed_count = 0

    async def resilient_handler(task: Task) -> None:
        nonlocal processed_count
        try:
            await buggy_handler(task)
            processed_count += 1
        except Exception as e:
            task.retry_count += 1
            if task.retry_count >= TaskQueue.MAX_RETRIES:
                print(f"  [worker] task {task.id[:8]} failed {task.retry_count} times, routing to DLQ")
                await dlq.on_failure(
                    message={"task_id": task.id, "type": task.type, "payload": task.payload},
                    error=str(e),
                    retry_count=task.retry_count,
                    original_subject=f"myorg.tasks.{task.type}",
                )
            else:
                print(f"  [worker] task {task.id[:8]} failed (attempt {task.retry_count}), will retry")
                raise  # Let TaskQueue handle retry

    worker = await queue.worker(resilient_handler, durable_name="resilient-worker")

    # Process until queue is drained
    for _ in range(5):
        count = await worker.process_batch(batch_size=10, timeout=1.0)
        if count == 0:
            break

    print(f"\nProcessed {processed_count} tasks successfully, {failure_count} failures")

    # --- Inspect the DLQ ---
    print("\n--- Dead Letter Queue Contents ---")
    entries = await dlq.inspect(limit=10)
    for entry in entries:
        print(f"  ID: {entry.id[:8]}")
        print(f"  Error: {entry.error}")
        print(f"  Retries: {entry.retry_count}")
        print(f"  Original data: {entry.original_data}")
        print()

    # --- Fix the bug and replay ---
    print("--- Fixing the bug and replaying DLQ ---")

    async def fixed_handler(entry: DeadLetterEntry) -> None:
        """Now we can handle XML!"""
        data = entry.original_data.get("payload", {})
        print(f"  [fixed-worker] replayed task {entry.id[:8]}: "
              f"converted XML to JSON successfully")

    successes, failures = await dlq.replay(fixed_handler)
    print(f"Replay results: {successes} succeeded, {failures} failed")

    await nc.drain()
    print("\nDone.")


if __name__ == "__main__":
    asyncio.run(run_resilient())
