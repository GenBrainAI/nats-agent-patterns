"""Task delegation: manager assigns work to workers via TaskQueue.

A manager agent creates tasks and enqueues them. Worker agents
consume tasks from the queue, process them, and report results
back to the manager via request/reply.

Usage:
    # Start a NATS server first:
    #   nats-server --jetstream

    python examples/task_delegation.py
"""

import asyncio
import sys
import os

import nats

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from patterns.task_queue import TaskQueue, Task
from patterns.request_reply import RequestReplyClient, RequestReplyServer, AgentRequest


async def run_delegation():
    nc = await nats.connect("nats://localhost:4222")
    print("Connected to NATS")

    # --- Set up the task queue ---
    queue = TaskQueue(nc, stream_name="DELEGATION", org="myorg")
    await queue.setup()
    print("Task queue ready")

    # --- Set up request/reply for worker -> manager results ---
    manager_server = RequestReplyServer(nc, agent_id="manager", org="myorg")
    results_received = []

    async def handle_result(request: AgentRequest) -> dict:
        print(f"  [manager] received result from {request.from_agent}: {request.payload}")
        results_received.append(request.payload)
        return {"status": "acknowledged"}

    await manager_server.serve(handle_result)
    print("Manager listening for results")

    # --- Define worker behavior ---
    manager_client = RequestReplyClient(nc, agent_id="worker-1", org="myorg")

    async def worker_handler(task: Task) -> None:
        print(f"  [worker-1] processing task {task.id[:8]}... type={task.type}")
        # Simulate work
        await asyncio.sleep(0.1)
        result = {
            "task_id": task.id,
            "task_type": task.type,
            "status": "completed",
            "output": f"Processed {task.payload.get('item', 'unknown')}",
        }
        # Report back to manager
        await manager_client.request("manager", result, timeout=5.0)

    # --- Enqueue tasks ---
    tasks = [
        Task(type="analyze", payload={"item": "PR #42", "action": "code_review"}),
        Task(type="analyze", payload={"item": "PR #43", "action": "security_scan"}),
        Task(type="deploy", payload={"item": "api-v2.1", "action": "staging"}),
    ]

    for task in tasks:
        await queue.enqueue(task)
        print(f"  [manager] enqueued task: {task.type} - {task.payload.get('item')}")

    # --- Start worker ---
    worker = await queue.worker(worker_handler, durable_name="worker-1")

    # Process all tasks
    for _ in range(3):
        processed = await worker.process_batch(batch_size=5, timeout=2.0)
        if processed == 0:
            break

    # Wait for results
    await asyncio.sleep(1)

    print(f"\nAll done. Manager received {len(results_received)} results.")
    await nc.drain()


if __name__ == "__main__":
    asyncio.run(run_delegation())
