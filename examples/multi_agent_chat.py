"""Multi-agent chat room using the EventBus pattern.

Multiple agents join a chat room. Each agent publishes messages
as events, and all agents receive all messages through pub/sub.

Usage:
    # Start a NATS server first:
    #   nats-server --jetstream

    python examples/multi_agent_chat.py
"""

import asyncio
import sys
import os

import nats

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from patterns.pub_sub import EventBus, Event


async def run_chat():
    nc = await nats.connect("nats://localhost:4222")
    print("Connected to NATS")

    # Create an event bus for each agent
    agents = ["alice", "bob", "charlie"]
    buses: dict[str, EventBus] = {}

    for agent in agents:
        bus = EventBus(nc, org="chatroom", source_agent=agent, stream_name="CHAT")
        buses[agent] = bus

    # Only one agent needs to set up the stream (idempotent)
    await buses["alice"].setup()

    # Each agent subscribes to chat messages
    async def make_handler(agent_name: str):
        async def handle_message(event: Event):
            if event.source_agent != agent_name:
                print(f"  [{agent_name}] received from {event.source_agent}: {event.data.get('text', '')}")
        return handle_message

    for agent in agents:
        handler = await make_handler(agent)
        await buses[agent].subscribe_events(
            ["chat.message"],
            handler=handler,
            durable_name=f"chat-{agent}",
        )

    # Simulate a conversation
    messages = [
        ("alice", "Hey everyone! Ready for the sprint?"),
        ("bob", "Yes! I just finished the PR review."),
        ("charlie", "Same here. Let's sync on priorities."),
        ("alice", "Great. Let me share the task list..."),
        ("bob", "Sounds good. I'll pick up the backend work."),
    ]

    for agent, text in messages:
        print(f"  [{agent}] says: {text}")
        await buses[agent].publish_event(
            "chat.message",
            {"text": text, "room": "sprint-planning"},
        )
        await asyncio.sleep(0.2)  # Let subscribers process

    # Give time for all messages to be delivered
    await asyncio.sleep(1)

    await nc.drain()
    print("Chat session complete.")


if __name__ == "__main__":
    asyncio.run(run_chat())
