"""NATS Agent Patterns - Production-tested JetStream patterns for AI agent communication."""

from patterns.request_reply import (
    AgentReply,
    AgentRequest,
    RequestReplyClient,
    RequestReplyServer,
)
from patterns.task_queue import Task, TaskQueue
from patterns.pub_sub import Event, EventBus
from patterns.inbox import AgentInbox, InboxMessage
from patterns.sla_tracking import SLATracker
from patterns.dead_letter import DeadLetterQueue

__all__ = [
    "AgentReply",
    "AgentRequest",
    "RequestReplyClient",
    "RequestReplyServer",
    "Task",
    "TaskQueue",
    "Event",
    "EventBus",
    "AgentInbox",
    "InboxMessage",
    "SLATracker",
    "DeadLetterQueue",
]
