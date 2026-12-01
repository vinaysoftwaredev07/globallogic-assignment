from __future__ import annotations

import uuid
from datetime import datetime
from typing import Literal

import aio_pika
from aio_pika.abc import AbstractChannel, AbstractExchange, AbstractQueue
from pydantic import BaseModel, ConfigDict, Field

from control_plane.domain.state_machine import TaskStatus, TaskType

EVENTS_EXCHANGE = "controlplane.events"
DLX_EXCHANGE = "controlplane.dlx"

OUTBOUND_TASKS_QUEUE = "tenant.tasks"
OUTBOUND_TASKS_ROUTING_KEY = "task.created"

INBOUND_PROGRESS_QUEUE = "tenant.task_updates"
INBOUND_PROGRESS_ROUTING_KEY = "task.progress"

INBOUND_PROGRESS_DLQ = "tenant.task_updates.dlq"
INBOUND_PROGRESS_DLQ_ROUTING_KEY = "task.progress.dlq"


class TaskEvent(BaseModel):
    """Outbound task event published after DB commit."""

    model_config = ConfigDict(extra="forbid")

    event_id: uuid.UUID
    id: uuid.UUID
    type: TaskType
    tenant_id: uuid.UUID
    status: TaskStatus
    created_at: str


class TaskProgressEvent(BaseModel):
    """Inbound worker progress update carrying an idempotency key and task reference."""

    model_config = ConfigDict(extra="forbid")

    event_id: uuid.UUID
    task_id: uuid.UUID
    status: Literal["in_progress", "done", "failed"]
    reason: str | None = Field(default=None, max_length=1000)
    occurred_at: datetime | None = None


async def declare_topology(
    channel: AbstractChannel,
) -> tuple[AbstractExchange, AbstractQueue, AbstractQueue, AbstractQueue]:
    """Idempotently declare exchanges, durable queues, and DLQ bindings."""
    events_exchange = await channel.declare_exchange(
        EVENTS_EXCHANGE, aio_pika.ExchangeType.DIRECT, durable=True
    )
    dlx_exchange = await channel.declare_exchange(
        DLX_EXCHANGE, aio_pika.ExchangeType.DIRECT, durable=True
    )

    tasks_queue = await channel.declare_queue(OUTBOUND_TASKS_QUEUE, durable=True)
    await tasks_queue.bind(events_exchange, routing_key=OUTBOUND_TASKS_ROUTING_KEY)

    dlq_queue = await channel.declare_queue(INBOUND_PROGRESS_DLQ, durable=True)
    await dlq_queue.bind(dlx_exchange, routing_key=INBOUND_PROGRESS_DLQ_ROUTING_KEY)

    progress_queue = await channel.declare_queue(
        INBOUND_PROGRESS_QUEUE,
        durable=True,
        arguments={
            "x-dead-letter-exchange": DLX_EXCHANGE,
            "x-dead-letter-routing-key": INBOUND_PROGRESS_DLQ_ROUTING_KEY,
        },
    )
    await progress_queue.bind(events_exchange, routing_key=INBOUND_PROGRESS_ROUTING_KEY)

    return events_exchange, tasks_queue, progress_queue, dlq_queue
