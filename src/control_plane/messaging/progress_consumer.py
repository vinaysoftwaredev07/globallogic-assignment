from __future__ import annotations

import asyncio
import json
import logging
from typing import Literal

import aio_pika
from aio_pika.abc import AbstractIncomingMessage, AbstractRobustConnection
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from control_plane.db.repositories import ProcessedEventRepository, TaskRepository, TenantRepository
from control_plane.domain.backoff import BackoffStrategy, ExponentialJitterBackoff
from control_plane.domain.security import redact_url_credentials
from control_plane.domain.state_machine import (
    TaskStatus,
    TaskType,
    evaluate_task_progress,
    resolve_tenant_status_on_task_terminal,
    utc_now,
)
from control_plane.messaging.topology import TaskProgressEvent, declare_topology

logger = logging.getLogger(__name__)


class _UnknownTaskPoisonError(Exception):
    """Raised internally when a progress update references a nonexistent task."""


async def process_progress_payload(
    raw_body: bytes,
    session_factory: async_sessionmaker[AsyncSession],
    *,
    max_message_bytes: int = 65_536,
) -> Literal["ack", "dlq"]:
    """Apply an inbound progress payload idempotently and order-tolerantly."""
    if len(raw_body) > max_message_bytes:
        logger.warning(
            "Poison progress message (%d bytes > %d max) rejected to DLQ",
            len(raw_body),
            max_message_bytes,
        )
        return "dlq"

    try:
        decoded = raw_body.decode("utf-8")
        data = json.loads(decoded)
        event = TaskProgressEvent.model_validate(data)
    except (UnicodeDecodeError, json.JSONDecodeError, ValidationError) as exc:
        logger.warning("Poison progress message rejected to DLQ: %s", exc)
        return "dlq"

    try:
        async with session_factory() as session, session.begin():
            claimed = await ProcessedEventRepository(session).try_claim(
                event_id=event.event_id,
                task_id=event.task_id,
                processed_at=utc_now(),
            )
            if not claimed:
                logger.info(
                    "Duplicate progress event %s for task %s ignored idempotently",
                    event.event_id,
                    event.task_id,
                )
                return "ack"

            task = await TaskRepository(session).get_for_update(event.task_id)
            if task is None:
                raise _UnknownTaskPoisonError(
                    f"Progress event {event.event_id} references unknown task {event.task_id}"
                )

            current_task_status = TaskStatus(task.status)
            incoming_task_status = TaskStatus(event.status)
            decision = evaluate_task_progress(current_task_status, incoming_task_status)

            if not decision.apply or decision.new_task_status is None:
                logger.info(
                    "Stale/terminal progress update %s (%s -> %s) ignored (%s)",
                    event.event_id,
                    current_task_status,
                    incoming_task_status,
                    decision.reason,
                )
                return "ack"

            now = utc_now()
            task.status = decision.new_task_status.value
            task.updated_at = now
            if decision.new_task_status == TaskStatus.FAILED and event.reason:
                task.error_message = event.reason

            if decision.is_terminal:
                tenant = await TenantRepository(session).get_for_update(task.tenant_id)
                if tenant is None:
                    raise _UnknownTaskPoisonError(
                        f"Task {task.id} references missing tenant {task.tenant_id}"
                    )
                next_tenant_status = resolve_tenant_status_on_task_terminal(
                    TaskType(task.type), decision.new_task_status
                )
                tenant.status = next_tenant_status.value
                tenant.version += 1
                tenant.updated_at = now

            return "ack"
    except _UnknownTaskPoisonError as exc:
        logger.warning("%s; routing to DLQ", exc)
        return "dlq"


class ProgressConsumer:
    """Resilient RabbitMQ consumer with bounded concurrency and exponential backoff."""

    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        rabbitmq_url: str,
        prefetch_count: int = 10,
        max_message_bytes: int = 65_536,
        backoff: BackoffStrategy | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._rabbitmq_url = rabbitmq_url
        self._prefetch_count = max(1, prefetch_count)
        self._max_message_bytes = max_message_bytes
        self._backoff: BackoffStrategy = backoff or ExponentialJitterBackoff(
            base_seconds=1.0,
            max_seconds=30.0,
        )
        self._stop_event = asyncio.Event()
        self._connection: AbstractRobustConnection | None = None
        self._connected = False

    @property
    def is_connected(self) -> bool:
        return self._connected and self._connection is not None and not self._connection.is_closed

    async def close(self) -> None:
        self._stop_event.set()
        self._connected = False
        if self._connection is not None and not self._connection.is_closed:
            try:
                await self._connection.close()
            except Exception:
                logger.debug("Ignoring consumer connection close error", exc_info=True)
        self._connection = None

    async def _handle_message(self, message: AbstractIncomingMessage) -> None:
        try:
            outcome = await process_progress_payload(
                message.body,
                self._session_factory,
                max_message_bytes=self._max_message_bytes,
            )
        except Exception as exc:
            logger.exception(
                "Transient error processing progress message; requeueing: %s",
                redact_url_credentials(str(exc)),
            )
            await asyncio.sleep(1.0)
            await message.nack(requeue=True)
            return

        if outcome == "ack":
            await message.ack()
        else:
            await message.nack(requeue=False)

    async def _run_message(
        self,
        message: AbstractIncomingMessage,
        sem: asyncio.Semaphore,
    ) -> None:
        try:
            await self._handle_message(message)
        finally:
            sem.release()

    async def run(self) -> None:
        """Consume progress updates concurrently within prefetch bounds until stopped."""
        failure_attempt = 0
        while not self._stop_event.is_set():
            in_flight: set[asyncio.Task[None]] = set()
            sem = asyncio.Semaphore(self._prefetch_count)
            try:
                connection = await aio_pika.connect_robust(self._rabbitmq_url)
                self._connection = connection
                async with connection:
                    channel = await connection.channel()
                    await channel.set_qos(prefetch_count=self._prefetch_count)
                    _, _, progress_queue, _ = await declare_topology(channel)
                    self._connected = True
                    failure_attempt = 0

                    try:
                        async with progress_queue.iterator() as queue_iter:
                            async for message in queue_iter:
                                if self._stop_event.is_set():
                                    break
                                await sem.acquire()
                                task = asyncio.create_task(self._run_message(message, sem))
                                in_flight.add(task)
                                task.add_done_callback(in_flight.discard)
                    finally:
                        if in_flight:
                            await asyncio.gather(*in_flight, return_exceptions=True)
            except asyncio.CancelledError:
                for task in in_flight:
                    task.cancel()
                if in_flight:
                    await asyncio.gather(*in_flight, return_exceptions=True)
                raise
            except Exception as exc:
                self._connected = False
                if self._stop_event.is_set():
                    break
                failure_attempt += 1
                delay = self._backoff.delay(failure_attempt)
                logger.warning(
                    "Progress consumer connection/loop error (%s); retrying in %.2fs",
                    redact_url_credentials(str(exc)),
                    delay,
                )
                await asyncio.sleep(delay)
