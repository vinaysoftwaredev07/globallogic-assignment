from __future__ import annotations

import asyncio
import json
import logging
from datetime import timedelta

import aio_pika
from aio_pika import DeliveryMode, Message
from aio_pika.abc import AbstractChannel, AbstractExchange, AbstractRobustConnection
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from control_plane.db.models import OutboxEventModel
from control_plane.db.repositories import OutboxRepository
from control_plane.domain.backoff import BackoffStrategy, ExponentialJitterBackoff
from control_plane.domain.security import redact_url_credentials
from control_plane.domain.state_machine import utc_now
from control_plane.messaging.topology import declare_topology

logger = logging.getLogger(__name__)


async def _publish_row(exchange: AbstractExchange, row: OutboxEventModel) -> None:
    body = json.dumps(row.payload, separators=(",", ":")).encode("utf-8")
    msg = Message(
        body=body,
        delivery_mode=DeliveryMode.PERSISTENT,
        content_type="application/json",
        message_id=str(row.event_id),
    )
    await exchange.publish(msg, routing_key=row.routing_key, mandatory=True)


class OutboxRelay:
    """Relays committed outbox events to RabbitMQ with pipelined confirms and backoff."""

    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        rabbitmq_url: str,
        poll_interval_seconds: float = 0.5,
        batch_size: int = 50,
        backoff: BackoffStrategy | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._rabbitmq_url = rabbitmq_url
        self._poll_interval = poll_interval_seconds
        self._batch_size = batch_size
        self._backoff: BackoffStrategy = backoff or ExponentialJitterBackoff(
            base_seconds=1.0,
            max_seconds=30.0,
        )
        self._wake_event = asyncio.Event()
        self._stop_event = asyncio.Event()
        self._connection: AbstractRobustConnection | None = None
        self._channel: AbstractChannel | None = None
        self._exchange: AbstractExchange | None = None
        self._connected = False

    @property
    def is_connected(self) -> bool:
        return self._connected and self._connection is not None and not self._connection.is_closed

    def wake(self) -> None:
        """Signal relay immediately after a DB commit containing new outbox events."""
        self._wake_event.set()

    def stop(self) -> None:
        self._stop_event.set()
        self._wake_event.set()

    async def close(self) -> None:
        self.stop()
        await self._close_broker()

    async def _close_broker(self) -> None:
        self._connected = False
        self._exchange = None
        if self._channel is not None and not self._channel.is_closed:
            try:
                await self._channel.close()
            except Exception:
                logger.debug("Ignoring channel close error during relay shutdown", exc_info=True)
        self._channel = None
        if self._connection is not None and not self._connection.is_closed:
            try:
                await self._connection.close()
            except Exception:
                logger.debug("Ignoring connection close error during relay shutdown", exc_info=True)
        self._connection = None

    async def _ensure_exchange(self) -> AbstractExchange:
        if (
            self._connection is not None
            and not self._connection.is_closed
            and self._channel is not None
            and not self._channel.is_closed
            and self._exchange is not None
        ):
            return self._exchange

        await self._close_broker()
        connection = await aio_pika.connect_robust(self._rabbitmq_url)
        channel = await connection.channel(publisher_confirms=True)
        events_exchange, _, _, _ = await declare_topology(channel)
        self._connection = connection
        self._channel = channel
        self._exchange = events_exchange
        self._connected = True
        return events_exchange

    async def flush_once(self) -> int:
        """Publish one batch of due outbox rows; return number of published events."""
        try:
            exchange = await self._ensure_exchange()
        except Exception as exc:
            self._connected = False
            logger.warning(
                "Outbox relay failed to connect to RabbitMQ: %s",
                redact_url_credentials(str(exc)),
            )
            return 0

        published_count = 0
        now = utc_now()

        async with self._session_factory() as session, session.begin():
            rows = await OutboxRepository(session).claim_due_batch(
                now=now,
                batch_size=self._batch_size,
            )
            if not rows:
                return 0

            results = await asyncio.gather(
                *(_publish_row(exchange, row) for row in rows),
                return_exceptions=True,
            )

            had_error = False
            for row, result in zip(rows, results, strict=True):
                if isinstance(result, asyncio.CancelledError):
                    raise result
                if isinstance(result, BaseException):
                    had_error = True
                    row.attempts += 1
                    safe_err = redact_url_credentials(str(result))[:500]
                    row.last_error = safe_err
                    delay_seconds = self._backoff.delay(row.attempts)
                    row.next_attempt_at = utc_now() + timedelta(seconds=delay_seconds)
                    logger.warning(
                        "Failed to publish outbox event %s (attempt %d): %s",
                        row.event_id,
                        row.attempts,
                        safe_err,
                    )
                else:
                    row.published_at = utc_now()
                    row.attempts += 1
                    row.last_error = None
                    published_count += 1

            if had_error:
                await self._close_broker()

        return published_count

    async def run(self) -> None:
        """Poll and flush outbox events until stopped."""
        failure_attempt = 0
        while not self._stop_event.is_set():
            # Clear before flushing so wakeups during a flush aren't missed.
            self._wake_event.clear()
            try:
                flushed = await self.flush_once()
                if self.is_connected:
                    failure_attempt = 0
                if flushed >= self._batch_size or self._wake_event.is_set():
                    continue
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                failure_attempt += 1
                delay = self._backoff.delay(failure_attempt)
                logger.warning(
                    "Outbox relay loop error (%s); backing off %.2fs",
                    redact_url_credentials(str(exc)),
                    delay,
                )
                await asyncio.sleep(delay)
                continue

            if self._stop_event.is_set():
                break
            try:
                await asyncio.wait_for(self._wake_event.wait(), timeout=self._poll_interval)
            except TimeoutError:
                continue
