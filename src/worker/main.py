from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import logging
import os
import secrets
import signal
import uuid
from dataclasses import dataclass
from typing import Literal

import aio_pika
from aio_pika import DeliveryMode, Message
from aio_pika.abc import AbstractExchange, AbstractIncomingMessage
from pydantic import ValidationError

from control_plane.domain.backoff import ExponentialJitterBackoff
from control_plane.domain.security import redact_url_credentials
from control_plane.domain.state_machine import utc_now
from control_plane.messaging.topology import (
    INBOUND_PROGRESS_ROUTING_KEY,
    TaskEvent,
    TaskProgressEvent,
    declare_topology,
)

logger = logging.getLogger("worker")

_MAX_TASK_BODY_BYTES = 65_536


@dataclass(frozen=True, slots=True)
class WorkerConfig:
    rabbitmq_url: str
    fail_rate: float
    min_delay_ms: int
    max_delay_ms: int
    duplicate_rate: float
    out_of_order_rate: float
    log_level: str
    concurrency: int = 5


def deterministic_event_id(task_id: uuid.UUID, status: str) -> uuid.UUID:
    """Derive a stable UUIDv5 idempotency key for a (task_id, status) update."""
    return uuid.uuid5(uuid.NAMESPACE_URL, f"tenant-control-plane:{task_id}:{status}")


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    return float(raw) if raw is not None else default


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    return int(raw) if raw is not None else default


def parse_args(argv: list[str] | None = None) -> WorkerConfig:
    parser = argparse.ArgumentParser(description="Tenant provisioning worker simulator")
    parser.add_argument(
        "--rabbitmq-url",
        default=os.environ.get("RABBITMQ_URL"),
        help="AMQP broker URL (or set RABBITMQ_URL)",
    )
    parser.add_argument(
        "--fail-rate",
        type=float,
        default=_env_float("WORKER_FAIL_RATE", 0.0),
        help="Probability [0.0..1.0] that a task fails",
    )
    parser.add_argument(
        "--min-delay-ms",
        type=int,
        default=_env_int("WORKER_MIN_DELAY_MS", 400),
        help="Minimum simulated work duration in milliseconds",
    )
    parser.add_argument(
        "--max-delay-ms",
        type=int,
        default=_env_int("WORKER_MAX_DELAY_MS", 1200),
        help="Maximum simulated work duration in milliseconds",
    )
    parser.add_argument(
        "--duplicate-rate",
        type=float,
        default=_env_float("WORKER_DUPLICATE_RATE", 0.0),
        help="Probability [0.0..1.0] of emitting a duplicate progress message",
    )
    parser.add_argument(
        "--out-of-order-rate",
        type=float,
        default=_env_float("WORKER_OUT_OF_ORDER_RATE", 0.0),
        help="Probability [0.0..1.0] of sending terminal status before in_progress",
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        default=_env_int("WORKER_CONCURRENCY", 5),
        help="Maximum concurrent tasks processed by this worker",
    )
    parser.add_argument(
        "--log-level",
        default=os.environ.get("LOG_LEVEL", "INFO"),
        help="Logging level",
    )
    args = parser.parse_args(argv)

    if not args.rabbitmq_url:
        parser.error("--rabbitmq-url or RABBITMQ_URL must be provided")
    if not 0.0 <= args.fail_rate <= 1.0:
        parser.error("--fail-rate must be between 0.0 and 1.0")
    if not 0.0 <= args.duplicate_rate <= 1.0:
        parser.error("--duplicate-rate must be between 0.0 and 1.0")
    if not 0.0 <= args.out_of_order_rate <= 1.0:
        parser.error("--out-of-order-rate must be between 0.0 and 1.0")
    if args.min_delay_ms < 0 or args.max_delay_ms < args.min_delay_ms:
        parser.error("--min-delay-ms must be >= 0 and <= --max-delay-ms")
    if args.concurrency < 1:
        parser.error("--concurrency must be >= 1")

    return WorkerConfig(
        rabbitmq_url=str(args.rabbitmq_url),
        fail_rate=args.fail_rate,
        min_delay_ms=args.min_delay_ms,
        max_delay_ms=args.max_delay_ms,
        duplicate_rate=args.duplicate_rate,
        out_of_order_rate=args.out_of_order_rate,
        log_level=args.log_level,
        concurrency=args.concurrency,
    )


async def publish_progress(
    exchange: AbstractExchange,
    *,
    task_id: uuid.UUID,
    status: Literal["in_progress", "done", "failed"],
    reason: str | None = None,
    duplicate: bool = False,
) -> None:
    event = TaskProgressEvent(
        event_id=deterministic_event_id(task_id, status),
        task_id=task_id,
        status=status,
        reason=reason,
        occurred_at=utc_now(),
    )
    body = event.model_dump_json().encode("utf-8")
    deliveries = 2 if duplicate else 1
    for attempt in range(deliveries):
        msg = Message(
            body=body,
            delivery_mode=DeliveryMode.PERSISTENT,
            content_type="application/json",
            message_id=str(event.event_id),
        )
        await exchange.publish(msg, routing_key=INBOUND_PROGRESS_ROUTING_KEY, mandatory=True)
        if attempt == 0 and duplicate:
            logger.info(
                "Published duplicate progress %s (%s) for task %s",
                event.event_id,
                status,
                task_id,
            )


async def _emit_progress_sequence(
    exchange: AbstractExchange,
    *,
    task_id: uuid.UUID,
    delay_ms: int,
    terminal_status: Literal["done", "failed"],
    reason: str | None,
    duplicate_in_progress: bool,
    duplicate_terminal: bool,
    out_of_order: bool,
) -> None:
    if out_of_order:
        await asyncio.sleep(delay_ms / 1000.0)
        await publish_progress(
            exchange,
            task_id=task_id,
            status=terminal_status,
            reason=reason,
            duplicate=duplicate_terminal,
        )
        await asyncio.sleep(0.05)
        await publish_progress(
            exchange,
            task_id=task_id,
            status="in_progress",
            duplicate=duplicate_in_progress,
        )
        logger.info(
            "Completed task %s out-of-order (%s before in_progress)",
            task_id,
            terminal_status,
        )
        return

    await publish_progress(
        exchange,
        task_id=task_id,
        status="in_progress",
        duplicate=duplicate_in_progress,
    )
    await asyncio.sleep(delay_ms / 1000.0)
    await publish_progress(
        exchange,
        task_id=task_id,
        status=terminal_status,
        reason=reason,
        duplicate=duplicate_terminal,
    )
    logger.info("Finished task %s with status=%s", task_id, terminal_status)


def _sample_probability(rate: float) -> bool:
    if rate <= 0.0:
        return False
    if rate >= 1.0:
        return True
    return (secrets.randbelow(10_000) / 10_000.0) < rate


async def handle_task_message(
    message: AbstractIncomingMessage,
    exchange: AbstractExchange,
    config: WorkerConfig,
) -> None:
    if len(message.body) > _MAX_TASK_BODY_BYTES:
        logger.warning("Dropping oversized task message (%d bytes)", len(message.body))
        await message.nack(requeue=False)
        return

    try:
        task_event = TaskEvent.model_validate(json.loads(message.body.decode("utf-8")))
    except (UnicodeDecodeError, json.JSONDecodeError, ValidationError) as exc:
        logger.warning("Dropping malformed task message: %s", exc)
        await message.nack(requeue=False)
        return

    logger.info(
        "Picked up task %s (type=%s, tenant=%s)",
        task_event.id,
        task_event.type,
        task_event.tenant_id,
    )

    delay_span = config.max_delay_ms - config.min_delay_ms
    delay_ms = config.min_delay_ms + (secrets.randbelow(delay_span + 1) if delay_span > 0 else 0)
    failed = _sample_probability(config.fail_rate)
    terminal_status: Literal["done", "failed"] = "failed" if failed else "done"
    reason = (
        f"Simulated {task_event.type} failure (fail_rate={config.fail_rate})" if failed else None
    )

    await _emit_progress_sequence(
        exchange,
        task_id=task_event.id,
        delay_ms=delay_ms,
        terminal_status=terminal_status,
        reason=reason,
        duplicate_in_progress=_sample_probability(config.duplicate_rate),
        duplicate_terminal=_sample_probability(config.duplicate_rate),
        out_of_order=_sample_probability(config.out_of_order_rate),
    )
    await message.ack()


async def _process_with_limit(
    message: AbstractIncomingMessage,
    exchange: AbstractExchange,
    config: WorkerConfig,
    sem: asyncio.Semaphore,
) -> None:
    try:
        await handle_task_message(message, exchange, config)
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        logger.exception(
            "Error handling task message; requeueing: %s",
            redact_url_credentials(str(exc)),
        )
        await asyncio.sleep(1.0)
        await message.nack(requeue=True)
    finally:
        sem.release()


async def run_worker(config: WorkerConfig) -> None:
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop_event.set)

    backoff = ExponentialJitterBackoff(base_seconds=1.0, max_seconds=30.0)
    failure_attempt = 0
    concurrency = max(1, config.concurrency)

    while not stop_event.is_set():
        in_flight: set[asyncio.Task[None]] = set()
        sem = asyncio.Semaphore(concurrency)
        try:
            connection = await aio_pika.connect_robust(config.rabbitmq_url)
            async with connection:
                channel = await connection.channel(publisher_confirms=True)
                await channel.set_qos(prefetch_count=concurrency)
                events_exchange, tasks_queue, _, _ = await declare_topology(channel)
                failure_attempt = 0
                logger.info(
                    "Worker connected (concurrency=%d, fail_rate=%.2f, delay=%d..%dms, "
                    "dup=%.2f, ooo=%.2f)",
                    concurrency,
                    config.fail_rate,
                    config.min_delay_ms,
                    config.max_delay_ms,
                    config.duplicate_rate,
                    config.out_of_order_rate,
                )

                try:
                    async with tasks_queue.iterator() as queue_iter:
                        async for message in queue_iter:
                            if stop_event.is_set():
                                break
                            await sem.acquire()
                            task = asyncio.create_task(
                                _process_with_limit(message, events_exchange, config, sem)
                            )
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
            if stop_event.is_set():
                break
            failure_attempt += 1
            delay = backoff.delay(failure_attempt)
            logger.warning(
                "Worker connection error (%s); reconnecting in %.2fs",
                redact_url_credentials(str(exc)),
                delay,
            )
            await asyncio.sleep(delay)


def main(argv: list[str] | None = None) -> None:
    config = parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, config.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    asyncio.run(run_worker(config))


if __name__ == "__main__":
    main()
