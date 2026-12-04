from __future__ import annotations

import os
import secrets
from collections.abc import AsyncIterator

import aio_pika
import httpx
import pytest
from sqlalchemy import text

from control_plane.config import Settings
from control_plane.main import create_app
from control_plane.messaging.topology import (
    INBOUND_PROGRESS_DLQ,
    INBOUND_PROGRESS_QUEUE,
    OUTBOUND_TASKS_QUEUE,
    declare_topology,
)


def get_test_settings() -> Settings:
    return Settings(
        DATABASE_URL=os.environ["DATABASE_URL"],
        RABBITMQ_URL=os.environ["RABBITMQ_URL"],
        API_ACCESS_TOKEN=os.environ.get("API_ACCESS_TOKEN") or secrets.token_urlsafe(24),
        API_READONLY_TOKEN=os.environ.get("API_READONLY_TOKEN") or secrets.token_urlsafe(24),
        API_CLIENT_SECRET=os.environ.get("API_CLIENT_SECRET") or secrets.token_urlsafe(24),
        LOG_LEVEL="WARNING",
        OUTBOX_POLL_INTERVAL_SECONDS=0.1,
    )


async def reset_state(settings: Settings) -> None:
    """Truncate DB tables and purge RabbitMQ queues for deterministic test isolation."""
    app = create_app(settings, start_background_workers=False)
    async with app.state.session_factory() as session, session.begin():
        await session.execute(
            text(
                "TRUNCATE TABLE idempotency_keys, processed_events, outbox_events, tasks, tenants "
                "RESTART IDENTITY CASCADE"
            )
        )
    await app.state.engine.dispose()

    connection = await aio_pika.connect_robust(settings.rabbitmq_url)
    async with connection:
        channel = await connection.channel()
        _, tasks_q, progress_q, dlq_q = await declare_topology(channel)
        await tasks_q.purge()
        await progress_q.purge()
        await dlq_q.purge()
        assert tasks_q.name == OUTBOUND_TASKS_QUEUE
        assert progress_q.name == INBOUND_PROGRESS_QUEUE
        assert dlq_q.name == INBOUND_PROGRESS_DLQ


@pytest.fixture
async def clean_env() -> AsyncIterator[Settings]:
    settings = get_test_settings()
    await reset_state(settings)
    yield settings


@pytest.fixture
async def api_client(clean_env: Settings) -> AsyncIterator[tuple[httpx.AsyncClient, Settings]]:
    app = create_app(clean_env, start_background_workers=False)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://test",
            headers={"Authorization": f"Bearer {clean_env.api_access_token}"},
        ) as client:
            client.app_instance = app  # type: ignore[attr-defined]
            yield client, clean_env
