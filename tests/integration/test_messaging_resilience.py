from __future__ import annotations

import asyncio
import json
import uuid

import aio_pika
import httpx
from aio_pika import DeliveryMode, Message
from sqlalchemy import func, select

from control_plane.config import Settings
from control_plane.db.models import OutboxEventModel
from control_plane.main import create_app
from control_plane.messaging.outbox_relay import OutboxRelay
from control_plane.messaging.topology import (
    EVENTS_EXCHANGE,
    INBOUND_PROGRESS_DLQ,
    INBOUND_PROGRESS_ROUTING_KEY,
    OUTBOUND_TASKS_QUEUE,
    declare_topology,
)


async def test_outbox_never_publishes_on_rollback_and_recovers_after_broker_outage(
    api_client: tuple[httpx.AsyncClient, Settings],
) -> None:
    client, settings = api_client
    app = client.app_instance  # type: ignore[attr-defined]

    # Create first tenant (no background relay running yet)
    r1 = await client.post("/api/v1/tenants", json={"slug": "outbox-one", "name": "One"})
    assert r1.status_code == 201
    task_id = r1.json()["data"]["task"]["id"]

    # Attempt conflicting duplicate create -> rolls back -> must add 0 new outbox rows
    r_dup = await client.post("/api/v1/tenants", json={"slug": "outbox-one", "name": "Dup"})
    assert r_dup.status_code == 409

    async with app.state.session_factory() as session:
        outbox_count = await session.scalar(select(func.count()).select_from(OutboxEventModel))
        assert outbox_count == 1

    # Simulate broken broker URL first: relay records failed attempt without marking published_at
    broken_relay = OutboxRelay(
        session_factory=app.state.session_factory,
        rabbitmq_url="amqp://127.0.0.1:59999/",
    )
    assert await broken_relay.flush_once() == 0

    # Wait brief moment or verify unpublished row still pending
    async with app.state.session_factory() as session:
        row = (await session.scalars(select(OutboxEventModel))).one()
        assert row.published_at is None

    # Healthy relay flushes after commit and delivers exact task payload
    healthy_relay = OutboxRelay(
        session_factory=app.state.session_factory,
        rabbitmq_url=settings.rabbitmq_url,
    )
    try:
        flushed = await healthy_relay.flush_once()
        assert flushed == 1
    finally:
        await healthy_relay.close()

    connection = await aio_pika.connect_robust(settings.rabbitmq_url)
    async with connection:
        channel = await connection.channel()
        _, tasks_queue, _, _ = await declare_topology(channel)
        msg = await tasks_queue.get(timeout=2.0)
        assert msg is not None
        payload = json.loads(msg.body.decode("utf-8"))
        assert payload["id"] == task_id
        assert payload["event_id"] == task_id
        assert payload["type"] == "deploy"
        assert payload["status"] == "accepted"
        assert "tenant_id" in payload
        await msg.ack()

        # Confirm no second message was published from the rolled-back request
        empty_msg = await tasks_queue.get(fail=False)
        assert empty_msg is None


async def test_consumer_idempotency_order_tolerance_and_poison_dlq(
    clean_env: Settings,
) -> None:
    app = create_app(clean_env, start_background_workers=True)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        auth_headers = {"Authorization": f"Bearer {clean_env.api_access_token}"}
        async with httpx.AsyncClient(
            transport=transport, base_url="http://test", headers=auth_headers
        ) as client:
            create_resp = await client.post(
                "/api/v1/tenants",
                json={"slug": "msg-resilience", "name": "Resilience"},
            )
            assert create_resp.status_code == 201
            tenant_id = create_resp.json()["data"]["tenant"]["id"]
            task_id = create_resp.json()["data"]["task"]["id"]

            connection = await aio_pika.connect_robust(clean_env.rabbitmq_url)
            async with connection:
                channel = await connection.channel(publisher_confirms=True)
                events_exchange, tasks_queue, _, dlq_queue = await declare_topology(channel)

                # Drain outbound task message so no external worker interferes
                outbound = await tasks_queue.get(timeout=3.0)
                assert outbound is not None
                await outbound.ack()

                # 1. Publish poison messages (bad JSON, invalid schema, unknown task_id, oversized)
                for bad_body in (
                    b"{not-valid-json",
                    b'{"unexpected": "fields"}',
                    b"x" * 70_000,
                    json.dumps(
                        {
                            "event_id": str(uuid.uuid4()),
                            "task_id": str(uuid.uuid4()),
                            "status": "done",
                        }
                    ).encode("utf-8"),
                ):
                    await events_exchange.publish(
                        Message(body=bad_body, delivery_mode=DeliveryMode.PERSISTENT),
                        routing_key=INBOUND_PROGRESS_ROUTING_KEY,
                    )

                # 2. Out-of-order: deliver `done` BEFORE `in_progress`, AND deliver `done` twice!
                done_event_id = str(uuid.uuid4())
                done_body = json.dumps(
                    {
                        "event_id": done_event_id,
                        "task_id": task_id,
                        "status": "done",
                    }
                ).encode("utf-8")
                await events_exchange.publish(
                    Message(body=done_body, delivery_mode=DeliveryMode.PERSISTENT),
                    routing_key=INBOUND_PROGRESS_ROUTING_KEY,
                )
                # Duplicate exact same event_id
                await events_exchange.publish(
                    Message(body=done_body, delivery_mode=DeliveryMode.PERSISTENT),
                    routing_key=INBOUND_PROGRESS_ROUTING_KEY,
                )

                # Stale in_progress arriving AFTER done (different event_id)
                stale_in_progress = json.dumps(
                    {
                        "event_id": str(uuid.uuid4()),
                        "task_id": task_id,
                        "status": "in_progress",
                    }
                ).encode("utf-8")
                await events_exchange.publish(
                    Message(body=stale_in_progress, delivery_mode=DeliveryMode.PERSISTENT),
                    routing_key=INBOUND_PROGRESS_ROUTING_KEY,
                )

                # Conflicting failed update arriving AFTER done (different event_id)
                stale_failed = json.dumps(
                    {
                        "event_id": str(uuid.uuid4()),
                        "task_id": task_id,
                        "status": "failed",
                        "reason": "late failure",
                    }
                ).encode("utf-8")
                await events_exchange.publish(
                    Message(body=stale_failed, delivery_mode=DeliveryMode.PERSISTENT),
                    routing_key=INBOUND_PROGRESS_ROUTING_KEY,
                )

                # Wait for consumer to settle all messages
                deadline = asyncio.get_running_loop().time() + 5.0
                while asyncio.get_running_loop().time() < deadline:
                    t_resp = await client.get(f"/api/v1/tenants/{tenant_id}")
                    if t_resp.json()["data"]["tenant"]["status"] == "active":
                        break
                    await asyncio.sleep(0.05)

                # Give consumer a brief beat to process the trailing stale updates too
                await asyncio.sleep(0.25)

                final_tenant = (await client.get(f"/api/v1/tenants/{tenant_id}")).json()["data"][
                    "tenant"
                ]
                final_task = (await client.get(f"/api/v1/tasks/{task_id}")).json()["data"]["task"]

                # Tenant transitioned once (v1 -> v2) and never regressed
                assert final_tenant["status"] == "active"
                assert final_tenant["version"] == 2
                assert final_task["status"] == "done"

                # Verify all 4 poison messages were dead-lettered into DLQ without killing consumer
                dlq_count = 0
                for _ in range(4):
                    dlq_msg = await dlq_queue.get(timeout=2.0, fail=False)
                    if dlq_msg is not None:
                        dlq_count += 1
                        await dlq_msg.ack()
                assert dlq_count == 4

                assert EVENTS_EXCHANGE == "controlplane.events"
                assert OUTBOUND_TASKS_QUEUE == "tenant.tasks"
                assert INBOUND_PROGRESS_DLQ == "tenant.task_updates.dlq"
