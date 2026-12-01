from __future__ import annotations

import asyncio
import json
import uuid

import httpx
from sqlalchemy import func, select

from control_plane.config import Settings
from control_plane.db.models import TaskModel, TenantModel
from control_plane.messaging.progress_consumer import process_progress_payload


async def test_concurrent_creates_with_same_slug_yield_single_winner(
    api_client: tuple[httpx.AsyncClient, Settings],
) -> None:
    client, _ = api_client

    async def create_once(idx: int) -> httpx.Response:
        return await client.post(
            "/api/v1/tenants",
            json={"slug": "race-slug", "name": f"Race Tenant {idx}"},
        )

    responses = await asyncio.gather(*(create_once(i) for i in range(10)))
    statuses = [r.status_code for r in responses]
    assert statuses.count(201) == 1
    assert statuses.count(409) == 9

    for resp in responses:
        if resp.status_code == 409:
            body = resp.json()
            assert body["status"] is False
            assert body["error"]["code"] == "tenant_already_exists"

    app = client.app_instance  # type: ignore[attr-defined]
    async with app.state.session_factory() as session:
        tenant_count = await session.scalar(select(func.count()).select_from(TenantModel))
        task_count = await session.scalar(select(func.count()).select_from(TaskModel))
        assert tenant_count == 1
        assert task_count == 1


async def test_concurrent_patches_with_same_version_allow_only_one(
    api_client: tuple[httpx.AsyncClient, Settings],
) -> None:
    client, _ = api_client
    app = client.app_instance  # type: ignore[attr-defined]

    # Create tenant and move deploy task to done so tenant is active (version 2)
    create_resp = await client.post(
        "/api/v1/tenants",
        json={"slug": "patch-race", "name": "Patch Race"},
    )
    assert create_resp.status_code == 201
    tenant_id = create_resp.json()["data"]["tenant"]["id"]
    deploy_task_id = create_resp.json()["data"]["task"]["id"]

    done_payload = json.dumps(
        {
            "event_id": str(uuid.uuid4()),
            "task_id": deploy_task_id,
            "status": "done",
        }
    ).encode("utf-8")
    assert await process_progress_payload(done_payload, app.state.session_factory) == "ack"

    # Fire 10 simultaneous PATCHes with version=2
    async def patch_once(idx: int) -> httpx.Response:
        return await client.patch(
            f"/api/v1/tenants/{tenant_id}",
            json={"name": f"Winner {idx}", "version": 2},
        )

    responses = await asyncio.gather(*(patch_once(i) for i in range(10)))
    statuses = [r.status_code for r in responses]
    assert statuses.count(202) == 1
    assert statuses.count(409) == 9

    for resp in responses:
        if resp.status_code == 409:
            assert resp.json()["error"]["code"] == "tenant_version_conflict"

    # Verify tenant moved to updating v3 and only 1 open task exists
    get_resp = await client.get(f"/api/v1/tenants/{tenant_id}")
    assert get_resp.json()["data"]["tenant"]["status"] == "updating"
    assert get_resp.json()["data"]["tenant"]["version"] == 3

    async with app.state.session_factory() as session:
        open_tasks = await session.scalar(
            select(func.count())
            .select_from(TaskModel)
            .where(
                TaskModel.tenant_id == uuid.UUID(tenant_id),
                TaskModel.status.in_(["accepted", "in_progress"]),
            )
        )
        assert open_tasks == 1


async def test_concurrent_deletes_allow_only_one(
    api_client: tuple[httpx.AsyncClient, Settings],
) -> None:
    client, _ = api_client
    app = client.app_instance  # type: ignore[attr-defined]

    create_resp = await client.post(
        "/api/v1/tenants",
        json={"slug": "delete-race", "name": "Delete Race"},
    )
    tenant_id = create_resp.json()["data"]["tenant"]["id"]
    deploy_task_id = create_resp.json()["data"]["task"]["id"]

    done_payload = json.dumps(
        {
            "event_id": str(uuid.uuid4()),
            "task_id": deploy_task_id,
            "status": "done",
        }
    ).encode("utf-8")
    assert await process_progress_payload(done_payload, app.state.session_factory) == "ack"

    responses = await asyncio.gather(
        *(client.delete(f"/api/v1/tenants/{tenant_id}") for _ in range(5))
    )
    statuses = [r.status_code for r in responses]
    assert statuses.count(202) == 1
    assert statuses.count(409) == 4
    for resp in responses:
        if resp.status_code == 409:
            assert resp.json()["error"]["code"] == "tenant_update_not_allowed"


async def test_concurrent_idempotency_key_creates_single_tenant(
    api_client: tuple[httpx.AsyncClient, Settings],
) -> None:
    client, _ = api_client
    app = client.app_instance  # type: ignore[attr-defined]
    idem_key = f"concurrent-idem-{uuid.uuid4()}"

    async def post_with_same_key() -> httpx.Response:
        return await client.post(
            "/api/v1/tenants",
            json={"slug": "idem-race-01", "name": "Idem Race"},
            headers={"Idempotency-Key": idem_key},
        )

    responses = await asyncio.gather(*(post_with_same_key() for _ in range(10)))
    assert all(r.status_code == 201 for r in responses)

    tenant_ids = {r.json()["data"]["tenant"]["id"] for r in responses}
    task_ids = {r.json()["data"]["task"]["id"] for r in responses}
    replays = [r.json()["metadata"]["metadata"]["idempotent_replay"] for r in responses]

    assert len(tenant_ids) == 1
    assert len(task_ids) == 1
    assert replays.count(False) == 1
    assert replays.count(True) == 9

    # Different payload with same Idempotency-Key fails with 422 idempotency_key_conflict
    conflict = await client.post(
        "/api/v1/tenants",
        json={"slug": "idem-race-02", "name": "Different"},
        headers={"Idempotency-Key": idem_key},
    )
    assert conflict.status_code == 422
    assert conflict.json()["error"]["code"] == "idempotency_key_conflict"

    async with app.state.session_factory() as session:
        tenant_count = await session.scalar(select(func.count()).select_from(TenantModel))
        task_count = await session.scalar(select(func.count()).select_from(TaskModel))
        assert tenant_count == 1
        assert task_count == 1
