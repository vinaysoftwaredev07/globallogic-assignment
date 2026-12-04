from __future__ import annotations

import asyncio
import contextlib
import re
import uuid

import httpx

from control_plane.config import Settings
from control_plane.main import create_app
from worker.main import WorkerConfig, run_worker

ISO_MS_Z_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$")


def assert_singular_envelope(body: dict, *, expected_status: bool) -> None:
    assert set(body.keys()) == {"status", "data", "error", "metadata"}
    assert body["status"] is expected_status
    meta = body["metadata"]
    assert {"metadata", "steps", "retries", "sse"}.issubset(meta.keys())
    assert ISO_MS_Z_RE.match(meta["metadata"]["timestamp"])
    if expected_status:
        assert body["error"] is None
        assert body["data"] is not None
    else:
        assert body["data"] is None
        assert body["error"] is not None
        assert "code" in body["error"]
        assert "errors" in body["error"]


async def _wait_for_tenant_status(
    client: httpx.AsyncClient,
    tenant_id: str,
    target_status: str,
    max_wait_seconds: float = 10.0,
) -> dict:
    deadline = asyncio.get_running_loop().time() + max_wait_seconds
    while asyncio.get_running_loop().time() < deadline:
        resp = await client.get(f"/api/v1/tenants/{tenant_id}")
        assert resp.status_code == 200
        body = resp.json()
        assert_singular_envelope(body, expected_status=True)
        tenant = body["data"]["tenant"]
        if tenant["status"] == target_status:
            return tenant
        await asyncio.sleep(0.05)
    raise AssertionError(f"Tenant {tenant_id} did not reach status {target_status!r} in time")


async def test_full_end_to_end_lifecycle_with_worker(clean_env: Settings) -> None:
    app = create_app(clean_env, start_background_workers=True)
    worker_cfg = WorkerConfig(
        rabbitmq_url=clean_env.rabbitmq_url,
        fail_rate=0.0,
        min_delay_ms=30,
        max_delay_ms=60,
        duplicate_rate=0.0,
        out_of_order_rate=0.0,
        log_level="WARNING",
    )

    async with app.router.lifespan_context(app):
        worker_task = asyncio.create_task(run_worker(worker_cfg))
        try:
            transport = httpx.ASGITransport(app=app)
            auth_headers = {"Authorization": f"Bearer {clean_env.api_access_token}"}
            async with httpx.AsyncClient(
                transport=transport, base_url="http://test", headers=auth_headers
            ) as client:
                # 1. Create tenant -> provisioning (v1), deploy task accepted
                create_resp = await client.post(
                    "/api/v1/tenants",
                    json={"slug": "acme-prod", "name": "Acme Production"},
                )
                assert create_resp.status_code == 201
                create_body = create_resp.json()
                assert_singular_envelope(create_body, expected_status=True)
                tenant = create_body["data"]["tenant"]
                deploy_task = create_body["data"]["task"]
                assert tenant["status"] == "provisioning"
                assert tenant["version"] == 1
                assert deploy_task["type"] == "deploy"
                assert deploy_task["status"] == "accepted"
                assert ISO_MS_Z_RE.match(tenant["created_at"])
                assert ISO_MS_Z_RE.match(deploy_task["created_at"])

                tenant_id = tenant["id"]

                # Wait for worker to finish deploy -> active (v2)
                active_tenant = await _wait_for_tenant_status(client, tenant_id, "active")
                assert active_tenant["version"] == 2

                # Check task reached done
                task_resp = await client.get(f"/api/v1/tasks/{deploy_task['id']}")
                assert task_resp.status_code == 200
                assert task_resp.json()["data"]["task"]["status"] == "done"

                # 2. PATCH active tenant -> updating (v3) -> active (v4)
                patch_resp = await client.patch(
                    f"/api/v1/tenants/{tenant_id}",
                    json={"name": "Acme Updated", "version": 2},
                )
                assert patch_resp.status_code == 202
                patch_body = patch_resp.json()
                assert_singular_envelope(patch_body, expected_status=True)
                assert patch_body["data"]["tenant"]["status"] == "updating"
                assert patch_body["data"]["tenant"]["version"] == 3
                assert patch_body["data"]["tenant"]["name"] == "Acme Updated"
                assert patch_body["data"]["task"]["type"] == "update"

                updated_tenant = await _wait_for_tenant_status(client, tenant_id, "active")
                assert updated_tenant["version"] == 4

                # 3. DELETE active tenant -> destroying (v5) -> destroyed (v6)
                del_resp = await client.delete(f"/api/v1/tenants/{tenant_id}")
                assert del_resp.status_code == 202
                del_body = del_resp.json()
                assert_singular_envelope(del_body, expected_status=True)
                assert del_body["data"]["tenant"]["status"] == "destroying"
                assert del_body["data"]["tenant"]["version"] == 5
                assert del_body["data"]["task"]["type"] == "destroy"

                destroyed_tenant = await _wait_for_tenant_status(client, tenant_id, "destroyed")
                assert destroyed_tenant["version"] == 6

                # 4. Slug remains unique even after tenant is destroyed
                dup_resp = await client.post(
                    "/api/v1/tenants",
                    json={"slug": "acme-prod", "name": "Reuse Attempt"},
                )
                assert dup_resp.status_code == 409
                dup_body = dup_resp.json()
                assert_singular_envelope(dup_body, expected_status=False)
                assert dup_body["error"]["code"] == "tenant_already_exists"

                # 5. List tasks filtered by tenant_id -> 3 tasks total
                tasks_resp = await client.get(f"/api/v1/tasks?tenant_id={tenant_id}")
                assert tasks_resp.status_code == 200
                tasks_body = tasks_resp.json()
                assert_singular_envelope(tasks_body, expected_status=True)
                assert len(tasks_body["data"]["items"]) == 3
                assert tasks_body["metadata"]["metadata"]["pagination"]["total"] == 3
        finally:
            worker_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await worker_task


async def test_failed_deploy_and_delete_from_failed(clean_env: Settings) -> None:
    app = create_app(clean_env, start_background_workers=True)
    worker_cfg = WorkerConfig(
        rabbitmq_url=clean_env.rabbitmq_url,
        fail_rate=1.0,
        min_delay_ms=20,
        max_delay_ms=40,
        duplicate_rate=0.0,
        out_of_order_rate=0.0,
        log_level="WARNING",
    )

    async with app.router.lifespan_context(app):
        worker_task = asyncio.create_task(run_worker(worker_cfg))
        try:
            transport = httpx.ASGITransport(app=app)
            auth_headers = {"Authorization": f"Bearer {clean_env.api_access_token}"}
            async with httpx.AsyncClient(
                transport=transport, base_url="http://test", headers=auth_headers
            ) as client:
                create_resp = await client.post(
                    "/api/v1/tenants",
                    json={"slug": "failing-org", "name": "Failing Org"},
                )
                assert create_resp.status_code == 201
                tenant_id = create_resp.json()["data"]["tenant"]["id"]

                failed_tenant = await _wait_for_tenant_status(client, tenant_id, "failed")
                assert failed_tenant["version"] == 2

                # PATCH from failed must be rejected with tenant_update_not_allowed
                patch_resp = await client.patch(
                    f"/api/v1/tenants/{tenant_id}",
                    json={"name": "Cannot Update", "version": 2},
                )
                assert patch_resp.status_code == 409
                assert patch_resp.json()["error"]["code"] == "tenant_update_not_allowed"

                # DELETE from failed IS allowed per state machine
                del_resp = await client.delete(f"/api/v1/tenants/{tenant_id}")
                assert del_resp.status_code == 202
                assert del_resp.json()["data"]["tenant"]["status"] == "destroying"
                assert del_resp.json()["data"]["tenant"]["version"] == 3
        finally:
            worker_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await worker_task


async def test_api_guards_errors_and_idempotency_key(
    api_client: tuple[httpx.AsyncClient, Settings],
) -> None:
    client, _ = api_client

    # Not found errors
    missing_id = str(uuid.uuid4())
    r1 = await client.get(f"/api/v1/tenants/{missing_id}")
    assert r1.status_code == 404
    assert_singular_envelope(r1.json(), expected_status=False)
    assert r1.json()["error"]["code"] == "tenant_not_found"

    r2 = await client.get(f"/api/v1/tasks/{missing_id}")
    assert r2.status_code == 404
    assert_singular_envelope(r2.json(), expected_status=False)
    assert r2.json()["error"]["code"] == "task_not_found"

    # Tasks are strictly read-only
    r_ro = await client.post("/api/v1/tasks", json={})
    assert r_ro.status_code == 405
    assert_singular_envelope(r_ro.json(), expected_status=False)

    # Create with Idempotency-Key
    idem_headers = {"Idempotency-Key": "req-create-beta-001"}
    p1 = await client.post(
        "/api/v1/tenants",
        json={"slug": "beta-env", "name": "Beta Env"},
        headers=idem_headers,
    )
    assert p1.status_code == 201
    p1_body = p1.json()
    assert p1_body["metadata"]["metadata"]["idempotent_replay"] is False
    tenant_id = p1_body["data"]["tenant"]["id"]

    # Exact replay returns identical tenant/task with idempotent_replay=True
    p2 = await client.post(
        "/api/v1/tenants",
        json={"slug": "beta-env", "name": "Beta Env"},
        headers=idem_headers,
    )
    assert p2.status_code == 201
    p2_body = p2.json()
    assert p2_body["data"]["tenant"]["id"] == tenant_id
    assert p2_body["metadata"]["metadata"]["idempotent_replay"] is True

    # Reusing key with different payload fails with 422 idempotency_key_conflict
    p3 = await client.post(
        "/api/v1/tenants",
        json={"slug": "gamma-env", "name": "Gamma Env"},
        headers=idem_headers,
    )
    assert p3.status_code == 422
    assert p3.json()["error"]["code"] == "idempotency_key_conflict"

    # Tenant in provisioning rejects PATCH & DELETE with tenant_update_not_allowed
    patch_prov = await client.patch(
        f"/api/v1/tenants/{tenant_id}",
        json={"name": "Nope", "version": 1},
    )
    assert patch_prov.status_code == 409
    assert patch_prov.json()["error"]["code"] == "tenant_update_not_allowed"

    del_prov = await client.delete(f"/api/v1/tenants/{tenant_id}")
    assert del_prov.status_code == 409
    assert del_prov.json()["error"]["code"] == "tenant_update_not_allowed"

    # Version conflict check when wrong version supplied
    patch_stale = await client.patch(
        f"/api/v1/tenants/{tenant_id}",
        json={"name": "Stale", "version": 99},
    )
    assert patch_stale.status_code == 409
    assert patch_stale.json()["error"]["code"] == "tenant_version_conflict"


async def test_security_headers_and_body_limits(
    api_client: tuple[httpx.AsyncClient, Settings],
) -> None:
    client, _ = api_client

    hz = await client.get("/healthz", headers={"X-Request-Id": "safe-req-1"})
    assert hz.status_code == 200
    assert hz.headers["X-Request-Id"] == "safe-req-1"
    assert hz.headers["X-Content-Type-Options"] == "nosniff"
    assert hz.headers["X-Frame-Options"] == "DENY"
    assert hz.headers["Cache-Control"] == "no-store"
    assert hz.headers["Referrer-Policy"] == "no-referrer"
    assert hz.headers["Content-Security-Policy"] == "default-src 'none'; frame-ancestors 'none'"

    docs = await client.get("/docs")
    assert docs.status_code == 200
    assert "https://cdn.jsdelivr.net" in docs.headers["Content-Security-Policy"]
    assert "https://fastapi.tiangolo.com" in docs.headers["Content-Security-Policy"]

    hz_unsafe = await client.get("/healthz", headers={"X-Request-Id": "bad header value!"})
    assert hz_unsafe.status_code == 200
    assert uuid.UUID(hz_unsafe.headers["X-Request-Id"]).version == 4

    bad_idem = await client.post(
        "/api/v1/tenants",
        json={"slug": "idem-bad", "name": "Bad Key"},
        headers={"Idempotency-Key": "invalid key with spaces"},
    )
    assert bad_idem.status_code == 422
    assert_singular_envelope(bad_idem.json(), expected_status=False)

    oversized = await client.post(
        "/api/v1/tenants",
        content=b'{"slug":"big","name":"' + (b"a" * 70_000) + b'"}',
        headers={"Content-Type": "application/json"},
    )
    assert oversized.status_code == 413
    assert_singular_envelope(oversized.json(), expected_status=False)
    assert oversized.json()["error"]["code"] == "payload_too_large"


async def test_list_tenants_filtering_and_pagination(
    api_client: tuple[httpx.AsyncClient, Settings],
) -> None:
    client, _ = api_client

    await client.post("/api/v1/tenants", json={"slug": "alpha-one", "name": "Alpha"})
    await client.post("/api/v1/tenants", json={"slug": "bravo-two", "name": "Bravo"})

    page = await client.get("/api/v1/tenants?limit=1&offset=0")
    assert page.status_code == 200
    assert_singular_envelope(page.json(), expected_status=True)
    assert len(page.json()["data"]["items"]) == 1
    assert page.json()["metadata"]["metadata"]["pagination"]["total"] == 2

    filtered = await client.get("/api/v1/tenants?slug=bravo-two&status=provisioning")
    assert filtered.status_code == 200
    assert len(filtered.json()["data"]["items"]) == 1
    assert filtered.json()["data"]["items"][0]["slug"] == "bravo-two"

    past_end = await client.get("/api/v1/tenants?limit=10&offset=50")
    assert past_end.status_code == 200
    assert past_end.json()["data"]["items"] == []
    assert past_end.json()["metadata"]["metadata"]["pagination"]["total"] == 2


async def test_readyz_reflects_broker_connection_state(clean_env: Settings) -> None:
    no_bg_app = create_app(clean_env, start_background_workers=False)
    async with no_bg_app.router.lifespan_context(no_bg_app):
        transport = httpx.ASGITransport(app=no_bg_app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            rz_down = await client.get("/readyz")
            assert rz_down.status_code == 503
            assert rz_down.json()["status"] is False
            assert rz_down.json()["data"]["database"] == "ready"
            assert rz_down.json()["data"]["rabbitmq"] == "unavailable"

    bg_app = create_app(clean_env, start_background_workers=True)
    async with bg_app.router.lifespan_context(bg_app):
        transport = httpx.ASGITransport(app=bg_app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            deadline = asyncio.get_running_loop().time() + 5.0
            ready = False
            while asyncio.get_running_loop().time() < deadline:
                rz_up = await client.get("/readyz")
                if rz_up.status_code == 200:
                    assert rz_up.json()["status"] is True
                    assert rz_up.json()["data"] == {"database": "ready", "rabbitmq": "ready"}
                    ready = True
                    break
                await asyncio.sleep(0.05)
            assert ready is True
