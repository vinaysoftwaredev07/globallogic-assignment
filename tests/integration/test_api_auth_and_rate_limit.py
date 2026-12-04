from __future__ import annotations

import asyncio

import httpx

from control_plane.config import Settings
from control_plane.main import create_app


async def test_authentication_and_scope_authorization_across_routes(
    clean_env: Settings,
) -> None:
    app = create_app(clean_env, start_background_workers=False)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            # Unauthenticated requests to API routes fail with 401
            for method, path in (
                ("GET", "/api/v1/tenants"),
                ("POST", "/api/v1/tenants"),
                ("GET", "/api/v1/tasks"),
            ):
                resp = await client.request(method, path)
                assert resp.status_code == 401
                assert resp.headers["WWW-Authenticate"] == "Bearer"
                assert resp.json()["error"]["code"] == "unauthorized"

            # Wrong credentials fail with 401
            bad_bearer = await client.get(
                "/api/v1/tenants",
                headers={"Authorization": "Bearer wrong-token"},
            )
            assert bad_bearer.status_code == 401

            bad_secret = await client.get(
                "/api/v1/tenants",
                headers={"X-Client-Secret": "wrong-secret"},
            )
            assert bad_secret.status_code == 401

            # Read-only token can read tenants & tasks, but gets 403 on writes
            ro_headers = {"Authorization": f"Bearer {clean_env.api_readonly_token}"}
            assert (await client.get("/api/v1/tenants", headers=ro_headers)).status_code == 200
            assert (await client.get("/api/v1/tasks", headers=ro_headers)).status_code == 200

            ro_create = await client.post(
                "/api/v1/tenants",
                json={"slug": "ro-blocked", "name": "Blocked"},
                headers=ro_headers,
            )
            assert ro_create.status_code == 403
            assert ro_create.json()["error"]["code"] == "forbidden"

            # Client secret authenticates and authorizes tenant creation
            secret_headers = {"X-Client-Secret": clean_env.api_client_secret}
            created = await client.post(
                "/api/v1/tenants",
                json={"slug": "secret-org", "name": "Secret Org"},
                headers=secret_headers,
            )
            assert created.status_code == 201
            tenant_id = created.json()["data"]["tenant"]["id"]
            task_id = created.json()["data"]["task"]["id"]

            assert (
                await client.get(f"/api/v1/tenants/{tenant_id}", headers=ro_headers)
            ).status_code == 200
            assert (
                await client.get(f"/api/v1/tasks/{task_id}", headers=ro_headers)
            ).status_code == 200

            ro_patch = await client.patch(
                f"/api/v1/tenants/{tenant_id}",
                json={"version": 1, "name": "Nope"},
                headers=ro_headers,
            )
            assert ro_patch.status_code == 403

            ro_del = await client.delete(f"/api/v1/tenants/{tenant_id}", headers=ro_headers)
            assert ro_del.status_code == 403


async def test_per_route_rate_limiting_and_concurrent_burst(clean_env: Settings) -> None:
    strict_settings = clean_env.model_copy(
        update={
            "rate_limit_write_requests": 2,
            "rate_limit_read_requests": 3,
            "rate_limit_probe_requests": 2,
            "rate_limit_window_seconds": 60.0,
        }
    )
    app = create_app(strict_settings, start_background_workers=False)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        auth_headers = {"Authorization": f"Bearer {strict_settings.api_access_token}"}
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            # Concurrent burst on GET /api/v1/tenants allows exactly 3, rejects 2 with 429
            responses = await asyncio.gather(
                *(client.get("/api/v1/tenants", headers=auth_headers) for _ in range(5))
            )
            codes = [r.status_code for r in responses]
            assert codes.count(200) == 3
            assert codes.count(429) == 2

            for resp in responses:
                assert "X-RateLimit-Limit" in resp.headers
                assert "X-RateLimit-Remaining" in resp.headers
                assert "X-RateLimit-Reset" in resp.headers
                if resp.status_code == 429:
                    assert int(resp.headers["Retry-After"]) >= 1
                    assert resp.json()["error"]["code"] == "rate_limit_exceeded"

            # Separate route bucket: POST /api/v1/tenants still has its own 2-request quota
            r1 = await client.post(
                "/api/v1/tenants",
                json={"slug": "rl-one", "name": "RL One"},
                headers=auth_headers,
            )
            r2 = await client.post(
                "/api/v1/tenants",
                json={"slug": "rl-two", "name": "RL Two"},
                headers=auth_headers,
            )
            r3 = await client.post(
                "/api/v1/tenants",
                json={"slug": "rl-three", "name": "RL Three"},
                headers=auth_headers,
            )
            assert r1.status_code == 201
            assert r2.status_code == 201
            assert r3.status_code == 429

            # Probe route rate limit
            assert (await client.get("/healthz")).status_code == 200
            assert (await client.get("/healthz")).status_code == 200
            assert (await client.get("/healthz")).status_code == 429


async def test_auth_protect_probes_option(clean_env: Settings) -> None:
    locked_settings = clean_env.model_copy(update={"auth_protect_probes": True})
    app = create_app(locked_settings, start_background_workers=False)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            assert (await client.get("/healthz")).status_code == 401
            assert (await client.get("/readyz")).status_code == 401

            headers = {"X-Client-Secret": locked_settings.api_client_secret}
            assert (await client.get("/healthz", headers=headers)).status_code == 200
