from __future__ import annotations

import asyncio
import contextlib
import json
import logging
from collections.abc import AsyncIterator, Awaitable, Callable, MutableMapping
from typing import Any

from fastapi import FastAPI, status

from control_plane.api.auth import EnvCredentialVerifier
from control_plane.api.errors import build_error_payload, register_exception_handlers
from control_plane.api.routes import router
from control_plane.api.schemas import ErrorDetail
from control_plane.config import Settings
from control_plane.db.session import create_engine_and_sessionmaker
from control_plane.domain.rate_limit import TokenBucketRateLimiter
from control_plane.domain.security import sanitize_request_id
from control_plane.messaging.outbox_relay import OutboxRelay
from control_plane.messaging.progress_consumer import ProgressConsumer
from control_plane.services.tenant_service import TenantService

ASGIApp = Callable[
    [
        MutableMapping[str, Any],
        Callable[[], Awaitable[MutableMapping[str, Any]]],
        Callable[[MutableMapping[str, Any]], Awaitable[None]],
    ],
    Awaitable[None],
]

_SECURITY_HEADERS: tuple[tuple[bytes, bytes], ...] = (
    (b"x-content-type-options", b"nosniff"),
    (b"x-frame-options", b"DENY"),
    (b"referrer-policy", b"no-referrer"),
    (b"cache-control", b"no-store"),
    (b"permissions-policy", b"geolocation=(), microphone=(), camera=()"),
)
_API_CSP = b"default-src 'none'; frame-ancestors 'none'"
_DOCS_CSP = (
    b"default-src 'self'; "
    b"script-src 'self' https://cdn.jsdelivr.net 'unsafe-inline'; "
    b"worker-src 'self' blob:; "
    b"style-src 'self' https://cdn.jsdelivr.net https://fonts.googleapis.com 'unsafe-inline'; "
    b"font-src 'self' https://cdn.jsdelivr.net https://fonts.gstatic.com; "
    b"img-src 'self' data: https://fastapi.tiangolo.com; "
    b"connect-src 'self' https://cdn.jsdelivr.net; "
    b"frame-ancestors 'none'"
)
_DOCS_PATHS: frozenset[str] = frozenset({"/docs", "/docs/oauth2-redirect", "/redoc"})


class _BodyLimitExceededError(Exception):
    pass


class RequestContextMiddleware:
    """Validates X-Request-Id, caps request body size, and injects security headers."""

    def __init__(self, app: ASGIApp, *, max_request_body_bytes: int) -> None:
        self._app = app
        self._max_body_bytes = max_request_body_bytes

    async def __call__(
        self,
        scope: MutableMapping[str, Any],
        receive: Callable[[], Awaitable[MutableMapping[str, Any]]],
        send: Callable[[MutableMapping[str, Any]], Awaitable[None]],
    ) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return

        headers: list[tuple[bytes, bytes]] = list(scope.get("headers", []))
        raw_req_id = _extract_header(headers, b"x-request-id")
        req_id = sanitize_request_id(raw_req_id)
        state: dict[str, Any] = scope.setdefault("state", {})
        state["request_id"] = req_id
        req_id_bytes = req_id.encode("ascii")

        content_length_raw = _extract_header(headers, b"content-length")
        if content_length_raw is not None:
            try:
                content_length = int(content_length_raw)
            except ValueError:
                await _send_payload_error(
                    send=send,
                    status_code=status.HTTP_400_BAD_REQUEST,
                    code="bad_request",
                    message="Invalid Content-Length header",
                    request_id=req_id,
                )
                return
            if content_length < 0 or content_length > self._max_body_bytes:
                await _send_payload_error(
                    send=send,
                    status_code=status.HTTP_413_CONTENT_TOO_LARGE,
                    code="payload_too_large",
                    message=f"Request body exceeds maximum size of {self._max_body_bytes} bytes",
                    request_id=req_id,
                )
                return

        bytes_seen = 0
        response_started = False

        async def guarded_receive() -> MutableMapping[str, Any]:
            nonlocal bytes_seen
            message = await receive()
            if message["type"] == "http.request":
                chunk = message.get("body", b"")
                bytes_seen += len(chunk)
                if bytes_seen > self._max_body_bytes:
                    raise _BodyLimitExceededError()
            return message

        path = str(scope.get("path", ""))
        csp_header = _DOCS_CSP if path in _DOCS_PATHS else _API_CSP

        async def secured_send(message: MutableMapping[str, Any]) -> None:
            nonlocal response_started
            if message["type"] == "http.response.start":
                response_started = True
                resp_headers = list(message.get("headers", []))
                existing_names = {name.lower() for name, _ in resp_headers}
                if b"x-request-id" not in existing_names:
                    resp_headers.append((b"x-request-id", req_id_bytes))
                rl_headers: dict[str, str] = state.get("rate_limit_headers", {})
                for rl_name, rl_value in rl_headers.items():
                    encoded_name = rl_name.lower().encode("ascii")
                    if encoded_name not in existing_names:
                        resp_headers.append((encoded_name, rl_value.encode("ascii")))
                for sec_name, sec_value in _SECURITY_HEADERS:
                    if sec_name not in existing_names:
                        resp_headers.append((sec_name, sec_value))
                if b"content-security-policy" not in existing_names:
                    resp_headers.append((b"content-security-policy", csp_header))
                message["headers"] = resp_headers
            await send(message)

        try:
            await self._app(scope, guarded_receive, secured_send)
        except _BodyLimitExceededError:
            if not response_started:
                await _send_payload_error(
                    send=send,
                    status_code=status.HTTP_413_CONTENT_TOO_LARGE,
                    code="payload_too_large",
                    message=f"Request body exceeds maximum size of {self._max_body_bytes} bytes",
                    request_id=req_id,
                )


def _extract_header(headers: list[tuple[bytes, bytes]], target: bytes) -> str | None:
    for name, value in headers:
        if name.lower() == target:
            return value.decode("latin-1")
    return None


async def _send_payload_error(
    *,
    send: Callable[[MutableMapping[str, Any]], Awaitable[None]],
    status_code: int,
    code: str,
    message: str,
    request_id: str,
) -> None:
    body_dict = build_error_payload(
        request_id=request_id,
        code=code,
        message=message,
        errors=[ErrorDetail(code=code, message=message)],
    )
    body_bytes = json.dumps(body_dict).encode("utf-8")
    resp_headers: list[tuple[bytes, bytes]] = [
        (b"content-type", b"application/json"),
        (b"content-length", str(len(body_bytes)).encode("ascii")),
        (b"x-request-id", request_id.encode("ascii")),
        *_SECURITY_HEADERS,
        (b"content-security-policy", _API_CSP),
    ]
    await send({"type": "http.response.start", "status": status_code, "headers": resp_headers})
    await send({"type": "http.response.body", "body": body_bytes, "more_body": False})


def configure_logging(level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )


def create_app(
    settings: Settings | None = None,
    *,
    start_background_workers: bool = True,
) -> FastAPI:
    """Build and configure the FastAPI control plane application."""
    cfg = settings or Settings()
    configure_logging(cfg.log_level)

    engine, session_factory = create_engine_and_sessionmaker(
        cfg.database_url,
        pool_size=cfg.db_pool_size,
        max_overflow=cfg.db_max_overflow,
        pool_recycle_seconds=cfg.db_pool_recycle_seconds,
        statement_timeout_ms=cfg.db_statement_timeout_ms,
        lock_timeout_ms=cfg.db_lock_timeout_ms,
    )
    outbox_relay = OutboxRelay(
        session_factory=session_factory,
        rabbitmq_url=cfg.rabbitmq_url,
        poll_interval_seconds=cfg.outbox_poll_interval_seconds,
        batch_size=cfg.outbox_batch_size,
    )
    progress_consumer = ProgressConsumer(
        session_factory=session_factory,
        rabbitmq_url=cfg.rabbitmq_url,
        prefetch_count=cfg.consumer_prefetch_count,
        max_message_bytes=cfg.max_message_bytes,
    )
    tenant_service = TenantService(
        session_factory=session_factory,
        outbox_relay=outbox_relay,
    )
    credential_verifier = EnvCredentialVerifier(
        access_token=cfg.api_access_token,
        readonly_token=cfg.api_readonly_token,
        client_secret=cfg.api_client_secret,
    )
    rate_limiter = TokenBucketRateLimiter(max_buckets=cfg.rate_limit_max_buckets)

    @contextlib.asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        relay_task: asyncio.Task[None] | None = None
        consumer_task: asyncio.Task[None] | None = None
        if start_background_workers:
            relay_task = asyncio.create_task(outbox_relay.run(), name="outbox-relay")
            consumer_task = asyncio.create_task(progress_consumer.run(), name="progress-consumer")
        try:
            yield
        finally:
            await outbox_relay.close()
            await progress_consumer.close()
            for bg_task in (relay_task, consumer_task):
                if bg_task is not None:
                    bg_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await bg_task
            await engine.dispose()

    app = FastAPI(
        title="Tenant Provisioning Control Plane",
        version="0.1.0",
        lifespan=lifespan,
    )
    app.state.settings = cfg
    app.state.engine = engine
    app.state.session_factory = session_factory
    app.state.outbox_relay = outbox_relay
    app.state.progress_consumer = progress_consumer
    app.state.tenant_service = tenant_service
    app.state.credential_verifier = credential_verifier
    app.state.rate_limiter = rate_limiter

    app.add_middleware(
        RequestContextMiddleware,
        max_request_body_bytes=cfg.max_request_body_bytes,
    )

    register_exception_handlers(app)
    app.include_router(router)
    return app


def get_asgi_app() -> FastAPI:
    return create_app()
