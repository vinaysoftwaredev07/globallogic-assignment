from __future__ import annotations

from collections.abc import Callable, Coroutine
from typing import Any, Literal

from fastapi import Request, Response

from control_plane.api.auth import AuthPrincipal, CredentialVerifier, Scope
from control_plane.api.errors import ForbiddenError, RateLimitExceededError, UnauthorizedError
from control_plane.config import Settings
from control_plane.domain.rate_limit import RateLimiter, RateLimitRule

RateLimitTier = Literal["read", "write", "probe"]


def _resolve_rule(settings: Settings, tier: RateLimitTier) -> RateLimitRule:
    capacities = {
        "read": settings.rate_limit_read_requests,
        "write": settings.rate_limit_write_requests,
        "probe": settings.rate_limit_probe_requests,
    }
    return RateLimitRule(
        capacity=capacities[tier],
        window_seconds=settings.rate_limit_window_seconds,
    )


def _route_key(request: Request) -> str:
    route = request.scope.get("route")
    path_template = getattr(route, "path", request.url.path)
    return f"{request.method}:{path_template}"


def require_access(
    required_scope: Scope | None,
    *,
    tier: RateLimitTier,
    is_probe: bool = False,
) -> Callable[[Request, Response], Coroutine[Any, Any, AuthPrincipal | None]]:
    """Enforce per-route rate limits, authentication, and scope authorization."""

    async def _dependency(request: Request, response: Response) -> AuthPrincipal | None:
        settings: Settings = request.app.state.settings
        verifier: CredentialVerifier = request.app.state.credential_verifier
        rate_limiter: RateLimiter = request.app.state.rate_limiter

        principal = verifier.authenticate(
            authorization=request.headers.get("Authorization"),
            client_secret=request.headers.get("X-Client-Secret"),
        )

        if settings.rate_limit_enabled:
            client_host = request.client.host if request.client is not None else "unknown"
            caller_id = f"principal:{principal.subject}" if principal else f"ip:{client_host}"
            bucket_key = f"{caller_id}:{_route_key(request)}"
            decision = rate_limiter.consume(bucket_key, _resolve_rule(settings, tier))

            rl_headers = {
                "X-RateLimit-Limit": str(decision.limit),
                "X-RateLimit-Remaining": str(decision.remaining),
                "X-RateLimit-Reset": str(decision.reset_after_seconds),
            }
            request.state.rate_limit_headers = rl_headers
            response.headers.update(rl_headers)

            if not decision.allowed:
                raise RateLimitExceededError(
                    "Rate limit exceeded for this route; retry later",
                    headers={**rl_headers, "Retry-After": str(decision.retry_after_seconds)},
                )

        must_auth = (not is_probe) or settings.auth_protect_probes
        if must_auth:
            if principal is None:
                raise UnauthorizedError("Valid access token or client secret is required")
            if required_scope is not None and required_scope not in principal.scopes:
                raise ForbiddenError(
                    f"Insufficient permissions: '{required_scope.value}' scope required"
                )

        request.state.principal = principal
        return principal

    return _dependency
