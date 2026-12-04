from __future__ import annotations

import secrets

import pytest
from pydantic import ValidationError

from control_plane.api.auth import ADMIN_SCOPES, READONLY_SCOPES, EnvCredentialVerifier
from control_plane.config import Settings
from control_plane.domain.rate_limit import RateLimitRule, TokenBucketRateLimiter


def test_token_bucket_refill_and_lru_eviction() -> None:
    now = 100.0

    def clock() -> float:
        return now

    limiter = TokenBucketRateLimiter(max_buckets=2, clock=clock)
    rule = RateLimitRule(capacity=2, window_seconds=10.0)

    d1 = limiter.consume("k1", rule)
    d2 = limiter.consume("k1", rule)
    d3 = limiter.consume("k1", rule)
    assert d1.allowed is True and d1.remaining == 1
    assert d2.allowed is True and d2.remaining == 0
    assert d3.allowed is False and d3.retry_after_seconds == 5

    # Refill 1 token after 5 seconds (rate = 0.2/s)
    now += 5.0
    d4 = limiter.consume("k1", rule)
    assert d4.allowed is True

    # Adding 2 more keys evicts oldest ("k1") because max_buckets=2
    limiter.consume("k2", rule)
    limiter.consume("k3", rule)
    d5 = limiter.consume("k1", rule)
    assert d5.allowed is True and d5.remaining == 1

    with pytest.raises(ValueError):
        RateLimitRule(capacity=0, window_seconds=10.0)
    with pytest.raises(ValueError):
        RateLimitRule(capacity=1, window_seconds=0.0)
    with pytest.raises(ValueError):
        TokenBucketRateLimiter(max_buckets=0)


def test_credential_verifier_bearer_and_client_secret() -> None:
    access = secrets.token_urlsafe(16)
    readonly = secrets.token_urlsafe(16)
    secret = secrets.token_urlsafe(16)
    verifier = EnvCredentialVerifier(
        access_token=access,
        readonly_token=readonly,
        client_secret=secret,
    )

    p_admin = verifier.authenticate(authorization=f"Bearer {access}", client_secret=None)
    assert p_admin is not None
    assert p_admin.scopes == ADMIN_SCOPES

    p_ro = verifier.authenticate(authorization=f"bearer {readonly}", client_secret=None)
    assert p_ro is not None
    assert p_ro.scopes == READONLY_SCOPES

    p_secret = verifier.authenticate(authorization=None, client_secret=secret)
    assert p_secret is not None
    assert p_secret.scopes == ADMIN_SCOPES

    # Combined credentials intersect scopes; any invalid credential fails closed
    p_both = verifier.authenticate(authorization=f"bearer {readonly}", client_secret=secret)
    assert p_both is not None
    assert p_both.scopes == READONLY_SCOPES

    assert verifier.authenticate(authorization=None, client_secret=None) is None
    assert verifier.authenticate(authorization="Basic abc", client_secret=None) is None
    assert verifier.authenticate(authorization="Bearer wrong", client_secret=secret) is None
    assert verifier.authenticate(authorization=f"Bearer {access}", client_secret="wrong") is None


def test_settings_require_at_least_one_api_credential() -> None:
    with pytest.raises(ValidationError):
        Settings(
            DATABASE_URL="postgresql+psycopg://localhost/db",
            RABBITMQ_URL="amqp://localhost/",
            API_ACCESS_TOKEN="",
            API_READONLY_TOKEN="",
            API_CLIENT_SECRET="",
        )
