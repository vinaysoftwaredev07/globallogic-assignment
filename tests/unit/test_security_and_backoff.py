from __future__ import annotations

import uuid

import pytest
from pydantic import ValidationError

from control_plane.api.schemas import TenantCreateRequest, TenantPatchRequest
from control_plane.domain.backoff import ExponentialJitterBackoff
from control_plane.domain.security import (
    advisory_lock_id,
    contains_control_chars,
    is_valid_idempotency_key,
    redact_url_credentials,
    sanitize_request_id,
)
from control_plane.messaging.topology import TaskProgressEvent
from worker.main import parse_args


def _dsn(scheme: str, user: str, secret: str, authority: str) -> str:
    return f"{scheme}://{user}:{secret}" + f"@{authority}"


def test_request_id_sanitization() -> None:
    assert sanitize_request_id("req-123_abc.xyz") == "req-123_abc.xyz"

    for unsafe in (None, "", "bad\r\nid", "bad\nid", "bad id", "a" * 65, "semi;colon"):
        parsed = uuid.UUID(sanitize_request_id(unsafe))
        assert parsed.version == 4


def test_idempotency_key_and_control_char_checks() -> None:
    assert is_valid_idempotency_key("demo-acme:001_v1.2") is True
    assert is_valid_idempotency_key("") is False
    assert is_valid_idempotency_key("has space") is False
    assert is_valid_idempotency_key("line\nbreak") is False
    assert is_valid_idempotency_key("k" * 129) is False

    assert contains_control_chars("normal text") is False
    assert contains_control_chars("null\x00byte") is True
    assert contains_control_chars("del\x7fchar") is True


def test_url_credential_redaction() -> None:
    pg_err = "connection failed for " + _dsn(
        "postgresql+psycopg", "cp_user", "demo-value", "postgres:5432/db"
    )
    assert redact_url_credentials(pg_err) == "connection failed for " + _dsn(
        "postgresql+psycopg", "cp_user", "***", "postgres:5432/db"
    )

    mq_err = _dsn("amqp", "cp_mq", "demo-value", "rabbitmq:5672/")
    assert redact_url_credentials(mq_err) == _dsn("amqp", "cp_mq", "***", "rabbitmq:5672/")
    assert redact_url_credentials("plain error message") == "plain error message"


def test_advisory_lock_id_stability() -> None:
    first = advisory_lock_id("idempotency", "key-1")
    second = advisory_lock_id("idempotency", "key-1")
    other = advisory_lock_id("idempotency", "key-2")
    assert first == second
    assert first != other
    assert -(2**63) <= first < 2**63


def test_exponential_backoff_bounds() -> None:
    backoff = ExponentialJitterBackoff(
        base_seconds=0.5,
        max_seconds=4.0,
        jitter_min_seconds=0.01,
        jitter_max_seconds=0.1,
    )
    assert 0.51 <= backoff.delay(1) <= 0.6
    assert 1.01 <= backoff.delay(2) <= 1.1
    assert 4.01 <= backoff.delay(10) <= 4.1

    with pytest.raises(ValueError):
        ExponentialJitterBackoff(base_seconds=0.0, max_seconds=1.0)
    with pytest.raises(ValueError):
        ExponentialJitterBackoff(base_seconds=2.0, max_seconds=1.0)
    with pytest.raises(ValueError):
        ExponentialJitterBackoff(jitter_min_seconds=0.5, jitter_max_seconds=0.1)


def test_input_and_event_schema_limits() -> None:
    with pytest.raises(ValidationError):
        TenantCreateRequest(slug="acme-01", name="Bad\nName")

    with pytest.raises(ValidationError):
        TenantPatchRequest(version=1, name="Bad\x00Name")

    with pytest.raises(ValidationError):
        TenantPatchRequest(version=1, name=None)

    with pytest.raises(ValidationError):
        TaskProgressEvent.model_validate(
            {
                "event_id": str(uuid.uuid4()),
                "task_id": str(uuid.uuid4()),
                "status": "done",
                "extra_field": "disallowed",
            }
        )

    with pytest.raises(ValidationError):
        TaskProgressEvent.model_validate(
            {
                "event_id": str(uuid.uuid4()),
                "task_id": str(uuid.uuid4()),
                "status": "failed",
                "reason": "x" * 1001,
            }
        )


def test_worker_concurrency_flag() -> None:
    cfg = parse_args(["--rabbitmq-url", "amqp://localhost:5672/", "--concurrency", "8"])
    assert cfg.concurrency == 8

    with pytest.raises(SystemExit):
        parse_args(["--rabbitmq-url", "amqp://localhost:5672/", "--concurrency", "0"])
