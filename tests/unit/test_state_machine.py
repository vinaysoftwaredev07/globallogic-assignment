from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta, timezone

import pytest

from control_plane.domain.state_machine import (
    TaskStatus,
    TaskType,
    TenantStatus,
    can_delete_tenant,
    can_patch_tenant,
    evaluate_task_progress,
    format_iso_utc_ms,
    is_valid_slug,
    resolve_tenant_status_on_task_terminal,
)
from worker.main import deterministic_event_id, parse_args


@pytest.mark.parametrize(
    "slug",
    [
        "abc",
        "a-1",
        "tenant-01",
        "a" + "b" * 26 + "9",  # 28 chars
    ],
)
def test_valid_slugs(slug: str) -> None:
    assert is_valid_slug(slug) is True


@pytest.mark.parametrize(
    "slug",
    [
        "",
        "ab",  # too short
        "a" * 29,  # too long
        "1abc",  # must start with [a-z]
        "-abc",  # cannot start with hyphen
        "abc-",  # cannot end with hyphen
        "Abc",  # uppercase disallowed
        "abc_def",  # underscore disallowed
        "abc\n",  # trailing newline disallowed
    ],
)
def test_invalid_slugs(slug: str) -> None:
    assert is_valid_slug(slug) is False


def test_format_iso_utc_ms_converts_and_truncates_to_milliseconds() -> None:
    ist = timezone(timedelta(hours=5, minutes=30))
    dt = datetime(2026, 12, 1, 21, 30, 45, 987654, tzinfo=ist)
    assert format_iso_utc_ms(dt) == "2026-12-01T16:00:45.987Z"

    utc_dt = datetime(2026, 1, 2, 3, 4, 5, 5000, tzinfo=UTC)
    assert format_iso_utc_ms(utc_dt) == "2026-01-02T03:04:05.005Z"


def test_task_progress_monotonic_transitions() -> None:
    # Normal forward transitions
    d1 = evaluate_task_progress(TaskStatus.ACCEPTED, TaskStatus.IN_PROGRESS)
    assert d1.apply is True
    assert d1.new_task_status == TaskStatus.IN_PROGRESS
    assert d1.is_terminal is False

    d2 = evaluate_task_progress(TaskStatus.IN_PROGRESS, TaskStatus.DONE)
    assert d2.apply is True
    assert d2.new_task_status == TaskStatus.DONE
    assert d2.is_terminal is True

    d3 = evaluate_task_progress(TaskStatus.IN_PROGRESS, TaskStatus.FAILED)
    assert d3.apply is True
    assert d3.new_task_status == TaskStatus.FAILED
    assert d3.is_terminal is True

    # Out-of-order terminal before in_progress is accepted cleanly
    d4 = evaluate_task_progress(TaskStatus.ACCEPTED, TaskStatus.DONE)
    assert d4.apply is True
    assert d4.new_task_status == TaskStatus.DONE
    assert d4.is_terminal is True

    # Stale / duplicate / terminal updates never regress
    assert evaluate_task_progress(TaskStatus.IN_PROGRESS, TaskStatus.IN_PROGRESS).apply is False
    assert evaluate_task_progress(TaskStatus.DONE, TaskStatus.IN_PROGRESS).apply is False
    assert evaluate_task_progress(TaskStatus.DONE, TaskStatus.FAILED).apply is False
    assert evaluate_task_progress(TaskStatus.FAILED, TaskStatus.DONE).apply is False
    assert evaluate_task_progress(TaskStatus.IN_PROGRESS, TaskStatus.ACCEPTED).apply is False


def test_tenant_terminal_mapping_and_api_guards() -> None:
    assert (
        resolve_tenant_status_on_task_terminal(TaskType.DEPLOY, TaskStatus.DONE)
        == TenantStatus.ACTIVE
    )
    assert (
        resolve_tenant_status_on_task_terminal(TaskType.UPDATE, TaskStatus.DONE)
        == TenantStatus.ACTIVE
    )
    assert (
        resolve_tenant_status_on_task_terminal(TaskType.DESTROY, TaskStatus.DONE)
        == TenantStatus.DESTROYED
    )
    for task_type in TaskType:
        assert (
            resolve_tenant_status_on_task_terminal(task_type, TaskStatus.FAILED)
            == TenantStatus.FAILED
        )

    assert can_patch_tenant(TenantStatus.ACTIVE) is True
    for status in TenantStatus:
        if status != TenantStatus.ACTIVE:
            assert can_patch_tenant(status) is False

    assert can_delete_tenant(TenantStatus.ACTIVE) is True
    assert can_delete_tenant(TenantStatus.FAILED) is True
    for status in (
        TenantStatus.PROVISIONING,
        TenantStatus.UPDATING,
        TenantStatus.DESTROYING,
        TenantStatus.DESTROYED,
    ):
        assert can_delete_tenant(status) is False


def test_worker_deterministic_event_id_and_cli_parsing() -> None:
    tid = uuid.uuid4()
    first_id = deterministic_event_id(tid, "in_progress")
    second_id = deterministic_event_id(tid, "in_progress")
    done_id = deterministic_event_id(tid, "done")
    assert first_id == second_id
    assert first_id != done_id

    cfg = parse_args(
        [
            "--rabbitmq-url",
            "amqp://localhost:5672/",
            "--fail-rate",
            "0.5",
            "--min-delay-ms",
            "10",
            "--max-delay-ms",
            "20",
            "--duplicate-rate",
            "0.25",
            "--out-of-order-rate",
            "0.1",
        ]
    )
    assert cfg.fail_rate == 0.5
    assert cfg.min_delay_ms == 10
    assert cfg.max_delay_ms == 20
    assert cfg.duplicate_rate == 0.25
    assert cfg.out_of_order_rate == 0.1
