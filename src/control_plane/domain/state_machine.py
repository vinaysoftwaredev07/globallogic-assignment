from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum

SLUG_PATTERN = re.compile(r"[a-z][-a-z0-9]{1,26}[a-z0-9]")


class TenantStatus(StrEnum):
    PROVISIONING = "provisioning"
    ACTIVE = "active"
    UPDATING = "updating"
    DESTROYING = "destroying"
    DESTROYED = "destroyed"
    FAILED = "failed"


class TaskType(StrEnum):
    DEPLOY = "deploy"
    UPDATE = "update"
    DESTROY = "destroy"


class TaskStatus(StrEnum):
    ACCEPTED = "accepted"
    IN_PROGRESS = "in_progress"
    DONE = "done"
    FAILED = "failed"


TASK_STATUS_RANK: dict[TaskStatus, int] = {
    TaskStatus.ACCEPTED: 0,
    TaskStatus.IN_PROGRESS: 1,
    TaskStatus.DONE: 2,
    TaskStatus.FAILED: 2,
}

TERMINAL_TASK_STATUSES: frozenset[TaskStatus] = frozenset({TaskStatus.DONE, TaskStatus.FAILED})


@dataclass(frozen=True, slots=True)
class TaskTransitionDecision:
    """Result of evaluating an inbound progress update against current task state."""

    apply: bool
    new_task_status: TaskStatus | None
    is_terminal: bool
    reason: str


def is_valid_slug(slug: str) -> bool:
    """Return True if slug matches k8s-namespace compatible 3-28 char rules."""
    return 3 <= len(slug) <= 28 and SLUG_PATTERN.fullmatch(slug) is not None


def format_iso_utc_ms(dt: datetime) -> str:
    """Format a datetime as ISO 8601 UTC with millisecond precision and Z suffix."""
    utc_dt = dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)
    millis = utc_dt.microsecond // 1000
    return f"{utc_dt:%Y-%m-%dT%H:%M:%S}.{millis:03d}Z"


def utc_now() -> datetime:
    """Return current timezone-aware UTC datetime."""
    return datetime.now(UTC)


def can_patch_tenant(status: TenantStatus) -> bool:
    """Return True if tenant may accept a PATCH mutation."""
    return status == TenantStatus.ACTIVE


def can_delete_tenant(status: TenantStatus) -> bool:
    """Return True if tenant may accept a DELETE mutation."""
    return status in {TenantStatus.ACTIVE, TenantStatus.FAILED}


def evaluate_task_progress(
    current_status: TaskStatus,
    incoming_status: TaskStatus,
) -> TaskTransitionDecision:
    """Evaluate task progress update monotonically for idempotency and order tolerance."""
    if incoming_status == TaskStatus.ACCEPTED:
        return TaskTransitionDecision(
            apply=False,
            new_task_status=None,
            is_terminal=False,
            reason="cannot_transition_to_accepted",
        )

    if current_status in TERMINAL_TASK_STATUSES:
        return TaskTransitionDecision(
            apply=False,
            new_task_status=None,
            is_terminal=False,
            reason="task_already_terminal",
        )

    if TASK_STATUS_RANK[incoming_status] <= TASK_STATUS_RANK[current_status]:
        return TaskTransitionDecision(
            apply=False,
            new_task_status=None,
            is_terminal=False,
            reason="stale_or_duplicate_rank",
        )

    return TaskTransitionDecision(
        apply=True,
        new_task_status=incoming_status,
        is_terminal=incoming_status in TERMINAL_TASK_STATUSES,
        reason="applied",
    )


def resolve_tenant_status_on_task_terminal(
    task_type: TaskType,
    task_status: TaskStatus,
) -> TenantStatus:
    """Map a terminal task outcome to the resulting tenant status."""
    if task_status == TaskStatus.FAILED:
        return TenantStatus.FAILED

    if task_status != TaskStatus.DONE:
        raise ValueError(f"Non-terminal task status {task_status!r} cannot transition tenant")

    mapping: dict[TaskType, TenantStatus] = {
        TaskType.DEPLOY: TenantStatus.ACTIVE,
        TaskType.UPDATE: TenantStatus.ACTIVE,
        TaskType.DESTROY: TenantStatus.DESTROYED,
    }
    return mapping[task_type]
