from __future__ import annotations

import hashlib
import json
import uuid
from dataclasses import dataclass
from typing import Any

from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from control_plane.api.errors import (
    IdempotencyKeyConflictError,
    TaskNotFoundError,
    TenantAlreadyExistsError,
    TenantNotFoundError,
    TenantUpdateNotAllowedError,
    TenantVersionConflictError,
)
from control_plane.api.schemas import (
    StepInfo,
    TaskResponse,
    TenantCreateRequest,
    TenantPatchRequest,
    TenantResponse,
)
from control_plane.db.models import IdempotencyKeyModel, OutboxEventModel, TaskModel, TenantModel
from control_plane.db.repositories import (
    IdempotencyRepository,
    OutboxRepository,
    TaskRepository,
    TenantRepository,
)
from control_plane.domain.state_machine import (
    TaskStatus,
    TaskType,
    TenantStatus,
    can_delete_tenant,
    can_patch_tenant,
    format_iso_utc_ms,
    utc_now,
)
from control_plane.messaging.topology import OUTBOUND_TASKS_ROUTING_KEY, TaskEvent
from control_plane.services.interfaces import EventNotifier

_STEP_COMPLETED = "completed"
_CREATE_TENANTS_PATH = "/api/v1/tenants"

_LIFECYCLE_STEP_MAP: dict[str, tuple[str, str]] = {
    TenantStatus.PROVISIONING.value: ("provision_wait", TaskStatus.IN_PROGRESS.value),
    TenantStatus.ACTIVE.value: ("environment_ready", _STEP_COMPLETED),
    TenantStatus.UPDATING.value: ("update_wait", TaskStatus.IN_PROGRESS.value),
    TenantStatus.DESTROYING.value: ("destroy_wait", TaskStatus.IN_PROGRESS.value),
    TenantStatus.DESTROYED.value: ("environment_removed", _STEP_COMPLETED),
    TenantStatus.FAILED.value: ("environment_failed", TaskStatus.FAILED.value),
}


@dataclass(frozen=True, slots=True)
class MutationOutcome:
    tenant: TenantResponse
    task: TaskResponse
    steps: list[StepInfo]
    retries: int
    idempotent_replay: bool = False
    stored_response_body: dict[str, Any] | None = None
    status_code: int = 200


def _compute_create_hash(payload: TenantCreateRequest) -> str:
    canonical = json.dumps(
        {"slug": payload.slug, "name": payload.name},
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def _is_unique_violation(exc: IntegrityError, constraint_name: str) -> bool:
    orig = exc.orig
    pgcode = getattr(orig, "sqlstate", None) or getattr(orig, "pgcode", None)
    diag = getattr(orig, "diag", None)
    diag_constraint = getattr(diag, "constraint_name", None) if diag else None
    if pgcode == "23505" and diag_constraint == constraint_name:
        return True
    return constraint_name in str(orig)


def _to_tenant_response(model: TenantModel) -> TenantResponse:
    return TenantResponse.from_orm_fields(
        id=model.id,
        slug=model.slug,
        name=model.name,
        status=model.status,
        version=model.version,
        created_at=model.created_at,
        updated_at=model.updated_at,
    )


def _to_task_response(model: TaskModel) -> TaskResponse:
    return TaskResponse.from_orm_fields(
        id=model.id,
        type=model.type,
        tenant_id=model.tenant_id,
        status=model.status,
        error_message=model.error_message,
        created_at=model.created_at,
        updated_at=model.updated_at,
    )


def _build_outbox_event(task: TaskModel) -> OutboxEventModel:
    event = TaskEvent(
        event_id=task.id,
        id=task.id,
        type=TaskType(task.type),
        tenant_id=task.tenant_id,
        status=TaskStatus(task.status),
        created_at=format_iso_utc_ms(task.created_at),
    )
    now = utc_now()
    return OutboxEventModel(
        id=uuid.uuid4(),
        event_id=task.id,
        routing_key=OUTBOUND_TASKS_ROUTING_KEY,
        payload=event.model_dump(mode="json"),
        attempts=0,
        next_attempt_at=now,
        published_at=None,
        last_error=None,
        created_at=now,
    )


def _tenant_not_found(tenant_id: uuid.UUID) -> TenantNotFoundError:
    return TenantNotFoundError(f"Tenant '{tenant_id}' not found", field="tenant_id")


def _build_lifecycle_steps(
    *,
    tenant_status: str,
    task_type: str | None,
    task_status: str | None,
    task_id: str | None,
    retries: int,
) -> list[StepInfo]:
    steps: list[StepInfo] = [StepInfo(step="tenant_state", status=tenant_status)]
    lifecycle_meta = _LIFECYCLE_STEP_MAP.get(tenant_status)
    if lifecycle_meta is not None:
        steps.append(StepInfo(step=lifecycle_meta[0], status=lifecycle_meta[1]))

    if task_type is not None and task_status is not None:
        detail = f"{task_id} (retries={retries})" if retries > 0 and task_id else task_id
        steps.append(
            StepInfo(
                step=f"latest_task_{task_type}",
                status=task_status,
                detail=detail,
            )
        )
    return steps


def _enqueue_tenant_task(
    session: AsyncSession,
    *,
    tenant: TenantModel,
    next_status: TenantStatus,
    task_type: TaskType,
    new_name: str | None = None,
) -> TaskModel:
    now = utc_now()
    if new_name is not None:
        tenant.name = new_name
    tenant.status = next_status.value
    tenant.version += 1
    tenant.updated_at = now

    task = TaskModel(
        id=uuid.uuid4(),
        type=task_type.value,
        tenant_id=tenant.id,
        status=TaskStatus.ACCEPTED.value,
        error_message=None,
        created_at=now,
        updated_at=now,
    )
    TaskRepository(session).add(task)
    OutboxRepository(session).add(_build_outbox_event(task))
    return task


class TenantService:
    """Transactional control plane domain operations."""

    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        outbox_relay: EventNotifier | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._event_notifier = outbox_relay

    def _notify_relay(self) -> None:
        if self._event_notifier is not None:
            self._event_notifier.wake()

    async def create_tenant(
        self,
        payload: TenantCreateRequest,
        *,
        idempotency_key: str | None = None,
    ) -> MutationOutcome:
        request_hash = _compute_create_hash(payload) if idempotency_key is not None else None
        now = utc_now()
        tenant = TenantModel(
            id=uuid.uuid4(),
            slug=payload.slug,
            name=payload.name,
            status=TenantStatus.PROVISIONING.value,
            version=1,
            created_at=now,
            updated_at=now,
        )
        task = TaskModel(
            id=uuid.uuid4(),
            type=TaskType.DEPLOY.value,
            tenant_id=tenant.id,
            status=TaskStatus.ACCEPTED.value,
            error_message=None,
            created_at=now,
            updated_at=now,
        )
        outbox = _build_outbox_event(task)

        try:
            async with self._session_factory() as session, session.begin():
                if idempotency_key is not None and request_hash is not None:
                    replay = await self._check_or_lock_idempotency(
                        session, idempotency_key=idempotency_key, request_hash=request_hash
                    )
                    if replay is not None:
                        return replay

                TenantRepository(session).add(tenant)
                await session.flush()
                TaskRepository(session).add(task)
                OutboxRepository(session).add(outbox)

                tenant_resp = _to_tenant_response(tenant)
                task_resp = _to_task_response(task)

                if idempotency_key is not None and request_hash is not None:
                    IdempotencyRepository(session).add(
                        IdempotencyKeyModel(
                            key=idempotency_key,
                            method="POST",
                            path=_CREATE_TENANTS_PATH,
                            request_hash=request_hash,
                            status_code=201,
                            response_body={
                                "data": {
                                    "tenant": tenant_resp.model_dump(mode="json"),
                                    "task": task_resp.model_dump(mode="json"),
                                }
                            },
                            created_at=now,
                        )
                    )
        except IntegrityError as exc:
            if _is_unique_violation(exc, "uq_tenants_slug"):
                raise TenantAlreadyExistsError(
                    f"Tenant with slug '{payload.slug}' already exists",
                    field="slug",
                ) from exc
            raise

        self._notify_relay()
        return MutationOutcome(
            tenant=tenant_resp,
            task=task_resp,
            steps=[
                StepInfo(step="tenant_recorded", status=_STEP_COMPLETED, detail="provisioning v1"),
                StepInfo(step="deploy_task_queued", status=TaskStatus.ACCEPTED.value),
            ],
            retries=0,
            status_code=201,
        )

    async def _check_or_lock_idempotency(
        self,
        session: AsyncSession,
        *,
        idempotency_key: str,
        request_hash: str,
    ) -> MutationOutcome | None:
        idem_repo = IdempotencyRepository(session)
        await idem_repo.acquire_key_lock(idempotency_key)
        existing = await idem_repo.get(idempotency_key)
        if existing is None:
            return None

        if (
            existing.method != "POST"
            or existing.path != _CREATE_TENANTS_PATH
            or existing.request_hash != request_hash
        ):
            raise IdempotencyKeyConflictError(
                "Idempotency-Key already used with a different request payload",
                field="Idempotency-Key",
            )

        tenant_data = TenantResponse.model_validate(existing.response_body["data"]["tenant"])
        task_data = TaskResponse.model_validate(existing.response_body["data"]["task"])
        return MutationOutcome(
            tenant=tenant_data,
            task=task_data,
            steps=[
                StepInfo(
                    step="idempotent_replay",
                    status=_STEP_COMPLETED,
                    detail="Returned cached response for Idempotency-Key",
                )
            ],
            retries=0,
            idempotent_replay=True,
            stored_response_body=dict(existing.response_body),
            status_code=existing.status_code,
        )

    async def update_tenant(
        self,
        tenant_id: uuid.UUID,
        payload: TenantPatchRequest,
    ) -> MutationOutcome:
        async with self._session_factory() as session, session.begin():
            tenant = await TenantRepository(session).get_for_update(tenant_id)
            if tenant is None:
                raise _tenant_not_found(tenant_id)

            if tenant.version != payload.version:
                raise TenantVersionConflictError(
                    f"Tenant version conflict: expected {tenant.version}, got {payload.version}",
                    field="version",
                )

            current_status = TenantStatus(tenant.status)
            if not can_patch_tenant(current_status):
                raise TenantUpdateNotAllowedError(
                    f"Cannot update tenant in status '{current_status.value}'; "
                    "tenant must be 'active'",
                    field="status",
                )

            task = _enqueue_tenant_task(
                session,
                tenant=tenant,
                next_status=TenantStatus.UPDATING,
                task_type=TaskType.UPDATE,
                new_name=payload.name,
            )

        self._notify_relay()
        return MutationOutcome(
            tenant=_to_tenant_response(tenant),
            task=_to_task_response(task),
            steps=[
                StepInfo(
                    step="tenant_version_verified",
                    status=_STEP_COMPLETED,
                    detail=f"incremented to v{tenant.version}",
                ),
                StepInfo(step="update_task_queued", status=TaskStatus.ACCEPTED.value),
            ],
            retries=0,
            status_code=202,
        )

    async def delete_tenant(self, tenant_id: uuid.UUID) -> MutationOutcome:
        async with self._session_factory() as session, session.begin():
            tenant = await TenantRepository(session).get_for_update(tenant_id)
            if tenant is None:
                raise _tenant_not_found(tenant_id)

            current_status = TenantStatus(tenant.status)
            if not can_delete_tenant(current_status):
                raise TenantUpdateNotAllowedError(
                    f"Cannot delete tenant in status '{current_status.value}'; "
                    "tenant must be 'active' or 'failed'",
                    field="status",
                )

            task = _enqueue_tenant_task(
                session,
                tenant=tenant,
                next_status=TenantStatus.DESTROYING,
                task_type=TaskType.DESTROY,
            )

        self._notify_relay()
        return MutationOutcome(
            tenant=_to_tenant_response(tenant),
            task=_to_task_response(task),
            steps=[
                StepInfo(
                    step="tenant_destroying_marked",
                    status=_STEP_COMPLETED,
                    detail=f"incremented to v{tenant.version}",
                ),
                StepInfo(step="destroy_task_queued", status=TaskStatus.ACCEPTED.value),
            ],
            retries=0,
            status_code=202,
        )

    async def get_tenant(self, tenant_id: uuid.UUID) -> tuple[TenantResponse, list[StepInfo], int]:
        async with self._session_factory() as session:
            tenant = await TenantRepository(session).get(tenant_id)
            if tenant is None:
                raise _tenant_not_found(tenant_id)

            latest = await TaskRepository(session).get_latest_for_tenant_with_attempts(tenant_id)
            latest_task = latest[0] if latest is not None else None
            retries = latest[1] if latest is not None else 0

            steps = _build_lifecycle_steps(
                tenant_status=tenant.status,
                task_type=latest_task.type if latest_task is not None else None,
                task_status=latest_task.status if latest_task is not None else None,
                task_id=str(latest_task.id) if latest_task is not None else None,
                retries=retries,
            )
            return _to_tenant_response(tenant), steps, retries

    async def list_tenants(
        self,
        *,
        status: TenantStatus | None = None,
        slug: str | None = None,
        limit: int = 20,
        offset: int = 0,
    ) -> tuple[list[TenantResponse], int]:
        async with self._session_factory() as session:
            rows, total = await TenantRepository(session).list_paginated(
                status=status,
                slug=slug,
                limit=limit,
                offset=offset,
            )
            return [_to_tenant_response(row) for row in rows], total

    async def get_task(self, task_id: uuid.UUID) -> tuple[TaskResponse, list[StepInfo], int]:
        async with self._session_factory() as session:
            result = await TaskRepository(session).get_with_attempts(task_id)
            if result is None:
                raise TaskNotFoundError(f"Task '{task_id}' not found", field="task_id")

            task, retries = result
            steps = [
                StepInfo(step="task_created", status=TaskStatus.ACCEPTED.value),
                StepInfo(step=f"task_{task.type}", status=task.status, detail=task.error_message),
            ]
            return _to_task_response(task), steps, retries

    async def list_tasks(
        self,
        *,
        tenant_id: uuid.UUID | None = None,
        task_type: TaskType | None = None,
        status: TaskStatus | None = None,
        limit: int = 20,
        offset: int = 0,
    ) -> tuple[list[TaskResponse], int]:
        async with self._session_factory() as session:
            rows, total = await TaskRepository(session).list_paginated(
                tenant_id=tenant_id,
                task_type=task_type,
                status=status,
                limit=limit,
                offset=offset,
            )
            return [_to_task_response(row) for row in rows], total
