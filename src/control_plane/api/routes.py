from __future__ import annotations

import asyncio
import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, Header, Query, Request, Response, status
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from control_plane.api.auth import Scope
from control_plane.api.dependencies import require_access
from control_plane.api.errors import InvalidHeaderValueError
from control_plane.api.schemas import (
    ApiResponse,
    PaginatedData,
    PaginationInfo,
    StepInfo,
    TaskData,
    TaskResponse,
    TenantCreateRequest,
    TenantData,
    TenantMutationData,
    TenantPatchRequest,
    TenantResponse,
    build_response_metadata,
)
from control_plane.config import Settings
from control_plane.domain.security import is_valid_idempotency_key
from control_plane.domain.state_machine import TaskStatus, TaskType, TenantStatus
from control_plane.services.interfaces import HealthCheckable
from control_plane.services.tenant_service import TenantService

router = APIRouter()


def get_tenant_service(request: Request) -> TenantService:
    return request.app.state.tenant_service  # type: ignore[no-any-return]


def get_request_id(request: Request) -> str:
    return str(getattr(request.state, "request_id", uuid.uuid4()))


@router.get(
    "/healthz",
    response_model=ApiResponse[dict[str, str]],
    dependencies=[Depends(require_access(None, tier="probe", is_probe=True))],
)
async def healthz(request: Request) -> ApiResponse[dict[str, str]]:
    return ApiResponse(
        status=True,
        data={"service": "control-plane", "health": "ok"},
        error=None,
        metadata=build_response_metadata(request_id=get_request_id(request)),
    )


async def _check_database_ready(
    session_factory: async_sessionmaker[AsyncSession],
    timeout_seconds: float,
) -> bool:
    async def _ping() -> None:
        async with session_factory() as session:
            await session.execute(text("SELECT 1"))

    try:
        await asyncio.wait_for(_ping(), timeout=timeout_seconds)
    except Exception:
        return False
    return True


@router.get(
    "/readyz",
    response_model=ApiResponse[dict[str, str]],
    dependencies=[Depends(require_access(None, tier="probe", is_probe=True))],
)
async def readyz(request: Request, response: Response) -> ApiResponse[dict[str, str]]:
    settings: Settings = request.app.state.settings
    session_factory: async_sessionmaker[AsyncSession] = request.app.state.session_factory
    outbox_relay: HealthCheckable = request.app.state.outbox_relay
    progress_consumer: HealthCheckable = request.app.state.progress_consumer

    db_ok = await _check_database_ready(session_factory, settings.readiness_timeout_seconds)
    broker_ok = outbox_relay.is_connected and progress_consumer.is_connected
    all_ready = db_ok and broker_ok

    if not all_ready:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE

    return ApiResponse(
        status=all_ready,
        data={
            "database": "ready" if db_ok else "unavailable",
            "rabbitmq": "ready" if broker_ok else "unavailable",
        },
        error=None,
        metadata=build_response_metadata(
            request_id=get_request_id(request),
            steps=[
                StepInfo(step="database_check", status="ready" if db_ok else "unavailable"),
                StepInfo(step="rabbitmq_check", status="ready" if broker_ok else "unavailable"),
            ],
        ),
    )


@router.post(
    "/api/v1/tenants",
    status_code=status.HTTP_201_CREATED,
    response_model=ApiResponse[TenantMutationData],
    dependencies=[Depends(require_access(Scope.TENANTS_WRITE, tier="write"))],
)
async def create_tenant(
    payload: TenantCreateRequest,
    request: Request,
    response: Response,
    service: Annotated[TenantService, Depends(get_tenant_service)],
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key", max_length=128)] = None,
) -> ApiResponse[TenantMutationData]:
    if idempotency_key is not None and not is_valid_idempotency_key(idempotency_key):
        raise InvalidHeaderValueError(
            "Idempotency-Key must be 1-128 chars matching ^[A-Za-z0-9._:-]{1,128}$",
            field="Idempotency-Key",
        )

    outcome = await service.create_tenant(payload, idempotency_key=idempotency_key)
    response.headers["Location"] = f"/api/v1/tenants/{outcome.tenant.id}"

    return ApiResponse(
        status=True,
        data=TenantMutationData(tenant=outcome.tenant, task=outcome.task),
        error=None,
        metadata=build_response_metadata(
            request_id=get_request_id(request),
            idempotent_replay=outcome.idempotent_replay,
            steps=outcome.steps,
            retries=outcome.retries,
        ),
    )


@router.get(
    "/api/v1/tenants",
    response_model=ApiResponse[PaginatedData[TenantResponse]],
    dependencies=[Depends(require_access(Scope.TENANTS_READ, tier="read"))],
)
async def list_tenants(
    request: Request,
    service: Annotated[TenantService, Depends(get_tenant_service)],
    status_filter: Annotated[TenantStatus | None, Query(alias="status")] = None,
    slug: Annotated[str | None, Query(min_length=1, max_length=28)] = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
    offset: Annotated[int, Query(ge=0, le=100_000)] = 0,
) -> ApiResponse[PaginatedData[TenantResponse]]:
    items, total = await service.list_tenants(
        status=status_filter, slug=slug, limit=limit, offset=offset
    )
    return ApiResponse(
        status=True,
        data=PaginatedData(items=items),
        error=None,
        metadata=build_response_metadata(
            request_id=get_request_id(request),
            pagination=PaginationInfo(total=total, limit=limit, offset=offset),
        ),
    )


@router.get(
    "/api/v1/tenants/{tenant_id}",
    response_model=ApiResponse[TenantData],
    dependencies=[Depends(require_access(Scope.TENANTS_READ, tier="read"))],
)
async def get_tenant(
    tenant_id: uuid.UUID,
    request: Request,
    service: Annotated[TenantService, Depends(get_tenant_service)],
) -> ApiResponse[TenantData]:
    tenant, steps, retries = await service.get_tenant(tenant_id)
    return ApiResponse(
        status=True,
        data=TenantData(tenant=tenant),
        error=None,
        metadata=build_response_metadata(
            request_id=get_request_id(request),
            steps=steps,
            retries=retries,
        ),
    )


@router.patch(
    "/api/v1/tenants/{tenant_id}",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=ApiResponse[TenantMutationData],
    dependencies=[Depends(require_access(Scope.TENANTS_WRITE, tier="write"))],
)
async def update_tenant(
    tenant_id: uuid.UUID,
    payload: TenantPatchRequest,
    request: Request,
    service: Annotated[TenantService, Depends(get_tenant_service)],
) -> ApiResponse[TenantMutationData]:
    outcome = await service.update_tenant(tenant_id, payload)
    return ApiResponse(
        status=True,
        data=TenantMutationData(tenant=outcome.tenant, task=outcome.task),
        error=None,
        metadata=build_response_metadata(
            request_id=get_request_id(request),
            steps=outcome.steps,
            retries=outcome.retries,
        ),
    )


@router.delete(
    "/api/v1/tenants/{tenant_id}",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=ApiResponse[TenantMutationData],
    dependencies=[Depends(require_access(Scope.TENANTS_WRITE, tier="write"))],
)
async def delete_tenant(
    tenant_id: uuid.UUID,
    request: Request,
    service: Annotated[TenantService, Depends(get_tenant_service)],
) -> ApiResponse[TenantMutationData]:
    outcome = await service.delete_tenant(tenant_id)
    return ApiResponse(
        status=True,
        data=TenantMutationData(tenant=outcome.tenant, task=outcome.task),
        error=None,
        metadata=build_response_metadata(
            request_id=get_request_id(request),
            steps=outcome.steps,
            retries=outcome.retries,
        ),
    )


@router.get(
    "/api/v1/tasks",
    response_model=ApiResponse[PaginatedData[TaskResponse]],
    dependencies=[Depends(require_access(Scope.TASKS_READ, tier="read"))],
)
async def list_tasks(
    request: Request,
    service: Annotated[TenantService, Depends(get_tenant_service)],
    tenant_id: Annotated[uuid.UUID | None, Query()] = None,
    task_type: Annotated[TaskType | None, Query(alias="type")] = None,
    status_filter: Annotated[TaskStatus | None, Query(alias="status")] = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
    offset: Annotated[int, Query(ge=0, le=100_000)] = 0,
) -> ApiResponse[PaginatedData[TaskResponse]]:
    items, total = await service.list_tasks(
        tenant_id=tenant_id,
        task_type=task_type,
        status=status_filter,
        limit=limit,
        offset=offset,
    )
    return ApiResponse(
        status=True,
        data=PaginatedData(items=items),
        error=None,
        metadata=build_response_metadata(
            request_id=get_request_id(request),
            pagination=PaginationInfo(total=total, limit=limit, offset=offset),
        ),
    )


@router.get(
    "/api/v1/tasks/{task_id}",
    response_model=ApiResponse[TaskData],
    dependencies=[Depends(require_access(Scope.TASKS_READ, tier="read"))],
)
async def get_task(
    task_id: uuid.UUID,
    request: Request,
    service: Annotated[TenantService, Depends(get_tenant_service)],
) -> ApiResponse[TaskData]:
    task, steps, retries = await service.get_task(task_id)
    return ApiResponse(
        status=True,
        data=TaskData(task=task),
        error=None,
        metadata=build_response_metadata(
            request_id=get_request_id(request),
            steps=steps,
            retries=retries,
        ),
    )
