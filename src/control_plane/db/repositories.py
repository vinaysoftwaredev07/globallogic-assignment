from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import ColumnElement, func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from control_plane.db.models import (
    IdempotencyKeyModel,
    OutboxEventModel,
    ProcessedEventModel,
    TaskModel,
    TenantModel,
)
from control_plane.domain.security import advisory_lock_id
from control_plane.domain.state_machine import TaskStatus, TaskType, TenantStatus


async def _paginate[ModelT](
    session: AsyncSession,
    model: type[ModelT],
    *,
    filters: list[ColumnElement[bool]],
    order_by: tuple[Any, ...],
    limit: int,
    offset: int,
) -> tuple[list[ModelT], int]:
    """Fetch a page and total count in one query when rows exist at the offset."""
    stmt = (
        select(model, func.count().over().label("_total_count"))
        .where(*filters)
        .order_by(*order_by)
        .limit(limit)
        .offset(offset)
    )
    rows = (await session.execute(stmt)).all()
    if rows:
        return [row[0] for row in rows], int(rows[0][1])

    if offset == 0:
        return [], 0

    count_stmt = select(func.count()).select_from(model).where(*filters)
    total = int((await session.scalar(count_stmt)) or 0)
    return [], total


class TenantRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get(self, tenant_id: uuid.UUID) -> TenantModel | None:
        return await self._session.get(TenantModel, tenant_id)

    async def get_for_update(self, tenant_id: uuid.UUID) -> TenantModel | None:
        stmt = select(TenantModel).where(TenantModel.id == tenant_id).with_for_update()
        return (await self._session.scalars(stmt)).one_or_none()

    def add(self, tenant: TenantModel) -> None:
        self._session.add(tenant)

    async def list_paginated(
        self,
        *,
        status: TenantStatus | None,
        slug: str | None,
        limit: int,
        offset: int,
    ) -> tuple[list[TenantModel], int]:
        filters: list[ColumnElement[bool]] = []
        if status is not None:
            filters.append(TenantModel.status == status.value)
        if slug is not None:
            filters.append(TenantModel.slug == slug)

        return await _paginate(
            self._session,
            TenantModel,
            filters=filters,
            order_by=(TenantModel.created_at.desc(), TenantModel.id.desc()),
            limit=limit,
            offset=offset,
        )


class TaskRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    def add(self, task: TaskModel) -> None:
        self._session.add(task)

    async def get_for_update(self, task_id: uuid.UUID) -> TaskModel | None:
        stmt = select(TaskModel).where(TaskModel.id == task_id).with_for_update()
        return (await self._session.scalars(stmt)).one_or_none()

    async def get_with_attempts(self, task_id: uuid.UUID) -> tuple[TaskModel, int] | None:
        stmt = (
            select(TaskModel, OutboxEventModel.attempts)
            .outerjoin(OutboxEventModel, OutboxEventModel.event_id == TaskModel.id)
            .where(TaskModel.id == task_id)
        )
        row = (await self._session.execute(stmt)).one_or_none()
        if row is None:
            return None
        retries = max(int(row[1]) - 1, 0) if row[1] is not None else 0
        return row[0], retries

    async def get_latest_for_tenant_with_attempts(
        self, tenant_id: uuid.UUID
    ) -> tuple[TaskModel, int] | None:
        stmt = (
            select(TaskModel, OutboxEventModel.attempts)
            .outerjoin(OutboxEventModel, OutboxEventModel.event_id == TaskModel.id)
            .where(TaskModel.tenant_id == tenant_id)
            .order_by(TaskModel.created_at.desc(), TaskModel.id.desc())
            .limit(1)
        )
        row = (await self._session.execute(stmt)).one_or_none()
        if row is None:
            return None
        retries = max(int(row[1]) - 1, 0) if row[1] is not None else 0
        return row[0], retries

    async def list_paginated(
        self,
        *,
        tenant_id: uuid.UUID | None,
        task_type: TaskType | None,
        status: TaskStatus | None,
        limit: int,
        offset: int,
    ) -> tuple[list[TaskModel], int]:
        filters: list[ColumnElement[bool]] = []
        if tenant_id is not None:
            filters.append(TaskModel.tenant_id == tenant_id)
        if task_type is not None:
            filters.append(TaskModel.type == task_type.value)
        if status is not None:
            filters.append(TaskModel.status == status.value)

        return await _paginate(
            self._session,
            TaskModel,
            filters=filters,
            order_by=(TaskModel.created_at.desc(), TaskModel.id.desc()),
            limit=limit,
            offset=offset,
        )


class OutboxRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    def add(self, event: OutboxEventModel) -> None:
        self._session.add(event)

    async def claim_due_batch(self, *, now: datetime, batch_size: int) -> list[OutboxEventModel]:
        stmt = (
            select(OutboxEventModel)
            .where(
                OutboxEventModel.published_at.is_(None),
                OutboxEventModel.next_attempt_at <= now,
            )
            .order_by(OutboxEventModel.created_at.asc())
            .limit(batch_size)
            .with_for_update(skip_locked=True)
        )
        return list((await self._session.scalars(stmt)).all())


class IdempotencyRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def acquire_key_lock(self, key: str) -> None:
        lock_id = advisory_lock_id("idempotency", key)
        await self._session.execute(select(func.pg_advisory_xact_lock(lock_id)))

    async def get(self, key: str) -> IdempotencyKeyModel | None:
        return await self._session.get(IdempotencyKeyModel, key)

    def add(self, record: IdempotencyKeyModel) -> None:
        self._session.add(record)


class ProcessedEventRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def try_claim(
        self,
        *,
        event_id: uuid.UUID,
        task_id: uuid.UUID,
        processed_at: datetime,
    ) -> bool:
        stmt = (
            pg_insert(ProcessedEventModel)
            .values(
                event_id=event_id,
                task_id=task_id,
                processed_at=processed_at,
            )
            .on_conflict_do_nothing(index_elements=["event_id"])
            .returning(ProcessedEventModel.event_id)
        )
        return (await self._session.execute(stmt)).scalar_one_or_none() is not None
