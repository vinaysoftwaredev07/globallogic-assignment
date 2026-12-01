from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

from control_plane.domain.security import contains_control_chars
from control_plane.domain.state_machine import (
    TaskStatus,
    TaskType,
    TenantStatus,
    format_iso_utc_ms,
    is_valid_slug,
    utc_now,
)


def _normalize_tenant_name(value: str, *, empty_message: str) -> str:
    stripped = value.strip()
    if not stripped:
        raise ValueError(empty_message)
    if contains_control_chars(stripped):
        raise ValueError("name must not contain control characters")
    return stripped


class TenantCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    slug: str = Field(min_length=3, max_length=28)
    name: str = Field(min_length=1, max_length=255)

    @field_validator("slug")
    @classmethod
    def validate_slug(cls, value: str) -> str:
        if not is_valid_slug(value):
            raise ValueError("slug must be 3-28 chars matching ^[a-z][-a-z0-9]{1,26}[a-z0-9]$")
        return value

    @field_validator("name")
    @classmethod
    def validate_name(cls, value: str) -> str:
        return _normalize_tenant_name(value, empty_message="name must be non-empty")


class TenantPatchRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    version: int = Field(ge=1)
    name: str | None = Field(default=None, max_length=255)

    @field_validator("name")
    @classmethod
    def validate_optional_name(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _normalize_tenant_name(value, empty_message="name must be non-empty when provided")

    @field_validator("name", mode="before")
    @classmethod
    def reject_explicit_null_name(cls, value: Any) -> Any:
        if value is None:
            raise ValueError("name cannot be null; omit the field for a partial update")
        return value


class TenantResponse(BaseModel):
    id: uuid.UUID
    slug: str
    name: str
    status: TenantStatus
    version: int
    created_at: str
    updated_at: str

    @classmethod
    def from_orm_fields(
        cls,
        *,
        id: uuid.UUID,
        slug: str,
        name: str,
        status: str,
        version: int,
        created_at: datetime,
        updated_at: datetime,
    ) -> TenantResponse:
        return cls(
            id=id,
            slug=slug,
            name=name,
            status=TenantStatus(status),
            version=version,
            created_at=format_iso_utc_ms(created_at),
            updated_at=format_iso_utc_ms(updated_at),
        )


class TaskResponse(BaseModel):
    id: uuid.UUID
    type: TaskType
    tenant_id: uuid.UUID
    status: TaskStatus
    error_message: str | None = None
    created_at: str
    updated_at: str

    @classmethod
    def from_orm_fields(
        cls,
        *,
        id: uuid.UUID,
        type: str,
        tenant_id: uuid.UUID,
        status: str,
        error_message: str | None,
        created_at: datetime,
        updated_at: datetime,
    ) -> TaskResponse:
        return cls(
            id=id,
            type=TaskType(type),
            tenant_id=tenant_id,
            status=TaskStatus(status),
            error_message=error_message,
            created_at=format_iso_utc_ms(created_at),
            updated_at=format_iso_utc_ms(updated_at),
        )


class TenantData(BaseModel):
    tenant: TenantResponse


class TenantMutationData(BaseModel):
    tenant: TenantResponse
    task: TaskResponse


class TaskData(BaseModel):
    task: TaskResponse


class PaginatedData[T](BaseModel):
    items: list[T]


class PaginationInfo(BaseModel):
    total: int
    limit: int
    offset: int


class InnerMetadata(BaseModel):
    request_id: str
    timestamp: str
    api_version: str = "v1"
    idempotent_replay: bool = False
    pagination: PaginationInfo | None = None


class StepInfo(BaseModel):
    step: str
    status: str
    detail: str | None = None


class SseInfo(BaseModel):
    available: bool = False
    channel: str | None = None


class ResponseMetadata(BaseModel):
    metadata: InnerMetadata
    steps: list[StepInfo] = Field(default_factory=list)
    retries: int = 0
    sse: SseInfo = Field(default_factory=SseInfo)


class ErrorDetail(BaseModel):
    code: str
    field: str | None = None
    message: str


class ErrorEnvelope(BaseModel):
    code: str
    message: str
    errors: list[ErrorDetail] = Field(default_factory=list)


class ApiResponse[T](BaseModel):
    status: bool
    data: T | None = None
    error: ErrorEnvelope | None = None
    metadata: ResponseMetadata


def build_response_metadata(
    *,
    request_id: str,
    idempotent_replay: bool = False,
    pagination: PaginationInfo | None = None,
    steps: list[StepInfo] | None = None,
    retries: int = 0,
) -> ResponseMetadata:
    return ResponseMetadata(
        metadata=InnerMetadata(
            request_id=request_id,
            timestamp=format_iso_utc_ms(utc_now()),
            idempotent_replay=idempotent_replay,
            pagination=pagination,
        ),
        steps=steps or [],
        retries=retries,
        sse=SseInfo(),
    )
