from __future__ import annotations

import logging
import uuid
from typing import Any

from fastapi import FastAPI, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from control_plane.api.schemas import (
    ApiResponse,
    ErrorDetail,
    ErrorEnvelope,
    build_response_metadata,
)

logger = logging.getLogger(__name__)


class AppError(Exception):
    """Base domain error mapped to a structured HTTP response."""

    status_code: int = status.HTTP_400_BAD_REQUEST
    error_code: str = "bad_request"

    def __init__(
        self,
        message: str,
        *,
        field: str | None = None,
        details: list[ErrorDetail] | None = None,
        headers: dict[str, str] | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.field = field
        self.details = details or [ErrorDetail(code=self.error_code, field=field, message=message)]
        self.headers = headers or {}


class UnauthorizedError(AppError):
    status_code = status.HTTP_401_UNAUTHORIZED
    error_code = "unauthorized"

    def __init__(self, message: str = "Authentication required") -> None:
        super().__init__(message, headers={"WWW-Authenticate": "Bearer"})


class ForbiddenError(AppError):
    status_code = status.HTTP_403_FORBIDDEN
    error_code = "forbidden"


class RateLimitExceededError(AppError):
    status_code = status.HTTP_429_TOO_MANY_REQUESTS
    error_code = "rate_limit_exceeded"


class TenantNotFoundError(AppError):
    status_code = status.HTTP_404_NOT_FOUND
    error_code = "tenant_not_found"


class TaskNotFoundError(AppError):
    status_code = status.HTTP_404_NOT_FOUND
    error_code = "task_not_found"


class TenantAlreadyExistsError(AppError):
    status_code = status.HTTP_409_CONFLICT
    error_code = "tenant_already_exists"


class TenantUpdateNotAllowedError(AppError):
    status_code = status.HTTP_409_CONFLICT
    error_code = "tenant_update_not_allowed"


class TenantVersionConflictError(AppError):
    status_code = status.HTTP_409_CONFLICT
    error_code = "tenant_version_conflict"


class IdempotencyKeyConflictError(AppError):
    status_code = status.HTTP_422_UNPROCESSABLE_CONTENT
    error_code = "idempotency_key_conflict"


class InvalidHeaderValueError(AppError):
    status_code = status.HTTP_422_UNPROCESSABLE_CONTENT
    error_code = "validation_error"


class PayloadTooLargeError(AppError):
    status_code = status.HTTP_413_CONTENT_TOO_LARGE
    error_code = "payload_too_large"


def _get_request_id(request: Request) -> str:
    req_id = getattr(request.state, "request_id", None)
    return str(req_id) if req_id else str(uuid.uuid4())


def build_error_payload(
    *,
    request_id: str,
    code: str,
    message: str,
    errors: list[ErrorDetail],
) -> dict[str, Any]:
    payload: ApiResponse[Any] = ApiResponse(
        status=False,
        data=None,
        error=ErrorEnvelope(code=code, message=message, errors=errors),
        metadata=build_response_metadata(request_id=request_id),
    )
    return payload.model_dump(mode="json")


def _error_json_response(
    *,
    request: Request,
    status_code: int,
    code: str,
    message: str,
    errors: list[ErrorDetail],
    headers: dict[str, str] | None = None,
) -> JSONResponse:
    content = build_error_payload(
        request_id=_get_request_id(request),
        code=code,
        message=message,
        errors=errors,
    )
    return JSONResponse(status_code=status_code, content=content, headers=headers)


def register_exception_handlers(app: FastAPI) -> None:
    """Register global handlers ensuring every failure returns the singular contract."""

    @app.exception_handler(AppError)
    async def handle_app_error(request: Request, exc: AppError) -> JSONResponse:
        return _error_json_response(
            request=request,
            status_code=exc.status_code,
            code=exc.error_code,
            message=exc.message,
            errors=exc.details,
            headers=exc.headers or None,
        )

    @app.exception_handler(RequestValidationError)
    async def handle_validation_error(
        request: Request, exc: RequestValidationError
    ) -> JSONResponse:
        errors: list[ErrorDetail] = []
        for item in exc.errors():
            loc_parts = [str(part) for part in item.get("loc", ()) if part != "body"]
            field = ".".join(loc_parts) if loc_parts else None
            errors.append(
                ErrorDetail(
                    code="validation_error",
                    field=field,
                    message=str(item.get("msg", "Invalid request input")),
                )
            )
        return _error_json_response(
            request=request,
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            code="validation_error",
            message="Request validation failed",
            errors=errors,
        )

    @app.exception_handler(StarletteHTTPException)
    async def handle_http_exception(request: Request, exc: StarletteHTTPException) -> JSONResponse:
        code = "http_error"
        if exc.status_code == status.HTTP_404_NOT_FOUND:
            code = "not_found"
        elif exc.status_code == status.HTTP_405_METHOD_NOT_ALLOWED:
            code = "method_not_allowed"
        message = str(exc.detail) if exc.detail else "HTTP error"
        return _error_json_response(
            request=request,
            status_code=exc.status_code,
            code=code,
            message=message,
            errors=[ErrorDetail(code=code, message=message)],
        )

    @app.exception_handler(Exception)
    async def handle_unexpected_error(request: Request, exc: Exception) -> JSONResponse:
        logger.exception("Unhandled exception while serving request %s", _get_request_id(request))
        return _error_json_response(
            request=request,
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            code="internal_error",
            message="An unexpected internal error occurred",
            errors=[ErrorDetail(code="internal_error", message="Internal server error")],
        )
