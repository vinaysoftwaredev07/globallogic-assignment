from __future__ import annotations

import hmac
from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol


class Scope(StrEnum):
    TENANTS_READ = "tenants:read"
    TENANTS_WRITE = "tenants:write"
    TASKS_READ = "tasks:read"


ADMIN_SCOPES: frozenset[Scope] = frozenset(
    {Scope.TENANTS_READ, Scope.TENANTS_WRITE, Scope.TASKS_READ}
)
READONLY_SCOPES: frozenset[Scope] = frozenset({Scope.TENANTS_READ, Scope.TASKS_READ})


@dataclass(frozen=True, slots=True)
class AuthPrincipal:
    subject: str
    auth_method: str
    scopes: frozenset[Scope]


class CredentialVerifier(Protocol):
    def authenticate(
        self,
        *,
        authorization: str | None,
        client_secret: str | None,
    ) -> AuthPrincipal | None: ...


def _constant_time_equals(provided: str, expected: str) -> bool:
    if not provided or not expected:
        return False
    return hmac.compare_digest(provided.encode("utf-8"), expected.encode("utf-8"))


def _extract_bearer_token(authorization: str) -> str | None:
    scheme, sep, token = authorization.partition(" ")
    if sep != " " or scheme.lower() != "bearer" or not token:
        return None
    return token


class EnvCredentialVerifier:
    """Verifies Bearer access tokens and X-Client-Secret credentials in constant time."""

    def __init__(
        self,
        *,
        access_token: str = "",
        readonly_token: str = "",
        client_secret: str = "",
    ) -> None:
        self._access_token = access_token
        self._readonly_token = readonly_token
        self._client_secret = client_secret

    def authenticate(
        self,
        *,
        authorization: str | None,
        client_secret: str | None,
    ) -> AuthPrincipal | None:
        bearer_principal: AuthPrincipal | None = None
        secret_principal: AuthPrincipal | None = None

        if authorization is not None:
            token = _extract_bearer_token(authorization)
            if token is None:
                return None
            if _constant_time_equals(token, self._access_token):
                bearer_principal = AuthPrincipal(
                    subject="access-token",
                    auth_method="bearer",
                    scopes=ADMIN_SCOPES,
                )
            elif _constant_time_equals(token, self._readonly_token):
                bearer_principal = AuthPrincipal(
                    subject="readonly-token",
                    auth_method="bearer",
                    scopes=READONLY_SCOPES,
                )
            else:
                return None

        if client_secret is not None:
            if _constant_time_equals(client_secret, self._client_secret):
                secret_principal = AuthPrincipal(
                    subject="client-secret",
                    auth_method="client_secret",
                    scopes=ADMIN_SCOPES,
                )
            else:
                return None

        if bearer_principal is not None and secret_principal is not None:
            return AuthPrincipal(
                subject=bearer_principal.subject,
                auth_method="bearer+client_secret",
                scopes=bearer_principal.scopes & secret_principal.scopes,
            )

        return bearer_principal or secret_principal
