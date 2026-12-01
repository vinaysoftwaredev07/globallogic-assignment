from __future__ import annotations

from typing import Protocol


class EventNotifier(Protocol):
    """Notifies the outbox relay after a database transaction commits."""

    def wake(self) -> None: ...


class HealthCheckable(Protocol):
    """Exposes broker connection state for readiness probes."""

    @property
    def is_connected(self) -> bool: ...
