"""Add composite query indexes, retention indexes, and domain check constraints.

Revision ID: 0002_indexes_and_constraints
Revises: 0001_initial_schema
Create Date: 2026-12-02
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0002_indexes_and_constraints"
down_revision: str | Sequence[str] | None = "0001_initial_schema"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_index("ix_tenants_created_id", "tenants", ["created_at", "id"])
    op.create_index("ix_tasks_created_id", "tasks", ["created_at", "id"])
    op.create_index(
        "ix_outbox_published_at",
        "outbox_events",
        ["published_at"],
        postgresql_where=sa.text("published_at IS NOT NULL"),
    )
    op.create_index("ix_processed_events_processed_at", "processed_events", ["processed_at"])
    op.create_index("ix_idempotency_keys_created_at", "idempotency_keys", ["created_at"])

    op.create_check_constraint("ck_tenants_version_positive", "tenants", "version >= 1")
    op.create_check_constraint(
        "ck_tenants_status_valid",
        "tenants",
        "status IN ('provisioning', 'active', 'updating', 'destroying', 'destroyed', 'failed')",
    )
    op.create_check_constraint(
        "ck_tasks_type_valid",
        "tasks",
        "type IN ('deploy', 'update', 'destroy')",
    )
    op.create_check_constraint(
        "ck_tasks_status_valid",
        "tasks",
        "status IN ('accepted', 'in_progress', 'done', 'failed')",
    )
    op.create_check_constraint("ck_outbox_attempts_non_negative", "outbox_events", "attempts >= 0")


def downgrade() -> None:
    op.drop_constraint("ck_outbox_attempts_non_negative", "outbox_events", type_="check")
    op.drop_constraint("ck_tasks_status_valid", "tasks", type_="check")
    op.drop_constraint("ck_tasks_type_valid", "tasks", type_="check")
    op.drop_constraint("ck_tenants_status_valid", "tenants", type_="check")
    op.drop_constraint("ck_tenants_version_positive", "tenants", type_="check")

    op.drop_index("ix_idempotency_keys_created_at", table_name="idempotency_keys")
    op.drop_index("ix_processed_events_processed_at", table_name="processed_events")
    op.drop_index("ix_outbox_published_at", table_name="outbox_events")
    op.drop_index("ix_tasks_created_id", table_name="tasks")
    op.drop_index("ix_tenants_created_id", table_name="tenants")
