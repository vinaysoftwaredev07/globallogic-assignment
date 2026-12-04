# Tenant Provisioning Control Plane — Technical Architecture & Implementation Document

**Document Type:** Client Technical Specification & Handover Guide  
**Service Version:** `0.1.0`  
**Technology Stack:** Python 3.15 · FastAPI · SQLAlchemy 2.0 (async `psycopg`) · PostgreSQL 18 · RabbitMQ 3.13 (`aio-pika`) · Alembic · Docker Compose · SonarQube Community

---

## 1. Purpose & Scope

This document provides the complete technical specification of the **Tenant Provisioning Control Plane** and its companion **Worker Simulator**. It maps every initial functional, concurrency, messaging, security, and operational requirement to the exact modules, database constraints, HTTP contracts, and automated tests implemented in the repository.

> **Companion Document:** For a plain-English, slide-ready walkthrough intended for business and non-technical stakeholders, see [CLIENT_NON_TECHNICAL_PRESENTATION.md](./CLIENT_NON_TECHNICAL_PRESENTATION.md).

---

## 2. Requirements-to-Implementation Traceability Matrix

| Requirement Area | Implemented Behavior | Key Source Files | Verification Coverage |
|---|---|---|---|
| **Tenant Lifecycle & State Machine** | Explicit tenant states (`provisioning`, `active`, `updating`, `destroying`, `destroyed`, `failed`), task types (`deploy`, `update`, `destroy`), and transition guards (`PATCH` only when `active`; `DELETE` only when `active` or `failed`). | `src/control_plane/domain/state_machine.py` | `tests/unit/test_state_machine.py`, `tests/integration/test_api_lifecycle.py` |
| **Slug & Input Validation** | `3–28` char slug matching `^[a-z][-a-z0-9]{1,26}[a-z0-9]$` via `fullmatch`; globally unique forever (`uq_tenants_slug`); trimmed non-empty `name` (`1–255` chars, no control chars); `extra="forbid"` on all request/event schemas; explicit `null` rejected on `PATCH`. | `src/control_plane/domain/state_machine.py`, `src/control_plane/api/schemas.py` | `tests/unit/test_state_machine.py`, `tests/unit/test_security_and_backoff.py` |
| **UTC Timestamp Formatting** | All API and outbound event timestamps serialized as ISO-8601 UTC with millisecond precision and `Z` suffix (`YYYY-MM-DDTHH:MM:SS.sssZ`). | `src/control_plane/domain/state_machine.py` (`format_iso_utc_ms`) | `tests/unit/test_state_machine.py` |
| **Concurrency & Optimistic Locking** | Pessimistic row lock (`SELECT ... FOR UPDATE`) on mutations + optimistic `version` check on `PATCH`; `uq_tenants_slug` for concurrent `POST`; partial unique index `uq_tasks_one_open_per_tenant` as DB-level invariant. | `src/control_plane/services/tenant_service.py`, `src/control_plane/db/models.py`, `src/control_plane/db/repositories.py` | `tests/integration/test_concurrency.py` |
| **HTTP Idempotency** | Optional `Idempotency-Key` header on `POST /api/v1/tenants` serialized via `pg_advisory_xact_lock` and persisted in `idempotency_keys` with SHA-256 request hash; identical retries replay cached `201`, mismatched payloads return `422`. | `src/control_plane/api/routes.py`, `src/control_plane/services/tenant_service.py`, `src/control_plane/db/repositories.py` | `tests/integration/test_api_lifecycle.py`, `tests/integration/test_concurrency.py` |
| **Uniform REST API Contract** | Singular `{status, data, error, metadata}` response envelope across all `2xx`, `4xx`, and `5xx` responses (including Starlette `404`/`405` and validation errors); paginated `GET` endpoints with `total`, `limit`, `offset`. | `src/control_plane/api/routes.py`, `src/control_plane/api/schemas.py`, `src/control_plane/api/errors.py` | `tests/integration/test_api_lifecycle.py` |
| **Transactional Outbox** | `tenants`, `tasks`, and `outbox_events` committed in one PostgreSQL ACID transaction; `OutboxRelay` woken via `asyncio.Event` (`0.5s` fallback poll), claims batches via `FOR UPDATE SKIP LOCKED`, publishes with confirms & exponential jitter backoff. | `src/control_plane/messaging/outbox_relay.py`, `src/control_plane/services/tenant_service.py` | `tests/integration/test_messaging_resilience.py` |
| **Idempotent, Order-Tolerant Consumer & DLQ** | `processed_events` (`ON CONFLICT DO NOTHING`) deduplicates broker redeliveries atomically; monotonic task rank lattice (`accepted=0 < in_progress=1 < done\|failed=2`) ignores stale/duplicate/post-terminal events; poison messages `nack(requeue=False)` to `tenant.task_updates.dlq`. | `src/control_plane/messaging/progress_consumer.py`, `src/control_plane/messaging/topology.py` | `tests/integration/test_messaging_resilience.py` |
| **Configurable Worker Simulator** | Standalone CLI (`python -m worker.main`) consuming `tenant.tasks`, emitting deterministic UUIDv5 `event_id`s per `(task_id, status)`, supporting failure, latency, duplicate, out-of-order, and concurrency controls. | `src/worker/main.py` | `tests/unit/test_state_machine.py`, `tests/integration/test_api_lifecycle.py` |
| **Auth, RBAC, Rate Limiting & Hardening** | Constant-time `Bearer` / `X-Client-Secret` auth (`tenants:read`, `tenants:write`, `tasks:read`), per-caller/route token-bucket rate limiter, body/message size caps, security headers, credential redaction, non-root read-only containers, zero hardcoded secrets. | `src/control_plane/api/auth.py`, `src/control_plane/api/dependencies.py`, `src/control_plane/domain/rate_limit.py`, `src/control_plane/main.py`, `Dockerfile`, `docker-compose.yml` | `tests/unit/test_auth_and_rate_limit.py`, `tests/integration/test_api_auth_and_rate_limit.py`, `scripts/quality_gate_checksum.py` |

---

## 3. System Architecture & Component Breakdown

```mermaid
flowchart LR
    Client["HTTP Client"] -->|"REST JSON (/api/v1) + Auth + Idempotency-Key"| MW["RequestContextMiddleware\n(X-Request-Id, Body Cap, Security Headers)"]
    MW --> API["FastAPI Router & Dependencies\n(Auth Scopes + Token-Bucket Rate Limiter)"]
    API --> SVC["TenantService\n(ACID Tx + FOR UPDATE + Outbox Write)"]
    SVC -->|"Single ACID Tx:\nTenant + Task + Outbox + IdempotencyKey"| PG[("PostgreSQL 18")]
    PG -->|"FOR UPDATE SKIP LOCKED"| Relay["OutboxRelay\n(asyncio.Event + 0.5s Poll)"]
    Relay -->|"Direct Exchange: controlplane.events\nRK: task.created"| RMQ_OUT["Queue: tenant.tasks"]
    RMQ_OUT -->|"Consume (prefetch=concurrency)"| Worker["Worker Simulator CLI\n(src/worker/main.py)"]
    Worker -->|"RK: task.progress\n(Deterministic UUIDv5 event_id)"| RMQ_IN["Queue: tenant.task_updates"]
    RMQ_IN -->|"Consume (prefetch=10)"| Consumer["ProgressConsumer\n(Idempotent + Monotonic Rank)"]
    RMQ_IN -.->|"nack(requeue=False) via controlplane.dlx\nRK: task.progress.dlq"| DLQ["Queue: tenant.task_updates.dlq"]
    Consumer -->|"Single ACID Tx:\nprocessed_events + Task + Tenant (+version)"| PG
```

### 3.1 Layered Code Organization

| Layer | Directory / Module | Responsibility |
|---|---|---|
| **Application Bootstrap & Middleware** | `src/control_plane/main.py` | Constructs FastAPI app, database engine, `OutboxRelay`, `ProgressConsumer`, `TenantService`, credential verifier, rate limiter; manages ASGI lifespan startup/graceful shutdown; applies `RequestContextMiddleware`. |
| **Configuration** | `src/control_plane/config.py` | `Settings` (`pydantic-settings`) loaded from environment variables; validates bounds and requires at least one API credential (`API_ACCESS_TOKEN`, `API_READONLY_TOKEN`, or `API_CLIENT_SECRET`). |
| **API Layer** | `src/control_plane/api/` | `routes.py` (HTTP handlers), `schemas.py` (Pydantic v2 DTOs & envelope), `errors.py` (`AppError` hierarchy & global exception handlers), `auth.py` (constant-time credential verifier & scopes), `dependencies.py` (route-level auth + rate-limit dependency). |
| **Domain Layer (Pure Logic)** | `src/control_plane/domain/` | `state_machine.py` (enums, rank lattice, transition & guard rules, slug & UTC helpers), `rate_limit.py` (LRU-bounded thread-safe token bucket), `backoff.py` (`ExponentialJitterBackoff` using `secrets`), `security.py` (`X-Request-Id` sanitizer, idempotency key validation, URL credential redaction, advisory lock hashing). |
| **Service Layer** | `src/control_plane/services/` | `tenant_service.py` (transactional orchestration for create/update/delete/read operations and outbox wakeups), `interfaces.py` (`EventNotifier` and `HealthCheckable` protocols). |
| **Persistence Layer** | `src/control_plane/db/` & `alembic/` | `models.py` (SQLAlchemy 2.0 ORM tables, indexes, check constraints), `repositories.py` (single-query window-function pagination, `FOR UPDATE` / `SKIP LOCKED` queries, `ON CONFLICT DO NOTHING`), `session.py` (async `psycopg` pool with `statement_timeout` & `lock_timeout`). |
| **Messaging Layer** | `src/control_plane/messaging/` | `topology.py` (exchange/queue/DLQ declaration & `TaskEvent` / `TaskProgressEvent` schemas), `outbox_relay.py` (transactional outbox publisher), `progress_consumer.py` (idempotent, order-tolerant consumer). |
| **Worker Simulator** | `src/worker/main.py` | Standalone asyncio CLI consumer simulating provisioning execution, configurable faults, duplicates, and out-of-order delivery. |

---

## 4. Domain Model & State Machines

Implemented in `src/control_plane/domain/state_machine.py`.

### 4.1 Tenant Lifecycle State Machine

```mermaid
stateDiagram-v2
    [*] --> provisioning: POST /api/v1/tenants (v1, task=deploy)
    provisioning --> active: deploy = done (version + 1)
    provisioning --> failed: deploy = failed (version + 1)

    active --> updating: PATCH /api/v1/tenants/{id} (version + 1, task=update)
    updating --> active: update = done (version + 1)
    updating --> failed: update = failed (version + 1)

    active --> destroying: DELETE /api/v1/tenants/{id} (version + 1, task=destroy)
    failed --> destroying: DELETE /api/v1/tenants/{id} (version + 1, task=destroy)
    destroying --> destroyed: destroy = done (version + 1)
    destroying --> failed: destroy = failed (version + 1)

    destroyed --> [*]
```

- **Mutation Guards:**
  - `can_patch_tenant(status)`: returns `True` **only** when `status == "active"`. Any other state returns `409 tenant_update_not_allowed`.
  - `can_delete_tenant(status)`: returns `True` **only** when `status in {"active", "failed"}`. Any other state returns `409 tenant_update_not_allowed`.
- **Slug Permanence:** `destroyed` rows remain in `tenants` with their unique `slug`, ensuring a destroyed tenant's slug can never be re-allocated.

### 4.2 Monotonic Task Progress Lattice

Tasks transition monotonically according to `TASK_STATUS_RANK`:

| Task Status | Rank | Terminal? | Allowed Transitions |
|---|---|---|---|
| `accepted` | `0` | No | Initial state created atomically with tenant mutation |
| `in_progress` | `1` | No | Applied only if current rank `< 1` (i.e., `accepted`) |
| `done` | `2` | Yes | Applied if current rank `< 2` (`accepted` or `in_progress`); transitions tenant |
| `failed` | `2` | Yes | Applied if current rank `< 2` (`accepted` or `in_progress`); sets `tenant.status = "failed"` and records `task.error_message` |

`evaluate_task_progress(current_status, incoming_status)` rejects:
1. `incoming_status == "accepted"` (`cannot_transition_to_accepted`)
2. Any update when `current_status` is `done` or `failed` (`task_already_terminal`)
3. Any update where `rank(incoming) <= rank(current)` (`stale_or_duplicate_rank`)

**Result:** If `done` arrives before `in_progress` due to network/worker reordering (`accepted -> done`), the task completes immediately and transitions the tenant; when the delayed `in_progress` arrives later, rank `1 <= 2` drops it safely without changing task status, tenant status, or `tenant.version`.

---

## 5. Database Schema, Indexes & Constraints

Managed via Alembic migrations `0001_initial_schema` and `0002_indexes_and_constraints` in PostgreSQL 18 (`src/control_plane/db/models.py`).

### 5.1 Tables & Columns

| Table | Primary Key | Key Columns | Constraints & Indexes |
|---|---|---|---|
| `tenants` | `id` (`UUID`) | `slug` (`VARCHAR(28)`), `name` (`VARCHAR(255)`), `status` (`VARCHAR(32)`), `version` (`INTEGER`), `created_at`, `updated_at` (`TIMESTAMPTZ`) | `uq_tenants_slug` (`UNIQUE(slug)`); `ck_tenants_version_positive` (`version >= 1`); `ck_tenants_status_valid`; `ix_tenants_status`; `ix_tenants_created_id` (`created_at, id`) |
| `tasks` | `id` (`UUID`) | `type` (`VARCHAR(16)`), `tenant_id` (`UUID FK -> tenants.id ON DELETE CASCADE`), `status` (`VARCHAR(16)`), `error_message` (`TEXT`), `created_at`, `updated_at` | `uq_tasks_one_open_per_tenant` (`UNIQUE(tenant_id) WHERE status IN ('accepted', 'in_progress')`); `ck_tasks_type_valid`; `ck_tasks_status_valid`; `ix_tasks_type`, `ix_tasks_tenant_id`, `ix_tasks_status`, `ix_tasks_tenant_created`, `ix_tasks_created_id` |
| `outbox_events` | `id` (`UUID`) | `event_id` (`UUID UNIQUE`), `routing_key` (`VARCHAR(64)`), `payload` (`JSONB`), `attempts` (`INTEGER`), `next_attempt_at`, `published_at`, `last_error` (`TEXT`), `created_at` | `uq_outbox_events_event_id`; `ck_outbox_attempts_non_negative` (`attempts >= 0`); partial index `ix_outbox_pending` (`next_attempt_at, created_at WHERE published_at IS NULL`); partial index `ix_outbox_published_at` (`WHERE published_at IS NOT NULL`) |
| `processed_events` | `event_id` (`UUID`) | `task_id` (`UUID`), `processed_at` (`TIMESTAMPTZ`) | `ix_processed_events_task_id`; `ix_processed_events_processed_at` |
| `idempotency_keys` | `key` (`VARCHAR(128)`) | `method` (`VARCHAR(16)`), `path` (`VARCHAR(255)`), `request_hash` (`VARCHAR(64)`), `status_code` (`INTEGER`), `response_body` (`JSONB`), `created_at` | `ix_idempotency_keys_created_at` |

### 5.2 Database Session Guardrails

Configured in `src/control_plane/db/session.py` (`create_engine_and_sessionmaker`):
- Async `psycopg` driver with `pool_pre_ping=True`, `expire_on_commit=False`, `autoflush=False`.
- Default pool: `DB_POOL_SIZE=10`, `DB_MAX_OVERFLOW=20`, `DB_POOL_RECYCLE_SECONDS=1800`.
- Per-connection PostgreSQL safety timeouts: `statement_timeout=15000ms` (`DB_STATEMENT_TIMEOUT_MS`) and `lock_timeout=5000ms` (`DB_LOCK_TIMEOUT_MS`) to prevent runaway queries or deadlocked lock waits.

---

## 6. Concurrency Control, Transactional Outbox & Messaging

### 6.1 Write Path & Concurrency Guarantees (`TenantService`)

1. **Concurrent `POST /api/v1/tenants` (Same Slug):**
   - Inserts `TenantModel`, `TaskModel`, and `OutboxEventModel` inside a single transaction.
   - PostgreSQL `uq_tenants_slug` (`SQLSTATE 23505`) guarantees exactly one winner (`201 Created`). All concurrent losers roll back cleanly (`409 tenant_already_exists`) with zero `tasks` or `outbox_events` rows created.
2. **Concurrent `POST /api/v1/tenants` (Same `Idempotency-Key`):**
   - Computes SHA-256 of canonical JSON `{"name":..., "slug":...}`.
   - Calls `SELECT pg_advisory_xact_lock(advisory_lock_id("idempotency", key))` (`advisory_lock_id` hashes `"idempotency:<key>"` into a signed 64-bit integer) so parallel retries with the same key serialize cleanly.
   - First caller creates the tenant and persists the response in `idempotency_keys`; subsequent callers read the committed record and replay the `201` response with `metadata.metadata.idempotent_replay = true`, or receive `422 idempotency_key_conflict` if the body differs.
3. **Concurrent `PATCH` / `DELETE` on Same Tenant:**
   - Acquires `SELECT ... FROM tenants WHERE id = :id FOR UPDATE`.
   - Verifies `tenant.version == payload.version` (for `PATCH`) and state guards (`can_patch_tenant` / `can_delete_tenant`).
   - Increments `tenant.version += 1`, transitions `tenant.status` (`updating` or `destroying`), creates a `TaskModel` (`accepted`) and `OutboxEventModel` in the same transaction.
   - Concurrent `PATCH` waiters observe the incremented `version` and deterministically receive `409 tenant_version_conflict` (`DELETE` waiters observe `destroying` and receive `409 tenant_update_not_allowed`).
   - Partial unique index `uq_tasks_one_open_per_tenant` enforces single-open-task-per-tenant invariant at the storage layer.

### 6.2 Transactional Outbox Relay (`OutboxRelay`)

```mermaid
sequenceDiagram
    participant SVC as TenantService
    participant DB as PostgreSQL 18
    participant Relay as OutboxRelay
    participant RMQ as RabbitMQ (controlplane.events)

    SVC->>DB: BEGIN -> INSERT tenant, task, outbox_event -> COMMIT
    SVC->>Relay: wake() (asyncio.Event)
    Relay->>DB: BEGIN -> SELECT ... WHERE published_at IS NULL AND next_attempt_at <= now() FOR UPDATE SKIP LOCKED
    Relay->>RMQ: publish(body, delivery_mode=PERSISTENT, mandatory=True, publisher_confirms=True)
    alt Broker Confirm OK
        RMQ-->>Relay: Ack
        Relay->>DB: UPDATE outbox_events SET published_at = now(), attempts += 1 -> COMMIT
    else Broker Error / Disconnect
        RMQ-->>Relay: Exception
        Relay->>DB: UPDATE outbox_events SET attempts += 1, last_error = redacted, next_attempt_at = now + backoff -> COMMIT
    end
```

- **Low Latency + Fallback:** Immediate wakeup via `asyncio.Event` after DB commit, plus `OUTBOX_POLL_INTERVAL_SECONDS=0.5` fallback and batch loop continuation when a full batch (`OUTBOX_BATCH_SIZE=50`) is flushed.
- **Horizontal Safety:** `FOR UPDATE SKIP LOCKED` prevents duplicate claims across multiple control-plane replicas.

### 6.3 RabbitMQ Topology & Poison Message Handling

Declared idempotently by `declare_topology` (`src/control_plane/messaging/topology.py`):

| Entity | Name | Type / Binding | Notes |
|---|---|---|---|
| Primary Exchange | `controlplane.events` | `DIRECT`, durable | Receives both `task.created` and `task.progress` |
| Dead-Letter Exchange | `controlplane.dlx` | `DIRECT`, durable | Receives dead-lettered messages |
| Outbound Task Queue | `tenant.tasks` | Durable, bound to `controlplane.events` (`task.created`) | Consumed by `worker` |
| Inbound Progress Queue | `tenant.task_updates` | Durable, bound to `controlplane.events` (`task.progress`), `x-dead-letter-exchange=controlplane.dlx`, `x-dead-letter-routing-key=task.progress.dlq` | Consumed by `ProgressConsumer` |
| Dead-Letter Queue | `tenant.task_updates.dlq` | Durable, bound to `controlplane.dlx` (`task.progress.dlq`) | Holds poison messages for inspection |

**Consumer Error Classification (`ProgressConsumer`):**
- **Poison Messages -> `nack(requeue=False)` to DLQ:**
  - Payload exceeds `MAX_MESSAGE_BYTES` (`65,536` bytes)
  - Invalid UTF-8 or malformed JSON
  - Pydantic `TaskProgressEvent` schema violation (missing fields, invalid UUID, unknown status, extra unknown fields)
  - References an unknown `task_id` (`_UnknownTaskPoisonError`) or missing `tenant_id`
- **Duplicate / Stale / Post-Terminal Messages -> `ack()`:**
  - `ProcessedEventRepository.try_claim()` (`INSERT INTO processed_events ... ON CONFLICT (event_id) DO NOTHING RETURNING event_id`) returns `False` -> ignored idempotently.
  - `evaluate_task_progress()` returns `apply=False` -> ignored safely without touching tenant or version.
- **Transient Infrastructure Errors -> `sleep(1.0)` + `nack(requeue=True)`:**
  - Database connectivity or transient lock errors roll back the transaction and requeue the message; broker disconnect triggers `ExponentialJitterBackoff` (`1s` to `30s`).

---

## 7. Worker Simulator CLI

Implemented in `src/worker/main.py` (`entrypoint: ["python", "-m", "worker.main"]`).

| CLI Flag | Environment Variable | Default | Purpose |
|---|---|---|---|
| `--rabbitmq-url` | `RABBITMQ_URL` | Required | AMQP broker connection string |
| `--fail-rate` | `WORKER_FAIL_RATE` | `0.0` | Probability `[0.0..1.0]` of emitting `failed` instead of `done` |
| `--min-delay-ms` | `WORKER_MIN_DELAY_MS` | `400` | Minimum simulated work duration (ms) |
| `--max-delay-ms` | `WORKER_MAX_DELAY_MS` | `1200` | Maximum simulated work duration (ms) |
| `--duplicate-rate` | `WORKER_DUPLICATE_RATE` | `0.0` | Probability `[0.0..1.0]` of sending each progress update twice |
| `--out-of-order-rate` | `WORKER_OUT_OF_ORDER_RATE` | `0.0` | Probability `[0.0..1.0]` of sending `done`/`failed` before `in_progress` |
| `--concurrency` | `WORKER_CONCURRENCY` | `5` | Semaphore & AMQP `prefetch_count` bound for parallel tasks |
| `--log-level` | `LOG_LEVEL` | `INFO` | Logging verbosity |

- **Deterministic Event IDs:** `deterministic_event_id(task_id, status)` computes `uuid.uuid5(uuid.NAMESPACE_URL, f"tenant-control-plane:{task_id}:{status}")`, ensuring redelivered messages across worker crashes carry the exact same `event_id`.
- **Graceful Shutdown:** Handles `SIGINT` / `SIGTERM`, awaits in-flight tasks on shutdown, and protects against malformed/oversized task payloads (`> 65,536` bytes) via `nack(requeue=False)`.

---

## 8. REST API Contract, Authentication & Rate Limiting

### 8.1 Singular Response Envelope

Every endpoint and error handler emits:
```json
{
  "status": true,
  "data": { ... },
  "error": null,
  "metadata": {
    "metadata": {
      "request_id": "5b1f2f0c-...",
      "timestamp": "2026-12-01T16:00:00.123Z",
      "api_version": "v1",
      "idempotent_replay": false,
      "pagination": null
    },
    "steps": [],
    "retries": 0,
    "sse": {
      "available": false,
      "channel": null
    }
  }
}
```

### 8.2 Endpoints & Required Scopes

| Method | Path | Scope | Rate Tier | Success Code | Behavior |
|---|---|---|---|---|---|
| `POST` | `/api/v1/tenants` | `tenants:write` | `write` (`30/60s`) | `201 Created` | Creates tenant (`provisioning`, `v1`) + `deploy` task (`accepted`); sets `Location` header; supports `Idempotency-Key` (`^[A-Za-z0-9._:-]{1,128}$`). |
| `GET` | `/api/v1/tenants` | `tenants:read` | `read` (`120/60s`) | `200 OK` | Lists tenants ordered by `(created_at DESC, id DESC)`; filters: `status`, `slug`, `limit` (`1..100`, default `20`), `offset` (`0..100000`). |
| `GET` | `/api/v1/tenants/{tenant_id}` | `tenants:read` | `read` (`120/60s`) | `200 OK` | Fetches tenant detail, latest task lifecycle `steps`, and outbox `retries` count. |
| `PATCH` | `/api/v1/tenants/{tenant_id}` | `tenants:write` | `write` (`30/60s`) | `202 Accepted` | Requires `version` (`>= 1`) and optional `name`; verifies `version` & `active` status; increments `version`, moves to `updating`, enqueues `update` task. |
| `DELETE` | `/api/v1/tenants/{tenant_id}` | `tenants:write` | `write` (`30/60s`) | `202 Accepted` | Allowed from `active` or `failed`; increments `version`, moves to `destroying`, enqueues `destroy` task. |
| `GET` | `/api/v1/tasks` | `tasks:read` | `read` (`120/60s`) | `200 OK` | Lists tasks ordered by `(created_at DESC, id DESC)`; filters: `tenant_id`, `type`, `status`, `limit`, `offset`. |
| `GET` | `/api/v1/tasks/{task_id}` | `tasks:read` | `read` (`120/60s`) | `200 OK` | Fetches task detail, step summary, and outbox `retries` count. |
| `GET` | `/healthz` | Optional (`AUTH_PROTECT_PROBES`) | `probe` (`300/60s`) | `200 OK` | Process liveness check. |
| `GET` | `/readyz` | Optional (`AUTH_PROTECT_PROBES`) | `probe` (`300/60s`) | `200 OK` / `503` | Verifies PostgreSQL (`SELECT 1` within `READINESS_TIMEOUT_SECONDS`) and both `OutboxRelay.is_connected` and `ProgressConsumer.is_connected`. |

### 8.3 Authentication & Scopes (`src/control_plane/api/auth.py`)

- Verified in constant time via `hmac.compare_digest` (`EnvCredentialVerifier`):
  - `Authorization: Bearer <API_ACCESS_TOKEN>` -> `tenants:read`, `tenants:write`, `tasks:read`
  - `Authorization: Bearer <API_READONLY_TOKEN>` -> `tenants:read`, `tasks:read`
  - `X-Client-Secret: <API_CLIENT_SECRET>` -> `tenants:read`, `tenants:write`, `tasks:read`
  - If both headers are provided, both must be valid and effective scopes are intersected (`bearer.scopes & secret.scopes`).

### 8.4 Error Codes

| `error.code` | HTTP Status | Trigger Condition |
|---|---|---|
| `bad_request` | `400` | Malformed `Content-Length` header in middleware |
| `unauthorized` | `401` | Missing or invalid credentials (`WWW-Authenticate: Bearer`) |
| `forbidden` | `403` | Authenticated credential lacks required scope |
| `not_found` | `404` | Unmatched HTTP route (Starlette HTTP exception) |
| `tenant_not_found` | `404` | `tenant_id` UUID does not exist |
| `task_not_found` | `404` | `task_id` UUID does not exist |
| `method_not_allowed` | `405` | Unsupported HTTP method on matched route |
| `tenant_already_exists` | `409` | Duplicate `slug` (including `destroyed` tenants) |
| `tenant_version_conflict` | `409` | `PATCH` `version` mismatch |
| `tenant_update_not_allowed` | `409` | `PATCH` when not `active`, or `DELETE` when not `active`/`failed` |
| `payload_too_large` | `413` | Request body exceeds `MAX_REQUEST_BODY_BYTES` (`65,536` bytes default, checked via `Content-Length` and streaming byte count) |
| `idempotency_key_conflict` | `422` | Same `Idempotency-Key` reused with a different request payload |
| `validation_error` | `422` | Invalid slug, blank/control-char name, extra fields, malformed UUID, invalid `Idempotency-Key` |
| `rate_limit_exceeded` | `429` | Per-caller, per-route token bucket exhausted (includes `Retry-After` header) |
| `internal_error` | `500` | Unexpected unhandled exception (stack trace logged server-side, never returned to client) |

---

## 9. Security, Hardening & Quality Engineering

### 9.1 Application & Container Hardening

- **HTTP Security Headers (`RequestContextMiddleware`):**
  - `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, `Referrer-Policy: no-referrer`, `Cache-Control: no-store`, `Permissions-Policy: geolocation=(), microphone=(), camera=()`, `Content-Security-Policy: default-src 'none'; frame-ancestors 'none'` (relaxed CSP for `/docs` and `/redoc` OpenAPI UI), plus validated `X-Request-Id` (`^[A-Za-z0-9._-]{1,64}$`).
- **Log Redaction:** `redact_url_credentials()` masks `user:password@` in AMQP/DB connection error logs and `outbox_events.last_error`.
- **Zero Hardcoded Secrets:** `.env.example` contains placeholders only; `Makefile` (`ensure_env`) auto-creates a `chmod 600` `.env` with `secrets.token_hex` / `secrets.token_urlsafe` if missing; `make test` generates fresh ephemeral credentials per run.
- **Container Hardening (`Dockerfile` & `docker-compose.yml`):**
  - Non-root `appuser` in runtime image, `cap_drop: ["ALL"]`, `read_only: true` root filesystem with `tmpfs: ["/tmp:noexec,nosuid,nodev"]`, `security_opt: ["no-new-privileges:true"]`, `--no-server-header` on Uvicorn, loopback port bindings (`127.0.0.1`), and PostgreSQL 18 volume mounted at `/var/lib/postgresql`.

### 9.2 Automated Verification & Quality Gate

| Check | Tool / Command | Configured Threshold / Result |
|---|---|---|
| **Lint & Security Rules** | `ruff check src tests scripts` (incl. `S` flake8-bandit rules) | `0` issues (`reports/quality-gate-checksum.json`) |
| **Formatting** | `ruff format --check src tests scripts` | Clean |
| **Strict Static Typing** | `mypy src` (`strict = true`, `pydantic.mypy`) | `0` issues |
| **SAST Security Scan** | `bandit -r src -c pyproject.toml` | `0` issues |
| **Test Suite** | `pytest` in isolated `cp-test` Compose stack (`docker-compose.test.yml`) | Unit (`tests/unit/*`) + Integration, Concurrency & Resilience (`tests/integration/*`); **92.9%** line coverage (`reports/quality-gate-checksum.json`, min threshold `85.0%`) |
| **Secret & TODO Audit** | `scripts/quality_gate_checksum.py` | `0` hardcoded-secret hits, `0` `TODO` hits, SHA-256 integrity manifest (`reports/quality-gate.sha256`) |
| **SonarQube Community** | `make sonar` (`sonar-project.properties`) | Imports `coverage.xml`, `ruff.json`, `bandit.json` with `sonar.qualitygate.wait=true` |

---

## 10. Operational Runbook & Production Readiness Notes

### 10.1 Local Stack Commands

- `make up`: Generates `.env` (`chmod 600`) if absent, builds and starts `postgres`, `rabbitmq`, `control-plane`, and `worker`, and waits for `GET /readyz` to return `200`.
- `make test`: Spins up the isolated `cp-test` Compose project (no host port collisions), runs `ruff`, `mypy`, `bandit`, `alembic upgrade head`, `pytest --cov`, and `quality_gate_checksum.py`.
- `make logs` / `make down`: Streams logs or tears down containers and volumes.
- `make sonar-up` / `make sonar` / `make sonar-down`: Runs local SonarQube Community scan.

### 10.2 Recommended Enhancements for Multi-Replica Production

1. **Dedicated Messaging Deployment:** `OutboxRelay` (`SKIP LOCKED`) and `ProgressConsumer` (`processed_events`) are already multi-replica safe; separating them from HTTP API pods enables independent autoscaling.
2. **Table Retention / TTL Jobs:** Add scheduled cleanup/archival using existing retention indexes (`ix_outbox_published_at`, `ix_processed_events_processed_at`, `ix_idempotency_keys_created_at`).
3. **Distributed Rate Limiting & Observability:** Swap `TokenBucketRateLimiter` (`RateLimiter` protocol) to a Redis-backed limiter across multiple API replicas, export Prometheus metrics (outbox lag, DLQ depth, task latency), and wire `metadata.sse` to a real `/api/v1/tenants/{id}/events` SSE stream.
