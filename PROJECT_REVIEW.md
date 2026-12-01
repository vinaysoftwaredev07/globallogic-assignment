# Engineering & Code Review Walkthrough — Tenant Provisioning Control Plane

**Audience:** Code Reviewers & Hiring Managers  
**Stack:** Python 3.15 · FastAPI · SQLAlchemy 2.0 (async `psycopg`) · PostgreSQL 18 · RabbitMQ 3.13 · Docker Compose · SonarQube Community  
**Base Commit Validated:** `6ab3cd7` (with live running containers verified on `http://localhost:8080` and SonarQube on `http://localhost:9000`)

---

## 1. Executive Summary & Requirements Matrix

This repository implements an asynchronous **Multi-Tenant Provisioning Control Plane** and a configurable **Worker Simulator** built for correctness under concurrency, at-least-once broker semantics, and container/credential security.

| Requirement Area | Implementation | Verification Evidence |
|---|---|---|
| **Domain & State Machines** | [state_machine.py](src/control_plane/domain/state_machine.py), [models.py](src/control_plane/db/models.py) | Exhaustive unit tests in [test_state_machine.py](tests/unit/test_state_machine.py) |
| **Slug & Timestamp Rules** | `3–28` chars `^[a-z][-a-z0-9]{1,26}[a-z0-9]$` (`re.fullmatch`, no `\n` `$` trap); UTC `YYYY-MM-DDTHH:MM:SS.sssZ` | Parametrized unit tests + unique DB constraint `uq_tenants_slug` (persists across `destroyed`) |
| **Concurrency & Optimistic Locking** | `SELECT ... FOR UPDATE` + `version` check on `PATCH`; partial unique index `uq_tasks_one_open_per_tenant` | Parallel 10-way `POST` / `PATCH` & 5-way `DELETE` races in [test_concurrency.py](tests/integration/test_concurrency.py) |
| **REST API & Error Contract** | [routes.py](src/control_plane/api/routes.py), [schemas.py](src/control_plane/api/schemas.py), [errors.py](src/control_plane/api/errors.py) | Singular `{status, data, error, metadata}` envelope across all `2xx`/`4xx`/`5xx` including Starlette `404`/`405` |
| **Outbound Event Ordering** | Transactional Outbox ([outbox_relay.py](src/control_plane/messaging/outbox_relay.py)) + `SKIP LOCKED` + publisher confirms | Verified 0 events on rollback & broker outage recovery in [test_messaging_resilience.py](tests/integration/test_messaging_resilience.py) |
| **Inbound Idempotency & Order Tolerance** | `processed_events` (`ON CONFLICT DO NOTHING`) + monotonic rank lattice ([progress_consumer.py](src/control_plane/messaging/progress_consumer.py)) | Duplicate `event_id`, `in_progress` after `done`, `failed` after `done`, and poison DLQ tests |
| **Worker Simulator** | [main.py](src/worker/main.py) (`--fail-rate`, `--min-delay-ms`, `--max-delay-ms`, `--duplicate-rate`, `--out-of-order-rate`) | Deterministic UUIDv5 `event_id`s per `(task_id, status)`; tested live and in integration |
| **Security & Quality Gates** | [Makefile](Makefile), [quality_gate_checksum.py](scripts/quality_gate_checksum.py), [sonar-project.properties](sonar-project.properties) | `ruff`, `mypy --strict`, `bandit`, secret audit, **89.22%** coverage, SonarQube Quality Gate **`OK`** |

---

## 2. System Architecture & Sequence Flow

```mermaid
flowchart LR
    Client["HTTP Client"] -->|"REST JSON (/api/v1) + optional Idempotency-Key"| API["Control Plane API (FastAPI / Python 3.15)"]
    API -->|"Single ACID Tx: Tenant + Task + Outbox + IdempotencyKey"| PG[("PostgreSQL 18")]
    PG -->|"FOR UPDATE SKIP LOCKED Outbox Relay"| RMQ_OUT["RabbitMQ: tenant.tasks"]
    RMQ_OUT -->|"Consume Task"| Worker["Worker Simulator CLI"]
    Worker -->|"Publish Progress (UUIDv5 event_id)"| RMQ_IN["RabbitMQ: tenant.task_updates"]
    RMQ_IN -->|"Idempotent, Order-Tolerant Consumer"| Consumer["Control Plane Consumer"]
    RMQ_IN -.->|"Poison Message (nack requeue=false)"| DLQ["RabbitMQ: tenant.task_updates.dlq"]
    Consumer -->|"Single ACID Tx: processed_events + Task + Tenant (+version)"| PG
```

### Write-to-Publish Ordering (Why Outbox?)
```mermaid
sequenceDiagram
    participant C as HTTP Client
    participant S as TenantService
    participant DB as PostgreSQL 18
    participant R as OutboxRelay
    participant MQ as RabbitMQ

    C->>S: POST / PATCH / DELETE
    S->>DB: BEGIN TX (tenants + tasks + outbox_events)
    alt Constraint / Version / Guard Violation
        DB-->>S: Rollback
        S-->>C: 409 Conflict (0 events written, 0 published)
    else Commit Succeeds
        DB-->>S: COMMIT
        S->>R: wake() asyncio.Event
        S-->>C: 201 Created / 202 Accepted
        R->>DB: SELECT ... FOR UPDATE SKIP LOCKED
        R->>MQ: Publish with publisher_confirms=True (mandatory=True)
        MQ-->>R: Confirm
        R->>DB: UPDATE outbox_events SET published_at = now()
    end
```

---

## 3. Code Walkthrough for Reviewers

### 3.1 Pure Domain Rules ([`state_machine.py`](src/control_plane/domain/state_machine.py))
- **Monotonic Task Rank Lattice**: `TASK_STATUS_RANK` maps `accepted=0`, `in_progress=1`, `done=2`, `failed=2`.
  - `evaluate_task_progress(current, incoming)` rejects `incoming == accepted`, rejects any update when `current in TERMINAL_TASK_STATUSES`, and rejects `TASK_RANK[incoming] <= TASK_RANK[current]`.
  - This intentionally allows `accepted -> done|failed` when broker/network reordering delivers a terminal outcome before `in_progress`, and then safely drops the delayed `in_progress` as stale (`rank 1 <= rank 2`) without wedging the task or regressing state.
- **Tenant Transitions**: `resolve_tenant_status_on_task_terminal(task_type, task_status)` maps `(deploy, done) -> active`, `(update, done) -> active`, `(destroy, done) -> destroyed`, and `(*, failed) -> failed`.
- **Mutation Guards**: `can_patch_tenant` allows only `active`; `can_delete_tenant` allows `active` and `failed`.

### 3.2 Persistence & Invariants ([`models.py`](src/control_plane/db/models.py) & [`0001_initial_schema.py`](alembic/versions/0001_initial_schema.py))
- `tenants.slug` has a global `UNIQUE` constraint (`uq_tenants_slug`)—destroyed rows stay in the table so destroyed slugs can never be reused.
- `tasks` carries a partial unique index `uq_tasks_one_open_per_tenant` (`WHERE status IN ('accepted', 'in_progress')`) as a database-level defense-in-depth assertion backing the tenant status guards.
- `outbox_events` uses a partial index `ix_outbox_pending` (`WHERE published_at IS NULL`) so relay polling remains $O(\text{pending})$ regardless of historical volume.
- `processed_events(event_id PK)` guarantees consumer idempotency in the same transaction as task/tenant updates.
- `idempotency_keys(key PK)` enables safe client retries on `POST /api/v1/tenants` via the optional `Idempotency-Key` header (replaying the exact `201` response on identical body hash, or returning `422 idempotency_key_conflict` if reused with a different payload).

### 3.3 Concurrency & Error Handling ([`tenant_service.py`](src/control_plane/services/tenant_service.py) & [`errors.py`](src/control_plane/api/errors.py))
- **Simultaneous `POST` with same slug**: Relies on PostgreSQL `uq_tenants_slug` inside the single transaction (`_is_unique_violation` maps SQLSTATE `23505` to `TenantAlreadyExistsError` -> `409 tenant_already_exists`). Exactly 1 wins; all concurrent losers roll back cleanly with zero outbox rows.
- **Simultaneous `PATCH` with same `version`**: `SELECT ... FROM tenants WHERE id = :id FOR UPDATE` serializes concurrent updates on the same tenant row. The first commits `status='updating'`, `version += 1`, and a new `update` task; subsequent waiters wake up, observe the incremented `version`, and fail with `409 tenant_version_conflict`.
- **Uniform Singular Response Contract**: Every endpoint and exception handler (`AppError`, `RequestValidationError`, `StarletteHTTPException` for router `404`/`405`, and unhandled `Exception` `500`) emits:
  ```json
  {
    "status": true | false,
    "data": { ... } | null,
    "error": { "code": "...", "message": "...", "errors": [...] } | null,
    "metadata": {
      "metadata": {
        "request_id": "...",
        "timestamp": "2026-12-01T17:58:00.123Z",
        "api_version": "v1",
        "idempotent_replay": false,
        "pagination": { "total": 1, "limit": 20, "offset": 0 } | null
      },
      "steps": [ ... ],
      "retries": 0,
      "sse": { "available": false, "channel": null }
    }
  }
  ```

### 3.4 Messaging & Worker ([`outbox_relay.py`](src/control_plane/messaging/outbox_relay.py), [`progress_consumer.py`](src/control_plane/messaging/progress_consumer.py), [`worker/main.py`](src/worker/main.py))
- **Outbox Relay**: Woken immediately post-commit via `asyncio.Event` (with a `0.5s` fallback poll), claims rows via `FOR UPDATE SKIP LOCKED`, publishes with `aio-pika` `publisher_confirms=True` and `mandatory=True`, and applies bounded exponential backoff + cryptographic jitter on broker failures.
- **Progress Consumer**: Uses `aio_pika.connect_robust` with `prefetch_count=10`. Malformed JSON, Pydantic validation failures, and updates referencing unknown `task_id`s are `nack(requeue=False)`'d to `tenant.task_updates.dlq` via `controlplane.dlx` without crashing the consumer. Transient DB errors roll back, sleep, and `nack(requeue=True)`.
- **Worker Simulator**: Separate container process (`entrypoint: ["python", "-m", "worker.main"]`) deriving deterministic UUIDv5 `event_id`s from `(task_id, status)` so broker redeliveries across worker restarts remain deduplicable. Supports `--fail-rate`, `--min-delay-ms`, `--max-delay-ms`, `--duplicate-rate`, and `--out-of-order-rate`.

---

## 4. Key Architectural Trade-offs

1. **Transactional Outbox vs. Direct Post-Commit Publish**
   - *Choice*: Transactional Outbox in PostgreSQL.
   - *Why*: Direct post-commit publish drops events if the API process crashes or RabbitMQ blips between `COMMIT` and `publish()`. Outbox guarantees at-least-once delivery strictly after durable commit while adding only one small table and relay loop.
2. **Row Lock (`FOR UPDATE`) + Version Check vs. Optimistic `UPDATE ... WHERE version = :v` Only**
   - *Choice*: `SELECT ... FOR UPDATE` on the tenant row before verifying `version` and `status`, then inserting the new `TaskModel` + `OutboxEventModel` in the same transaction.
   - *Why*: Distinguishes `tenant_not_found`, `tenant_version_conflict`, and `tenant_update_not_allowed` deterministically under concurrency without extra round trips. Trade-off is per-tenant serialization on mutations, which is negligible for control-plane operations and does not block distinct tenants.
3. **Isolated `cp-test` Compose Project vs. Shared Dev Containers**
   - *Choice*: Dedicated `docker-compose.test.yml` under Compose project `cp-test` with no host port bindings.
   - *Why*: `make test` executes reliably both on a cold clone and concurrently alongside a live `make up` stack without colliding on database tables, queues, or host ports.
4. **PostgreSQL 18 Volume Path**
   - *Choice*: Named volume `pg_data` mounted at `/var/lib/postgresql` (not `/var/lib/postgresql/data`).
   - *Why*: PostgreSQL 18 images use versioned `PGDATA` (`/var/lib/postgresql/18/docker`) and declare `/var/lib/postgresql` as the volume target.

---

## 5. Security, Hardening & Quality Posture

- **Zero Hardcoded Credentials**: No passwords, tokens, or credential-bearing URLs exist anywhere in source, Compose YAML, tests, or documentation (see [.env.example](.env.example)).
  - `make up` / `make sonar-up` auto-generate a gitignored `chmod 600` `.env` via `secrets.token_hex(16)` if missing.
  - `make test` generates ephemeral random credentials per run.
  - [quality_gate_checksum.py](scripts/quality_gate_checksum.py) scans the repository for embedded URL credentials, Compose fallback passwords (`:-...`), private keys, and literal tokens (`secrets=0`).
- **Container Hardening**:
  - Runtime Docker stage in [Dockerfile](Dockerfile) creates and switches to non-root `appuser` (verified via `whoami` inside both `control-plane` and `worker`).
  - [docker-compose.yml](docker-compose.yml) sets `cap_drop: ["ALL"]` and `security_opt: ["no-new-privileges:true"]` on `control-plane` and `worker`.
- **Static & Security Tooling**:
  - `ruff check` (including flake8-bandit `S` rules), `ruff format --check`, `mypy` (`strict = true`), `bandit -r src` (`0` issues, `0` `# nosec` suppressions), and **SonarQube Community**.

---

## 6. Observed Live Validation Results (Commit `6ab3cd7`)

### 6.1 Running Containers & Non-Root Verification
- `globallogic-assisment-control-plane-1`: `Up (healthy)` on `http://localhost:8080`, running as `appuser`
- `globallogic-assisment-worker-1`: `Up`, running as `appuser`
- `globallogic-assisment-postgres-1`: `Up (healthy)` (`postgres:18-alpine`)
- `globallogic-assisment-rabbitmq-1`: `Up (healthy)` (`rabbitmq:3.13-management-alpine`)
- `cp-sonar-sonarqube-1`: `Up (healthy)` (`sonarqube:community` on `http://localhost:9000`)

### 6.2 Live End-to-End API & Worker Execution (`http://localhost:8080`)
Executed directly against the running containers:
- `GET /healthz` → `200` `{"service": "control-plane", "health": "ok"}`
- `GET /readyz` → `200` `{"database": "ready", "rabbitmq": "ready"}`
- `POST /api/v1/tenants` (with `Idempotency-Key`) → `201` (`status="provisioning"`, `version=1`, `task=deploy/accepted`)
- Worker completion → `GET /api/v1/tenants/{id}` → `200` (`status="active"`, `version=2`)
- Stale `PATCH` (`version=1`) → `409` (`status=false`, `error.code="tenant_version_conflict"`)
- Valid `PATCH` (`version=2`) → `202` (`status="updating"`, `version=3`) → worker → `active` (`version=4`)
- `DELETE` → `202` (`status="destroying"`, `version=5`) → worker → `destroyed` (`version=6`)
- `GET /api/v1/tasks?tenant_id={id}` → `[('destroy', 'done'), ('update', 'done'), ('deploy', 'done')]`

### 6.3 Test Suite, Coverage & SonarQube Quality Gate
- **`make test`**: `ruff` (`0` issues), `mypy` (`0` issues), `bandit` (`0` issues), `alembic upgrade head` (clean), **25/25** `pytest` cases passed, **89.22%** line coverage, `quality_gate_checksum.py` **PASSED** (`secrets=0`, `todos=0`, SHA-256 `829c912b6ddd22d04f717e9d0a0b622caed2ddd390e6c75a0d464439478258d6`).
- **Live SonarQube (`make sonar`)**:
  - **Quality Gate**: `OK` (`PASSED`)
  - **Metrics**: `bugs: 0`, `vulnerabilities: 0`, `security_hotspots: 0`, `code_smells: 0`, `duplicated_lines_density: 0.0%`, `coverage: 89.2%`

---

## 7. Production Readiness Gaps & Next Steps

If promoting this service from a take-home control plane into multi-replica production:
1. **Horizontal Outbox Relay Scaling**: Already safe across multiple API replicas due to `FOR UPDATE SKIP LOCKED`, though moving the relay + consumer into a dedicated deployment scales independently of HTTP API pods.
2. **Table Retention / Partitioning**: Add scheduled archival/TTL cleanup for `processed_events`, `idempotency_keys`, and published `outbox_events` rows.
3. **Observability**: Add OpenTelemetry trace propagation (`traceparent` in AMQP headers and `X-Request-Id`), Prometheus metrics (`/metrics` for outbox lag, DLQ rate, task duration), and wire `metadata.sse` to a real `/api/v1/tenants/{id}/events` SSE stream backed by Postgres `LISTEN/NOTIFY` or broker fanout.
4. **CI/CD**: Mirror `make test` and `quality_gate_checksum.py` in GitHub Actions so every PR enforces lint, strict typing, security scanning, migration safety, and concurrency tests before merge.
