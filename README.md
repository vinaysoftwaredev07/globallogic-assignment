# Tenant Provisioning Control Plane

An asynchronous multi-tenant provisioning control plane and worker simulator built with **Python 3.15**, **FastAPI**, **SQLAlchemy 2.0 (async `psycopg`)**, **PostgreSQL 18**, and **RabbitMQ 3.13**.

---

## Architecture Overview

```mermaid
flowchart LR
    Client["HTTP Client"] -->|"REST JSON (/api/v1) + optional Idempotency-Key"| API["Control Plane API (FastAPI)"]
    API -->|"Single ACID Tx: Tenant + Task + Outbox + IdempotencyKey"| PG[("PostgreSQL 18")]
    PG -->|"SKIP LOCKED Outbox Relay"| RMQ_OUT["RabbitMQ: tenant.tasks"]
    RMQ_OUT -->|"Consume Task"| Worker["Worker Simulator CLI"]
    Worker -->|"Publish Progress (UUIDv5 event_id)"| RMQ_IN["RabbitMQ: tenant.task_updates"]
    RMQ_IN -->|"Idempotent, Order-Tolerant Consumer"| Consumer["Control Plane Consumer"]
    RMQ_IN -.->|"Poison Message (nack requeue=false)"| DLQ["RabbitMQ: tenant.task_updates.dlq"]
    Consumer -->|"Tx: processed_events + Task + Tenant (+version)"| PG
```

### Components
- **`control-plane` (`src/control_plane/`)**:
  - **REST API** (`/api/v1/tenants`, `/api/v1/tasks`, `/healthz`, `/readyz`) enforcing state-machine guards, slug rules, optimistic locking (`version`), and optional `Idempotency-Key` support on creation.
  - **Outbox Relay** (`messaging/outbox_relay.py`): woken immediately after DB commit (with a 500ms fallback poll), claims pending rows via `SELECT ... FOR UPDATE SKIP LOCKED`, publishes to `controlplane.events` (`tenant.tasks`) with AMQP publisher confirms, and retries transient broker errors with exponential backoff.
  - **Inbound Progress Consumer** (`messaging/progress_consumer.py`): consumes `tenant.task_updates`, records `event_id` in `processed_events` (`ON CONFLICT DO NOTHING`), enforces monotonic task transitions, updates tenant status & `version`, and routes poison messages (`nack(requeue=False)`) to `tenant.task_updates.dlq`.
- **`worker` (`src/worker/main.py`)**:
  - Standalone CLI/container process consuming `tenant.tasks`, simulating provisioning work, and emitting `in_progress` -> `done` | `failed` updates to `tenant.task_updates`.

---

## Design Decisions & Trade-offs

1. **Transactional Outbox over Direct Post-Commit Publish**
   - *Decision*: Every state-changing API call writes `tenants`, `tasks`, and `outbox_events` in one PostgreSQL ACID transaction. The outbox relay publishes only after `COMMIT` succeeds.
   - *Trade-off*: Adds an `outbox_events` table and a small background relay loop, but guarantees zero phantom events on rollback and zero lost events if the process crashes or RabbitMQ restarts right after DB commit.

2. **Pessimistic Row Locks (`SELECT ... FOR UPDATE`) + Optimistic Locking (`version`)**
   - *Decision*: `PATCH` and `DELETE` lock the tenant row with `SELECT ... FOR UPDATE`, check `version` (for `PATCH`) and state guards, increment `version`, and emit the new task atomically. A partial unique index `uq_tasks_one_open_per_tenant` acts as defense-in-depth.
   - *Trade-off*: Serializes concurrent mutations on the *same* tenant row while letting distinct tenants scale concurrently. Simultaneous `PATCH`es with the same `version` deterministically yield one `202` winner and `409 tenant_version_conflict` for losers.

3. **Pervasive Idempotency & Monotonic Order-Tolerance**
   - *Inbound Consumer*: Uses `processed_events(event_id PK)` inside the same transaction as task/tenant updates so duplicate deliveries are strict no-ops. Evaluates task transitions monotonically (`accepted (0) < in_progress (1) < done|failed (2)`): stale updates (`in_progress` arriving after `done`) or updates to terminal tasks never regress state or bump `tenant.version`.
   - *Worker Simulator*: Generates deterministic UUIDv5 `event_id`s from `(task_id, status)` so broker redeliveries across worker restarts remain naturally deduplicable.
   - *HTTP `POST`*: Supports an optional `Idempotency-Key` header backed by `idempotency_keys` so network retries safely replay the original `201` response without triggering `tenant_already_exists`.

4. **Poison Message Isolation via Dead-Letter Exchange**
   - *Decision*: Malformed JSON, schema validation errors, and updates referencing unknown `task_id`s are `nack(requeue=False)`'d to `tenant.task_updates.dlq` via `controlplane.dlx`, while transient DB/broker errors back off and requeue/reconnect.
   - *Trade-off*: Prevents a single bad payload from blocking or crashing the consumer while preserving poison messages for inspection.

5. **PostgreSQL 18 Persistent Layout & Isolated Test Stack**
   - `docker-compose.yml` mounts the Postgres volume at `/var/lib/postgresql` (matching PostgreSQL 18's versioned `PGDATA` layout).
   - `make test` runs against an isolated Compose project (`cp-test` in `docker-compose.test.yml`) so it executes cleanly both cold and concurrently alongside a running `make up` stack.

---

## Setup Guide

Prerequisites: **Docker** (with Docker Compose v2) and **Make**.

```bash
git clone <your-repo> && cd <your-repo>
make up     # builds & boots Postgres 18, RabbitMQ, control-plane, and worker; waits for /readyz
make test   # runs ruff lint, ruff format --check, mypy, bandit, unit, integration, concurrency & resilience tests
```

> If port `8000` is already in use on your host, override it with `CONTROL_PLANE_PORT=8080 make up`.

Useful helper commands:
```bash
make logs              # tail container logs
make down              # stop stack and remove volumes
make quality-checksum  # generate partial SonarQube quality-gate report & SHA-256 checksum
make sonar-up          # optional: start local SonarQube server (port 9000)
make sonar             # optional: run sonar-scanner using sonar-project.properties
```

### Quality Gate, Security Hardening & SonarQube
- **Zero Hardcoded Credentials**: No passwords or tokens exist in the repository. See [`.env.example`](.env.example). Running `make up` or `make sonar-up` automatically creates a gitignored `.env` (`chmod 600`) with cryptographically random credentials if missing, and `make test` generates ephemeral credentials per run.
- **Container Hardening**: Runtime containers (`control-plane`, `worker`) run as non-root `appuser` with `cap_drop: ["ALL"]` and `no-new-privileges:true`.
- **SonarQube & Checksum Gate**: [sonar-project.properties](sonar-project.properties) and [docker-compose.sonar.yml](docker-compose.sonar.yml) configure `sonarqube:community` + `sonar-scanner` (`sonar.qualitygate.wait=true`), importing `reports/coverage.xml`, `reports/ruff.json`, and `reports/bandit.json`.
- `make test` and `make quality-checksum` run [scripts/quality_gate_checksum.py](scripts/quality_gate_checksum.py), enforcing `0` ruff errors, `0` bandit issues, `0` hardcoded-secret hits, `0` `TODO` comments, and `>= 85%` coverage, and writing `reports/quality-gate-checksum.json` + `reports/quality-gate.sha256`.

---

## API Contract

### Singular Response Envelope
Every HTTP response (success and error) returns:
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

### Authentication, Authorization & Rate Limiting
- **Authentication (`401 unauthorized`)**: All `/api/v1/*` routes require either `Authorization: Bearer <API_ACCESS_TOKEN>` (or `<API_READONLY_TOKEN>`) or `X-Client-Secret: <API_CLIENT_SECRET>` configured via `.env`.
- **Authorization (`403 forbidden`)**: `API_ACCESS_TOKEN` and `API_CLIENT_SECRET` grant `tenants:read`, `tenants:write`, and `tasks:read` scopes; `API_READONLY_TOKEN` grants `tenants:read` and `tasks:read` only. Set `AUTH_PROTECT_PROBES=true` to require auth on `/healthz` and `/readyz` as well.
- **Per-Route Rate Limiting (`429 rate_limit_exceeded`)**: Token-bucket limits are enforced per caller and route template (`RATE_LIMIT_WRITE_REQUESTS=30`, `RATE_LIMIT_READ_REQUESTS=120`, `RATE_LIMIT_PROBE_REQUESTS=300` per `RATE_LIMIT_WINDOW_SECONDS=60`), returning `X-RateLimit-Limit`, `X-RateLimit-Remaining`, `X-RateLimit-Reset`, and `Retry-After`.

### Endpoints

| Method | Path | Scope | Success Status | Description |
|---|---|---|---|---|
| `POST` | `/api/v1/tenants` | `tenants:write` | `201 Created` | Create tenant (`provisioning`, v1) & `deploy` task (`accepted`). Supports optional `Idempotency-Key` header. |
| `GET` | `/api/v1/tenants` | `tenants:read` | `200 OK` | List tenants (`?status=&slug=&limit=20&offset=0`). |
| `GET` | `/api/v1/tenants/{id}` | `tenants:read` | `200 OK` | Get tenant detail. |
| `PATCH` | `/api/v1/tenants/{id}` | `tenants:write` | `202 Accepted` | Partial update (`{ "version": N, "name"?: "..." }`) from `active` -> `updating` & `update` task. |
| `DELETE` | `/api/v1/tenants/{id}` | `tenants:write` | `202 Accepted` | Delete tenant from `active` or `failed` -> `destroying` & `destroy` task. |
| `GET` | `/api/v1/tasks` | `tasks:read` | `200 OK` | Read-only task list (`?tenant_id=&type=&status=&limit=20&offset=0`). |
| `GET` | `/api/v1/tasks/{id}` | `tasks:read` | `200 OK` | Read-only task detail. |
| `GET` | `/healthz` | Probe | `200 OK` | Process liveness probe. |
| `GET` | `/readyz` | Probe | `200 OK` / `503` | Database + RabbitMQ readiness probe. |

### Error Codes

| `error.code` | HTTP Status | When Returned |
|---|---|---|
| `unauthorized` | `401` | Missing or invalid `Authorization: Bearer` token or `X-Client-Secret`. |
| `forbidden` | `403` | Authenticated credential lacks the route's required scope. |
| `tenant_not_found` | `404` | Tenant UUID does not exist. |
| `task_not_found` | `404` | Task UUID does not exist. |
| `tenant_already_exists` | `409` | `slug` already exists (including on `destroyed` tenants). |
| `tenant_version_conflict` | `409` | `PATCH` `version` does not match current tenant `version`. |
| `tenant_update_not_allowed` | `409` | `PATCH` when not `active`, or `DELETE` when not `active`/`failed`. |
| `payload_too_large` | `413` | Request body exceeds `MAX_REQUEST_BODY_BYTES`. |
| `idempotency_key_conflict` | `422` | Same `Idempotency-Key` reused with a different request payload. |
| `validation_error` | `422` | Invalid slug regex, blank name, extra immutable fields, malformed UUID. |
| `rate_limit_exceeded` | `429` | Per-route token bucket exhausted (see `Retry-After` header). |
| `internal_error` | `500` | Unexpected server error (no stack trace leaked). |

---

## API Usage Examples

Load your generated `.env` credentials (`set -a && . ./.env && set +a`) before running:

```bash
# 1. Create a tenant (starts provisioning -> worker moves it to active)
curl -sS -X POST http://localhost:8000/api/v1/tenants \
  -H "Authorization: Bearer $API_ACCESS_TOKEN" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-acme-001" \
  -d '{"slug": "acme-prod", "name": "Acme Production"}' | jq .

# 2. Observe tenant reach status="active", version=2 (or authenticate with X-Client-Secret)
curl -sS http://localhost:8000/api/v1/tenants/<TENANT_ID> \
  -H "X-Client-Secret: $API_CLIENT_SECRET" | jq .

# 3. List tasks for this tenant
curl -sS "http://localhost:8000/api/v1/tasks?tenant_id=<TENANT_ID>" \
  -H "Authorization: Bearer $API_ACCESS_TOKEN" | jq .

# 4. Update tenant (optimistic locking with version=2 -> version=3, then worker -> active v4)
curl -sS -X PATCH http://localhost:8000/api/v1/tenants/<TENANT_ID> \
  -H "Authorization: Bearer $API_ACCESS_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"name": "Acme Corp", "version": 2}' | jq .

# 5. Stale version returns 409 tenant_version_conflict
curl -sS -X PATCH http://localhost:8000/api/v1/tenants/<TENANT_ID> \
  -H "Authorization: Bearer $API_ACCESS_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"name": "Stale", "version": 2}' | jq .

# 6. Delete tenant (active -> destroying v5 -> destroyed v6)
curl -sS -X DELETE http://localhost:8000/api/v1/tenants/<TENANT_ID> \
  -H "Authorization: Bearer $API_ACCESS_TOKEN" | jq .
```

---

## Reproducing Negative Scenarios

### 1. Via Worker Simulator Flags / Env Vars

Restart the worker container with different environment variables (or run a one-off worker instance with CLI flags):

```bash
# Force 100% task failure -> tenant transitions to "failed"
WORKER_FAIL_RATE=1 WORKER_MIN_DELAY_MS=200 WORKER_MAX_DELAY_MS=400 docker compose up -d worker

# Force duplicate progress messages (tests idempotency)
WORKER_FAIL_RATE=0 WORKER_DUPLICATE_RATE=1 docker compose up -d worker

# Force out-of-order delivery (terminal done/failed sent before in_progress)
WORKER_FAIL_RATE=0 WORKER_OUT_OF_ORDER_RATE=1 docker compose up -d worker

# Or invoke directly via CLI args:
docker compose stop worker
docker compose run --rm worker --fail-rate=1 --min-delay-ms=100 --max-delay-ms=200

# Restore default healthy worker:
docker compose up -d worker
```

### 2. Directly via RabbitMQ CLI (`rabbitmqadmin`)

First load your generated `.env` credentials (`set -a && . ./.env && set +a`), create a tenant and grab its `task_id` from `data.task.id`, then inject messages directly into `controlplane.events` (`routing_key=task.progress`):

```bash
# A. Publish a terminal `done` update with a fixed event_id (deliver twice to verify idempotency)
docker compose exec rabbitmq rabbitmqadmin -u "$RABBITMQ_USER" -p "$RABBITMQ_PASS" publish \
  exchange=controlplane.events routing_key=task.progress \
  payload='{"event_id":"11111111-1111-4111-8111-111111111111","task_id":"<TASK_ID>","status":"done"}'

docker compose exec rabbitmq rabbitmqadmin -u "$RABBITMQ_USER" -p "$RABBITMQ_PASS" publish \
  exchange=controlplane.events routing_key=task.progress \
  payload='{"event_id":"11111111-1111-4111-8111-111111111111","task_id":"<TASK_ID>","status":"done"}'

# B. Publish a stale `in_progress` AFTER `done` with a new event_id (state remains done/active, version unchanged)
docker compose exec rabbitmq rabbitmqadmin -u "$RABBITMQ_USER" -p "$RABBITMQ_PASS" publish \
  exchange=controlplane.events routing_key=task.progress \
  payload='{"event_id":"22222222-2222-4222-8222-222222222222","task_id":"<TASK_ID>","status":"in_progress"}'

# C. Publish a poison message (routed to tenant.task_updates.dlq; consumer stays alive)
docker compose exec rabbitmq rabbitmqadmin -u "$RABBITMQ_USER" -p "$RABBITMQ_PASS" publish \
  exchange=controlplane.events routing_key=task.progress \
  payload='{not-valid-json'

# Inspect DLQ messages:
docker compose exec rabbitmq rabbitmqadmin -u "$RABBITMQ_USER" -p "$RABBITMQ_PASS" get queue=tenant.task_updates.dlq count=5
```
