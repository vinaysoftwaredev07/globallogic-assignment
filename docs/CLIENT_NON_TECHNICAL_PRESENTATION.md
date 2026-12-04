# Tenant Provisioning Control Plane — Client Presentation Guide (Non-Technical)

**Prepared For:** Client Stakeholders, Product Owners & Business Leads  
**Purpose:** A plain-English walkthrough of everything built for the project, why each piece matters to your business, and how each initial requirement has been delivered and proven.

---

## 1. Executive Overview — What Did We Build?

Think of this system like an **automated restaurant kitchen with a reliable order-ticket counter**:

- **The Front Counter (Control Plane API):** When a customer or internal portal asks to **create**, **rename/update**, or **remove** a tenant environment, the front counter checks their ID badge, validates their order, and immediately hands back a receipt (`201 Created` or `202 Accepted`)—so the caller never gets stuck waiting on slow infrastructure setup.
- **The Order Ledger (PostgreSQL Database):** Before any work begins, the front counter writes down **both** the tenant record and the work ticket together in one locked ledger entry. Either both are saved, or neither is saved.
- **The Ticket Runner & Kitchen (RabbitMQ + Background Worker):** A reliable runner picks up saved work tickets and hands them to the background worker, which simulates real cloud provisioning and sends back progress updates (`In Progress` -> `Done` or `Failed`).

```mermaid
flowchart TD
    User["1. User or Portal\nAsks to Create, Update, or Delete a Tenant"]
    API["2. Front Counter (API)\nChecks permissions, rules, and conflicts"]
    DB[("3. Safe Ledger (Database)\nSaves Tenant + Work Ticket together")]
    Relay["4. Ticket Runner\nSends work ONLY after the ledger save succeeds"]
    Queue["5. Delivery Belt (RabbitMQ)\nHolds jobs & progress updates safely"]
    Worker["6. Background Worker\nPerforms the slow setup, update, or cleanup"]
    Consumer["7. Status Updater\nUpdates tenant status safely\n(Ignores duplicates & late messages)"]
    DLQ["8. Quarantine Box\nSafely isolates broken messages\nso nothing crashes"]

    User -->|"Submits request"| API
    API -->|"Saves together in one step"| DB
    DB -->|"Reads saved ticket"| Relay
    Relay -->|"Places job on belt"| Queue
    Queue -->|"Delivers job"| Worker
    Worker -->|"Reports progress"| Queue
    Queue -->|"Valid update"| Consumer
    Queue -.->|"Broken / unreadable message"| DLQ
    Consumer -->|"Marks Active, Failed, or Destroyed"| DB
    API -->|"Returns instant receipt"| User
```

---

## 2. Walkthrough of Every Initial Requirement (In Plain Language)

Below is how each initial project requirement was implemented and how you can explain it in a client presentation.

### Requirement 1: Asynchronous Tenant Lifecycle (Create, Update, Delete, Inspect)

- **What was asked:** Setting up or tearing down a tenant environment takes time, so the system must accept requests quickly, process them in the background, and let users check progress at any time.
- **How it works:**
  - **Create (`POST /api/v1/tenants`):** Checks the tenant name and unique short identifier ("slug"), records the tenant as **`provisioning`** (version 1), creates a **`deploy`** work ticket (`accepted`), and returns right away. Once the worker finishes, the tenant automatically becomes **`active`** (version 2)—or **`failed`** if setup fails.
  - **Update (`PATCH /api/v1/tenants/{id}`):** Allowed **only** when a tenant is **`active`**. Moves the tenant to **`updating`** and queues an **`update`** ticket. When done, it returns to **`active`**.
  - **Delete (`DELETE /api/v1/tenants/{id}`):** Allowed when a tenant is **`active`** or **`failed`** (so failed setups can be cleaned up). Moves the tenant to **`destroying`** and queues a **`destroy`** ticket. When done, it becomes **`destroyed`**.
  - **Track Progress (`GET /api/v1/tenants`, `GET /api/v1/tasks`):** Clients can filter, search, and page through tenants and background tasks at any moment to see exact status, timestamps, retries, and any failure reason.

```mermaid
flowchart LR
    P["Provisioning\n(v1)"] -->|"Setup succeeds"| A["Active\n(v2)"]
    P -->|"Setup fails"| F["Failed\n(v2)"]
    A -->|"Update requested"| U["Updating\n(v3)"]
    U -->|"Update succeeds"| A2["Active\n(v4)"]
    U -->|"Update fails"| F
    A -->|"Delete requested"| D["Destroying"]
    F -->|"Delete requested"| D
    D -->|"Cleanup succeeds"| X["Destroyed"]
    D -->|"Cleanup fails"| F
```

---

### Requirement 2: Naming Rules & Permanent Audit Trail

- **What was asked:** Tenant identifiers must follow strict cloud/Kubernetes naming rules, timestamps must be standardized, and deleted tenant identifiers must not be accidentally hijacked later.
- **How it works:**
  - **Cloud-Safe Slugs:** Every tenant slug must be **3 to 28 characters**, start with a lowercase letter, contain only lowercase letters, numbers, or hyphens, and end with a letter or number (for example, `acme-prod`). Invalid formats, blank names, or unexpected extra fields are rejected cleanly with clear field-level error messages.
  - **No Slug Reuse:** Even after a tenant reaches **`destroyed`**, its record remains locked in the ledger so another customer can never reuse an old tenant's slug.
  - **Consistent Global Time:** Every timestamp across the API and event stream uses universal UTC time down to the millisecond (`YYYY-MM-DDTHH:MM:SS.sssZ`).

---

### Requirement 3: Handling Simultaneous Requests Without Corrupting Data

- **What was asked:** What happens if two users—or two browser tabs—try to create, rename, or delete the *same* tenant at the exact same millisecond?
- **How it works:**
  - **Two People Creating the Same Slug:** Only **one** request wins (`201 Created`). The second immediately receives a polite conflict error (`409 tenant_already_exists`), and no duplicate background work is ever started.
  - **Two People Editing the Same Tenant ("Optimistic Locking"):** Every tenant has a **version number** (`1, 2, 3...`). To rename a tenant, the caller must pass the version they last saw. The database briefly locks that tenant row while checking the version:
    - The first caller succeeds (`202 Accepted`, version bumps from `2` to `3`).
    - The second caller sees version `2` is now outdated and receives a clear conflict error (`409 tenant_version_conflict`) instead of silently overwriting the first person's change.
  - **One Active Job at a Time:** As an extra safety net, the database itself forbids a tenant from having more than one open background task at the same time.

---

### Requirement 4: Safe Retries When Networks Glitches Happen (`Idempotency-Key`)

- **What was asked:** If a client's internet drops right after clicking "Create Tenant" and their app automatically retries the exact same request, it shouldn't fail with "already exists" or create two tenants.
- **How it works:**
  - Clients can attach an optional **`Idempotency-Key`** header (like a unique transaction receipt number) when creating a tenant.
  - If the same request arrives again with the same key, the system recognizes it and replays the original `201 Created` receipt (`idempotent_replay: true`) without creating a duplicate.
  - If someone accidentally reuses the same key for a *different* tenant payload, the system catches the mistake and rejects it (`422 idempotency_key_conflict`).

---

### Requirement 5: Zero Lost Work & Zero Phantom Messages (Transactional Outbox)

- **What was asked:** In distributed systems, a classic bug occurs when a database save succeeds but the message broker (RabbitMQ) crashes a millisecond later—leaving a tenant stuck in `provisioning` forever—or vice versa, sending a job for a request that failed to save.
- **How it works (The "Outbox" Pattern):**
  - Instead of sending a RabbitMQ message directly during the API call, the API writes the outgoing message into an **`outbox_events`** table **inside the same database transaction** as the tenant and task.
  - If anything fails, everything rolls back—**zero phantom jobs** are ever sent.
  - Once saved, a dedicated background **Outbox Relay** immediately wakes up, delivers the job to RabbitMQ with delivery confirmation, and retries automatically with smart increasing pauses (exponential backoff) if RabbitMQ restarts or goes offline temporarily.

---

### Requirement 6: Immunity to Duplicate, Out-of-Order, or Broken Messages

- **What was asked:** Real message queues can deliver the same update twice, deliver "Done" before "In Progress," or receive corrupted messages. The system must never break, go backward, or stall.
- **How it works:**
  - **Duplicate Protection:** Every progress update carries a unique `event_id`. The system records each processed `event_id` in a `processed_events` ledger inside the same transaction as the update. If a duplicate arrives, it is recognized and safely ignored.
  - **Never Goes Backward (Order-Tolerant):** Progress follows a strict one-way ladder: `Accepted` -> `In Progress` -> `Done / Failed`. If `Done` arrives first, the tenant becomes `Active`. When the late `In Progress` message shows up afterward, the system sees the task is already finished and safely ignores the stale update.
  - **Quarantine for Broken Messages (Dead-Letter Queue):** If someone sends malformed text, missing fields, oversized payloads, or a task ID that doesn't exist, the consumer does **not** crash or get stuck in an infinite retry loop. It moves that single bad message into a **Dead-Letter Queue (`tenant.task_updates.dlq`)** for engineers to inspect while healthy traffic keeps flowing smoothly.

---

### Requirement 7: Configurable Worker Simulator for Realistic Testing

- **What was asked:** Stakeholders and testers need a way to simulate both normal provisioning and messy real-world failure scenarios without rewriting code.
- **How it works:**
  - A standalone **Worker Simulator** runs as its own service and accepts simple startup flags or environment settings:
    - **Delay range** (`400ms–1200ms` default) to mimic real provisioning time.
    - **Failure rate** (`0%` to `100%`) to test failed deployments and cleanups.
    - **Duplicate rate** (`0%` to `100%`) to prove duplicate messages cause zero harm.
    - **Out-of-order rate** (`0%` to `100%`) to prove late updates never revert a completed tenant.
    - **Concurrency limit** (`5` parallel tasks default) to control throughput.

---

### Requirement 8: Uniform API Responses & Easy Troubleshooting

- **What was asked:** Every API response—whether a success or a failure—should follow one predictable format so frontend and partner integrations are simple and reliable.
- **How it works:**
  - Every single response (including validation errors, wrong URLs, rate limits, and unexpected server errors) uses one consistent JSON envelope: `status` (`true`/`false`), `data`, `error`, and `metadata` (including a `request_id` correlation tag, timestamp, pagination info, and step-by-step lifecycle trace).
  - Unexpected internal errors never leak sensitive technical stack traces to external callers.

---

### Requirement 9: Security, Access Control, Rate Limiting & Hardening

- **What was asked:** Protect the control plane against unauthorized access, abuse/flooding, credential leaks, and container vulnerabilities.
- **How it works:**
  - **Role-Based Credentials:** Callers must authenticate with either an `Authorization: Bearer` token or an `X-Client-Secret` header. A dedicated **read-only token** can inspect tenants and tasks (`tenants:read`, `tasks:read`) without being allowed to create, edit, or delete anything (`403 Forbidden` on write attempts).
  - **Abuse Protection (Rate Limiting):** Built-in per-caller, per-route rate limits protect reads (`120/min`), writes (`30/min`), and health probes (`300/min`), returning standard `X-RateLimit-*` and `Retry-After` headers (`429 rate_limit_exceeded` when exceeded).
  - **Zero Hardcoded Passwords:** No passwords or tokens are stored in the codebase. Starting the app automatically creates a private, permission-locked `.env` file (`chmod 600`) with freshly generated cryptographic secrets.
  - **Locked-Down Containers & Logs:** Both the API and Worker run as unprivileged non-root users (`appuser`) with read-only filesystems and dropped system privileges, and any database/broker URLs written to logs automatically mask passwords (`***`).

---

### Requirement 10: Automated Testing, Quality Gate & One-Command Setup

- **What was asked:** The solution must be easy to run, thoroughly tested (including concurrency and crash recovery), and backed by objective code quality and security metrics.
- **How it works:**
  - **One-Command Launch (`make up`):** Starts PostgreSQL 18, RabbitMQ, the Control Plane API, and the Worker, applies database migrations automatically, and waits until `/readyz` confirms everything is healthy.
  - **Isolated Automated Test Suite (`make test`):** Spins up a clean, separate test environment that validates:
    - Unit rules (slugs, state transitions, rate limits, auth, security helpers)
    - Full end-to-end API + Worker lifecycles
    - Real parallel concurrency races (10 simultaneous creates/updates, 5 simultaneous deletes)
    - Broker outage recovery, duplicate delivery, out-of-order updates, and Dead-Letter Queue routing
  - **Verified Quality Metrics (from `reports/quality-gate-checksum.json`):**
    - **Automated Test Coverage:** **92.9%** (exceeding the 85% minimum gate)
    - **Code Style & Strict Type Safety (`ruff`, `mypy --strict`):** **0 issues**
    - **Automated Security Scan (`bandit`) & Secret Audit:** **0 vulnerabilities / 0 leaked secrets**
    - **Unfinished `TODO` Comments:** **0**
    - **SonarQube Integration:** Configured with `sonar-project.properties` and `make sonar` for enterprise code-quality reporting.

---

## 3. Suggested 5-Minute Live Demo Flow for the Client

If you are presenting this live to the client, follow this simple sequence:

1. **Start & Health Check:** Run `make up` and visit `GET /healthz` and `GET /readyz` to show both the database and message broker reporting `ready`.
2. **Create a Tenant:** Call `POST /api/v1/tenants` with `{"slug": "acme-prod", "name": "Acme Production"}` and an `Idempotency-Key`. Show the instant `201 Created` receipt (`provisioning`, version `1`).
3. **Show Safe Retry:** Send the exact same `POST` + `Idempotency-Key` again—point out `idempotent_replay: true` and the identical tenant ID.
4. **Show Automatic Completion:** Query `GET /api/v1/tenants/{id}` a second later—show it automatically moved to `active` (version `2`).
5. **Show Conflict Protection:** Send a `PATCH` with `version: 2` (succeeds with `202 Accepted`), then immediately replay `version: 2` again—show the polite `409 tenant_version_conflict` protecting data integrity.
6. **Show Failure & Resilience (Optional):** Restart the worker with `WORKER_FAIL_RATE=1` or `WORKER_OUT_OF_ORDER_RATE=1` to prove the system handles failures cleanly and never regresses state, and show `make test` passing with **92.9% coverage** and **0 security issues**.
