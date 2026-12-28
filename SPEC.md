# InfraLogs — System Specification

**Version:** 1.0  
**Last updated:** 2026-12-21  
**Status:** Living document — update this file when architectural decisions change.

This is the single source of truth for every agent and contributor building InfraLogs. It covers every component — built and planned — with enough detail to implement from scratch. Read SECURITY.md alongside this document; security requirements are cross-referenced by ID throughout.

---

## Table of Contents

1. [Payment Service](#1-payment-service)
2. [User Service](#2-user-service)
3. [Order Service](#3-order-service)
4. [Shared Docker Setup](#4-shared-docker-setup)
5. [Log Shipper](#5-log-shipper)
6. [Redis Streams Layer](#6-redis-streams-layer)
7. [Processor Workers](#7-processor-workers)
8. [Postgres Schema](#8-postgres-schema)
9. [Anomaly Detector](#9-anomaly-detector)
10. [Cross-service Correlator](#10-cross-service-correlator)
11. [Alert Manager](#11-alert-manager)
12. [WebSocket Dashboard](#12-websocket-dashboard)
13. [Structured Log Schema Versioning](#13-structured-log-schema-versioning)
14. [Dead Letter Queue](#14-dead-letter-queue)
15. [LLM Cost Budgeting + Token Rate Limiter](#15-llm-cost-budgeting--token-rate-limiter)
16. [Log Sampling with Adaptive Rate Control](#16-log-sampling-with-adaptive-rate-control)
17. [SLO Tracker + Error Budget Monitoring](#17-slo-tracker--error-budget-monitoring)
18. [Log Retention Policy + Tiered Compaction](#18-log-retention-policy--tiered-compaction)
19. [Stream Replay / Reprocessing from Checkpoint](#19-stream-replay--reprocessing-from-checkpoint)
20. [Health Check Service](#20-health-check-service)
21. [Metrics Exporter (Prometheus)](#21-metrics-exporter-prometheus)
22. [Trace ID Propagation Middleware](#22-trace-id-propagation-middleware)
23. [Admin CLI](#23-admin-cli)
24. [Integration Test Harness](#24-integration-test-harness)

---

## 1. Payment Service

### Purpose

A fake microservice that generates realistic structured log traffic for the pipeline to consume. Simulates a payment processor: accepts a user ID and amount, waits a random 50–500ms (realistic I/O latency), and fails 20% of the time with a 500. The error rate is intentional — it produces the anomaly traffic the downstream intelligence layer will detect and analyze. This service does not talk to any real payment provider.

### Inputs / Outputs

**Input:** `POST /payment/process`

```json
{ "user_id": "u_123", "amount": 49.99 }
```

**Output (success):**

```json
{ "status": "success", "user_id": "u_123", "amount": 49.99 }
```

**Output (error):** HTTP 500, `"Payment processing failed"`

**Log output (stdout, JSON via structlog):**

```json
{
  "event": "payment.request",
  "log_level": "info",
  "service": "payment",
  "user_id": "u_123",
  "amount": 49.99,
  "status": "success",
  "latency_ms": 213.4,
  "timestamp": "2026-12-21T10:00:00.000Z"
}
```

### Implementation Plan

The service is built. The following changes are required before the log shipper is built (see SECURITY.md open vulnerabilities):

1. Add `trace_id` generation and logging — required by L-03 and by the cross-service correlator. Use `uuid4()` per request, attach to `structlog` context via `structlog.contextvars.bind_contextvars(trace_id=str(uuid4()))` at request entry. See Component 22 (Trace ID Propagation Middleware).
2. Add Pydantic field constraints — `user_id: str = Field(..., min_length=1, max_length=64)`, `amount: float = Field(..., gt=0, le=1_000_000)`. Fixes H-01, H-02.
3. Add `GET /health` endpoint returning `{"status": "ok", "service": "payment"}`. Fixes L-01.
4. Set `docs_url=None, redoc_url=None` on the `FastAPI()` constructor for non-dev environments. Fixes M-05.
5. Add structured error codes to HTTP error responses — replace `"Payment processing failed"` with `{"error_code": "PAYMENT_PROCESSING_FAILED", "message": "Payment processing failed"}`. Fixes L-02.

### Data Contracts

```python
# Current (needs upgrade)
class PaymentRequest(BaseModel):
    user_id: str
    amount: float

# Required
from pydantic import BaseModel, Field

class PaymentRequest(BaseModel):
    user_id: str = Field(..., min_length=1, max_length=64)
    amount: float = Field(..., gt=0, le=1_000_000)
```

Log event shape (canonical — all services must match this after trace_id is added):

```json
{
  "event": "payment.request",
  "log_level": "info | error",
  "service": "payment",
  "trace_id": "3f1a9c2b-...",
  "user_id": "u_123",
  "amount": 49.99,
  "status": "success | error",
  "latency_ms": 213.4,
  "timestamp": 1734775200.0
}
```

### Security Requirements

- **C-02 (CRITICAL):** `user_id` is logged in plaintext on every request. Before the log shipper is built, replace direct logging of `user_id` with an anonymized form: `user_id_hash=hashlib.sha256(request.user_id.encode()).hexdigest()[:12]`. Do not log the raw `user_id` value.
- **H-01, H-02 (HIGH):** Add `Field(...)` constraints as described above. Negative amounts and unbounded strings are accepted today.
- **L-01 (LOW):** Add `/health` endpoint.
- **L-03 (LOW):** Add `trace_id` before shipper is built — it cannot be retrofitted into historical logs.

### System Design Concept

None specific to this component. The payment service is infrastructure for teaching purposes — the concepts start at the shipper.

### Edge Cases & Failure Modes

1. **Zero or negative amount:** Currently accepted. Pydantic `gt=0` constraint will reject it at the boundary. Return 422 with field validation detail — do not 500.
2. **Extremely large amount:** `le=1_000_000` cap prevents both DoS via oversized floats and accidental test data contaminating production-like statistics.
3. **Malformed JSON body:** FastAPI + Pydantic rejects it with a 422 automatically. Structlog does not emit a log line in this case — the shipper must handle gaps in log sequence gracefully.
4. **Duplicate `user_id` per request burst:** No dedup at this layer. The processor worker handles idempotency downstream. The payment service fires-and-forgets each request independently.
5. **Container stdout buffer full:** If the log shipper falls behind, Docker buffers stdout up to its configured limit. The service should not block on logging — structlog's `PrintLoggerFactory` writes to stdout synchronously but does not block the event loop for small payloads.

### Dependencies

None. This is the entry point of the pipeline.

### Testing Strategy

- **Manual smoke test:** `curl -X POST http://localhost:8001/payment/process -H "Content-Type: application/json" -d '{"user_id": "u_1", "amount": 49.99}'`
- **Error rate verification:** Send 100 requests, count 500 responses. Expect ~20 ± statistical variance.
- **Constraint validation:** Send `{"user_id": "", "amount": -1}` — expect 422, not 500.
- **Log shape verification:** `docker logs infralogs-payment-1 | python3 -c "import sys,json; [json.loads(l) for l in sys.stdin]"` — all lines must parse as valid JSON.

---

## 2. User Service

### Purpose

Fake user management service that generates registration and login traffic. Logs user identity fields (`name`, `email`) in plaintext today — this is the primary PII leakage vector in the current codebase and must be fixed before the log shipper is built. Two endpoints give the downstream correlator two distinct event types from the same service to link together.

### Inputs / Outputs

**Input:** `POST /user/register`

```json
{ "name": "Alice", "email": "alice@example.com", "password": "secret123" }
```

**Input:** `POST /user/login`

```json
{ "email": "alice@example.com", "password": "secret123" }
```

**Output (register, success):**

```json
{ "id": "uuid4", "name": "Alice", "email": "alice@example.com" }
```

**Output (login, success):**

```json
{ "id": "uuid4", "email": "alice@example.com" }
```

**Log output (after PII fix, stdout):**

```json
{
  "event": "user.request",
  "log_level": "info",
  "service": "user",
  "trace_id": "3f1a9c2b-...",
  "name_hash": "a3f12b9c1d4e",
  "email_hash": "7c2d9f4a1b3e",
  "status": "success",
  "latency_ms": 187.3
}
```

### Implementation Plan

1. Fix C-01: Add `password: str = Field(..., min_length=8, max_length=128)` to `CreateUser`. Hash the password on receipt: `import bcrypt; bcrypt.hashpw(request.password.encode(), bcrypt.gensalt())`. Do not log the hash or the plaintext.
2. Fix C-02: Replace `name=request.name, email=request.email` in all log calls with `name_hash=anonymize(request.name), email_hash=anonymize(request.email)` where `anonymize` is `hashlib.sha256(v.encode()).hexdigest()[:12]`.
3. Add field constraints: `name: str = Field(..., min_length=1, max_length=128)`, `email: str = Field(..., min_length=5, max_length=254)`. Fixes H-02.
4. Add `trace_id` injection via middleware (see Component 22). Fixes L-03.
5. Add `GET /health` endpoint. Fixes L-01.
6. Add structured error codes. Fixes L-02.
7. Add `bcrypt` to `pyproject.toml` dependencies.

### Data Contracts

```python
from pydantic import BaseModel, Field

class CreateUser(BaseModel):
    name: str = Field(..., min_length=1, max_length=128)
    email: str = Field(..., min_length=5, max_length=254)
    password: str = Field(..., min_length=8, max_length=128)

class LoginUser(BaseModel):
    email: str = Field(..., min_length=5, max_length=254)
    password: str = Field(..., min_length=8, max_length=128)
```

### Security Requirements

- **C-01 (CRITICAL):** Passwords accepted with no hashing, no length validation. Must be fixed before any further build steps.
- **C-02 (CRITICAL):** `email` and `name` logged in plaintext. Must be fixed before the log shipper is built — the shipper will relay whatever is in stdout to Redis. If plaintext PII enters Redis, it propagates to Postgres, the LLM payload, and the dashboard.
- **H-01, H-02 (HIGH):** Unbounded strings and no numeric constraints.
- **L-01, L-03:** Health endpoint and trace_id required.

### System Design Concept

None specific. Fixing C-02 here demonstrates the principle of **anonymize at source, not at sink** — it is always cheaper and safer to anonymize before data enters the pipeline than to scrub it at every downstream step.

### Edge Cases & Failure Modes

1. **Password submitted that is exactly 8 chars:** Valid. Confirm `min_length=8` is inclusive (Pydantic `min_length` is inclusive by default).
2. **Email with Unicode characters:** `max_length=254` handles most cases; consider whether to enforce RFC 5321 format with a regex validator. For now, length bounds are the floor.
3. **Duplicate registration (same email):** No persistence layer yet — the service returns success every time. This is fine for the demo; note it in comments so future contributors don't add real user storage without thinking through the dedup logic.
4. **Login with correct email, wrong password:** Currently always passes or fails at random (no real auth). After bcrypt is added, the service still randomly 500s — do not add real password verification logic to the demo service, it's out of scope and would complicate the random error rate.
5. **`name` field containing log injection characters:** structlog's JSON renderer escapes newlines and quotes, making naive log injection ineffective. The field constraint `max_length=128` limits blast radius.

### Dependencies

- `bcrypt` added to `pyproject.toml` before C-01 fix is deployed.
- Trace ID middleware (Component 22) must be built before the shipper reads from this service's logs.

### Testing Strategy

- Verify C-01 fix: submit `{"name":"a","email":"b@c.com","password":"short"}` — expect 422.
- Verify C-02 fix: `docker logs infralogs-user-1 | grep alice` — must return nothing after the fix.
- Verify password not logged: submit a registration, search all log output for the submitted password string.
- Health check: `curl http://localhost:8002/health` returns 200.

---

## 3. Order Service

### Purpose

Fake order management service with two endpoints: create an order and retrieve one by ID. Introduces a GET endpoint (read path) alongside the POST (write path), giving the shipper two log shapes from the same service to handle. No actual order persistence — `GET /order/{order_id}` randomly fails at the same 20% rate as other endpoints, which is intentional for generating error traffic on read paths.

### Inputs / Outputs

**Input:** `POST /order/create`

```json
{ "user_id": "u_1", "item": "widget", "quantity": 2, "price": 9.99 }
```

**Input:** `GET /order/{order_id}`

Path parameter only.

**Output (create, success):**

```json
{ "order_id": "uuid4", "item": "widget", "quantity": 2, "price": 9.99 }
```

**Output (get, success):**

```json
{ "order_id": "some-uuid" }
```

### Implementation Plan

1. Add field constraints to `CreateOrder`: `user_id: str = Field(..., min_length=1, max_length=64)`, `item: str = Field(..., min_length=1, max_length=256)`, `quantity: int = Field(..., gt=0, le=10_000)`, `price: float = Field(..., gt=0, le=1_000_000)`. Fixes H-01, H-02.
2. Add `trace_id` injection via middleware (Component 22). Fixes L-03.
3. Add `GET /health`. Fixes L-01.
4. Add structured error codes. Fixes L-02.
5. Anonymize `user_id` before logging: `user_id_hash=anonymize(request.user_id)`.

### Data Contracts

```python
from pydantic import BaseModel, Field

class CreateOrder(BaseModel):
    user_id: str = Field(..., min_length=1, max_length=64)
    item: str = Field(..., min_length=1, max_length=256)
    quantity: int = Field(..., gt=0, le=10_000)
    price: float = Field(..., gt=0, le=1_000_000)
```

### Security Requirements

- **H-01, H-02 (HIGH):** Negative quantity and price are accepted today. `gt=0` on both.
- **L-01, L-03:** Health endpoint and trace_id.
- `order_id` in the GET path is a path parameter — validate it is a valid UUID before passing to any downstream call: `uuid.UUID(order_id)` raises `ValueError` on malformed input; catch and return 400.

### System Design Concept

None specific to this component.

### Edge Cases & Failure Modes

1. **Malformed `order_id` in GET path:** `GET /order/../../../../etc/passwd` — path traversal attempt. FastAPI path parameters are URL-decoded strings; validate as UUID before use.
2. **Zero quantity:** `gt=0` rejects. Without this, a zero-quantity order produces a valid log event with `price * quantity = 0`, which skews aggregate statistics silently.
3. **`item` field with SQL injection payload:** Structlog JSON-encodes the string; the downstream parameterized queries prevent injection regardless. The `max_length=256` limit prevents log bloat.
4. **Very high price:** `le=1_000_000` cap prevents test data with unrealistic values from corrupting SLO statistics.

### Dependencies

None beyond the base stack.

### Testing Strategy

- Constraint validation: `POST /order/create` with `{"user_id":"u","item":"x","quantity":-1,"price":9.99}` — expect 422.
- GET path: `GET /order/not-a-uuid` — expect 400 after validation is added.
- Log shape: `docker logs infralogs-order-1 2>&1 | python3 -c "import sys,json; [print(json.loads(l)) for l in sys.stdin]"`

---

## 4. Shared Docker Setup

### Purpose

A single `Dockerfile` at the repo root serves all three services, selected at build time via `ARG SERVICE`. This eliminates per-service Dockerfiles and ensures the dependency environment is identical across all services. The `.venv` anonymous volume in `docker-compose.yml` prevents the host-mounted bind from clobbering the container's installed packages.

### Inputs / Outputs

**Build input:** `--build-arg SERVICE=payment|user|order`

**Runtime:** Container listens on port 8000 internally, mapped to 8001/8002/8003 on the host.

### Implementation Plan

The setup is working. The following changes are required (all from SECURITY.md):

1. Fix C-03: Change bind mount from `- .:/app` to `- ./services:/app/services:ro` in `docker-compose.yml`. Read-only mount prevents container writes from landing on the host filesystem.
2. Fix H-03: Add non-root user to `Dockerfile`:
   ```dockerfile
   RUN addgroup --system app && adduser --system --ingroup app app
   USER app
   ```
3. Fix H-04: Add resource limits to each service in `docker-compose.yml`:
   ```yaml
   deploy:
     resources:
       limits:
         memory: 256M
         cpus: "0.5"
   ```
4. Fix M-01: Change port bindings from `"8001:8000"` to `"127.0.0.1:8001:8000"` for local dev. On a VPS, services must not be directly internet-accessible.
5. Fix M-03: Define explicit Docker networks before Redis and Postgres are added. At minimum: a `backend` network for service-to-service communication and an `ingress` network for external-facing ports.
6. Fix L-04: Add `.claude/` to `.gitignore`.
7. Fix C-04: Delete `a.py` from the working directory, add to `.gitignore`.
8. Add `healthcheck` directives to each service in `docker-compose.yml` once `/health` endpoints exist:
   ```yaml
   healthcheck:
     test: ["CMD", "curl", "-f", "http://localhost:8000/health"]
     interval: 30s
     timeout: 5s
     retries: 3
     start_period: 10s
   ```

### Data Contracts

`docker-compose.yml` service definition after fixes:

```yaml
services:
  payment:
    build:
      context: .
      args:
        SERVICE: payment
    ports:
      - "127.0.0.1:8001:8000"
    volumes:
      - ./services:/app/services:ro
      - /app/.venv
    networks:
      - backend
      - ingress
    deploy:
      resources:
        limits:
          memory: 256M
          cpus: "0.5"
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:8000/health"]
      interval: 30s
      timeout: 5s
      retries: 3
      start_period: 10s
```

`Dockerfile` after H-03 fix:

```dockerfile
FROM python:3.12-slim

ARG SERVICE
ENV SERVICE=${SERVICE}

WORKDIR /app

COPY pyproject.toml uv.lock ./

RUN pip install --no-cache-dir uv && uv sync --frozen --no-dev

RUN addgroup --system app && adduser --system --ingroup app app

COPY services/ ./services/

USER app

CMD uv run uvicorn services.${SERVICE}.main:app --host 0.0.0.0 --port 8000
```

Note: `COPY services/` must happen before `USER app` if the files are owned by root; alternatively `COPY --chown=app:app services/ ./services/`.

### Security Requirements

- **C-03 (CRITICAL):** Bind mount exposes entire project root to containers. Fix before adding Redis/Postgres containers.
- **H-03 (HIGH):** Root container. Fix immediately.
- **H-04 (HIGH):** No resource limits. Fix before any public deployment.
- **M-01 (MEDIUM):** Port binding. Fix before VPS deployment.
- **M-03 (MEDIUM):** Network segmentation. Fix when Redis is added.
- **H-06 (HIGH):** `pyproject.toml` has open-ended `>=` version bounds. The `uv.lock` file pins exact versions when `--frozen` is used in the Dockerfile, which mitigates this. Ensure `uv.lock` is committed and CI uses `--frozen`.

### System Design Concept

**Health checks — liveness vs. readiness probes.**

A liveness probe answers: "Is this process alive?" If it fails, the orchestrator restarts the container. A readiness probe answers: "Is this process ready to serve traffic?" If it fails, the orchestrator removes it from the load balancer pool but does not restart it.

For a demo with no dependency chain, `GET /health` returning `{"status": "ok"}` serves both roles. When Postgres and Redis are added, the readiness probe must check that the DB connection pool is established — a container that started but cannot reach its database should not receive traffic even if the process is alive.

```python
# Liveness: process is alive
GET /health -> {"status": "ok"}

# Readiness (future): dependencies reachable
GET /ready -> {"status": "ok", "postgres": "connected", "redis": "connected"}
```

Docker Compose `healthcheck` maps to liveness. Kubernetes has explicit `livenessProbe` and `readinessProbe` fields. For this stack, one `/health` endpoint is the floor; `/ready` becomes important when processor workers are added.

### Edge Cases & Failure Modes

1. **`ARG SERVICE` not provided at build time:** The `CMD` becomes `uv run uvicorn services..main:app` — the double-dot causes a module resolution failure at startup. Add `RUN test -n "$SERVICE"` as a build-time guard.
2. **`uv.lock` out of sync with `pyproject.toml`:** `uv sync --frozen` will fail the build. This is the correct behavior — it surfaces the inconsistency at build time rather than at runtime.
3. **Anonymous `.venv` volume conflict after dependency update:** If you update `pyproject.toml` and rebuild, the anonymous volume retains the old `.venv`. Run `docker compose down -v` before rebuilding after dependency changes.
4. **Non-root user cannot bind to port 8000:** Port 8000 is not a privileged port (< 1024), so a non-root user can bind to it. This is not an issue.
5. **Resource limits cause OOM kill during load test:** 256M is generous for a structlog FastAPI app. If the limit is hit, Docker kills the container. The `healthcheck` will catch the failure. Tune limits based on observed steady-state usage; `docker stats` is the right tool.

### Dependencies

None. This is the base layer.

### Testing Strategy

- After C-03 fix: `docker compose up --build` — all three services start. Verify `docker exec infralogs-payment-1 whoami` returns `app`, not `root`.
- After H-04 fix: `docker stats` — verify memory usage stays under limits.
- After M-01 fix: from a separate machine, attempt `curl http://<host-ip>:8001/payment/process` — connection refused.
- Build-time guard: `docker build --build-arg SERVICE= .` should fail.

---

## 5. Log Shipper

### Purpose

Reads stdout from running Docker containers, parses each JSON log line, applies PII scrubbing and schema validation, and writes valid entries to the `infralogs:raw` Redis Stream. This is the pipeline's ingestion boundary — it is the last point where data can be sanitized before it enters the durable queue. Everything that enters `infralogs:raw` is assumed clean by all downstream components.

The shipper runs as a separate container. It connects to the Docker daemon via the Docker SDK, subscribes to log streams from the three service containers, and processes lines in real time. It does not poll — it uses the `follow=True` streaming mode.

### Inputs / Outputs

**Input:** Docker container stdout (JSON lines from structlog)

**Output:** Redis Stream `infralogs:raw`, each entry:

```
XADD infralogs:raw MAXLEN ~ 100000 * \
  service payment \
  trace_id 3f1a9c2b-... \
  event payment.request \
  level info \
  status success \
  latency_ms 213.4 \
  timestamp 1734775200.0 \
  schema_version 1 \
  shipper_id shipper-01 \
  original_line <base64-encoded original JSON>
```

**Dead-letter output:** `infralogs:dlq` — entries that fail PII scrubbing, schema validation, or JSON parsing.

### Implementation Plan

1. Create `shipper/` directory. Add `shipper/main.py`, `shipper/scrubber.py`, `shipper/schema.py`.
2. Add `docker` (docker-py SDK) and `redis` (redis-py) to `pyproject.toml` dependencies.
3. Implement `LogEvent` Pydantic model in `shared/log_schema.py` (also consumed by processor workers):
   ```python
   class LogEvent(BaseModel):
       service: str = Field(..., pattern=r'^[a-z][a-z0-9_-]{0,31}$')
       event: str = Field(..., min_length=1, max_length=128)
       level: str = Field(..., pattern=r'^(info|warning|error|critical|debug)$')
       timestamp: float = Field(..., gt=0)
       schema_version: int = Field(..., ge=1, le=100)
       trace_id: str = Field(..., min_length=36, max_length=36)
       status: str | None = Field(None, max_length=32)
       latency_ms: float | None = Field(None, ge=0)
       payload: dict[str, Any] = Field(default_factory=dict)
   ```
4. Implement `scrubber.py` — apply REDACT_PATTERNS regex substitution on all string values in the log dict (recursive over nested values). Replace matched values with `[REDACTED]`. Do this before schema validation so the validated model never contains PII.
5. Implement `schema.py` — after scrubbing, validate against `LogEvent`. Drop unknown fields (Pydantic `model_config = ConfigDict(extra='ignore')`). On validation failure, route to DLQ.
6. Implement `main.py`:
   - Connect to Docker daemon via `docker.from_env()`.
   - For each target container name (from env var `SHIPPER_TARGETS=payment,user,order`), start a thread that calls `container.logs(stream=True, follow=True, since=last_checkpoint)`.
   - Parse each line: `json.loads(line.decode().strip())`.
   - Run scrubber, then schema validator.
   - On success: `redis_client.xadd("infralogs:raw", fields, maxlen=100_000, approximate=True)`.
   - On failure: write to DLQ with `error`, `failed_at`, `worker_id=shipper_id`, `attempt=1`.
7. Add per-container rate limiting: track lines-per-second per container in a local `collections.deque` with a 1-second window. If > 1000 lines/sec, drop with a warning log. Configurable via `SHIPPER_MAX_LPS` env var.
8. Add checkpoint persistence: on clean shutdown (SIGTERM), write `{"container": name, "log_offset": last_timestamp}` to a Redis key `infralogs:shipper:checkpoint:<container_name>`. On startup, read this key and pass `since=checkpoint_timestamp` to `container.logs()`.
9. Add `GET /health` to a lightweight FastAPI app in the same process (runs in a background thread or second uvicorn instance on port 8010). Returns `{"status": "ok", "targets": [...], "redis_connected": true}`.
10. Add the shipper service to `docker-compose.yml` with access to the Docker socket: `volumes: ["/var/run/docker.sock:/var/run/docker.sock:ro"]`. Mount as read-only.

### Data Contracts

PII scrubber patterns (defined in `shipper/scrubber.py`):

```python
import re

REDACT_PATTERNS: dict[str, re.Pattern] = {
    "password":    re.compile(r'.+'),
    "card_number": re.compile(r'\b\d{16}\b'),
    "cvv":         re.compile(r'\b\d{3,4}\b'),
    "jwt":         re.compile(r'eyJ[A-Za-z0-9._-]+'),
    "email":       re.compile(r'[^@\s]+@[^@\s]+\.[^@\s]+'),
    "ssn":         re.compile(r'\b\d{3}-\d{2}-\d{4}\b'),
    "api_key":     re.compile(r'[A-Za-z0-9]{32,}'),
}

def scrub(value: str, field_name: str) -> str:
    if field_name in REDACT_PATTERNS:
        return REDACT_PATTERNS[field_name].sub('[REDACTED]', value)
    # Also scan value regardless of field name for JWT and card patterns
    for pattern in (REDACT_PATTERNS["jwt"], REDACT_PATTERNS["card_number"]):
        value = pattern.sub('[REDACTED]', value)
    return value

def scrub_dict(d: dict) -> dict:
    result = {}
    for k, v in d.items():
        if isinstance(v, str):
            result[k] = scrub(v, k)
        elif isinstance(v, dict):
            result[k] = scrub_dict(v)
        else:
            result[k] = v
    return result
```

Redis Stream schema (`infralogs:raw` entry fields — all string-encoded per Redis Streams spec):

| Field            | Type        | Description                             |
| ---------------- | ----------- | --------------------------------------- |
| `service`        | str         | `payment`, `user`, `order`              |
| `event`          | str         | `payment.request`, `user.request`, etc. |
| `level`          | str         | `info`, `error`, `warning`              |
| `trace_id`       | str         | UUID4                                   |
| `status`         | str         | `success`, `error`, or empty            |
| `latency_ms`     | str (float) | Milliseconds as float string            |
| `timestamp`      | str (float) | Unix epoch float                        |
| `schema_version` | str (int)   | `1`                                     |
| `shipper_id`     | str         | Shipper instance hostname               |
| `original_line`  | str         | Base64-encoded raw JSON for DLQ replay  |

### Security Requirements

- **PII scrubber runs before any Redis write.** The user service currently logs `email` and `name` in plaintext — if C-02 is not fixed before the shipper is deployed, the scrubber is the last line of defense. It must be on by default, not opt-in.
- Rate-limit per container to prevent log-bomb DoS (see step 7 above). A compromised service writing 100k log lines/sec can OOM the shipper.
- Treat container stdout as untrusted input. `json.loads()` on a line that contains `\n` characters embedded in a string value will misbehave if the Docker SDK yields partial lines — handle `JSONDecodeError` explicitly and route to DLQ.
- Docker socket mount must be read-only (`:ro`). The shipper only needs to read logs, never to create/stop/modify containers.
- Redis `MAXLEN ~ 100000` prevents unbounded stream growth. The `~` (approximate) trim is acceptable; it avoids a Redis O(N) trim on every write.
- `ANTHROPIC_API_KEY`, `REDIS_PASSWORD` must come from env vars, not `docker-compose.yml` hardcoded values.

### System Design Concept

**Redis Streams — the basics (full depth in Component 6).**

Before the stream is explained, understand why it's used here rather than a simpler option:

- A `redis.lpush` / `rpop` queue loses messages if the consumer crashes before `rpop` completes. No acknowledgement model.
- A Pub/Sub channel is fire-and-forget. If the processor is down when a log line arrives, it's gone.
- A Redis Stream is an append-only log. Each entry has a monotonically increasing ID (`<millisecond_timestamp>-<sequence>`). Consumers can read from any offset. If a consumer crashes mid-processing, the message is not lost — it stays in a "pending" state until acknowledged or redelivered. Full consumer group semantics are explained in Component 6.

The shipper uses `XADD` — append a new entry to the stream. It does not need to know about consumers.

### Edge Cases & Failure Modes

1. **Container restarts mid-stream:** The shipper's `container.logs(follow=True)` call raises `docker.errors.NotFound` when the container stops. Catch this, wait with exponential backoff (1s, 2s, 4s, max 30s), retry. When the container comes back, resume from the checkpoint timestamp rather than from the beginning (avoid re-shipping logs already in the stream).
2. **Redis connection drops:** `redis.exceptions.ConnectionError` on `xadd`. Use `redis-py`'s retry-on-error config: `Redis(retry_on_error=[ConnectionError, TimeoutError], retry=Retry(ExponentialBackoff(), 3))`. If Redis is unreachable after retries, buffer up to N lines in memory and emit a warning. Do not silently drop.
3. **Non-JSON log line:** A startup message like `INFO: Uvicorn running on...` from uvicorn itself is not JSON. Catch `json.JSONDecodeError`, log the raw line to a local file (not to Redis — it's not structured), and continue. Do not crash the shipper.
4. **Line longer than N bytes:** A log line with a 10MB payload is a likely injection attempt or a runaway debug print. Reject lines > 64KB, write to DLQ with `error="line_too_large"`.
5. **Clock skew between container and shipper:** The `timestamp` field comes from the service process. If that container's clock drifts, timestamps in the stream are unreliable. The shipper should augment each entry with `shipper_ingested_at=time.time()` as a secondary timestamp for ordering fallback.
6. **Multiple shipper instances started accidentally:** Both shippers will read the same container logs and write duplicate entries to `infralogs:raw`. The processor worker's idempotency key (Component 7) handles dedup downstream. Document that only one shipper instance should run per Docker host.

### Dependencies

- Redis running and accessible (Component 6).
- `docker` and `redis` packages added to `pyproject.toml`.
- `shared/log_schema.py` with `LogEvent` model created before this component.
- C-02 (email/name plaintext logging in user service) fixed, or scrubber deployed as the safety net.
- Trace ID middleware (Component 22) deployed on all services — without `trace_id` in logs, the correlator cannot function.

### Testing Strategy

- **Unit test scrubber:** `scrub_dict({"email": "alice@example.com"})` returns `{"email": "[REDACTED]"}`.
- **Unit test schema validator:** Feed a dict missing `trace_id` — expect a `ValidationError` routed to DLQ, not a crash.
- **Integration test:** Start all three services + Redis. Start the shipper. Send 10 requests to each service. `redis-cli XLEN infralogs:raw` should return ~30 (some may be errors with different shapes).
- **Non-JSON line test:** Inject `echo "not json" | docker exec -i infralogs-payment-1 sh` and verify the shipper does not crash and the line is not in `infralogs:raw`.
- **Rate limit test:** Write a script that calls the payment service endpoint 2000 times in 1 second. Verify shipper drops excess and logs `rate_limit_exceeded` without crashing.
- **Restart recovery test:** `docker restart infralogs-payment-1` while shipper is running. Verify shipper reconnects and resumes within 30 seconds.

---

## 6. Redis Streams Layer

### Purpose

`infralogs:raw` is the central durable queue between the log shipper and processor workers. It provides ordered, persistent, at-least-once delivery with consumer group semantics. Redis is not just a cache here — it is the message broker. The stream outlives any individual consumer crash; messages stay in the pending-entries list until explicitly acknowledged.

This component covers the Redis configuration, stream topology, and consumer group setup. The actual read/write logic is split between the shipper (writes) and processor workers (reads).

### Inputs / Outputs

**Streams:**

| Stream key         | Producer                   | Consumer                 | Purpose                |
| ------------------ | -------------------------- | ------------------------ | ---------------------- |
| `infralogs:raw`    | Log Shipper                | Processor Workers        | Main pipeline queue    |
| `infralogs:dlq`    | Processor Workers, Shipper | Admin CLI, Replay Worker | Dead-letter queue      |
| `infralogs:alerts` | Alert Manager              | WebSocket Dashboard      | Real-time alert fanout |

### Implementation Plan

1. Add Redis to `docker-compose.yml`:
   ```yaml
   redis:
     image: redis:7.2-alpine
     command: >
       redis-server
       --requirepass ${REDIS_PASSWORD}
       --maxmemory 512mb
       --maxmemory-policy allkeys-lru
       --save ""
     ports:
       - "127.0.0.1:6379:6379"
     networks:
       - backend
     deploy:
       resources:
         limits:
           memory: 512M
           cpus: "0.5"
     healthcheck:
       test: ["CMD", "redis-cli", "-a", "${REDIS_PASSWORD}", "ping"]
       interval: 10s
       timeout: 3s
       retries: 5
   ```
2. Create the consumer group at application startup (processor worker's `startup_event`):
   ```python
   # Creates the stream and group if they don't exist
   # MKSTREAM creates the stream on first XGROUP CREATE call
   redis_client.xgroup_create(
       name="infralogs:raw",
       groupname="processors",
       id="0",          # start from beginning
       mkstream=True
   )
   ```
   Use `try/except ResponseError` to handle the case where the group already exists (idempotent startup).
3. Set stream `MAXLEN` enforced at write time (shipper uses `MAXLEN ~ 100000`). Do not rely on Redis `maxmemory` alone — that evicts keys, not individual stream entries.
4. Configure ACL rules so the shipper has only `XADD` permission and the processor has `XREADGROUP`, `XACK`, `XPENDING` permissions. Neither has `FLUSHALL`, `CONFIG SET`, or `DEBUG` access.
5. Create DLQ stream: processor worker calls `redis_client.xadd("infralogs:dlq", ...)` on failure. DLQ has its own `MAXLEN ~ 10000`.
6. Add `REDIS_URL` and `REDIS_PASSWORD` to `.env.example`. Document that these must be set before starting any component that touches Redis.

### Data Contracts

Consumer group read (processor worker issues this):

```python
# Read up to 10 messages not yet delivered to this consumer
messages = redis_client.xreadgroup(
    groupname="processors",
    consumername=f"worker-{socket.gethostname()}",
    streams={"infralogs:raw": ">"},  # ">" means: give me new, undelivered messages
    count=10,
    block=5000,  # block for 5 seconds if empty, then return []
)
# messages shape: [("infralogs:raw", [("1734775200000-0", {field: value, ...}), ...])]
```

Acknowledgement:

```python
redis_client.xack("infralogs:raw", "processors", message_id)
```

Pending entry inspection (for redelivery logic):

```python
pending = redis_client.xpending_range(
    name="infralogs:raw",
    groupname="processors",
    min="-",
    max="+",
    count=100,
    consumername=f"worker-{socket.gethostname()}"
)
# Returns entries idle > 30 seconds — redeliver these
```

### Security Requirements

- Redis must require authentication (`--requirepass`). Default Redis ships with no password — any process on the same host or Docker network can read and write streams without authentication.
- Consumer group names must not be predictable or externally controllable. Hardcode `"processors"` — do not construct group names from request input.
- ACL rules prevent the shipper from reading stream data (it only writes) and prevent workers from accidentally modifying stream metadata with admin commands.
- `REDIS_PASSWORD` must come from env var, never hardcoded in `docker-compose.yml` or source code.
- `--save ""` disables RDB snapshotting. For this workload (logs, not critical state), persistence is not needed and saving adds write pressure. If you need durability across Redis restarts, enable AOF instead: `--appendonly yes`.

### System Design Concept

**Redis Streams + Consumer Groups — in depth.**

A Redis Stream is an append-only log. `XADD` appends an entry with an auto-generated ID in the form `<milliseconds>-<sequence>`. IDs are monotonically increasing, so the stream is implicitly ordered by wall-clock time.

A Consumer Group is a named cursor over that stream. When you create a group at ID `0`, it starts reading from the beginning. When you call `XREADGROUP` with `>`, Redis advances the cursor and delivers messages that haven't been assigned to any consumer in that group yet. Each delivered message moves into the group's **Pending Entries List (PEL)** — it stays there until `XACK` removes it.

This gives you:

- **At-least-once delivery:** If worker-1 crashes after reading a message but before `XACK`, the message stays in the PEL. A redelivery loop (checking `XPENDING_RANGE` for entries idle > N seconds) can claim and reprocess it.
- **Parallel consumers:** Worker-1 and worker-2 both call `XREADGROUP`. Redis distributes messages between them — each message goes to exactly one consumer per group. Scale out by adding consumers; no coordination needed.
- **Backpressure:** If workers process slower than the shipper writes, the stream grows. The PEL depth is a direct measure of consumer lag. When PEL depth crosses a threshold, spawn additional workers (auto-scaling, Component 7).
- **Independent consumer groups:** Create a second group `"alert-fanout"` on the same stream, and those consumers get their own independent copy of every message — without the shipper needing to know they exist.

The difference between Redis Streams and Redis Pub/Sub: Pub/Sub is fire-and-forget with no persistence. If no subscriber is listening when a message is published, it's gone. Streams persist messages up to `MAXLEN`, regardless of whether consumers exist.

### Edge Cases & Failure Modes

1. **Consumer crash before XACK:** The entry stays in PEL. A background goroutine in each worker calls `XPENDING_RANGE` every 60 seconds and claims entries idle > 30 seconds. This is the standard redelivery pattern. The entry must be idempotent — the processor may process the same stream ID twice.
2. **Stream grows beyond MAXLEN:** The approximate trim (`~`) may leave the stream slightly over `MAXLEN`. This is acceptable. If the stream consistently exceeds the limit, the processor is falling behind — this is a scaling signal, not a Redis config issue.
3. **Redis OOM kill:** With `maxmemory 512mb` and `allkeys-lru`, Redis will evict keys under memory pressure. `allkeys-lru` evicts the least-recently-used key — it may evict stream entries before `MAXLEN` is reached if other keys compete for memory. Separate Redis instances for the stream and for caching (semantic cache, rate limiter counters) to avoid this conflict.
4. **Consumer group created with wrong starting ID:** If the group is created with `id="$"` (current tail), it will miss all messages already in the stream. Use `id="0"` on first creation to process backlog. The `try/except` on group creation handles the already-exists case.
5. **Clock rollback on the host:** Redis Stream IDs include the wall-clock millisecond. If the host clock moves backward, `XADD` rejects the write (`ERR The ID specified in XADD is equal or smaller`). This is a safety feature. Use `XADD infralogs:raw * ...` (auto-generate ID) to let Redis handle sequencing — do not construct IDs manually.

### Dependencies

- Docker + Docker Compose for the Redis container.
- `REDIS_PASSWORD` env var set.
- `redis-py >= 5.0` in `pyproject.toml` (v5 supports the full Streams API including `xautoclaim`).

### Testing Strategy

- `redis-cli -a $REDIS_PASSWORD XLEN infralogs:raw` after sending 10 requests — expect ~10 entries.
- `redis-cli -a $REDIS_PASSWORD XINFO GROUPS infralogs:raw` — verify consumer group `processors` exists.
- Crash recovery test: start a worker, let it read 5 messages without ACKing, kill it. Restart worker. Verify it claims and reprocesses the 5 pending entries.
- `redis-cli -a $REDIS_PASSWORD XPENDING infralogs:raw processors - + 100` — after a clean run, this should return 0 pending entries.

---

## 7. Processor Workers

### Purpose

Processor workers consume log entries from `infralogs:raw`, validate the schema, enrich each entry (normalize timestamps, attach derived fields), and write to Postgres. They form the fan-out point of the pipeline: a single stream entry produces one row in `logs`, potentially a row in `anomaly_candidates`, and triggers downstream anomaly detection if the entry is an error.

The worker pool is designed for horizontal scaling — multiple instances run in parallel, each claiming a unique slice of stream entries via the consumer group. Auto-scaling logic monitors PEL depth and spawns additional worker processes when the queue is growing faster than it's being consumed.

### Inputs / Outputs

**Input:** Redis Stream `infralogs:raw` via `XREADGROUP`

**Output:**

- Postgres `logs` table (one row per log entry)
- Postgres `anomaly_candidates` table (error entries only)
- Redis Stream `infralogs:dlq` (entries that fail after `MAX_RETRIES`)

### Implementation Plan

1. Create `processor/` directory. Add `processor/worker.py`, `processor/enricher.py`, `processor/db.py`, `processor/autoscaler.py`.
2. Add `asyncpg` and `python-dotenv` to `pyproject.toml`.
3. Implement `db.py` — connection pool management. Use `asyncpg.create_pool()` with `min_size=2, max_size=10`. Expose `get_pool()` and `close_pool()`. All queries use `$1`, `$2`... parameterized placeholders — never string interpolation.
4. Implement `enricher.py`:
   - `normalize_timestamp(ts: float) -> datetime`: convert Unix float to UTC datetime.
   - `compute_idempotency_key(stream_id: str, service: str) -> str`: `hashlib.sha256(f"{stream_id}:{service}".encode()).hexdigest()`. This is stable — reprocessing the same stream entry produces the same key.
   - `is_error(entry: LogEvent) -> bool`: `entry.level in ("error", "critical")`.
5. Implement `worker.py` main loop:
   ```python
   while True:
       messages = redis_client.xreadgroup(
           groupname="processors",
           consumername=worker_id,
           streams={"infralogs:raw": ">"},
           count=BATCH_SIZE,   # default 10
           block=5000,
       )
       for stream_id, fields in messages["infralogs:raw"]:
           await process_one(stream_id, fields)
   ```
6. Implement `process_one(stream_id, fields)`:
   - Validate `fields` against `LogEvent` (Pydantic). On `ValidationError`: increment attempt counter in Redis (`HINCRBY infralogs:attempts:{stream_id} count 1`). If attempts >= `MAX_RETRIES` (default 3): write to DLQ, `XACK` the stream entry, continue. If attempts < MAX_RETRIES: do NOT `XACK` — let the PEL redelivery handle it.
   - Run enricher: normalize timestamp, compute idempotency key.
   - Write to Postgres with `ON CONFLICT (idempotency_key) DO NOTHING` — idempotent insert.
   - `XACK` the stream entry.
7. Implement PEL redelivery loop in a background task: every 60 seconds, call `XPENDING_RANGE` for entries idle > 30 seconds. For each, call `XAUTOCLAIM` to reassign to this worker and retry.
8. Implement `autoscaler.py`:
   - Every 30 seconds: `XPENDING infralogs:raw processors - + 1` returns total pending count.
   - If pending > `SCALE_UP_THRESHOLD` (default 500): spawn an additional worker subprocess via `subprocess.Popen`.
   - If pending < `SCALE_DOWN_THRESHOLD` (default 50) and worker count > 1: send SIGTERM to the most recently spawned worker.
   - Maximum workers capped at `MAX_WORKERS` (default 4, configurable via env).
9. Add processor service to `docker-compose.yml`. Scale with `--scale processor=N` or via autoscaler.

### Data Contracts

```python
# processor/enricher.py
from datetime import datetime, timezone
import hashlib

def normalize_timestamp(ts: float) -> datetime:
    return datetime.fromtimestamp(ts, tz=timezone.utc)

def compute_idempotency_key(stream_id: str, service: str) -> str:
    return hashlib.sha256(f"{stream_id}:{service}".encode()).hexdigest()
```

Postgres write (parameterized):

```python
INSERT INTO logs (
    idempotency_key, stream_id, service, event, level,
    trace_id, status, latency_ms, logged_at, schema_version,
    raw_payload, retention_tier
) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,'hot')
ON CONFLICT (idempotency_key) DO NOTHING
```

DLQ entry fields:

```python
{
    "original_stream_id": stream_id,
    "original_payload": base64.b64encode(json.dumps(fields).encode()).decode(),
    "error": str(exception),
    "failed_at": time.time(),
    "worker_id": worker_id,
    "attempt": attempt_count,
}
```

### Security Requirements

- Postgres credentials from env vars only: `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD`. Never hardcoded.
- Parameterized queries for every Postgres write. No f-string SQL, no `%`-interpolation with log content.
- Idempotency keys must be derived from the stream ID (server-generated) and service name, not from user-controlled fields in the log payload. If derived from user input, an attacker can craft a payload that collides with a legitimate entry's key and suppresses it.
- DLQ entries inherit PII scrubbing from the main pipeline. The original payload stored in the DLQ was already scrubbed by the shipper — `original_line` in the stream entry is the scrubbed version.
- Worker identity (`worker_id`) is set to hostname — do not use user-controllable input as the consumer name.

### System Design Concept

**Idempotency — process each log exactly once on retry.**

"At-least-once delivery" means the system guarantees every message will be processed, but may process it more than once (on retries after crashes). Without idempotency, retries create duplicate rows — your counts, rate calculations, and SLO snapshots are wrong.

The pattern: assign every unit of work a **stable key** derived from the input's identity (not from the work's output). For stream entries, the Redis Stream ID (`1734775200000-0`) is generated by Redis at write time — it is stable across retries of the same entry. We derive the idempotency key as `sha256(stream_id + service)`. If the worker crashes after writing to Postgres but before `XACK`, the stream entry is redelivered. The second write hits `ON CONFLICT (idempotency_key) DO NOTHING` — the row is not duplicated.

What makes an idempotency key good:

- **Stable across retries of the same input** — same stream_id always produces the same key.
- **Unique across different inputs** — two different stream entries must not collide.
- **Not user-controllable** — if the key is derived from a field the producer can set, they can forge collisions.

**Backpressure.**

When processor workers fall behind the shipper's write rate, the PEL (pending entries list) grows. This is backpressure made visible. The autoscaler reads PEL depth as the signal to spawn more workers. The stream's `MAXLEN` acts as the buffer — without it, an infinitely large PEL would exhaust Redis memory.

In contrast to a pure in-memory queue where backpressure either blocks the producer or drops messages, Redis Streams give you a configurable buffer window and a redelivery safety net at the cost of Redis memory.

**Auto-scaling.**

Autoscaling here is reactive: measure the queue depth, spawn workers when it grows. This is the same model Kubernetes HPA uses with custom metrics — the metric is queue depth (pending entries), the action is adding replicas (spawning workers). The difference is that this is process-level scaling within a single container rather than container-level scaling, which is acceptable for a single-host deployment.

### Edge Cases & Failure Modes

1. **Worker crashes between Postgres write and XACK:** The stream entry stays in PEL. On redelivery, the second `INSERT ... ON CONFLICT DO NOTHING` is a no-op. The `XACK` completes on the second attempt. Net result: exactly one row in Postgres, correct.
2. **Postgres connection pool exhausted:** `asyncpg` raises `asyncpg.TooManyConnectionsError`. Catch it, wait 100ms, retry up to 3 times before routing the entry to DLQ. Do not crash the worker process — the pool will recover as inflight queries complete.
3. **Validation error on a schema_version 2 entry when only version 1 is known:** Route to DLQ with `error="unknown_schema_version"`. The replay worker (Component 19) can reprocess these entries once the new schema is deployed. This is the "forward compatibility" case — unknown schema versions are quarantined, not discarded.
4. **PEL redelivery loop claims an entry that another worker is currently processing:** `XAUTOCLAIM` with a minimum idle time of 30 seconds prevents this — a worker actively processing an entry will have claimed it within 30 seconds. Set minimum idle time conservatively based on observed processing latency.
5. **Autoscaler spawns MAX_WORKERS processes but PEL keeps growing:** The bottleneck is Postgres write throughput, not worker count. Emit a `processor.bottleneck` alert. The fix is Postgres tuning (connection pool size, write batching) rather than adding more workers.
6. **Worker receives a stream entry with a past stream_id (replay scenario):** The idempotency check handles this — `ON CONFLICT DO NOTHING` on the existing row. Workers must not special-case replay; the idempotency layer makes normal and replay processing identical.

### Dependencies

- Redis running with `infralogs:raw` stream and `processors` consumer group created (Component 6).
- Postgres running with schema applied (Component 8).
- `shared/log_schema.py` with `LogEvent` model.
- `asyncpg`, `python-dotenv` in `pyproject.toml`.

### Testing Strategy

- **Idempotency test:** Insert the same stream entry twice. Query `SELECT COUNT(*) FROM logs WHERE idempotency_key = X` — must return 1.
- **Validation failure test:** Send a malformed entry directly to `infralogs:raw` via `redis-cli XADD`. Verify it appears in `infralogs:dlq` after `MAX_RETRIES` attempts.
- **Crash recovery test:** Kill the worker after it reads 5 entries but before it ACKs them. Restart worker. Verify all 5 entries are written to Postgres with no duplicates.
- **Autoscaler test:** Pause the worker while the shipper writes 1000 entries. Restart worker with autoscaler enabled. Verify additional worker processes are spawned as PEL depth grows.
- **Postgres constraint test:** Send a log entry with `latency_ms = -1` (should have been caught by shipper schema validation but test defense-in-depth). Verify it routes to DLQ rather than inserting a negative latency.

---

## 8. Postgres Schema

### Purpose

Postgres is the durable store for all processed log entries, alert history, SLO snapshots, schema registry, LLM usage, and audit records. The schema is designed around three concerns: query performance for the anomaly detector and dashboard (which need fast reads over recent data), storage efficiency through tiered compaction, and security through field-level encryption on sensitive columns.

This component is the schema DDL and migration strategy only — the application code that reads/writes is in Components 7 (processor workers), 9 (anomaly detector), 10 (correlator), 11 (alert manager), and 17 (SLO tracker).

### Inputs / Outputs

**Written by:** Processor Workers (logs), Alert Manager (alerts, alert_logs), Anomaly Detector (anomaly_candidates), SLO Tracker (slo_snapshots), LLM Cost Budgeter (llm_usage), Audit Middleware (audit_log).

**Read by:** Anomaly Detector, Cross-service Correlator, Alert Manager, SLO Tracker, WebSocket Dashboard, Admin CLI, Replay Worker.

### Implementation Plan

1. Add Postgres to `docker-compose.yml`:
   ```yaml
   postgres:
     image: postgres:16-alpine
     environment:
       POSTGRES_DB: infralogs
       POSTGRES_USER: infralogs_app
       POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}
     volumes:
       - postgres_data:/var/lib/postgresql/data
       - ./migrations:/docker-entrypoint-initdb.d:ro
     networks:
       - backend
     healthcheck:
       test: ["CMD-SHELL", "pg_isready -U infralogs_app -d infralogs"]
       interval: 10s
       timeout: 5s
       retries: 5
   ```
2. Create `migrations/` directory. Write `001_initial_schema.sql` with all DDL below.
3. Create a read-only Postgres role for the correlator and dashboard:
   ```sql
   CREATE ROLE infralogs_readonly;
   GRANT SELECT ON ALL TABLES IN SCHEMA public TO infralogs_readonly;
   CREATE USER correlator WITH PASSWORD '...' IN ROLE infralogs_readonly;
   ```
4. Create a migrations tracking table and versioned migration runner in `migrations/runner.py`. Run at processor worker startup before the consumer group is initialized.
5. Install `pgcrypto` extension for field-level encryption:
   ```sql
   CREATE EXTENSION IF NOT EXISTS pgcrypto;
   ```

### Data Contracts

Complete DDL (`migrations/001_initial_schema.sql`):

```sql
-- Enable extensions
CREATE EXTENSION IF NOT EXISTS pgcrypto;
CREATE EXTENSION IF NOT EXISTS pg_trgm;  -- for text search on event names

-- Main log storage
CREATE TABLE logs (
    id               BIGSERIAL PRIMARY KEY,
    idempotency_key  CHAR(64)     NOT NULL UNIQUE,  -- sha256 hex
    stream_id        VARCHAR(32)  NOT NULL,          -- Redis stream entry ID
    service          VARCHAR(32)  NOT NULL,
    event            VARCHAR(128) NOT NULL,
    level            VARCHAR(16)  NOT NULL CHECK (level IN ('debug','info','warning','error','critical')),
    trace_id         UUID         NOT NULL,
    status           VARCHAR(32),
    latency_ms       NUMERIC(10,3),
    logged_at        TIMESTAMPTZ  NOT NULL,
    ingested_at      TIMESTAMPTZ  NOT NULL DEFAULT now(),
    schema_version   SMALLINT     NOT NULL DEFAULT 1,
    retention_tier   VARCHAR(8)   NOT NULL DEFAULT 'hot' CHECK (retention_tier IN ('hot','warm','cold')),
    pinned_by_alert  BIGINT,                         -- FK to alerts.id, prevents deletion
    reprocessed      BOOLEAN      NOT NULL DEFAULT false,
    original_id      CHAR(64),                       -- set when reprocessed=true
    raw_payload      JSONB        NOT NULL DEFAULT '{}'
);

-- Partial indexes for common access patterns
CREATE INDEX idx_logs_service_logged_at ON logs (service, logged_at DESC);
CREATE INDEX idx_logs_trace_id ON logs (trace_id);
CREATE INDEX idx_logs_level_logged_at ON logs (level, logged_at DESC) WHERE level IN ('error','critical');
CREATE INDEX idx_logs_retention_tier ON logs (retention_tier, logged_at) WHERE retention_tier != 'hot';

-- Anomaly candidates (entries flagged for LLM analysis)
CREATE TABLE anomaly_candidates (
    id              BIGSERIAL PRIMARY KEY,
    log_id          BIGINT       NOT NULL REFERENCES logs(id),
    service         VARCHAR(32)  NOT NULL,
    detected_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    detection_rule  VARCHAR(128) NOT NULL,  -- e.g. "error_rate_spike_5min"
    window_start    TIMESTAMPTZ  NOT NULL,
    window_end      TIMESTAMPTZ  NOT NULL,
    error_count     INT          NOT NULL,
    total_count     INT          NOT NULL,
    error_rate      NUMERIC(5,4) NOT NULL,  -- 0.0–1.0
    llm_analyzed    BOOLEAN      NOT NULL DEFAULT false,
    llm_analysis_id BIGINT,                 -- FK to llm_analyses
    trace_ids       UUID[]       NOT NULL DEFAULT '{}'
);

CREATE INDEX idx_anomaly_service_detected ON anomaly_candidates (service, detected_at DESC);
CREATE INDEX idx_anomaly_unanalyzed ON anomaly_candidates (detected_at) WHERE llm_analyzed = false;

-- LLM analysis results
CREATE TABLE llm_analyses (
    id              BIGSERIAL PRIMARY KEY,
    candidate_id    BIGINT       NOT NULL REFERENCES anomaly_candidates(id),
    model           VARCHAR(64)  NOT NULL DEFAULT 'claude-haiku-4-5',
    analyzed_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    root_cause      TEXT         NOT NULL,
    confidence      NUMERIC(4,3) NOT NULL CHECK (confidence BETWEEN 0 AND 1),
    affected_svcs   VARCHAR(32)[] NOT NULL,
    suggested_fix   TEXT         NOT NULL,
    severity        VARCHAR(16)  NOT NULL CHECK (severity IN ('low','medium','high','critical')),
    input_tokens    INT          NOT NULL,
    output_tokens   INT          NOT NULL,
    estimated_usd   NUMERIC(10,6) NOT NULL,
    cache_hit       BOOLEAN      NOT NULL DEFAULT false
);

-- Alerts
CREATE TABLE alerts (
    id              BIGSERIAL PRIMARY KEY,
    analysis_id     BIGINT       NOT NULL REFERENCES llm_analyses(id),
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT now(),
    dedup_key       CHAR(64)     NOT NULL UNIQUE,  -- sha256(service+rule+window)
    service         VARCHAR(32)  NOT NULL,
    severity        VARCHAR(16)  NOT NULL,
    title           TEXT         NOT NULL,
    body            TEXT         NOT NULL,
    status          VARCHAR(16)  NOT NULL DEFAULT 'open' CHECK (status IN ('open','resolved','suppressed')),
    resolved_at     TIMESTAMPTZ,
    sent_to         VARCHAR(32)[], -- ['slack', 'pagerduty']
    leader_id       VARCHAR(64)   -- hostname of alert manager instance that sent this
);

CREATE INDEX idx_alerts_status ON alerts (status, created_at DESC);
CREATE INDEX idx_alerts_dedup ON alerts (dedup_key);

-- LLM usage for cost budgeting
CREATE TABLE llm_usage (
    id              BIGSERIAL PRIMARY KEY,
    recorded_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    model           VARCHAR(64)  NOT NULL,
    input_tokens    INT          NOT NULL,
    output_tokens   INT          NOT NULL,
    estimated_usd   NUMERIC(10,6) NOT NULL,
    purpose         VARCHAR(64)  NOT NULL,  -- 'anomaly_analysis', 'alert_explanation'
    cache_hit       BOOLEAN      NOT NULL DEFAULT false
);

CREATE INDEX idx_llm_usage_recorded_at ON llm_usage (recorded_at DESC);

-- Schema registry
CREATE TABLE schema_registry (
    id              SERIAL PRIMARY KEY,
    schema_version  SMALLINT     NOT NULL UNIQUE,
    fields          JSONB        NOT NULL,
    introduced_at   TIMESTAMPTZ  NOT NULL DEFAULT now(),
    deprecated_at   TIMESTAMPTZ,
    notes           TEXT
);

INSERT INTO schema_registry (schema_version, fields, notes) VALUES (
    1,
    '{"service":"str","event":"str","level":"str","timestamp":"float","schema_version":"int","trace_id":"str","status":"str|null","latency_ms":"float|null"}',
    'Initial schema'
);

-- SLO definitions (read from slos.yaml at startup, stored here for query joins)
CREATE TABLE slos (
    id              SERIAL PRIMARY KEY,
    service         VARCHAR(32)  NOT NULL UNIQUE,
    error_rate_slo  NUMERIC(5,4) NOT NULL,  -- e.g. 0.02 for 2%
    p99_latency_ms  INT          NOT NULL,
    window_days     INT          NOT NULL DEFAULT 30,
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT now()
);

-- SLO snapshots (written every 5 minutes by slo_tracker)
CREATE TABLE slo_snapshots (
    id              BIGSERIAL PRIMARY KEY,
    service         VARCHAR(32)  NOT NULL,
    computed_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    window_start    TIMESTAMPTZ  NOT NULL,
    window_end      TIMESTAMPTZ  NOT NULL,
    error_rate      NUMERIC(5,4) NOT NULL,
    p99_ms          INT          NOT NULL,
    request_count   INT          NOT NULL,
    budget_remaining_pct NUMERIC(5,2) NOT NULL  -- 0–100
);

CREATE INDEX idx_slo_snapshots_service ON slo_snapshots (service, computed_at DESC);

-- Audit log (append-only, never updated or deleted)
CREATE TABLE audit_log (
    id              BIGSERIAL PRIMARY KEY,
    recorded_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    actor           VARCHAR(64)  NOT NULL,  -- worker_id, dashboard_session_id, etc.
    action          VARCHAR(64)  NOT NULL,  -- 'log_read', 'alert_sent', 'llm_call'
    resource_type   VARCHAR(32)  NOT NULL,
    resource_id     BIGINT,
    metadata        JSONB        NOT NULL DEFAULT '{}'
);

-- Partial index on recent audit events (dashboard query)
CREATE INDEX idx_audit_recent ON audit_log (recorded_at DESC) WHERE recorded_at > now() - interval '7 days';

-- Migrations tracking
CREATE TABLE schema_migrations (
    version         VARCHAR(16)  PRIMARY KEY,
    applied_at      TIMESTAMPTZ  NOT NULL DEFAULT now()
);
```

### Security Requirements

- Postgres credentials from env vars only. No hardcoded credentials in DDL, `docker-compose.yml`, or application code.
- Parameterized queries for all application writes — no string concatenation with user-controlled data.
- Read-only role (`infralogs_readonly`) for components that only query: correlator, dashboard, SLO tracker.
- `audit_log` table must have no `UPDATE` or `DELETE` grants — it is append-only by design. Enforce with column-level privileges: `REVOKE UPDATE, DELETE ON audit_log FROM infralogs_app`.
- Field-level encryption for any column that may contain sensitive data despite PII scrubbing. Use `pgcrypto`'s `pgp_sym_encrypt` / `pgp_sym_decrypt` with an `ENCRYPTION_KEY` env var. Apply to `raw_payload` in `logs` and `metadata` in `audit_log`.
- `postgres_data` volume must not be bind-mounted to a world-readable host directory.

### System Design Concept

**Idempotent schema migrations.**

Each migration file is numbered (`001_`, `002_`) and applied exactly once, tracked in `schema_migrations`. On worker startup:

1. Connect to Postgres.
2. Query `schema_migrations` for applied versions.
3. For each migration file not in the applied set, execute it in a transaction. If it succeeds, insert its version into `schema_migrations`. If it fails, roll back — the schema is unchanged, the worker crashes, the error is surfaced immediately.

This is the same model used by Flyway, Alembic, and golang-migrate. The key property: running migrations twice is safe because version tracking prevents re-application.

For the schema registry pattern — versioned `LogEvent` models and dual-version processing during migration — see Component 13 (Structured Log Schema Versioning).

### Edge Cases & Failure Modes

1. **Migration applied partially (crash mid-DDL):** PostgreSQL DDL is transactional. If the migration file wraps its statements in a transaction (`BEGIN; ... COMMIT;`), a crash mid-file rolls back cleanly. Without a transaction, partial migration leaves the schema in an inconsistent state. All migration files must use explicit transactions.
2. **Two workers start simultaneously and both try to apply migrations:** Use an advisory lock: `SELECT pg_advisory_lock(1234)` at migration start, `pg_advisory_unlock(1234)` at end. Only one worker applies migrations; the other waits and then finds all versions already applied.
3. **Postgres volume lost (container recreated without named volume):** All data is lost. For development this is acceptable. For production, ensure the `postgres_data` named volume is backed up. Document: `docker volume inspect infralogs_postgres_data` for backup target path.
4. **`raw_payload` column grows unbounded:** JSONB with arbitrary log payloads can grow large per row. Set a check constraint or application-level limit: reject `raw_payload` where `pg_column_size(raw_payload) > 65536` (64KB). Log the rejection to DLQ.
5. **Index bloat on `logs` table after retention compaction:** When rows are deleted by the compaction job (Component 18), dead tuples accumulate. Schedule `VACUUM ANALYZE logs` as part of the nightly compaction job, not as a separate cron.

### Dependencies

- Docker + Docker Compose for the Postgres container.
- `POSTGRES_PASSWORD` env var set.
- `pgcrypto` extension available (included in standard Postgres 16 distribution).

### Testing Strategy

- Apply migrations to a fresh Postgres container: `docker compose up postgres && docker compose run --rm migrations`. Verify all tables exist with `\dt` in `psql`.
- Idempotency: apply the same migration twice. Verify no error (advisory lock + version tracking prevents re-run).
- Parameterized query test: attempt SQL injection via log payload (`'; DROP TABLE logs; --`). Verify the string is stored literally as a JSONB value, not executed.
- Read-only role test: connect as `correlator` user and attempt `INSERT INTO logs ...` — expect permission denied.
- Audit log immutability: attempt `DELETE FROM audit_log WHERE id = 1` as `infralogs_app` — expect permission denied.

---

## 9. Anomaly Detector

**Status:** `PLANNED` | **File:** `detector/anomaly.py` | **Depends on:** Components 7, 8, 15

### Purpose

Two-stage classification of error patterns in the log stream. Stage 1 is a rule-based filter — runs every 30 seconds against Postgres, no AI, microsecond latency — that flags candidates. Stage 2 sends only flagged candidates to Claude Haiku for structured root cause analysis. This keeps LLM costs proportional to actual anomalies, not total log volume. The two-stage approach is a core design decision: running a 300ms LLM call on every log entry is not viable at any real throughput.

### Inputs / Outputs

- **Input:** Postgres `logs` table (queried on a 30-second interval)
- **Output:** `alerts` table row + message on `infralogs:alerts` Redis Stream
- **Side output:** `llm_usage` table row on every Haiku call

### Implementation Plan

1. Create `detector/rules.py` — rule-based filter with configurable thresholds
2. Create `detector/budget.py` — LLM cost budgeting (Component 15, build first)
3. Create `detector/audit.py` — LLM payload audit (entropy check)
4. Create `detector/anomaly.py` — main detection loop
5. Create `detector/prompts.py` — Haiku prompt builder
6. Add `anthropic` to `pyproject.toml`
7. Add `detector` service to `docker-compose.yml`

### Two-Stage Pipeline

```
Every 30 seconds:
  Query Postgres (last 5-min window per service)
        ↓
  rule_filter()           # error rate spike? latency outlier? repeated 500s?
  → no anomaly: skip
  → anomaly detected: continue
        ↓
  check_budget()          # Component 15 — hourly/daily cap check
  → budget exhausted: rule-only classification, mark enrichment_status="budget_exhausted"
  → budget available: continue
        ↓
  audit_payload()         # entropy check for secrets
  → secrets detected: abort, log warning, skip LLM call
  → clean: continue
        ↓
  build_prompt()          # aggregate stats only, no raw PII
        ↓
  claude.messages.create()
        ↓
  parse_response()        # Pydantic validation of JSON response
        ↓
  write alert to Postgres + infralogs:alerts
```

### Rule-Based Filter

```python
# detector/rules.py

THRESHOLDS = {
    "error_rate":    float(os.getenv("RULE_ERROR_RATE_THRESHOLD", "0.15")),   # 15%
    "p99_latency_ms": float(os.getenv("RULE_P99_LATENCY_MS", "400")),
    "min_requests":  int(os.getenv("RULE_MIN_REQUESTS", "10")),               # ignore windows with < 10 req
}

async def should_flag(service: str, pg: Pool, window_minutes: int = 5) -> tuple[bool, dict]:
    rows = await pg.fetch(
        """SELECT level, latency_ms FROM logs
           WHERE service = $1 AND timestamp > now() - interval '5 minutes'""",
        service
    )
    if len(rows) < THRESHOLDS["min_requests"]:
        return False, {}

    total = len(rows)
    errors = sum(1 for r in rows if r["level"] == "error")
    error_rate = errors / total
    latencies = [r["latency_ms"] for r in rows if r["latency_ms"]]
    p99 = sorted(latencies)[int(len(latencies) * 0.99)] if latencies else 0

    flagged = error_rate > THRESHOLDS["error_rate"] or p99 > THRESHOLDS["p99_latency_ms"]
    return flagged, {"error_rate": error_rate, "p99_latency_ms": p99, "total": total, "errors": errors}
```

### Haiku Prompt Contract

```python
SYSTEM_PROMPT = """You are an infrastructure anomaly classifier.
Analyze the log pattern and return a JSON object with EXACTLY these fields:
{
  "root_cause": "string — one sentence describing the likely cause",
  "confidence": float between 0.0 and 1.0,
  "affected_services": ["list", "of", "service", "names"],
  "suggested_fix": "string — one actionable sentence",
  "severity": "low | medium | high | critical"
}
Return ONLY valid JSON. No explanation, no markdown, no extra fields."""

def build_prompt(service: str, stats: dict, correlated: list[str]) -> str:
    # Only send aggregated statistics — no raw log values, no PII
    context = {
        "service": service,
        "window_minutes": 5,
        "total_requests": stats["total"],
        "error_count": stats["errors"],
        "error_rate_pct": round(stats["error_rate"] * 100, 2),
        "p99_latency_ms": stats["p99_latency_ms"],
        "correlated_services": correlated,  # from cross-service correlator
    }
    return f"Analyze this infrastructure anomaly:\n{json.dumps(context, indent=2)}"
```

### Haiku Response Validation

```python
class AnomalyAnalysis(BaseModel):
    root_cause: str = Field(..., min_length=10, max_length=500)
    confidence: float = Field(..., ge=0.0, le=1.0)
    affected_services: list[str]
    suggested_fix: str = Field(..., min_length=10, max_length=500)
    severity: Literal["low", "medium", "high", "critical"]

def parse_response(raw: str) -> AnomalyAnalysis | None:
    try:
        data = json.loads(raw)
        return AnomalyAnalysis(**data)
    except (json.JSONDecodeError, ValidationError) as e:
        logger.warning("detector.parse_failed", error=str(e), raw_length=len(raw))
        return None
```

### LLM Payload Audit

```python
import math
from collections import Counter

def shannon_entropy(text: str) -> float:
    if not text:
        return 0.0
    counts = Counter(text)
    length = len(text)
    return -sum((c / length) * math.log2(c / length) for c in counts.values())

def is_safe_for_llm(payload: str) -> bool:
    # High entropy = likely API key, JWT, or token
    return shannon_entropy(payload) <= 4.5
```

### Security Requirements

- LLM payload audit runs on every prompt before `messages.create()` — not optional
- Send aggregate statistics only — no raw field values, no `trace_id`, no `user_id` or hashes
- `ANTHROPIC_API_KEY` from environment variable; never in `docker-compose.yml` or code
- Token rate limiter (Component 15) wraps every API call
- Skip alert creation if `confidence < 0.5` — low-confidence outputs are noise
- See SECURITY.md → Step 6 section for full requirements

### System Design Concept: Two-Stage Classification

The rule-based pre-filter acts as a gate: it runs in microseconds and eliminates 95%+ of normal traffic. Only genuine anomalies reach the LLM. This pattern — cheap filter followed by expensive classifier — appears throughout ML systems: candidate generation → ranking in recommendation systems, BM25 → LLM reranking in RAG pipelines. The key design question is always the cost of a false negative at the filter stage vs. the cost of running the expensive classifier on false positives.

### Edge Cases & Failure Modes

1. **Haiku returns malformed JSON:** `parse_response()` returns `None`. Log `detector.parse_failed` with response length. Skip alert creation for this cycle. Do not retry — wait for the next 30-second window.
2. **Haiku returns `confidence: 0.3`:** Skip alert creation. Write a `detector.low_confidence` log line with the raw analysis so it's visible in the dashboard without generating alert noise.
3. **Anthropic API returns 429 (rate limit):** Catch, back off with exponential delay (1s, 2s, 4s), max 3 retries. If all retries exhausted, fall back to rule-based classification for this cycle.
4. **Budget exhausted (Component 15):** Skip LLM call. Run rule-based classification only. Write alert with `enrichment_status="budget_exhausted"`. The alert fires, but without root cause analysis.
5. **Detection loop takes longer than 30 seconds:** Use `asyncio.shield` on the detection coroutine. If a previous cycle is still running when the next 30-second tick fires, skip the new tick rather than stacking coroutines.
6. **Service produces 0 logs in a 5-minute window:** `len(rows) < THRESHOLDS["min_requests"]` exits early. This is correct — silence is not an anomaly (or it is a different kind of anomaly, handled separately as "no heartbeat").

### Dependencies

- Postgres with logs table populated (Component 8)
- Redis for budget tracking (Component 15)
- `anthropic` package in `pyproject.toml`
- `ANTHROPIC_API_KEY` env var set

### Testing Strategy

- Unit: mock Haiku response with valid JSON — assert `AnomalyAnalysis` parses correctly
- Unit: mock Haiku response with malformed JSON — assert function returns `None`, does not raise
- Unit: test `should_flag()` with synthetic log rows — verify thresholds are respected
- Unit: test `is_safe_for_llm()` with known high-entropy strings (base64, JWTs) — assert returns `False`
- Integration: insert synthetic error-heavy log rows, run detector, assert alert row appears in Postgres

---

## 10. Cross-service Correlator

**Status:** `PLANNED` | **File:** `detector/correlator.py` | **Depends on:** Components 8, 9

### Purpose

Links errors across payment, user, and order services that occurred within the same time window or share a `trace_id`. Surfaces the relationship before it reaches the alert manager, so alerts describe multi-service incidents rather than isolated per-service failures. Without the correlator, the alert manager would fire three separate alerts for what is actually one root cause.

### Inputs / Outputs

- **Input:** Postgres `logs` table
- **Output:** `CorrelatedIncident` objects passed to the anomaly detector's prompt builder and stored in the `alerts` table

### Correlation Strategy

```python
# detector/correlator.py

async def correlate(pg: Pool, window_minutes: int = 2) -> list[CorrelatedIncident]:
    incidents = []

    # Strategy 1: trace_id match (high confidence — exact)
    trace_groups = await pg.fetch(
        """SELECT trace_id, array_agg(DISTINCT service) as services, array_agg(id) as log_ids
           FROM logs
           WHERE trace_id IS NOT NULL
             AND level = 'error'
             AND timestamp > now() - ($1 || ' minutes')::interval
           GROUP BY trace_id
           HAVING count(DISTINCT service) > 1""",
        window_minutes
    )
    for row in trace_groups:
        incidents.append(CorrelatedIncident(
            services=row["services"],
            trace_ids=[row["trace_id"]],
            correlation_method="trace_id",
            confidence=0.95,
            log_ids=row["log_ids"],
        ))

    # Strategy 2: temporal co-occurrence (lower confidence — probabilistic)
    # If 2+ services show error rate spikes in the same 2-minute window
    spikes = await detect_simultaneous_spikes(pg, window_minutes)
    incidents.extend(spikes)

    return deduplicate_incidents(incidents)
```

### Output Schema

```python
class CorrelatedIncident(BaseModel):
    incident_id: str = Field(default_factory=lambda: str(uuid4()))
    services: list[str]
    trace_ids: list[str] = []
    time_window_start: datetime | None = None
    time_window_end: datetime | None = None
    correlation_method: Literal["trace_id", "temporal"]
    confidence: float = Field(..., ge=0.0, le=1.0)
    log_ids: list[str] = []
```

### Security Requirements

- Correlator uses a read-only Postgres role — it only queries, never writes logs
- Correlation output must not contain PII — link events by `trace_id` and `log_id`, not by user identity
- See SECURITY.md → Step 7 section

### Edge Cases & Failure Modes

1. **`trace_id` absent (before Component 20 is built):** Most logs won't have `trace_id` during early development. The correlator falls back to temporal correlation only. Confidence score is lower (0.5–0.7 vs 0.95). Document this clearly — correlation quality improves significantly once trace middleware is added.
2. **Clock skew between containers:** Services run on the same Docker host, so skew is <1ms. For multi-host deployments, add a 5-second tolerance on temporal window boundaries.
3. **False positive temporal correlation:** Two unrelated services can spike simultaneously by coincidence (e.g., traffic burst). Temporal correlation confidence should be capped at 0.7. The anomaly detector's `confidence` field propagates this uncertainty to the alert.
4. **Same incident correlated twice:** Use `dedup_key` on the `alerts` table. The dedup key for a correlated incident = sorted service names + time bucket. `ON CONFLICT (dedup_key) DO NOTHING`.
5. **Circular correlation:** Service A error causes Service B error causes Service A error. The correlator links all three — this is correct behavior. The LLM identifies the initiating service from the timestamp ordering.

### Dependencies

- Postgres logs table with `trace_id` column populated (Component 20 required for full value)
- Component 9 (Anomaly Detector) calls the correlator before building the Haiku prompt

### Testing Strategy

- Insert synthetic log rows for two services with the same `trace_id` — assert `CorrelatedIncident` with `correlation_method="trace_id"` is returned
- Insert error spikes on two services within a 2-minute window without shared `trace_id` — assert temporal correlation fires
- Insert error spikes on two services 10 minutes apart — assert no correlation

---

## 11. Alert Manager

**Status:** `PLANNED` | **File:** `alerting/manager.py` | **Depends on:** Components 9, 10

### Purpose

Consumes from `infralogs:alerts` Redis Stream, deduplicates alerts, batches related ones from the same incident window, attaches Haiku's explanation and fix suggestion, and routes to Slack and/or PagerDuty. Implements leader election so only one instance sends notifications when multiple replicas are running. Implements circuit breakers so a Slack outage doesn't cause unbounded alert queuing.

### Inputs / Outputs

- **Input:** `infralogs:alerts` Redis Stream
- **Output:** Slack webhook POST, PagerDuty Events API POST, `alerts` table update (status, notified_at)

### Deduplication

```python
def dedup_key(service: str, root_cause: str, window: datetime) -> str:
    # Same service + same root cause within 15 minutes = duplicate
    bucket = int(window.timestamp() / 900)  # 15-minute buckets
    content = f"{service}:{root_cause[:50]}:{bucket}"
    return hashlib.sha256(content.encode()).hexdigest()[:16]
```

Insert alert with `ON CONFLICT (dedup_key) DO NOTHING`. If the insert is a no-op, the alert is a duplicate — log it and skip notification.

### Leader Election (Redis SET NX EX)

```python
LEADER_KEY = "infralogs:alert-manager:leader"
LEADER_TTL = 30  # seconds

async def acquire_leader(redis: Redis, instance_id: str) -> bool:
    result = await redis.set(LEADER_KEY, instance_id, nx=True, ex=LEADER_TTL)
    return result is not None

async def renew_leader(redis: Redis, instance_id: str) -> bool:
    # Only renew if we still hold the lock (atomic check-and-set)
    current = await redis.get(LEADER_KEY)
    if current and current.decode() == instance_id:
        await redis.expire(LEADER_KEY, LEADER_TTL)
        return True
    return False  # lost leadership, another instance took over

# Main loop:
# - Every 10 seconds: try acquire_leader or renew_leader
# - Only send notifications when is_leader == True
# - Followers read the stream but do not call Slack/PagerDuty
```

### Circuit Breaker

```python
class CircuitBreaker:
    FAILURE_THRESHOLD = 5
    RECOVERY_TIMEOUT = 60  # seconds
    MAX_BACKLOG = 1000      # never queue more than this many alerts

    def __init__(self, name: str):
        self.name = name
        self.failures = 0
        self.state: Literal["closed", "open", "half-open"] = "closed"
        self.last_failure: float = 0
        self.backlog: list = []

    async def call(self, fn: Callable) -> Any:
        if len(self.backlog) >= self.MAX_BACKLOG:
            logger.error("circuit_breaker.backlog_full", name=self.name)
            raise BacklogFullError(f"{self.name} backlog is full — dropping alert")

        if self.state == "open":
            if time.time() - self.last_failure > self.RECOVERY_TIMEOUT:
                self.state = "half-open"
                logger.info("circuit_breaker.half_open", name=self.name)
            else:
                raise CircuitOpenError(f"{self.name} circuit is open")

        try:
            result = await fn()
            self._on_success()
            return result
        except Exception as e:
            self._on_failure()
            raise

    def _on_success(self):
        self.failures = 0
        self.state = "closed"

    def _on_failure(self):
        self.failures += 1
        self.last_failure = time.time()
        if self.failures >= self.FAILURE_THRESHOLD:
            self.state = "open"
            logger.warning("circuit_breaker.opened", name=self.name, failures=self.failures)
```

### Slack Payload (PII-scrubbed before sending)

```python
def build_slack_payload(alert: Alert) -> dict:
    return {
        "text": f"[{alert.severity.upper()}] {alert.service} — anomaly detected",
        "blocks": [
            {"type": "section", "text": {"type": "mrkdwn",
                "text": f"*Service:* {alert.service}\n*Severity:* {alert.severity}\n*Root cause:* {alert.root_cause}"}},
            {"type": "section", "text": {"type": "mrkdwn",
                "text": f"*Suggested fix:* {alert.suggested_fix}"}},
            {"type": "context", "elements": [
                {"type": "mrkdwn", "text": f"Confidence: {alert.confidence:.0%} | Alert ID: {alert.id}"}
            ]}
        ]
    }
    # NOTE: alert.root_cause and alert.suggested_fix come from the LLM — they were
    # constructed from anonymized statistics. No PII should be present.
    # Apply a final scrub pass on both fields before sending.
```

### Security Requirements

- Slack webhook URL and PagerDuty routing key from env vars only: `SLACK_WEBHOOK_URL`, `PAGERDUTY_ROUTING_KEY`
- Final PII scrub on `root_cause` and `suggested_fix` before Slack payload is built
- Circuit breaker `MAX_BACKLOG` enforced — no unbounded in-memory queuing
- Leader election uses Redis `SET NX EX` — only one instance sends notifications
- If Redis is unavailable, all instances must stop sending (fail-safe, not fail-open)
- See SECURITY.md → Step 8 section

### System Design Concepts: Leader Election + Circuit Breakers

**Leader election:** When N identical processes run, only one should perform a singleton action (send a notification). Redis `SET NX EX` is the simplest correct implementation — atomic acquire, TTL-based failover. If the leader dies without releasing the lock, the TTL expires in 30 seconds and another instance acquires it. Used in Kubernetes (controller-manager), etcd, and distributed cron. The key property: the lock has a TTL so it cannot be held forever by a crashed process.

**Circuit breakers:** Prevent a failed downstream (Slack 503) from causing unbounded upstream resource consumption. Three states: closed (normal), open (downstream failed N times — block calls), half-open (probe: allow one call to test recovery). The pattern comes from electrical engineering: trip the breaker before the wire burns. Without it, a 60-second Slack outage causes 60 seconds of blocking HTTP calls across all alert manager instances, exhausting connection pools and memory.

### Edge Cases & Failure Modes

1. **Leader dies mid-send:** The notification may or may not have been delivered. On failover, the new leader re-processes the pending alert. The `dedup_key` prevents a duplicate Slack message if the first send succeeded — Slack receives the same alert twice, the dedup key ensures the second `INSERT` into `alerts` is a no-op, so the second notification is never sent.
2. **Slack returns 429 (rate limit):** Circuit breaker counts it as a failure. After 5 consecutive 429s, the circuit opens. This is correct — Slack is effectively unavailable from the perspective of the alert manager.
3. **PagerDuty is down, Slack is up:** Each destination has its own `CircuitBreaker` instance. A PagerDuty outage doesn't block Slack delivery.
4. **Alert content contains LLM hallucination:** The anomaly detector's Pydantic model constrains `suggested_fix` and `root_cause` to 500 chars. The alert manager does not re-validate these fields — they are trusted from Postgres. Consider adding a final character-class scrub for unusual content.
5. **Two alert manager instances both think they are leader (split brain):** Redis `SET NX` is atomic at the Redis level. Split brain is only possible if Redis itself partitions — in a single-Redis deployment, this cannot happen. Document: in a Redis Sentinel or Cluster setup, leader election requires Redlock, not simple `SET NX`.

### Dependencies

- Redis (leader election, alert stream)
- Postgres (write alert status and `notified_at`)
- `SLACK_WEBHOOK_URL` env var
- Component 9 (Anomaly Detector) must be writing to `infralogs:alerts`

### Testing Strategy

- Unit: test `dedup_key()` — same service + root cause in same 15-min bucket always produces the same key
- Unit: test `CircuitBreaker` — trigger 5 failures, assert state transitions to `"open"`, assert calls are blocked
- Unit: test `renew_leader()` — assert returns `False` when another instance holds the key
- Integration: publish a test alert to `infralogs:alerts`, assert Slack webhook is called once and `alerts.notified_at` is set
- Integration: publish the same alert twice, assert Slack is called only once (dedup)

---

## 12. WebSocket Dashboard

**Status:** `PLANNED` | **File:** `dashboard/main.py` | **Port:** 8080 | **Depends on:** Components 7, 8, 11

### Purpose

Real-time view of the incoming log stream and active alerts. The browser connects via WebSocket; the server pushes new entries as they arrive in Redis Streams. No polling. Provides a live feed without requiring a full Grafana/Kibana stack.

### Implementation Plan

1. Create `dashboard/main.py` — FastAPI app with WebSocket and HTTP endpoints
2. Background async task subscribes to `infralogs:logs` and `infralogs:alerts` using `XREAD BLOCK`
3. On new message, broadcast to all connected WebSocket clients
4. Serve a minimal HTML/JS page at `GET /` — vanilla JS, no framework
5. `GET /api/recent` — returns last 100 log entries from Postgres on initial connect
6. Add `dashboard` service to `docker-compose.yml`

### WebSocket Protocol

```python
# Server → Client message types (JSON)
{"type": "log",   "data": {enriched log object}}
{"type": "alert", "data": {alert object}}
{"type": "ping",  "ts": 1234567890.0}   # keepalive every 30s
{"type": "init",  "data": [last 100 logs]}  # sent on connect

# Client → Server
{"type": "pong"}  # keepalive response
```

### Connection Manager

```python
class ConnectionManager:
    def __init__(self):
        self.connections: set[WebSocket] = set()

    async def connect(self, ws: WebSocket):
        await ws.accept()
        self.connections.add(ws)

    def disconnect(self, ws: WebSocket):
        self.connections.discard(ws)

    async def broadcast(self, message: dict):
        dead = set()
        # Broadcast concurrently — a slow client does not block others
        results = await asyncio.gather(
            *[ws.send_json(message) for ws in self.connections],
            return_exceptions=True
        )
        for ws, result in zip(self.connections, results):
            if isinstance(result, Exception):
                dead.add(ws)
        self.connections -= dead
```

### Security Requirements

- WebSocket connections require an API key: `ws://host:8080/ws?api_key=<key>` — validate against Redis/Postgres before accepting
- Never send PII to the browser — `email`, `name` fields must not appear in broadcast payloads
- Max 10 concurrent WebSocket connections per IP
- See SECURITY.md → Step 9 section

### Edge Cases & Failure Modes

1. **Client disconnects mid-broadcast:** `send_json` raises `WebSocketDisconnect`. Caught in `broadcast()`, client removed from the set. Next broadcast skips the dead connection.
2. **1000 concurrent clients:** `asyncio.gather` runs all sends concurrently. Memory usage scales with connection count — set a hard connection limit at 500.
3. **Redis stream falls behind:** Dashboard's `XREAD BLOCK` consumer lags behind real-time. Add a max-lag threshold: if consumer is >5 seconds behind, skip old messages and fast-forward to the stream tip using `$`.
4. **Browser tab is backgrounded:** The browser may throttle JS timers but the WebSocket connection stays open. The server's 30-second ping detects dead connections within one ping cycle.
5. **Dashboard restarts:** On reconnect, the client calls `GET /api/recent` to refill the last 100 entries, then opens a new WebSocket for live updates.

### Dependencies

- Redis (stream subscription)
- Postgres (initial log fetch)
- Components 9, 10, 11 running so alerts appear in `infralogs:alerts`

### Testing Strategy

- Manual: open browser, hit `/`, verify log entries appear within 2 seconds of a curl to `/payment/process`
- Unit: test `ConnectionManager.broadcast()` — assert dead connections are removed, live ones receive the message
- Integration: connect two WebSocket clients, trigger a log entry, assert both clients receive it

---

## 13. Structured Log Schema Versioning

**Status:** `PLANNED` | **File:** `shared/log_schema.py` | **Depends on:** nothing — build before Component 5

### Purpose

Defines the canonical `LogEvent` envelope all services emit and all consumers validate against. The `schema_version` field allows producers and consumers to evolve independently. Breaking changes get a new version number; backward-compatible additions don't. Without this, changing a field name in a service silently corrupts the entire downstream pipeline.

### LogEvent Model (v1)

```python
# shared/log_schema.py
from pydantic import BaseModel, Field
from typing import Any, Literal

class LogEvent(BaseModel):
    service: str = Field(..., min_length=1, max_length=64)
    event: str = Field(..., min_length=1, max_length=128)
    level: Literal["debug", "info", "warning", "error", "critical"]
    timestamp: float                           # Unix epoch, float
    schema_version: int = Field(default=1, ge=1)
    trace_id: str | None = None
    payload: dict[str, Any] = Field(default_factory=dict)

    class Config:
        extra = "ignore"                       # unknown fields dropped silently
```

### Schema Registry Table

See Component 8 DDL — `schema_registry(version, service, fields_json, introduced_at)`.

### Version Migration Pattern

When bumping to `schema_version: 2`:

1. Add new fields to `LogEvent` with `default=None` so v1 messages still validate
2. Insert a row into `schema_registry` for the new version
3. Deploy the updated services (producers) first
4. Processor worker runs both v1 and v2 parsers during the migration window
5. After all producers are confirmed on v2, remove the v1 parser

### How Services Use It

```python
# In services/payment/main.py — after adding trace_id middleware
from shared.log_schema import LogEvent

# Log lines must conform to this shape
# structlog handles the JSON serialization; the schema defines the fields
logger.info("payment.request",
    service="payment",
    event="payment.request",
    level="info",          # structlog uses log_level by default — normalize
    trace_id=get_trace_id(),
    payload={"user_id_hash": anonymize(request.user_id), "amount": request.amount}
)
```

### Edge Cases & Failure Modes

1. **Missing `schema_version`:** Default to `1` — backward compatible. Log a `schema.missing_version` warning so the drift is visible.
2. **Unknown version (v99):** Log warning, attempt parse with latest known schema, route to DLQ on `ValidationError`.
3. **`extra = "ignore"` swallows unknown fields:** Intentional — schema allowlist behavior. Unknown fields are dropped before the payload enters Redis. This prevents unreviewed fields from reaching Postgres or the LLM.
4. **Service emits a field that was removed in v2:** The v2 parser ignores it (`extra = "ignore"`). The DLQ is not triggered — this is not a failure, it is graceful forward compatibility.

### Dependencies

- Must be created before Log Shipper (Component 5) is built
- All services must import from `shared/` — Docker build must include `shared/` in the image

### Testing Strategy

- Unit: construct a `LogEvent` with every required field — assert validates without error
- Unit: construct a `LogEvent` missing `service` field — assert `ValidationError`
- Unit: construct a `LogEvent` with `extra_field="foo"` — assert field is dropped from the model
- Unit: construct a `LogEvent` with `schema_version=0` — assert `ValidationError`

---

## 14. Dead Letter Queue

**Status:** `PLANNED` | **Stream:** `infralogs:dlq` | **Depends on:** Component 6

### Purpose

Any log entry that cannot be processed — malformed JSON, schema validation failure, repeated processing error — is routed here instead of being silently dropped or blocking the main stream. The DLQ is inspectable, replayable, and monitored. Its existence is what makes "at-least-once delivery" safe: failures have a known, observable destination.

### DLQ Entry Schema

```python
class DLQEntry(BaseModel):
    original_payload: dict       # raw message that failed (best-effort)
    source_stream: str           # "infralogs:logs"
    source_msg_id: str           # original Redis message ID
    error: str                   # exception message, max 1000 chars
    reason: Literal[
        "schema_mismatch",
        "parse_error",
        "processing_error",
        "oversized_line",
        "pii_scrub_failed",
    ]
    worker_id: str
    attempt: int = 1
    failed_at: float             # Unix timestamp
```

### DLQ Write

```python
async def route_to_dlq(
    redis: Redis,
    payload: dict,
    msg_id: str,
    error: str,
    reason: str,
    worker_id: str,
    attempt: int = 1,
):
    entry = DLQEntry(
        original_payload=payload,
        source_stream="infralogs:logs",
        source_msg_id=msg_id,
        error=error[:1000],  # cap error message length
        reason=reason,
        worker_id=worker_id,
        attempt=attempt,
        failed_at=time.time(),
    )
    await redis.xadd(
        "infralogs:dlq",
        {k: str(v) for k, v in entry.model_dump().items()},
        maxlen=100_000,
        approximate=True,
    )
```

**Critical:** After routing to DLQ, the caller must still `XACK` the original message on the main stream, or Redis will redeliver it in an infinite loop.

### DLQ Monitor

```python
# Background task — runs every 60 seconds
async def monitor_dlq(redis: Redis):
    depth = await redis.xlen("infralogs:dlq")
    logger.info("dlq.depth", depth=depth)
    if depth > 50:
        # Fire a high-severity alert via the alerts stream
        await redis.xadd("infralogs:alerts", {
            "type": "dlq_depth_elevated",
            "depth": depth,
            "severity": "high",
            "message": f"DLQ depth is {depth} — processor may have a schema bug",
        })
```

### Admin CLI Commands for DLQ

```bash
python -m cli.admin dlq list              # show last 20 DLQ entries
python -m cli.admin dlq replay --id <id>  # replay one entry back to main stream
python -m cli.admin dlq flush             # discard all entries (requires --confirm)
python -m cli.admin dlq stats             # show reason distribution
```

### Edge Cases & Failure Modes

1. **DLQ itself is full (`MAXLEN` reached):** Oldest DLQ entries are trimmed. This is acceptable — the DLQ is a monitoring tool, not a data store. The `monitor_dlq` alert fires well before this happens.
2. **Replay of a DLQ entry fails again:** The replayed entry goes back to DLQ with `attempt=N+1`. After 3 attempts, the entry is quarantined (moved to a separate `infralogs:quarantine` stream) and an alert fires for manual review.
3. **DLQ entry contains PII (from before the scrubber was built):** The DLQ is in Redis — it has the same access controls as the main stream. If PII leaked into the DLQ during a pre-scrubber window, it must be flushed manually using `dlq flush`.
4. **Worker crashes after routing to DLQ but before `XACK`:** The original message is redelivered. The worker routes it to DLQ again (attempt=2). The DLQ now has two entries for the same original message — this is acceptable and expected.

### System Design Concept: Dead Letter Queues

A DLQ is the universal pattern for handling poison-pill messages in a queue-based system. The core rule: a consumer must never silently drop a message. It either processes it successfully, or it routes it to a known, observable location. This pattern appears in SQS (dead-letter queues), Kafka (dead letter topics), and RabbitMQ (dead letter exchanges). The alternative — catching exceptions and logging them — leaves no way to replay the failed messages after a bug is fixed.

---

## 15. LLM Cost Budgeting + Token Rate Limiter

**Status:** `PLANNED` | **File:** `detector/budget.py` | **Depends on:** Component 6 (Redis)

### Purpose

Wraps every Claude Haiku API call with a budget check using rolling Redis counters. When the hourly or daily cap is hit, the system degrades gracefully to rule-based classification rather than hard-failing. Tracks per-call token usage and estimated cost in Postgres for cost visibility.

### Budget Check

```python
# detector/budget.py

HOURLY_LIMIT = int(os.getenv("LLM_MAX_CALLS_PER_HOUR", "100"))
DAILY_LIMIT  = int(os.getenv("LLM_MAX_CALLS_PER_DAY",  "1000"))

async def within_budget(redis: Redis) -> bool:
    now = datetime.utcnow()
    hour_key = f"infralogs:llm:calls:{now.strftime('%Y-%m-%d-%H')}"
    day_key  = f"infralogs:llm:calls:{now.strftime('%Y-%m-%d')}"
    hourly   = int(await redis.get(hour_key) or 0)
    daily    = int(await redis.get(day_key)  or 0)
    return hourly < HOURLY_LIMIT and daily < DAILY_LIMIT

async def record_call(redis: Redis, pg: Pool, input_tokens: int, output_tokens: int):
    now = datetime.utcnow()
    hour_key = f"infralogs:llm:calls:{now.strftime('%Y-%m-%d-%H')}"
    day_key  = f"infralogs:llm:calls:{now.strftime('%Y-%m-%d')}"

    pipe = redis.pipeline()
    pipe.incr(hour_key); pipe.expire(hour_key, 7200)   # 2-hour TTL
    pipe.incr(day_key);  pipe.expire(day_key,  90000)  # 25-hour TTL
    await pipe.execute()

    # Haiku pricing (as of 2026): input $0.00025/1K, output $0.00125/1K tokens
    usd = (input_tokens / 1000 * 0.00025) + (output_tokens / 1000 * 0.00125)
    await pg.execute(
        """INSERT INTO llm_usage (date, hour, calls, input_tokens, output_tokens, estimated_usd)
           VALUES ($1, $2, 1, $3, $4, $5)
           ON CONFLICT (date, hour) DO UPDATE SET
             calls          = llm_usage.calls + 1,
             input_tokens   = llm_usage.input_tokens + EXCLUDED.input_tokens,
             output_tokens  = llm_usage.output_tokens + EXCLUDED.output_tokens,
             estimated_usd  = llm_usage.estimated_usd + EXCLUDED.estimated_usd""",
        now.date(), now.hour, input_tokens, output_tokens, usd
    )
```

### Usage in Anomaly Detector

```python
if not await within_budget(redis):
    logger.warning("detector.budget_exhausted", service=service)
    # Fall back to rule-based classification — still fires an alert, just without LLM enrichment
    return build_rule_only_alert(service, stats, enrichment_status="budget_exhausted")

response = await client.messages.create(...)
await record_call(redis, pg, response.usage.input_tokens, response.usage.output_tokens)
```

### Edge Cases & Failure Modes

1. **Redis unavailable during budget check:** Default to fail-closed — block the LLM call. Better to miss an enriched alert than to run up an unbounded bill.
2. **Pricing constants become stale:** Store Haiku pricing in env vars (`HAIKU_INPUT_PRICE_PER_1K`, `HAIKU_OUTPUT_PRICE_PER_1K`) so they can be updated without code changes.
3. **Budget resets at midnight UTC:** Key TTL handles this automatically — the day key expires after 25 hours.
4. **Multiple detector instances race on the counter:** Redis `INCR` is atomic. No locking needed — counter increments are safe across concurrent workers.

### System Design Concept: Graceful Degradation Under Resource Exhaustion

The pattern here is not "rate limiting" in the traditional sense — it is degrading to a cheaper path rather than hard-failing when a resource (API budget) is exhausted. Real observability platforms (Datadog AI, New Relic AI) all have per-org spend caps with the same behavior: when the AI budget is gone, the system continues working in a reduced mode. The key design decision: define what the degraded path is _before_ hitting the limit, not after.

---

## 16. Log Sampling with Adaptive Rate Control

**Status:** `PLANNED` | **File:** `shipper/sampling.py` | **Depends on:** Component 5

### Purpose

Reduces pipeline volume in steady state by sampling low-signal log levels. Automatically overrides to 100% sampling during incident windows detected by the anomaly detector. Without sampling, writing every INFO log at high throughput is expensive and adds almost no signal in steady state.

### Default Sample Rates

```python
DEFAULT_RATES = {
    "debug":    0.05,   # 5%  — almost no value in steady state
    "info":     0.10,   # 10% — high volume, low signal
    "warning":  0.50,   # 50% — moderate signal
    "error":    1.00,   # 100% — always capture
    "critical": 1.00,   # 100% — always capture
}
```

### Adaptive Override

```python
async def get_sample_rate(redis: Redis, service: str, level: str) -> float:
    # Active incident window overrides to 100% (set by anomaly detector)
    if await redis.exists(f"infralogs:sampling:{service}"):
        return 1.0

    # Per-level rate from Redis (can be changed at runtime without restart)
    stored = await redis.get(f"infralogs:sampling:rate:{level}")
    return float(stored) if stored else DEFAULT_RATES.get(level, 1.0)

def should_sample(rate: float) -> bool:
    return random.random() < rate
```

### Anomaly Detector Sets Incident Window

```python
# In detector/anomaly.py — when an anomaly is detected:
await redis.set(
    f"infralogs:sampling:{service}",
    "1",
    ex=600  # 10-minute window; detector renews while anomaly persists
)
```

### Stat Correction in Processor

When computing aggregate rates, sampled counts must be corrected:

```python
# If sample_rate=0.1 and we observed 5 errors, the unbiased estimate is 50
corrected_error_count = observed_errors / sample_rate
```

The `sample_rate` field on each log row (see Postgres schema) enables this correction.

### Edge Cases & Failure Modes

1. **Incident window expires mid-incident:** Anomaly detector must renew the TTL key every 30 seconds (its detection cycle) while the anomaly persists. If the detector restarts during an incident, the window expires in 10 minutes at most — acceptable.
2. **INFO log at 10% sampling during incident:** The incident override raises all levels to 100% regardless of `DEFAULT_RATES`.
3. **Aggregate stats are biased if correction is omitted:** The processor worker must always divide by `sample_rate` when computing rates. Document this invariant prominently — it is easy to miss.
4. **Sample rate changed to 0.0 by mistake:** Cap rate at minimum 0.01 (1%) in the setter to prevent completely silencing a log level.

### System Design Concept: Head-based vs Tail-based Sampling

**Head-based sampling** (what InfraLogs uses): decide at ingestion time whether to keep the message. Fast and cheap — no buffering needed. Blind to the outcome — you don't know yet whether this request will error.

**Tail-based sampling** (OpenTelemetry's approach): buffer all spans, make the sampling decision after the trace completes. Can guarantee 100% capture of erroring traces. Requires significant memory to hold open traces.

InfraLogs uses head-based for INFO/DEBUG (outcome doesn't matter) and 100% capture for ERROR/CRITICAL (outcome matters). The adaptive override bridges the gap: when an incident is detected, switch to 100% capture proactively.

---

## 17. SLO Tracker + Error Budget Monitoring

**Status:** `PLANNED` | **File:** `slo/tracker.py` | **Depends on:** Component 8

### Purpose

Computes per-service error rate and p99 latency every 5 minutes against configured SLO targets. Tracks error budget consumption and fires proactive "burn rate" alerts when the budget is being consumed faster than steady-state. Answers: "are we on track to meet our SLO this month?"

### SLO Configuration

```yaml
# slos.yaml — committed to repo, not an env var (it is not a secret)
payment:
  error_rate_slo: 0.02 # 2% max error rate over 30-day rolling window
  p99_latency_ms_slo: 400
  window_days: 30

user:
  error_rate_slo: 0.02
  p99_latency_ms_slo: 350
  window_days: 30

order:
  error_rate_slo: 0.03
  p99_latency_ms_slo: 500
  window_days: 30
```

### Computation (runs every 5 minutes via APScheduler)

```python
async def compute_slo_snapshot(service: str, slo: SLOConfig, pg: Pool):
    rows = await pg.fetch(
        """SELECT level, latency_ms FROM logs
           WHERE service = $1
             AND timestamp > now() - ($2 || ' days')::interval
             AND retention_tier IN ('hot', 'warm')""",
        service, slo.window_days
    )
    if not rows:
        return  # No data yet

    total = len(rows)
    errors = sum(1 for r in rows if r["level"] == "error")
    error_rate = errors / total
    latencies = sorted(r["latency_ms"] for r in rows if r["latency_ms"] is not None)
    p99 = latencies[int(len(latencies) * 0.99)] if latencies else 0.0

    # Error budget: fraction of requests allowed to fail over the window
    budget_total = (1 - slo.error_rate_slo) * total  # allowed successes
    # Actually: error budget = allowed_errors / total_window_seconds
    # Simpler: remaining% = (allowed_errors - actual_errors) / allowed_errors
    allowed_errors = slo.error_rate_slo * total
    remaining_pct = max(0.0, (allowed_errors - errors) / allowed_errors * 100) if allowed_errors > 0 else 100.0

    await pg.execute(
        """INSERT INTO slo_snapshots (service, computed_at, error_rate, p99_latency_ms, budget_remaining_pct)
           VALUES ($1, now(), $2, $3, $4)""",
        service, error_rate, p99, remaining_pct
    )

    # Burn rate alerting
    steady_state_rate = slo.error_rate_slo  # expected error rate if at SLO boundary
    actual_rate = error_rate
    burn_rate = actual_rate / steady_state_rate if steady_state_rate > 0 else 0

    if burn_rate >= 10:
        await fire_burn_rate_alert(service, burn_rate, remaining_pct, severity="high")
    elif burn_rate >= 2:
        await fire_burn_rate_alert(service, burn_rate, remaining_pct, severity="medium")
```

### System Design Concept: SLO/SLI/Error Budget + Burn Rate

**SLI (Service Level Indicator):** The measured metric — `actual_error_rate = errors / total`.  
**SLO (Service Level Objective):** The target — `error_rate < 2%`.  
**Error budget:** What you're allowed to consume — `0.02 × window_seconds`. When it's gone, no more risky deploys.  
**Burn rate:** How fast you're consuming the budget — `actual_rate / slo_rate`. A burn rate of 10× means you'll exhaust the month's budget in 3 days. This is from the Google SRE book and is what makes alerting actionable: a 10× burn rate is an incident even if the raw error rate looks low in absolute terms.

---

## 18. Log Retention Policy + Tiered Compaction

**Status:** `PLANNED` | **File:** `maintenance/compaction.py` | **Depends on:** Component 8

### Purpose

Prevents the Postgres `logs` table from growing unbounded. Rows move through hot → warm → cold tiers based on age, and are hard-deleted past the cold cutoff. Rows pinned by alerts are exempt from deletion.

### Tier Definitions

| Tier    | Age   | Query frequency | Storage cost |
| ------- | ----- | --------------- | ------------ |
| hot     | 0–24h | High            | Full row     |
| warm    | 1–7d  | Medium          | Full row     |
| cold    | 7–30d | Low             | Full row     |
| deleted | >30d  | None            | —            |

Rows with `pinned_by_alert IS NOT NULL` are never deleted, regardless of age.

### Compaction Job (runs nightly at 02:00 UTC)

```python
async def run_compaction(pg: Pool):
    start = time.monotonic()

    # hot → warm
    r1 = await pg.execute(
        """UPDATE logs SET retention_tier = 'warm'
           WHERE retention_tier = 'hot'
             AND created_at < now() - interval '1 day'
             AND pinned_by_alert IS NULL"""
    )

    # warm → cold
    r2 = await pg.execute(
        """UPDATE logs SET retention_tier = 'cold'
           WHERE retention_tier = 'warm'
             AND created_at < now() - interval '7 days'
             AND pinned_by_alert IS NULL"""
    )

    # delete cold past cutoff
    r3 = await pg.execute(
        """DELETE FROM logs
           WHERE retention_tier = 'cold'
             AND created_at < now() - interval '30 days'
             AND pinned_by_alert IS NULL"""
    )

    # Vacuum to reclaim space from deleted rows
    await pg.execute("VACUUM ANALYZE logs")

    logger.info("compaction.done",
        hot_to_warm=r1, warm_to_cold=r2, deleted=r3,
        duration_ms=(time.monotonic() - start) * 1000)
```

Configure with env vars: `LOG_RETENTION_HOT_HOURS=24`, `LOG_RETENTION_WARM_DAYS=7`, `LOG_RETENTION_COLD_DAYS=30`.

### Edge Cases & Failure Modes

1. **Compaction job runs during peak traffic:** The `UPDATE` and `DELETE` statements acquire row locks. Run compaction during off-peak hours (02:00 UTC) and use `LIMIT 10000` per batch to avoid holding locks too long.
2. **`VACUUM` blocks concurrent writes:** Use `VACUUM ANALYZE` (non-blocking autovacuum mode), not `VACUUM FULL`.
3. **Alert deleted before its pinned logs:** The `pinned_by_alert` FK prevents this — Postgres will reject the alert deletion if logs still reference it. Delete logs first, then the alert (in a transaction).
4. **Retention config changed mid-week:** Old rows that should have been cold are still warm. The next compaction cycle corrects them — no manual intervention needed.

---

## 19. Stream Replay / Reprocessing

**Status:** `PLANNED` | **File:** `processor/replay.py` | **Depends on:** Components 6, 7

### Purpose

Re-consume Redis Stream messages from a past offset or timestamp and re-run the processing pipeline. Used after fixing a processor bug to backfill correct enrichments into Postgres. This is the operational escape hatch when derived state (Postgres rows) needs to be regenerated from the source of truth (Redis Stream).

### CLI Interface

```bash
# Replay from a specific timestamp
python -m processor.replay --from-timestamp "2026-12-20T10:00:00Z"

# Replay from a specific Redis message ID
python -m processor.replay --from-id "1703070000000-0"

# Replay in enrich-only mode (re-run enrichment, skip re-insert)
python -m processor.replay --from-timestamp "2026-12-20T10:00:00Z" --mode enrich_only

# Dry run — show what would be replayed without writing
python -m processor.replay --from-timestamp "2026-12-20T10:00:00Z" --dry-run
```

### Implementation

```python
async def replay(from_id: str, mode: str, redis: Redis, pg: Pool, dry_run: bool = False):
    logger.info("replay.start", from_id=from_id, mode=mode, dry_run=dry_run)
    processed = 0
    last_id = from_id

    while True:
        # Read in batches — not via consumer group, direct XRANGE
        messages = await redis.xrange("infralogs:logs", min=last_id, count=100)
        if not messages:
            break

        for msg_id, fields in messages:
            try:
                event = LogEvent(**fields)
                enriched = enrich(event)
                enriched.reprocessed = True
                enriched.original_id = generate_stable_id(event)

                if not dry_run:
                    # Upsert — if original_id row exists, update enrichment fields
                    await pg.execute(
                        """INSERT INTO logs (...) VALUES (...)
                           ON CONFLICT (original_id) DO UPDATE SET
                             enriched_fields = EXCLUDED.enriched_fields,
                             reprocessed = true""",
                        *enriched.values()
                    )
                processed += 1
            except Exception as e:
                logger.error("replay.failed", msg_id=msg_id, error=str(e))

        last_id = messages[-1][0]  # advance cursor

    logger.info("replay.done", processed=processed, dry_run=dry_run)
```

### System Design Concept: Event Sourcing

The Redis Stream is the source of truth. The Postgres rows are a _projection_ of that stream — derived state computed by the processor worker. If the projection logic was wrong (a bug in `enrich()`), the projection is wrong, but the source of truth is intact. Replay re-derives the projection from the source, correcting the bug's effects. This is the foundational idea behind event sourcing and is why Kafka is used as an audit log in many architectures: the ability to replay from any point in time means derived state is always recoverable.

---

## 20. Trace ID Propagation Middleware

**Status:** `PLANNED` | **File:** `shared/middleware.py` | **Depends on:** nothing — build before Component 5

### Purpose

Generates a `trace_id` on every incoming request and injects it into the structlog context so all log lines emitted during that request automatically carry the same `trace_id`. This is the prerequisite for the cross-service correlator (Component 10). Without `trace_id`, correlation can only use temporal proximity, which has lower confidence.

### Implementation

```python
# shared/middleware.py
import uuid
import structlog
from starlette.middleware.base import BaseHTTPMiddleware

class TraceIDMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request, call_next):
        # Propagate incoming trace_id or generate a new one
        trace_id = request.headers.get("X-Trace-ID") or str(uuid.uuid4())
        structlog.contextvars.bind_contextvars(trace_id=trace_id)
        try:
            response = await call_next(request)
        finally:
            structlog.contextvars.clear_contextvars()
        response.headers["X-Trace-ID"] = trace_id
        return response
```

Add to every service's `main.py`:

```python
from shared.middleware import TraceIDMiddleware
app.add_middleware(TraceIDMiddleware)
```

### Notes

- `structlog.contextvars` binds to the current async context — all subsequent `logger.info(...)` calls in the same request automatically include `trace_id` without passing it explicitly.
- If the upstream caller passes `X-Trace-ID`, propagate it. This enables end-to-end tracing: a frontend → user-service → payment-service call chain shares one `trace_id`.
- Must be built and deployed before the log shipper is built, or historical logs will have no `trace_id`.

---

## 21. Health Check Endpoints

**Status:** `PLANNED` | **Affects:** All services

### Purpose

Liveness and readiness probes on each service. Docker uses these for `healthcheck` directives; Kubernetes uses them for liveness and readiness gates. Without them, Docker has no way to know if a container is actually serving traffic.

### Implementation (add to every service)

```python
@app.get("/health/live")
async def liveness():
    # Always returns 200 if the process is running
    return {"status": "ok", "service": SERVICE_NAME}

@app.get("/health/ready")
async def readiness():
    # Returns 200 only if dependencies are reachable
    checks = {}
    try:
        await redis.ping()
        checks["redis"] = "ok"
    except Exception:
        checks["redis"] = "unavailable"

    if all(v == "ok" for v in checks.values()):
        return {"status": "ok", "checks": checks}
    raise HTTPException(503, {"status": "unavailable", "checks": checks})
```

### Docker Compose

```yaml
healthcheck:
  test: ["CMD", "curl", "-sf", "http://localhost:8000/health/live"]
  interval: 10s
  timeout: 5s
  retries: 3
  start_period: 15s
```

### Concept: Liveness vs Readiness

**Liveness:** Is the process alive? Fails only if the process is deadlocked or corrupted. A failing liveness probe triggers a container restart.  
**Readiness:** Is the process ready to serve traffic? Can fail temporarily while Redis reconnects after a restart. A failing readiness probe removes the container from the load balancer rotation without restarting it. The distinction matters: restarting a container that is healthy but whose dependency is temporarily unavailable makes the situation worse, not better.

---

## 22. Admin CLI

**Status:** `PLANNED` | **File:** `cli/admin.py`

### Purpose

Command-line tool for inspecting and managing the pipeline without direct Redis or Postgres access. Used by on-call engineers during incident response and by developers debugging the pipeline.

### Commands

```bash
# DLQ management
python -m cli.admin dlq list                     # last 20 DLQ entries
python -m cli.admin dlq replay --id <msg-id>     # replay one entry
python -m cli.admin dlq flush --confirm          # discard all entries

# Pipeline status
python -m cli.admin stream stats                 # stream lengths + consumer lag
python -m cli.admin stream replay --from "2026-12-20T10:00:00Z"

# LLM budget
python -m cli.admin budget status                # calls and cost today/this hour
python -m cli.admin budget reset --confirm       # reset hourly counter (use carefully)

# SLO
python -m cli.admin slo status                   # per-service SLO health
python -m cli.admin slo history --service payment --days 7

# Alerts
python -m cli.admin alerts list --open           # open alerts
python -m cli.admin alerts ack --id <alert-id>   # acknowledge an alert
```

### Implementation Notes

- Use `click` for argument parsing (`uv add click`)
- All commands read config from env vars only — no credentials in CLI arguments
- Commands that modify state (flush, reset, ack) require `--confirm` flag to prevent accidents
- Output in table format for lists, JSON for single-item queries (`--json` flag)

---

## 23. Ingestion API

**Status:** `PLANNED` | **File:** `ingestion/api.py` | **Port:** 8010

### Purpose

An HTTP endpoint that accepts log payloads from non-Docker sources: cloud functions, external services, batch jobs, mobile SDKs. Applies the same PII scrubbing and schema validation as the log shipper, then writes to `infralogs:logs`. Makes InfraLogs usable as a general-purpose log sink, not just a Docker-local tool.

### Endpoint

```
POST /ingest
Content-Type: application/json
X-API-Key: <api-key>

# Single event
Body: LogEvent JSON

# Batch (up to 1000 events)
Body: [LogEvent, LogEvent, ...]
```

### Security Requirements

- API key authentication on every request — validate against a key stored in Redis (`SET infralogs:api-keys:<key> <name> EX <ttl>`)
- Rate limit per API key: 1000 events/minute using Redis sliding window counter
- Same PII scrubber and schema validation as the log shipper — no bypass
- TLS termination at reverse proxy (nginx/caddy) — the ingestion API itself does not handle TLS
- Request body size cap: 10MB maximum, reject with 413 otherwise

---

## 24. Integration Test Harness

**Status:** `PLANNED` | **File:** `tests/integration/`

### Purpose

End-to-end tests that verify the full pipeline from log ingestion to alert generation. Runs against real Docker containers (not mocks) to catch the class of bugs that only appear at integration boundaries: Redis stream format mismatches, Postgres constraint violations, Haiku response parsing failures.

### Test Cases

```python
# tests/integration/test_pipeline.py

async def test_log_flows_from_service_to_postgres():
    # 1. Hit payment service
    # 2. Wait up to 5 seconds
    # 3. Assert log row appears in Postgres with correct fields

async def test_error_rate_spike_triggers_alert():
    # 1. Insert 100 synthetic error log rows for payment service (last 5 min)
    # 2. Run anomaly detector manually
    # 3. Assert alert row in Postgres

async def test_pii_does_not_reach_redis():
    # 1. POST to /user/register with real email
    # 2. XRANGE infralogs:logs - +
    # 3. Assert no log entry contains the raw email string

async def test_dlq_receives_malformed_message():
    # 1. XADD infralogs:logs directly with invalid schema
    # 2. Wait for processor worker to consume it
    # 3. Assert message appears in infralogs:dlq, not in Postgres logs table

async def test_idempotency():
    # 1. Write a known LogEvent to Redis Stream twice (same content, different msg_id)
    # 2. Wait for processor to consume both
    # 3. Assert only one row in Postgres logs table
```

### Setup

```yaml
# docker-compose.test.yml — spins up full stack for integration tests
# Separate from development compose — uses test database, ephemeral Redis
```

---

## Build Order

The order below respects all dependency constraints:

```
Phase 0 — Foundation (before anything else)
  20. Trace ID Middleware     → all services need this before log shipper
  21. Health Checks           → Docker healthcheck before services marked ready
  13. Schema Versioning       → LogEvent model needed by shipper and processor

Phase 1 — Security Fixes (before log shipper)
  Apply SECURITY.md C-01, C-02, H-01, H-02, H-03, H-04 to all 3 services

Phase 2 — Core Pipeline
  6.  Redis Streams Layer     → queue infrastructure
  5.  Log Shipper             → reads containers, writes to Redis
  14. Dead Letter Queue       → build alongside shipper and processor
  8.  Postgres Schema         → before processor workers
  7.  Processor Workers       → consume Redis, write Postgres
  16. Log Sampling            → extend shipper after it is working

Phase 3 — Intelligence
  15. LLM Cost Budgeting      → must exist before anomaly detector
  9.  Anomaly Detector        → after processor + budget guard
  10. Cross-service Correlator→ after anomaly detector
  11. Alert Manager           → after correlator

Phase 4 — Observability + Infrastructure
  17. SLO Tracker             → after Postgres has real data
  18. Log Retention           → after table starts filling up
  19. Stream Replay           → after first processor bug is fixed
  12. WebSocket Dashboard     → after alert manager
  22. Admin CLI               → after Redis and Postgres exist
  23. Ingestion API           → after core pipeline is stable
  24. Integration Test Harness→ build incrementally alongside each component
```
