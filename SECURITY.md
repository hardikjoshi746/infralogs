# InfraLogs — Security Reference

This file is for agents and contributors. Before writing any code for this project, read the relevant sections below. Every finding here came from a security audit of the codebase on 2026-12-21.

---

## Ground Rules

1. **Never log PII.** Email, name, password, card number — none of it. Log a hashed or anonymized identifier instead.
2. **Never commit secrets.** API keys, webhook URLs, DB passwords go in env vars or Docker secrets only.
3. **Never trust user input.** All string fields need `min_length`, `max_length`, and value constraints via Pydantic `Field(...)`.
4. **Never run containers as root.** All Dockerfiles must include a non-root `USER`.
5. **Parameterized queries only.** No raw SQL constructed from log content or user input, ever.

---

## Open Vulnerabilities (unresolved as of audit)

Fix these before the next build step. Items marked **[PRE-STEP-3]** must be resolved before the log shipper is built.

### CRITICAL

| ID | Location | Issue | Fix |
|----|----------|-------|-----|
| C-01 | `services/user/main.py` | Passwords accepted with no hashing, no length validation | Add `Field(..., min_length=8, max_length=128)`, hash on receipt with bcrypt |
| C-02 | `services/user/main.py` | `email` and `name` logged in plaintext on every request **[PRE-STEP-3]** | Replace with `hashlib.sha256(value.encode()).hexdigest()[:12]` before logging |
| C-03 | `docker-compose.yml` | `- .:/app` bind-mounts entire host directory into containers | Change to `- ./services:/app/services:ro` |
| C-04 | repo root | `a.py` (personal interview prep file) present in project directory | Add to `.gitignore`, delete from working directory |

### HIGH

| ID | Location | Issue | Fix |
|----|----------|-------|-----|
| H-01 | All services — Pydantic models | No value constraints: negative amounts, negative quantities accepted | Add `gt=0`, `le=1_000_000` constraints via `Field(...)` on all numeric fields |
| H-02 | All services — all `str` fields | Unbounded strings enable log injection and OOM DoS | Add `min_length=1`, `max_length=N` to every string field |
| H-03 | `Dockerfile` | No `USER` directive — containers run as root | Add `RUN addgroup --system app && adduser --system --ingroup app app` + `USER app` |
| H-04 | `docker-compose.yml` | No memory/CPU limits — OOM can take down host | Add `deploy.resources.limits` (memory: 256M, cpus: 0.5) per service |
| H-05 | All services | No authentication on any endpoint | Acceptable for local demo; required before any network exposure or real data |
| H-06 | `pyproject.toml` | Dependencies use `>=` with no upper bound | Add upper bounds: `fastapi>=0.165.0,<1.0` or rely on locked `uv.lock` with CI freeze |

### MEDIUM

| ID | Location | Issue | Fix |
|----|----------|-------|-----|
| M-01 | `docker-compose.yml` | Ports bind to `0.0.0.0` — services exposed to public internet on a VPS | Use `"127.0.0.1:8001:8000"` for local dev; put behind reverse proxy for production |
| M-02 | All services | No CORS middleware configured | Add `CORSMiddleware` with explicit `allow_origins` before dashboard (Step 9) |
| M-03 | `docker-compose.yml` | All services on the same Docker network — no segmentation | Define separate `frontend` / `backend` networks before adding Redis and Postgres |
| M-04 | All services | No request body size limit | Configure uvicorn `--limit-max-header-size` or add middleware |
| M-05 | All services | Swagger UI (`/docs`, `/redoc`) enabled by default | Set `docs_url=None, redoc_url=None` in production `FastAPI()` |

### LOW

| ID | Issue | Fix |
|----|-------|-----|
| L-01 | No `/health` endpoint on any service | Add `GET /health` returning `{"status": "ok"}` + `healthcheck` in docker-compose |
| L-02 | Error responses use hardcoded strings | Use structured error codes instead |
| L-03 | No `trace_id` / `request_id` generated or propagated | Must be added before log shipper (Step 3) — correlation requires it |
| L-04 | `.claude/` directory not in `.gitignore` | Add `.claude/` to `.gitignore` |

---

## README vs Reality

The README's "Security" section describes six controls as if they are implemented. **None exist in the codebase yet.** When building these, do not re-document them as implemented until they are.

| README Claim | Status | Notes |
|---|---|---|
| PII Scrubber (`REDACT_PATTERNS` regex dict) | Not built | Build as first step of Log Shipper (Step 3), before any Redis write |
| Schema Allowlist (drop unknown fields) | Not built | Implement via shared Pydantic `LogEvent` model in `shared/log_schema.py` |
| Anonymization (email → `user_4f2a@domain.com`) | Not built | Required before any log leaves the shipper |
| LLM Payload Audit (Shannon entropy check) | Not built | Must exist before the first Haiku call in Anomaly Detector (Step 6) |
| Field-level Encryption in Postgres | Not built | Must be designed into the schema from day one — cannot be retrofitted |
| Audit Log (append-only access tracking table) | Not built | Required before dashboard (Step 9) |

---

## Per-Step Security Requirements

Requirements that must be built into each upcoming component, not added after.

### Step 3 — Log Shipper

- **PII scrubber runs before any Redis write.** No exceptions. The services currently log email and name in plaintext.
- Validate and sanitize each log line's JSON before parsing. Treat container stdout as untrusted input.
- Rate-limit log ingestion per container to prevent log-bomb DoS from a compromised service.
- The `trace_id` / `request_id` field (L-03) must exist before the shipper is built, or cross-service correlation is impossible.

### Step 4 — Redis Streams

- Redis must require auth (`requirepass` or ACL rules). Default Redis has no password.
- Enable TLS on the Redis connection if Redis runs on a separate host.
- Set `MAXLEN` on all streams to prevent unbounded memory growth.
- Consumer group names must not be predictable — a rogue consumer joining the group can steal messages.

### Step 5 — Processor Workers + Postgres

- Parameterized queries for all Postgres writes — no SQL constructed from log content.
- Design the schema with encrypted columns from day one (see README claim above).
- Idempotency keys must be cryptographically generated (e.g., `uuid4()`), never derived from user-controlled input.
- Postgres credentials come from environment variables only — never hardcoded, never in `docker-compose.yml`.
- DLQ entries inherit the same PII scrubbing as the main pipeline — a failed log is not exempt from data hygiene.

### Step 6 — Anomaly Detector (Claude Haiku)

- LLM payload audit (entropy check for high-entropy strings) must run before every `messages.create()` call.
- Strip all PII before constructing the prompt. Send patterns and counts, not raw values: `"email_field_present: true"` not `"alice@example.com"`.
- Anthropic API key comes from Docker secrets or environment variables — never in `docker-compose.yml` or committed to git.
- Implement the token rate limiter (see `CLAUDE.md` critical features) before this step goes live.

### Step 7 — Cross-service Correlator

- Correlation by `trace_id` must never expose PII in the correlation output. Link events by ID, not by user identity.
- The correlator reads from Postgres — ensure it uses a read-only DB role, not the write credentials.

### Step 8 — Alert Manager

- Slack/PagerDuty webhook URLs are secrets — same handling as the Anthropic API key.
- Scrub PII from alert content before delivery. An alert reading "user alice@example.com failed payment" sent to Slack violates data minimization.
- Circuit breaker must have a maximum backlog size — unbounded in-memory queuing when Slack is down is a DoS vector.
- Leader election means only one instance sends notifications — the others must not silently queue duplicates.

### Step 9 — WebSocket Dashboard

- WebSocket connections must be authenticated. An unauthenticated WebSocket endpoint is a real-time firehose of all log data to anyone who finds it.
- Rate-limit WebSocket connections per client.
- The dashboard must enforce the anonymization layer at render time — never display raw PII even if it somehow makes it to Postgres.

---

## Patterns to Follow

### Anonymize before logging (not after)

```python
import hashlib

def anonymize(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()[:12]

# In any service that handles user data:
logger.info("user.request", email_hash=anonymize(request.email), service="user")
```

### Pydantic field constraints (required on all models)

```python
from pydantic import BaseModel, Field

class PaymentRequest(BaseModel):
    user_id: str = Field(..., min_length=1, max_length=64)
    amount: float = Field(..., gt=0, le=1_000_000)

class CreateUser(BaseModel):
    name: str = Field(..., min_length=1, max_length=128)
    email: str = Field(..., min_length=5, max_length=254)
    password: str = Field(..., min_length=8, max_length=128)
```

### Non-root Dockerfile pattern

```dockerfile
RUN addgroup --system app && adduser --system --ingroup app app
USER app
```

### Container resource limits (docker-compose)

```yaml
deploy:
  resources:
    limits:
      memory: 256M
      cpus: '0.5'
```

### Secrets via environment variables

```yaml
# docker-compose.yml
environment:
  - ANTHROPIC_API_KEY=${ANTHROPIC_API_KEY}
  - POSTGRES_PASSWORD=${POSTGRES_PASSWORD}
  - REDIS_PASSWORD=${REDIS_PASSWORD}
```

Never hardcode these values in `docker-compose.yml` directly.

### LLM payload audit before every Haiku call

```python
import math
from collections import Counter

def shannon_entropy(text: str) -> float:
    counts = Counter(text)
    length = len(text)
    return -sum((c / length) * math.log2(c / length) for c in counts.values())

def is_safe_for_llm(payload: str) -> bool:
    return shannon_entropy(payload) <= 4.5

# Usage:
if not is_safe_for_llm(log_content):
    logger.warning("llm.payload_audit.blocked", reason="high_entropy_content")
    return  # do not call Haiku
```

---

## What's Safe Right Now

These controls already exist and should be preserved:

- Pydantic models on all endpoints (basic type enforcement, malformed JSON rejected)
- `structlog` JSON renderer (escapes newlines, safer than string interpolation)
- Anonymous `.venv` volume in docker-compose (prevents bind mount from clobbering container deps)
- `uv.lock` present (pins exact versions when used with `--frozen`)
- No secrets hardcoded anywhere in the current codebase
- `.gitignore` covers Python bytecode, build artifacts, and virtual environments