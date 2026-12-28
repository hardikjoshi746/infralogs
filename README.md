# InfraLogs

A self-hosted log intelligence platform. Point any services at it and get real-time anomaly detection, cross-service error correlation, and LLM-generated root cause analysis — all on a $5 VPS.

## Why This Exists

Datadog costs $15–23/host/month. CloudWatch tells you there's an error spike. Neither tells you **why it happened or what to do**.

InfraLogs is a self-hosted alternative that goes further: it correlates errors across services using trace IDs, runs Claude Haiku on anomalies, and delivers alerts with an explanation and a fix suggestion — not just a graph.

## What You Get That Others Don't

| | InfraLogs | Loki + Grafana | Datadog / New Relic | ELK Stack |
|---|---|---|---|---|
| Self-hosted | Yes | Yes | No | Yes |
| LLM root cause analysis | Yes | No | No | No |
| Cross-service correlation | Yes | Manual | Yes | Manual |
| Fix suggestions | Yes | No | No | No |
| Cost | ~$5/mo VPS | Free (heavy) | $15–23/host/mo | Free (very heavy) |

---

## Project Status

| Step | Component | Status |
|------|-----------|--------|
| 1 | Demo services (payment, user, order) | Done |
| 2 | Shared Dockerfile + docker-compose | Done |
| — | Shared middleware (trace ID, rate limit, concurrency, body size) | Done |
| — | Shared log schema (`LogEvent` + schema versioning model) | Done |
| — | Security hardening (PII anonymization, DDoS protection, data leak fixes) | Done |
| 3 | Log shipper | Done |
| 4 | Redis Streams + consumer groups | Done |
| 5 | Processor workers + Postgres schema | Done |
| 6 | Anomaly detector (Claude via Agent SDK) | Done |
| 7 | Cross-service correlator | Planned |
| 8 | Alert manager | Planned |
| 9 | WebSocket dashboard | Planned |
| — | Dead letter queue | Done |
| — | LLM cost budgeting + token rate limiter | Done |
| — | Log sampling with adaptive rate control | Done (adaptive sampling on high/critical) |
| — | SLO tracker + error budget monitoring | Planned |
| — | Log retention policy + tiered compaction | Planned |
| — | Stream replay / reprocessing from checkpoint | Planned |

---

## What's Built

### Three fake microservices

Realistic log-generating services included out of the box. Each simulates real latency (50–500ms) and a 20% random error rate. Any service writing structured JSON logs to stdout works — these are just the starting point.

| Service | Port | Endpoints |
|---------|------|-----------|
| payment | 8001 | `POST /payment/process` |
| user | 8002 | `POST /user/register`, `POST /user/login` |
| order | 8003 | `POST /order/create`, `GET /order/{order_id}` |

All three are FastAPI apps using `structlog` for structured JSON output. Each request logs `service`, `status`, and `latency_ms` on every response. PII is anonymized at the source using HMAC-SHA256 — raw emails, names, and user IDs never appear in logs.

**Example log line from payment service:**
```json
{
  "event": "payment.success",
  "log_level": "info",
  "service": "payment",
  "user_id_hash": "a3f12b9c1d4e8f2a",
  "status": "success",
  "latency_ms": 213.4,
  "trace_id": "3f1a9c2b-ad8e-440a-a290-e272b87c8e77"
}
```

### Shared middleware (`shared/`)

A `shared/` module provides security and observability primitives used by all three services:

| Module | What it does |
|--------|-------------|
| `shared/middleware.py` | `TraceIDMiddleware` — generates/propagates `X-Trace-ID` on every request; `RequestSizeLimitMiddleware` — 413 on body > 64KB; `ConcurrencyLimitMiddleware` — 503 when > 100 in-flight requests; `RateLimitMiddleware` — token bucket, 10 req/s per IP, burst of 20 |
| `shared/log_schema.py` | `LogEvent` Pydantic model — the canonical envelope all pipeline components validate against, with `schema_version` for forward compatibility |
| `shared/security.py` | `anonymize()` — HMAC-SHA256 with a secret key, 16-char hex output; `safe_trace_id()` — validates client-supplied trace IDs against an allowlist pattern |

All middleware is implemented as pure ASGI (not `BaseHTTPMiddleware`) to avoid per-request memory copies under load.

### Shared Docker setup

A single `Dockerfile` at the repo root serves all three services. The `ARG SERVICE` build argument selects which service to run — no per-service Dockerfiles, no duplication. Containers run as a non-root `app` user.

```dockerfile
ARG SERVICE
RUN groupadd --system app && useradd --system --gid app --create-home app \
    && chown -R app:app /app
USER app
CMD uv run uvicorn services.${SERVICE}.main:app \
    --host 0.0.0.0 --port 8000 --no-server-header \
    --limit-concurrency 200 --timeout-keep-alive 5
```

`docker-compose.yml` builds all three with the correct `SERVICE` arg, maps them to ports 8001–8003 (localhost-only), enforces 256MB memory and 0.5 CPU limits per container, and caps Docker log files at 10MB × 3 files to prevent disk exhaustion under load.

---

## Running Locally

```bash
docker compose up --build
```

Services come up at:
- http://localhost:8001 — payment
- http://localhost:8002 — user
- http://localhost:8003 — order

Hit any endpoint to generate log traffic:

```bash
# Payment
curl -X POST http://localhost:8001/payment/process \
  -H "Content-Type: application/json" \
  -d '{"user_id": "u_1", "amount": 49.99}'

# User register
curl -X POST http://localhost:8002/user/register \
  -H "Content-Type: application/json" \
  -d '{"name": "Alice", "email": "alice@example.com", "password": "secret123"}'

# Order create
curl -X POST http://localhost:8003/order/create \
  -H "Content-Type: application/json" \
  -d '{"user_id": "u_1", "item": "widget", "quantity": 2, "price": 9.99}'
```

About 1 in 5 requests will return a 500 — that's intentional. That's the error traffic the pipeline will detect and analyze.

---

## Architecture

```
        Local                        Cloud
─────────────────────    ──────────────────────────────
[Docker stdout]          [Log Drain]  [Cloud Agent]  [OTEL Collector]
       \                      |             |               /
        \                     |             |              /
         ──────────── Ingestion Layer ──────────────────
                (schema allowlist, PII scrubber,
                 anonymization, trace_id attach)
                                  |
                           Redis Streams
                         (persistent queue,
                          consumer groups)
                                  |
                        Processor Workers
                       (parse, enrich, store)
                                  |
                              Postgres
                          (logs + alerts)
                                  |
              ┌───────────────────┴────────────────────┐
              |                                        |
     Rule-based Filter                Cross-service Correlator
              |                         (links by trace_id)
              └───────────────────┬────────────────────┘
                                  |
                        Anomaly Detector
                     (LLM payload audit → Claude Haiku
                           + semantic cache)
                                  |
                         Alert Manager
                      (dedup, batch, explain)
                                  |
               ┌──────────────────┴──────────────────┐
          Slack / PagerDuty              WebSocket Dashboard
```

The pipeline after Redis Streams is identical regardless of log source — Docker vs. cloud is purely an ingestion concern.

---

## What's Coming

### Log Shipper (`shipper/`)

Reads stdout from all labeled containers via the Docker socket, parses each line against the `LogEvent` schema, and writes valid events to a Redis Stream. Invalid lines (tracebacks, plain text) are skipped with a warning — the shipper never crashes on bad input.

```
Docker socket → docker-py → parser.py → LogEvent validation → XADD logs *
```

| File | What it does |
|------|-------------|
| `shipper/docker_watcher.py` | Discovers labeled containers, one background thread per container, reconnects on failure |
| `shipper/parser.py` | Raw bytes → JSON → LogEvent, 3-stage validation with truncated warning on failure |
| `shipper/redis_client.py` | `XADD` with `MAXLEN ~ 100000`, creates consumer group `processors` on first run |

Container discovery uses labels (`infralogs.collect=true`) — add a new service and the shipper picks it up automatically within 10 seconds. No code changes.

### Redis Streams

`logs` stream holds up to 100k entries before trimming oldest. The `processors` consumer group is created on shipper startup with `BUSYGROUP` handling for safe restarts.

```bash
# Inspect the stream
docker exec infralogs-redis-1 redis-cli XLEN logs
docker exec infralogs-redis-1 redis-cli XRANGE logs - + COUNT 5
```

Each entry is a flat key-value map with `service`, `event`, `level`, `timestamp`, `trace_id`, `schema_version`, and `payload`. The Redis message ID (`1798064087526-0`) embeds the Unix millisecond timestamp — entries are chronologically ordered by design.

---

### Processor Workers (`processor/`)

Consume from the `logs` Redis Stream, parse flat fields back to typed `LogEvent`, and persist to Postgres. Three reliability guarantees:

- **Idempotency** — `redis_message_id` is a `UNIQUE` constraint in Postgres. `ON CONFLICT DO NOTHING` on insert means reprocessing a message on retry (after crash, rebalance, or restart) is a safe no-op.
- **Dead letter queue** — messages unprocessable after `MAX_DELIVERY_COUNT=3` deliveries are routed to the `dlq` stream with `dlq_reason`, `dlq_original_id`, and `dlq_routed_at` for diagnosis. Never silently dropped.
- **Crash recovery** — `XAUTOCLAIM` reclaims messages that have been pending (unACKed) for >30s — the crash scenario where a worker died after reading but before ACKing.

| File | What it does |
|------|-------------|
| `processor/migrations/001_initial.sql` | `logs` table (redis_message_id UNIQUE, payload JSONB, retention_tier) + `alert_history` for future Alert Manager |
| `processor/db.py` | asyncpg pool, `pg_advisory_xact_lock` for concurrent migration safety, `insert_log()` returning True/False for insert vs duplicate |
| `processor/worker.py` | XREADGROUP loop, XPENDING delivery count check, DLQ routing, XAUTOCLAIM crash recovery, graceful shutdown via asyncio.Event |
| `processor/main.py` | SIGTERM/SIGINT → shutdown_event, consumer_name from WORKER_ID env or hostname |

```bash
# Check how many logs are in Postgres
docker exec infralogs-postgres-1 psql -U infralogs -c "SELECT service, count(*) FROM logs GROUP BY service ORDER BY service;"

# Inspect the DLQ
docker exec infralogs-redis-1 redis-cli XLEN dlq
docker exec infralogs-redis-1 redis-cli XRANGE dlq - + COUNT 5
```

---

### Anomaly Detector (`detector/`)

Two-stage pipeline — rule filter first, LLM only on flagged windows:

**Stage 1 — Rule filter (zero cost)**
Queries the last 5 minutes of logs per service. Flags if error rate ≥ 10% or p99 latency ≥ 1000ms (env-configurable). No LLM call if the window is clean.

**Stage 2 — LLM analysis (Claude via Agent SDK)**
Only flagged windows reach Claude. Three cost-control layers stack in order:

1. **Entropy gate** — Shannon entropy check blocks high-entropy strings (API keys, JWTs) from being sent to the LLM
2. **Budget counter** — hourly + daily Redis counters cap total calls; fail-closed on budget exhaustion
3. **Alert dedup** — 10-minute bucket key means multiple detection cycles within a window produce one alert row (`occurrence_count` increments, no spam)

Claude returns structured JSON — root cause, confidence, affected services, suggested fix, severity. This is written to `alert_history` and published to `infralogs:alerts` Redis stream for the Alert Manager.

```json
{
  "root_cause": "Payment service returning intermittent processing failures with normal latency, pointing to fast-failing application or downstream dependency errors",
  "confidence": 0.55,
  "affected_services": ["payment"],
  "suggested_fix": "Group failed requests by error type to isolate the failing code path; add idempotent retries with backoff if errors prove transient",
  "severity": "medium"
}
```

**Adaptive sampling** — on `high`/`critical` severity, writes `infralogs:sampling:{service}` to Redis (TTL 5 min), signalling the shipper to capture at full rate during the incident window.

| File | What it does |
|------|-------------|
| `detector/rules.py` | 5-min window SQL query, error rate + p99 threshold evaluation |
| `detector/audit.py` | Shannon entropy gate — blocks secrets from reaching the LLM |
| `detector/budget.py` | Rolling Redis counters for hourly + daily LLM call caps |
| `detector/prompts.py` | System prompt (pins JSON output schema) + prompt builder |
| `detector/haiku.py` | Claude Agent SDK call, response parser |
| `detector/models.py` | `AnomalyAnalysis` Pydantic model + JSON parser |
| `detector/alerts.py` | `alert_history` upsert, Redis stream publish, adaptive sampling |
| `detector/loop.py` | 30s poll cycle across all 3 services, graceful shutdown |
| `detector/main.py` | Startup: env validation, Redis ping, Postgres check, migrations |
| `processor/migrations/003_anomaly_tables.sql` | `anomaly_candidates` audit table + `llm_usage` cost tracking |

```bash
# Run the detector locally (uses Claude Code auth — no separate API key needed)
REDIS_URL="redis://:redis@localhost:6380" \
DATABASE_URL="postgresql://infralogs:root@localhost:5432/infralogs" \
uv run python -m detector.main
```

---

## What's Coming

### Step 7 — Cross-service Correlator

Links errors across payment, user, and order by trace ID. When payment starts failing at the same time as a user-service login spike, the correlator surfaces that relationship before it reaches the alert manager.

### Step 8 — Alert Manager

Deduplicates alerts, batches related ones, and attaches Haiku's explanation + fix suggestion before routing to Slack or PagerDuty. Introduces two concepts:

- **Leader election** — only one alert manager instance sends notifications; others stand by
- **Circuit breakers** — stop alerting if Slack is down rather than backing up an unbounded queue

### Step 9 — WebSocket Dashboard

Real-time view of log stream and active alerts. Streams new entries via WebSocket so the browser stays live without polling.

---

## Critical Infrastructure Features

These features aren't gated to a specific step — they're production-grade requirements that cut across the pipeline. Without them, the system works in a demo but breaks in ways that are hard to debug once you're running real traffic.

### Structured Log Schema Versioning

Every service emits a canonical `LogEvent` envelope with a `schema_version` field. Processor workers validate incoming messages against a Pydantic model before touching them. Validation failures route to the dead letter queue rather than silently crashing the worker or corrupting stored data.

A `schema_registry` table in Postgres tracks every version and its fields. When you bump to `schema_version: 2`, old and new parsers run in parallel during migration — no big-bang cutover.

```python
class LogEvent(BaseModel):
    service: str
    event: str
    level: str
    timestamp: float
    schema_version: int
    payload: dict[str, Any]
```

**Why it matters:** Without a contract between log producers and consumers, changing a field name silently corrupts your entire pipeline downstream. This is the same problem Confluent Schema Registry solves for Kafka/Avro — applied to structured logs.

---

### Dead Letter Queue (DLQ)

A separate Redis Stream (`infralogs:dlq`) receives any log entry the processor worker cannot handle after N attempts. Each DLQ entry carries the original payload plus `error`, `failed_at`, `worker_id`, and `attempt` fields.

A small admin CLI lets you inspect, replay, or discard DLQ entries. A background alert fires if DLQ depth exceeds a threshold for more than 10 minutes — that means your worker has a production bug, not a one-off malformed line.

**Why it matters:** A processor that silently drops bad messages gives you no way to know how much data you've lost. The rule across every serious message broker (Kafka, SQS, RabbitMQ): a consumer either processes a message or routes it somewhere inspectable — never discards it.

---

### LLM Cost Budgeting + Token Rate Limiter

A rolling Redis counter tracks Claude Haiku calls per hour and per day. Before every `messages.create()` call, the budget is checked. When the hourly cap is hit, the system falls back to keyword-based rule classification — still useful, just not AI-powered — and marks the entry `enrichment_status: "budget_exhausted"`.

Every call logs `input_tokens`, `output_tokens`, and `estimated_usd` to an `llm_usage` table. The dashboard surfaces a live cost widget: "Today's LLM spend: $0.003 / $0.10 budget."

**Why it matters:** At a 20% error rate across 3 services, the anomaly detector can easily fire 500+ Haiku calls per hour. Without a governor, a misconfigured rule or traffic spike burns your API budget with no warning. Real observability platforms (Datadog AI, New Relic AI) all have per-org spend caps for the same reason.

---

### Log Sampling with Adaptive Rate Control

The log shipper applies head-based sampling rates per log level: `INFO: 10%`, `WARN: 50%`, `ERROR: 100%`. Sampling config lives in Redis so rates can be changed at runtime without restarting the shipper.

When the anomaly detector identifies an error spike, it writes a short-TTL key to Redis (`infralogs:sampling:<service>`) that temporarily overrides all rates to 100% — an "incident window." The processor accounts for sampling rates when computing aggregate statistics to avoid biased counts.

**Why it matters:** Writing every INFO log at high throughput is expensive and adds almost no signal in steady state. Dropping to 10% INFO in normal operation reduces pipeline volume by ~85%. The adaptive override ensures you have full fidelity exactly when you need it — during incidents — which is when most teams discover they had sampling on.

---

### SLO Tracker — Error Budget Monitoring

SLOs are defined in a `slos.yaml` config file per service (e.g., `payment: {error_rate_slo: 0.02, p99_latency_ms: 400, window_days: 30}`). A background job runs every 5 minutes, queries Postgres for the rolling window, and writes a snapshot to `slo_snapshots(service, computed_at, error_rate, p99_ms, budget_remaining_pct)`.

Burn rate alerting fires at 2× and 10× the steady-state consumption rate — not just when the raw threshold is crossed. At 10× burn rate, the month's error budget is gone in 3 days.

**Why it matters:** "An error happened" is reactive alerting. "You've consumed 73% of your monthly error budget for the payment service" is SRE-grade proactive management. The difference is what separates alert fatigue from actionable on-call.

---

### Log Retention Policy + Tiered Compaction

Postgres log rows carry a `retention_tier` column: `hot` (last 24h), `warm` (1–7d), `cold` (7–30d). A nightly background job downgrades tiers and hard-deletes rows past the cold cutoff — except rows pinned by an alert (`pinned_by_alert_id` FK), which are retained indefinitely.

Retention windows are configurable via env vars: `LOG_RETENTION_HOT_HOURS`, `LOG_RETENTION_WARM_DAYS`, `LOG_RETENTION_COLD_DAYS`. A partial index on `(created_at, retention_tier)` keeps the nightly compaction query off the full table.

**Why it matters:** At 3 services × 10 req/s × 20% error rate, the logs table grows 600k+ rows/day. Without compaction, queries slow within a week. This is the same lifecycle pattern behind Loki's object storage backend and S3 Intelligent-Tiering.

---

### Stream Replay / Reprocessing from Checkpoint

A `replay_worker.py` CLI accepts `--from-id <stream_id>` or `--from-timestamp <ISO8601>` and re-runs the processing pipeline from that point. Redis Streams retain messages up to `MAXLEN` — `XREAD` with a past message ID replays from any committed offset.

Replayed rows are written with `reprocessed=true` and `original_id` set, so you can diff old vs. new enrichments before promoting the reprocessed data. The last committed consumer group offset is stored in Postgres for checkpoint recovery.

**Why it matters:** You will ship a bug in the processor worker. Maybe the anomaly detector had wrong classification logic for three days. Without replay, you either live with bad data or manually reconstruct it. This is one of the core reasons Kafka was adopted over traditional queues — the log is the source of truth; Postgres rows are projections of it. If the projection logic was wrong, you re-derive it.

---

## Example Alert

```
[ALERT] payment-service — 23% error rate over 5 min
Correlated with: user-service login spike (+340% over same window)
Trace IDs: a3f1c, b2e9d, c7a12 (all originated in user-service)

Root cause: Auth token validation bottleneck under load. Payment service
is timing out waiting on user-service to verify tokens.

Suggested fix: Add connection pooling to the auth client. Increase token
validation timeout from 200ms → 500ms. Consider caching validated tokens
with a 60s TTL to reduce round-trips under load.
```

---

## Security

Logs are some of the most sensitive data in a system. A single log line can contain passwords, tokens, and PII if a developer wasn't careful. InfraLogs ships logs to Redis, stores them in Postgres, and sends context to Claude Haiku — a third-party API. Every one of those steps is a data leak vector.

### Built

**HMAC Anonymization at source**
PII is never logged raw. Every service anonymizes sensitive fields using HMAC-SHA256 with a secret key before writing to stdout. The key is injected via `ANONYMIZE_SECRET` env var — without it, hashes cannot be reversed even with a precomputed rainbow table.

```python
def anonymize(value: str) -> str:
    return hmac.new(_ANONYMIZE_KEY, value.encode(), "sha256").hexdigest()[:16]
```

**Responses never echo input**
No endpoint returns the data submitted to it. `POST /user/register` returns `{id, status}` — not name or email. `POST /payment/process` returns `{status, transaction_id}` — not user_id or amount. Data that doesn't leave the server can't be intercepted.

**DDoS protection**
Four middleware layers on every service: request body size cap (64KB), per-IP token-bucket rate limit (10 req/s, burst 20), concurrency cap (100 in-flight), and uvicorn `--limit-concurrency 200 --timeout-keep-alive 5` for slowloris protection. Health check endpoints bypass all limits so monitoring always works.

**bcrypt off the event loop**
`/user/register` runs `bcrypt.hashpw` in a thread pool via `run_in_executor`, capped at 3 concurrent operations with a semaphore. This prevents a request flood from blocking the entire event loop with CPU-bound hashing.

**Trace ID validation**
Client-supplied `X-Trace-ID` headers are validated against `^[a-zA-Z0-9_\-]{1,64}$` before being bound to the structlog context. Malicious payloads are silently replaced with a fresh UUID.

**Sanitized error responses**
Pydantic validation errors return `{"error_code": "VALIDATION_ERROR"}` — no field names, no constraint details, no stack trace. Unhandled exceptions return `{"error_code": "INTERNAL_ERROR"}`. The server header is removed from all responses (`--no-server-header`).

**Non-root containers**
All containers run as a system `app` user. `chown -R app:app /app` at build time. Combined with read-only bind mounts and 256MB memory limits, the blast radius of a container compromise is bounded.

**Log rotation**
Docker log files capped at 10MB × 3 files per service. Prevents a request flood from filling disk and taking down the host.

**LLM Payload Audit**
Shannon entropy check in `detector/audit.py` before every Claude call. English prose sits at ~3.5–4.0 bits/char; random base64 and JWTs sit at 5.5–6.0. Threshold of 5.0 blocks secrets without touching normal stats-only prompts. The detector sends only computed numbers (error rate, p99, counts) — never raw log lines.

### Planned (before pipeline goes live)

**PII Scrubber** — regex-based scrubber in the log shipper, runs before any Redis write, catches patterns the source-level anonymization misses.

**Schema Allowlist** — only fields defined in `LogEvent` pass through the shipper. Unknown fields are dropped.

**Field-level Encryption in Postgres** — `pgcrypto` on sensitive columns. Designed into the schema from day one.

**Audit Log** — append-only `audit_log` table. Every read of a log entry — by a worker, the dashboard, or the LLM — is recorded.

See `SECURITY.md` for the full finding list, per-step requirements, and remediation priority queue.

---

## System Design Concepts Covered

Each build step is intentionally tied to a concept:

| Concept | Introduced At |
|---------|---------------|
| Redis Streams + consumer groups | Step 4 |
| Backpressure | Step 4 |
| Idempotency — process each log exactly once on retry | Step 5 |
| Auto-scaling — spawn workers as queue depth grows | Step 5 |
| Leader election — one alert manager sends notifications | Step 8 |
| Circuit breakers — stop alerting if Slack is down | Step 8 |
| Health checks — liveness vs. readiness probes | Throughout |
| Dead letter queue — failed entries after N retries, never silently dropped | Critical features |
| Schema registry + schema evolution — versioned producer/consumer contract | Critical features |
| Graceful degradation under resource exhaustion — LLM cost budgeting | Critical features |
| Head-based vs. tail-based sampling — adaptive rate control during incidents | Critical features |
| SLO/SLI/error budget + burn rate alerting — Google SRE model | Critical features |
| Tiered storage + data lifecycle management — hot/warm/cold compaction | Critical features |
| Event sourcing — log as source of truth, Postgres rows as projections | Critical features |

---

## Stack

| Layer | Technology |
|-------|------------|
| Services | FastAPI + structlog |
| Package management | uv |
| Queue | Redis Streams |
| Storage | Postgres |
| AI | Claude Haiku (Anthropic) |
| Infra | Docker + Docker Compose |
| Dashboard | WebSocket (FastAPI) |

---

## Repo Structure

```
InfraLogs/
├── Dockerfile              # Shared image, ARG SERVICE selects which service to run
├── docker-compose.yml      # payment=8001, user=8002, order=8003
├── pyproject.toml          # uv-managed deps (fastapi, structlog, uvicorn)
├── services/
│   ├── payment/main.py     # POST /payment/process
│   ├── user/main.py        # POST /user/register, POST /user/login
│   └── order/main.py       # POST /order/create, GET /order/{order_id}
├── shared/
│   ├── middleware.py       # TraceID, RateLimit, Concurrency, BodySize middleware
│   ├── log_schema.py       # LogEvent Pydantic model
│   ├── security.py         # HMAC anonymization, trace ID validation
│   └── logging.py          # structlog JSON configuration
├── shipper/
│   ├── Dockerfile          # Standalone image, runs as root (Docker socket access)
│   ├── main.py             # Entry point: ping Redis, ensure group, start watching
│   ├── docker_watcher.py   # Container discovery + per-container streaming threads
│   ├── parser.py           # Raw bytes → LogEvent, skip bad lines
│   └── redis_client.py     # XADD to Redis Stream, BUSYGROUP handling
├── processor/
│   ├── Dockerfile          # Standalone image, runs alongside shipper
│   ├── main.py             # Entry point: SIGTERM handler, ping Redis+Postgres, run worker
│   ├── worker.py           # XREADGROUP loop, DLQ routing, XAUTOCLAIM crash recovery
│   ├── db.py               # asyncpg pool, migration runner, idempotent insert_log()
│   └── migrations/
│       ├── 001_initial.sql # logs + alert_history tables, redis_message_id UNIQUE
│       ├── 002_add_latency_status.sql
│       └── 003_anomaly_tables.sql  # anomaly_candidates + llm_usage tables
├── detector/
│   ├── Dockerfile          # Copies detector/ + processor/ + shared/
│   ├── main.py             # Entry point: env validation, Redis+Postgres checks, migrations
│   ├── loop.py             # 30s poll cycle, per-service error handling, graceful shutdown
│   ├── rules.py            # Stage 1 rule filter: error rate + p99 thresholds
│   ├── audit.py            # Shannon entropy gate
│   ├── budget.py           # Rolling Redis counters: hourly + daily LLM caps
│   ├── prompts.py          # System prompt + prompt builder
│   ├── haiku.py            # Claude Agent SDK call + response parsing
│   ├── models.py           # AnomalyAnalysis Pydantic model
│   └── alerts.py           # alert_history upsert, Redis stream, adaptive sampling
├── dashboard/              # (planned) WebSocket UI
└── CLAUDE.md               # Build state and session context
```