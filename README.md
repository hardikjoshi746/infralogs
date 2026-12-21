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
| 3 | Log shipper | Planned |
| 4 | Redis Streams + consumer groups | Planned |
| 5 | Processor workers + Postgres schema | Planned |
| 6 | Anomaly detector (Claude Haiku) | Planned |
| 7 | Cross-service correlator | Planned |
| 8 | Alert manager | Planned |
| 9 | WebSocket dashboard | Planned |
| — | Structured log schema versioning | Planned |
| — | Dead letter queue | Planned |
| — | LLM cost budgeting + token rate limiter | Planned |
| — | Log sampling with adaptive rate control | Planned |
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

All three are FastAPI apps using `structlog` for structured JSON output. Each request logs `service`, `status`, and `latency_ms` on every response — exactly the shape the processor workers will consume downstream.

**Example log line from payment service:**
```json
{
  "event": "payment.request",
  "log_level": "info",
  "service": "payment",
  "user_id": "u_123",
  "amount": 49.99,
  "status": "success",
  "latency_ms": 213.4
}
```

### Shared Docker setup

A single `Dockerfile` at the repo root serves all three services. The `ARG SERVICE` build argument selects which service to run — no per-service Dockerfiles, no duplication.

```dockerfile
ARG SERVICE
ENV SERVICE=${SERVICE}
CMD uv run uvicorn services.${SERVICE}.main:app --host 0.0.0.0 --port 8000
```

`docker-compose.yml` builds all three with the correct `SERVICE` arg and maps them to ports 8001–8003. The `.venv` directory is protected via an anonymous volume so a host-mounted bind doesn't clobber the container's installed packages.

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
  -d '{"name": "Alice", "email": "alice@example.com", "password": "secret"}'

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

### Step 3 — Log Shipper

Reads stdout from running containers via the Docker SDK, parses each JSON line, and writes it to a Redis Stream (`logs:raw`). This is where PII scrubbing and schema enforcement happen — before anything enters the queue.

### Step 4 — Redis Streams + Consumer Groups

`logs:raw` is a durable, ordered stream. Consumer groups let multiple processor workers pull from it in parallel with at-least-once delivery guarantees. If a worker crashes mid-processing, the message is redelivered — nothing is silently dropped.

This is where the **Redis Streams + consumer groups** concept is introduced in depth: how `XADD`, `XREADGROUP`, and `XACK` work, and why this model gives you backpressure for free.

### Step 5 — Processor Workers + Postgres Schema

Workers consume from `logs:raw`, enrich each entry (normalize timestamps, attach derived fields), and write to Postgres. Idempotency is enforced here: each log entry carries a stable ID so reprocessing a message on retry doesn't create duplicates.

Also covers **backpressure** (slow consumers apply implicit pressure on producers) and **auto-scaling** (spawn additional workers when queue depth crosses a threshold).

### Step 6 — Anomaly Detector

Two-stage approach to keep LLM costs low:

1. **Rule-based filter** — flags error rate spikes, latency outliers, repeated 500s within a window. Fast, cheap, no AI.
2. **LLM analysis** — only flagged events reach Claude Haiku. Haiku sees cross-service context, not isolated errors, and returns a structured response:

```json
{
  "root_cause": "Auth token validation bottleneck",
  "confidence": 0.87,
  "affected_services": ["payment", "user"],
  "suggested_fix": "Add connection pooling to the auth client",
  "severity": "high"
}
```

Semantic caching sits in front of Haiku: if a similar error pattern was analyzed recently, the cached analysis is returned and the LLM call is skipped entirely.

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

**PII Scrubber (at ingestion, before Redis)**
Scans every log entry and redacts known sensitive patterns before anything enters the pipeline:

```python
REDACT_PATTERNS = {
    "password":    r".+",
    "card_number": r"\d{16}",
    "cvv":         r"\d{3,4}",
    "jwt":         r"eyJ[A-Za-z0-9._-]+",
    "email":       r"[^@]+@[^@]+\.[^@]+",
    "ssn":         r"\d{3}-\d{2}-\d{4}",
}
```

Matched values are replaced with `[REDACTED]` before writing to Redis Streams.

**Schema Allowlist**
Only fields defined in the `LogEntry` schema are allowed through. Unknown fields are dropped entirely — not stored, not shipped, not analyzed.

**Anonymization over Redaction (for correlation)**
Redaction destroys the value. Anonymization preserves the pattern (`john@gmail.com` → `user_4f2a@domain.com`). Cross-service correlation still works without storing who anyone is.

**LLM Payload Audit (before sending to Haiku)**
Final scan before the payload leaves your infrastructure. High-entropy strings — likely API keys or tokens — abort the call and flag the entry rather than sending it to a third-party API.

```python
def has_secrets(text: str) -> bool:
    entropy = calculate_shannon_entropy(text)
    return entropy > 4.5
```

**Field-level Encryption in Postgres**
Sensitive fields encrypted at rest. The anomaly detector works on patterns, not raw values.

**Audit Log**
Every access to a log entry — by a worker, the dashboard, or the LLM — is recorded in a separate append-only `audit_log` table.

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
├── shipper/                # (planned) log shipper
├── processor/              # (planned) worker pool
├── detector/               # (planned) anomaly detection
├── dashboard/              # (planned) WebSocket UI
└── CLAUDE.md               # Build state and session context
```