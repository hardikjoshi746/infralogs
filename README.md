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

## How the Intelligence Layer Works

Sending every log line to an LLM would be slow and expensive. InfraLogs uses a two-stage approach:

**Stage 1 — Rule-based filter (fast, cheap)**
Processor workers flag obvious anomalies: error rate above threshold, latency spikes, repeated 500s within a window. Normal successful logs are stored and ignored.

**Stage 2 — LLM analysis (only on flagged events)**
Flagged events — grouped by time window and correlated by trace ID — are sent to Claude Haiku as a batch. Haiku sees the pattern across services, not just an isolated error, and returns a root cause + fix suggestion.

This cuts LLM calls by ~80% and produces better explanations because Haiku has cross-service context.

## Evaluating the AI Layer

Haiku's responses are only useful if they're accurate. InfraLogs treats LLM output as measurable, not trusted by default.

**Structured output — no free-form text**
Haiku is forced to return a fixed schema, not a paragraph:
```json
{
  "root_cause": "Auth token validation bottleneck",
  "confidence": 0.87,
  "affected_services": ["payment", "user"],
  "suggested_fix": "Add connection pooling to the auth client",
  "severity": "high"
}
```
This makes responses comparable, filterable, and storable.

**Engineer feedback loop**
Every alert on the dashboard has a **Helpful / Not helpful** button. Responses are stored in a `feedback` table in Postgres alongside the exact prompt and log context that produced them. If helpfulness drops after a prompt change, you catch it immediately.

**Hallucination check**
Every service name and config key Haiku mentions in its response is verified against the original log context. If it references a service that wasn't in the logs, the alert is flagged as low-confidence before it reaches anyone.

**Replay testing**
A `golden_tests/` folder holds saved error scenarios with known root causes. Before shipping a new prompt, replay them through Haiku and verify the output shape (severity level, affected services) matches expectations — not exact text, just structure.

## Semantic Caching

When a payment timeout fires, Haiku analyzes it. When a *similar* payment timeout fires 5 minutes later, you don't need another Haiku call — the analysis is likely still valid.

**The flow:**
1. Flagged event arrives
2. Embed the error pattern (service + event type + context)
3. Check if a semantically similar alert was already analyzed recently (similarity > 0.92, within last 10 min)
4. **Cache hit** → return existing analysis, skip Haiku entirely
5. **Cache miss** → call Haiku, store embedding + response for future hits

**What gets cached:** the error *pattern*, not the raw log. `payment.timeout under load` is the same alert whether the trace ID is `a3f1c` or `x9k2m`.

**TTL is intentional:** cached analyses expire after a short window. A fix may have been deployed — a 2-hour-old "add connection pooling" suggestion could be stale and misleading.

Combined with the two-stage rule-based filter, semantic caching means genuinely new error patterns are the only things that reach Haiku — keeping costs low and response times fast.

## Security — Preventing Data Leaks

Logs are some of the most sensitive data in a system. A single log line can contain passwords, tokens, and PII if a developer wasn't careful. InfraLogs ships logs to Redis, stores them in Postgres, and sends context to Claude Haiku — a third-party API. Every one of those steps is a data leak vector.

**1. PII Scrubber (at ingestion, before Redis)**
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

**2. Schema Allowlist**
Only fields defined in the `LogEntry` schema are allowed through. Unknown fields are dropped entirely — not stored, not shipped, not analyzed. Stricter than scrubbing and harder to bypass accidentally.

**3. Anonymization over Redaction (for correlation)**
Redaction destroys the value (`john@gmail.com` → `[REDACTED]`). Anonymization preserves the pattern (`john@gmail.com` → `user_4f2a@domain.com`). For cross-service correlation you still need to match the same user across log lines — anonymization lets you do that without storing who they are.

**4. LLM Payload Audit (before sending to Haiku)**
Final scan right before the payload leaves your infrastructure. High-entropy strings — likely API keys or tokens — abort the call and flag the entry rather than sending it to a third-party API.

```python
def has_secrets(text: str) -> bool:
    entropy = calculate_shannon_entropy(text)
    return entropy > 4.5
```

**5. Field-level Encryption in Postgres**
Sensitive fields encrypted at rest with a key stored separately. The anomaly detector works on patterns, not raw values, so it never needs plaintext.

**6. Audit Log**
Every access to a log entry — by a worker, the dashboard, or the LLM — is recorded in a separate append-only `audit_log` table: what was accessed, when, and by which component.

## Cloud Ingestion

InfraLogs works with services running anywhere — not just locally in Docker. The log shipper is built as an ingestion layer with multiple adapters, so the source of logs doesn't matter to the pipeline.

| Source | How It Works |
|--------|-------------|
| Docker / local | Shipper tails container stdout directly |
| Vercel, Railway, Render, Fly.io | Configure a **log drain** — platform pushes logs to the shipper's HTTP endpoint in real time |
| AWS CloudWatch | Lightweight **cloud agent** runs as an ECS sidecar or Lambda layer, polls CloudWatch and forwards to Redis Streams |
| GCP / Azure | Same agent pattern, cloud-specific polling client |
| Any service | Instrument with the **OpenTelemetry SDK** — OTEL Collector receives traces + logs and exports to Redis Streams |

The pipeline after Redis Streams is identical regardless of source — cloud vs local is purely an ingestion concern.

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

## Demo Services

Three fake services are included to generate log traffic out of the box:

| Service | Port | Endpoints |
|---------|------|-----------|
| Payment | 8001 | `POST /payment/process` |
| User    | 8002 | `POST /user/register`, `POST /user/login` |
| Order   | 8003 | `POST /order/create`, `GET /order/{order_id}` |

Each simulates realistic latency (50–500ms) and a 20% random error rate. Any service writing structured JSON logs to stdout works — swap these out or add your own.

## Stack

- **Services** — FastAPI + structlog (demo) / any service you bring
- **Queue** — Redis Streams with consumer groups
- **Storage** — Postgres (log entries + alert history)
- **AI** — Claude Haiku (anomaly detection, alert explanations)
- **Infra** — Docker Compose

## Project Status

| Step | Component | Status |
|------|-----------|--------|
| 1 | Demo services (payment, user, order) | Done |
| 2 | Dockerfile + docker-compose | In progress |
| 3 | Log shipper | Planned |
| 4 | Redis Streams consumer groups | Planned |
| 5 | Processor workers + Postgres schema | Planned |
| 6 | Anomaly detector | Planned |
| 7 | Cross-service correlator | Planned |
| 8 | Alert manager | Planned |
| 9 | WebSocket dashboard | Planned |

## Running Locally

> Docker setup is in progress. Once complete:

```bash
docker-compose up
```

## System Design Concepts Covered

Each build step is intentionally tied to a concept:

- **Redis Streams + consumer groups** — durable queue, fan-out to multiple workers, replay on failure
- **Backpressure** — slow consumers signal producers to slow down
- **Idempotency** — process each log exactly once on retry
- **Leader election** — one alert manager sends notifications, others stand by
- **Circuit breakers** — stop alerting if Slack is down
- **Health checks** — liveness vs. readiness probes
- **Auto-scaling** — spawn more workers as queue depth grows
- **Dead Letter Queue** — failed log entries after N retries move to `logs:dlq`, never silently dropped