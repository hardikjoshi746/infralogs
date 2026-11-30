# InfraLogs

A self-hosted log intelligence platform. Point any number of services at it and get real-time anomaly detection, cross-service error correlation, and LLM-generated alert explanations — all in one place.

## What It Does

- Collects structured logs from any services via stdout
- Queues them through Redis Streams with consumer groups
- Processes, enriches, and stores logs in Postgres
- Uses Claude Haiku to classify errors and detect anomalies
- Correlates related errors across services
- Sends de-duplicated alerts with LLM-generated explanations and fix suggestions
- Displays everything on a live WebSocket dashboard

## Architecture

```
[service A]  [service B]  [service C]  ...
        \          |          /
         --- stdout logs -----
                   |
              Log Shipper
                   |
            Redis Streams
                   |
         Processor Workers
                   |
               Postgres
           (logs + alerts)
                   |
         Anomaly Detector (Claude Haiku)
                   |
         Cross-service Correlator
                   |
          Alert Manager ──► Slack / PagerDuty
                   |
        WebSocket Dashboard
```

## Demo Services

Three fake services are included to generate log traffic out of the box:

| Service | Port | Endpoints |
|---------|------|-----------|
| Payment | 8001 | `POST /payment/process` |
| User    | 8002 | `POST /user/register`, `POST /user/login` |
| Order   | 8003 | `POST /order/create`, `GET /order/{order_id}` |

Each simulates realistic latency (50–500ms) and a 20% random error rate. You can swap these out or add your own — any service writing structured JSON logs to stdout works.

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

## Concepts Covered

Each build step is tied to a system design concept:

- **Redis Streams + consumer groups** — durable log queue, fan-out to multiple workers
- **Backpressure** — slow consumers signal producers to slow down
- **Idempotency** — process each log exactly once on retry
- **Leader election** — one alert manager sends notifications, others stand by
- **Circuit breakers** — stop alerting if Slack is down
- **Health checks** — liveness vs. readiness probes
- **Auto-scaling** — spawn more workers when queue depth grows