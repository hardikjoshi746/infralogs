"""
detector/alerts.py

Writes anomaly results into:
  1. alert_history (Postgres) — dedup via alert_key UNIQUE + ON CONFLICT upsert
  2. infralogs:alerts (Redis Stream) — downstream consumers (Alert Manager)
  3. infralogs:sampling:{service} (Redis key, TTL 300s) — adaptive sampling flag
  4. anomaly_candidates (Postgres) — audit trail for every rule-filter hit

alert_key format: "{service}:{severity}:{10-minute bucket}"
  e.g. "payment:high:2026-12-27T14:40"

This guarantees at most one open alert per service per severity per 10-minute
window, even if the detector runs every 30 seconds.
"""
import json
from datetime import datetime, timezone
from typing import Optional

import asyncpg
import redis.asyncio as aredis
import structlog

from detector.models import AnomalyAnalysis

logger = structlog.get_logger()

SAMPLING_TTL_SECONDS = 300  # 5 minutes
ALERTS_STREAM = "infralogs:alerts"
ALERTS_MAXLEN = 50_000


def make_alert_key(service: str, severity: str, now: Optional[datetime] = None) -> str:
    """10-minute bucket key: payment:high:2026-12-27T14:40"""
    if now is None:
        now = datetime.now(timezone.utc)
    bucket_minute = (now.minute // 10) * 10
    bucket = now.strftime(f"%Y-%m-%dT%H:{bucket_minute:02d}")
    return f"{service}:{severity}:{bucket}"


async def check_existing_alert(pool: asyncpg.Pool, alert_key: str) -> Optional[int]:
    """Return the alert_history id if an open alert exists for this key, else None."""
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT id FROM alert_history WHERE alert_key = $1 AND status = 'open'",
            alert_key,
        )
    return row["id"] if row else None


async def bump_existing_alert(
    pool: asyncpg.Pool,
    alert_id: int,
    analysis: Optional[AnomalyAnalysis],
) -> None:
    """Increment occurrence_count and refresh last_seen_at on a duplicate alert."""
    llm_json = json.dumps(analysis.model_dump()) if analysis else None
    async with pool.acquire() as conn:
        await conn.execute(
            """
            UPDATE alert_history
               SET occurrence_count = occurrence_count + 1,
                   last_seen_at     = now(),
                   llm_explanation  = COALESCE($2::jsonb, llm_explanation)
             WHERE id = $1
            """,
            alert_id,
            llm_json,
        )


async def write_alert(
    pool: asyncpg.Pool,
    redis_client: aredis.Redis,
    service: str,
    stats: dict,
    rule_triggered: str,
    analysis: Optional[AnomalyAnalysis],
) -> int:
    """
    Insert a new alert_history row (or upsert on conflict) and publish to Redis.
    Returns the alert_history id.
    """
    severity = analysis.severity if analysis else "unknown"
    alert_key = make_alert_key(service, severity)
    llm_json = json.dumps(analysis.model_dump()) if analysis else None

    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            INSERT INTO alert_history
                (service, alert_key, level, llm_explanation,
                 occurrence_count, status, first_seen_at, last_seen_at)
            VALUES ($1, $2, $3, $4::jsonb, 1, 'open', now(), now())
            ON CONFLICT (alert_key) DO UPDATE
                SET occurrence_count = alert_history.occurrence_count + 1,
                    last_seen_at     = now(),
                    llm_explanation  = COALESCE($4::jsonb, alert_history.llm_explanation)
            RETURNING id
            """,
            service,
            alert_key,
            severity,
            llm_json,
        )
    alert_id = row["id"]

    # Publish to Redis stream for downstream Alert Manager
    root_cause = analysis.root_cause if analysis else f"rule:{rule_triggered}"
    stream_payload = {
        "alert_id":       str(alert_id),
        "service":        service,
        "severity":       severity,
        "alert_key":      alert_key,
        "root_cause":     root_cause,
        "rule_triggered": rule_triggered,
        "error_rate":     str(round(stats["error_rate"], 4)),
        "p99_latency_ms": str(round(stats["p99_latency_ms"], 1)),
    }
    await redis_client.xadd(ALERTS_STREAM, stream_payload, maxlen=ALERTS_MAXLEN, approximate=True)

    # Adaptive sampling: tell the shipper to sample more aggressively for this service
    if severity in ("high", "critical"):
        sampling_key = f"infralogs:sampling:{service}"
        await redis_client.set(sampling_key, severity, ex=SAMPLING_TTL_SECONDS)
        logger.info("detector.alerts.sampling_enabled", service=service, severity=severity)

    logger.info(
        "detector.alerts.written",
        alert_id=alert_id,
        service=service,
        severity=severity,
        alert_key=alert_key,
    )
    return alert_id


async def insert_candidate(
    pool: asyncpg.Pool,
    service: str,
    stats: dict,
    rule_triggered: str,
    llm_analyzed: bool,
    alert_id: Optional[int],
) -> None:
    """Write one row to anomaly_candidates audit table."""
    async with pool.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO anomaly_candidates
                (service, window_start, window_end, total_requests, error_count,
                 error_rate, p99_latency_ms, rule_triggered, llm_analyzed, alert_history_id)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            """,
            service,
            stats["window_start"],
            stats["window_end"],
            stats["total"],
            stats["errors"],
            stats["error_rate"],
            stats["p99_latency_ms"],
            rule_triggered,
            llm_analyzed,
            alert_id,
        )