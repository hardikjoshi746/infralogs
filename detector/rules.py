"""
detector/rules.py

Stage 1: cheap rule filter — no LLM, no cost.

Queries the last 5 minutes of logs for a service and computes:
  - total requests, error count, error rate
  - p99 latency (sorted, index-based)

should_flag() decides whether the window is worth sending to Haiku.
Thresholds are env-configurable so staging can use looser values.
"""
import os
from datetime import datetime, timedelta, timezone
from typing import Optional

import asyncpg
import structlog

logger = structlog.get_logger()

THRESHOLDS = {
    "min_requests":   int(os.environ.get("RULE_MIN_REQUESTS",   "10")),
    "error_rate":   float(os.environ.get("RULE_ERROR_RATE",    "0.10")),   # 10%
    "p99_latency_ms": float(os.environ.get("RULE_P99_LATENCY_MS", "1000.0")),
}

WINDOW_MINUTES = 5


async def get_service_stats(pool: asyncpg.Pool, service: str) -> Optional[dict]:
    """
    Return a stats dict for the last WINDOW_MINUTES of logs for `service`.
    Returns None if the query fails so the caller can skip gracefully.
    """
    window_start = datetime.now(timezone.utc) - timedelta(minutes=WINDOW_MINUTES)
    window_end = datetime.now(timezone.utc)

    query = """
        SELECT level, latency_ms
        FROM logs
        WHERE service = $1
          AND log_timestamp > $2
    """
    try:
        async with pool.acquire() as conn:
            rows = await conn.fetch(query, service, window_start)
    except Exception as exc:
        logger.error("detector.rules.query_failed", service=service, error=str(exc))
        return None

    if not rows:
        return {
            "service": service,
            "window_start": window_start,
            "window_end": window_end,
            "total": 0,
            "errors": 0,
            "error_rate": 0.0,
            "p99_latency_ms": 0.0,
            "avg_latency_ms": 0.0,
        }

    total = len(rows)
    errors = sum(1 for r in rows if r["level"] in ("error", "critical"))
    error_rate = errors / total

    latencies = sorted(
        r["latency_ms"] for r in rows if r["latency_ms"] is not None
    )
    if latencies:
        p99_index = max(0, int(len(latencies) * 0.99) - 1)
        p99 = latencies[p99_index]
        avg = sum(latencies) / len(latencies)
    else:
        p99 = 0.0
        avg = 0.0

    return {
        "service": service,
        "window_start": window_start,
        "window_end": window_end,
        "total": total,
        "errors": errors,
        "error_rate": error_rate,
        "p99_latency_ms": p99,
        "avg_latency_ms": avg,
    }


def should_flag(stats: dict) -> tuple[bool, str]:
    """
    Return (flag, reason).

    reason is one of:
      'insufficient_data'       — below min_requests threshold
      'ok'                      — no threshold breached
      'error_rate'              — error rate threshold hit
      'p99_latency'             — p99 latency threshold hit
      'error_rate+p99_latency'  — both hit
    """
    if stats["total"] < THRESHOLDS["min_requests"]:
        return False, "insufficient_data"

    reasons = []
    if stats["error_rate"] >= THRESHOLDS["error_rate"]:
        reasons.append("error_rate")
    if stats["p99_latency_ms"] >= THRESHOLDS["p99_latency_ms"]:
        reasons.append("p99_latency")

    if reasons:
        return True, "+".join(reasons)
    return False, "ok"