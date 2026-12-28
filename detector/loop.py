"""
detector/loop.py

Main detection loop: runs every 30 seconds, checks all 3 services sequentially.

For each service:
  1. get_service_stats()  — query last 5 min of logs
  2. should_flag()        — cheap rule filter
  3. is_safe_for_llm()    — entropy gate
  4. within_budget()      — hourly + daily LLM cap
  5. call_haiku()         — LLM classification via Claude Agent SDK
  6. record_call()        — increment Redis budget counters
  7. write_alert()        — alert_history upsert + Redis stream + sampling flag
  8. insert_candidate()   — audit trail
"""
import asyncio

import asyncpg
import redis.asyncio as aredis
import structlog

from detector.alerts import insert_candidate, write_alert
from detector.audit import is_safe_for_llm
from detector.budget import record_call, within_budget
from detector.haiku import call_haiku
from detector.prompts import build_prompt
from detector.rules import get_service_stats, should_flag

logger = structlog.get_logger()

SERVICES = ["payment", "user", "order"]
POLL_INTERVAL_SECONDS = 30


async def run_detection_cycle(
    pool: asyncpg.Pool,
    redis_client: aredis.Redis,
) -> None:
    """One pass across all services."""
    for service in SERVICES:
        try:
            await _check_service(pool, redis_client, service)
        except Exception as exc:
            logger.error("detector.loop.service_error", service=service, error=str(exc))


async def _check_service(
    pool: asyncpg.Pool,
    redis_client: aredis.Redis,
    service: str,
) -> None:
    stats = await get_service_stats(pool, service)
    if stats is None:
        return

    flagged, reason = should_flag(stats)
    if not flagged:
        logger.debug("detector.loop.no_flag", service=service, reason=reason)
        return

    logger.info(
        "detector.loop.flagged",
        service=service,
        reason=reason,
        error_rate=round(stats["error_rate"], 3),
        p99_ms=round(stats["p99_latency_ms"], 1),
    )

    analysis = None
    llm_attempted = False

    prompt = build_prompt(service, stats, reason)
    if not is_safe_for_llm(prompt):
        logger.warning("detector.loop.entropy_blocked", service=service)
    elif not await within_budget(redis_client):
        logger.warning("detector.loop.budget_blocked", service=service)
    else:
        llm_attempted = True
        analysis = await call_haiku(service, stats, reason)
        if analysis is not None:
            await record_call(redis_client)

    alert_id = await write_alert(
        pool, redis_client, service, stats, reason, analysis
    )
    await insert_candidate(
        pool, service, stats, reason,
        llm_analyzed=llm_attempted and analysis is not None,
        alert_id=alert_id,
    )


async def run_detector(
    pool: asyncpg.Pool,
    redis_client: aredis.Redis,
    shutdown_event: asyncio.Event,
) -> None:
    """Poll every POLL_INTERVAL_SECONDS until shutdown_event is set."""
    logger.info("detector.loop.started", interval_s=POLL_INTERVAL_SECONDS)
    while not shutdown_event.is_set():
        await run_detection_cycle(pool, redis_client)
        try:
            await asyncio.wait_for(
                shutdown_event.wait(),
                timeout=POLL_INTERVAL_SECONDS,
            )
        except asyncio.TimeoutError:
            pass
    logger.info("detector.loop.stopped")
