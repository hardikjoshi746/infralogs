"""
detector/budget.py

Rolling LLM call budget tracked in Redis.

Two counters per time bucket:
  infralogs:llm:calls:{YYYY-MM-DD-HH}  — hourly,  TTL 2h
  infralogs:llm:calls:{YYYY-MM-DD}     — daily,   TTL 25h

When either cap is hit, the caller skips Haiku and writes a degraded
rule-only alert instead — the system still fires, just without LLM enrichment.
"""
import os
from datetime import datetime, timezone

import redis.asyncio as aredis
import structlog

logger = structlog.get_logger()

MAX_CALLS_PER_HOUR = int(os.environ.get("LLM_MAX_CALLS_PER_HOUR", "100"))
MAX_CALLS_PER_DAY = int(os.environ.get("LLM_MAX_CALLS_PER_DAY", "1000"))


def _keys(now: datetime) -> tuple[str, str]:
    return (
        f"infralogs:llm:calls:{now.strftime('%Y-%m-%d-%H')}",
        f"infralogs:llm:calls:{now.strftime('%Y-%m-%d')}",
    )


async def within_budget(redis_client: aredis.Redis) -> bool:
    """Return False if the hourly or daily cap has been reached."""
    now = datetime.now(timezone.utc)
    hour_key, day_key = _keys(now)

    hourly, daily = await redis_client.mget(hour_key, day_key)
    hourly_count = int(hourly) if hourly else 0
    daily_count = int(daily) if daily else 0

    if hourly_count >= MAX_CALLS_PER_HOUR:
        logger.warning("detector.budget.hourly_exceeded", calls=hourly_count, limit=MAX_CALLS_PER_HOUR)
        return False
    if daily_count >= MAX_CALLS_PER_DAY:
        logger.warning("detector.budget.daily_exceeded", calls=daily_count, limit=MAX_CALLS_PER_DAY)
        return False
    return True


async def record_call(redis_client: aredis.Redis) -> None:
    """Increment both counters after a successful Haiku call."""
    now = datetime.now(timezone.utc)
    hour_key, day_key = _keys(now)

    pipe = redis_client.pipeline()
    pipe.incr(hour_key)
    pipe.expire(hour_key, 7200)   # 2 hours
    pipe.incr(day_key)
    pipe.expire(day_key, 90000)   # 25 hours
    await pipe.execute()