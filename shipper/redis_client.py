import json
import os

import redis.asyncio as aredis
import structlog

logger = structlog.get_logger()

STREAM_NAME = "logs"
CONSUMER_GROUP = "processors"
STREAM_MAXLEN = 100_000  # ~100k entries before trimming oldest


async def create_client() -> aredis.Redis:
    url = os.environ.get("REDIS_URL", "redis://localhost:6379")
    return aredis.from_url(url, decode_responses=True)


async def ensure_group(client: aredis.Redis) -> None:
    """Create the consumer group if it doesn't already exist."""
    try:
        await client.xgroup_create(STREAM_NAME, CONSUMER_GROUP, id="0", mkstream=True)
        logger.info("shipper.redis.group_created", group=CONSUMER_GROUP)
    except aredis.ResponseError as e:
        if "BUSYGROUP" in str(e):
            logger.info("shipper.redis.group_exists", group=CONSUMER_GROUP)
        else:
            raise


async def ship(client: aredis.Redis, event: dict) -> None:
    """Write one log event to the Redis Stream.

    Redis XADD requires flat values — serialize nested dicts/lists to JSON strings,
    drop None values (Redis has no null type).
    """
    flat = {
        k: json.dumps(v) if isinstance(v, (dict, list)) else v
        for k, v in event.items()
        if v is not None
    }
    await client.xadd(
        STREAM_NAME,
        flat,
        maxlen=STREAM_MAXLEN,
        approximate=True,
    )
