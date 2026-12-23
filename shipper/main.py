import asyncio
import structlog

from shipper.docker_watcher import watch
from shipper.redis_client import create_client, ensure_group

structlog.configure(
    processors=[
        structlog.contextvars.merge_contextvars,
        structlog.processors.TimeStamper(fmt=None),
        structlog.processors.JSONRenderer(),
    ]
)

logger = structlog.get_logger()


async def main() -> None:
    logger.info("shipper.starting")

    redis_client = await create_client()

    try:
        await redis_client.ping()
    except Exception as e:
        logger.error("shipper.redis.unreachable", error=str(e))
        raise

    await ensure_group(redis_client)
    logger.info("shipper.ready")

    await watch(redis_client)


if __name__ == "__main__":
    asyncio.run(main())
