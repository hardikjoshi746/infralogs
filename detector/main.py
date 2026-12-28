import asyncio
import os
import signal
from pathlib import Path

import asyncpg
import redis.asyncio as aredis
import structlog

from processor.db import create_pool, run_migrations
from detector.loop import run_detector
from shared.logging import configure_logging

configure_logging()
logger = structlog.get_logger()

MIGRATIONS_DIR = Path(__file__).parent.parent / "processor" / "migrations"


async def main() -> None:
    database_url = os.environ.get("DATABASE_URL")
    if not database_url:
        raise RuntimeError("DATABASE_URL env var is not set. Copy .env.example to .env.")

    redis_url = os.environ.get("REDIS_URL", "redis://localhost:6379")

    logger.info("detector.starting")

    redis_client = await aredis.from_url(redis_url, decode_responses=True)
    try:
        await redis_client.ping()
        logger.info("detector.redis.connected")
    except Exception as exc:
        logger.error("detector.redis.unreachable", error=str(exc))
        raise

    pool: asyncpg.Pool = await create_pool(database_url)
    try:
        async with pool.acquire() as conn:
            await conn.execute("SELECT 1")
        logger.info("detector.postgres.connected")
    except Exception as exc:
        logger.error("detector.postgres.unreachable", error=str(exc))
        raise

    await run_migrations(pool, MIGRATIONS_DIR)

    shutdown_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(
            sig,
            lambda s=sig: (
                logger.info("detector.shutdown_requested", signal=s.name),
                shutdown_event.set(),
            ),
        )

    logger.info("detector.ready")

    try:
        await run_detector(pool, redis_client, shutdown_event)
    finally:
        await redis_client.aclose()
        await pool.close()
        logger.info("detector.stopped")


if __name__ == "__main__":
    asyncio.run(main())
