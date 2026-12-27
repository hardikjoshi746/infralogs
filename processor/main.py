import asyncio
import os
import signal
import socket
from pathlib import Path

import asyncpg
import redis.asyncio as aredis
import structlog

from processor.db import create_pool, run_migrations
from processor.worker import run_worker
from shared.logging import configure_logging

configure_logging()
logger = structlog.get_logger()

MIGRATIONS_DIR = Path(__file__).parent / "migrations"


async def main() -> None:
    consumer_name = os.environ.get("WORKER_ID") or socket.gethostname()
    redis_url = os.environ.get("REDIS_URL", "redis://localhost:6379")
    # DATABASE_URL contains credentials — never log it.
    # No fallback: crash on startup rather than run with known-plaintext credentials.
    database_url = os.environ.get("DATABASE_URL")
    if not database_url:
        raise RuntimeError("DATABASE_URL env var is not set. Copy .env.example to .env.")

    logger.info("processor.starting", consumer_name=consumer_name)

    # Connectivity checks before doing any real work
    redis_client = await aredis.from_url(redis_url, decode_responses=True)
    try:
        await redis_client.ping()
        logger.info("processor.redis.connected")
    except Exception as exc:
        logger.error("processor.redis.unreachable", error=str(exc))
        raise

    pool: asyncpg.Pool = await create_pool(database_url)
    try:
        async with pool.acquire() as conn:
            await conn.execute("SELECT 1")
        logger.info("processor.postgres.connected")
    except Exception as exc:
        logger.error("processor.postgres.unreachable", error=str(exc))
        raise

    await run_migrations(pool, MIGRATIONS_DIR)

    # Surface any DLQ backlog from previous runs immediately on startup
    dlq_len = await redis_client.xlen("dlq")
    if dlq_len > 0:
        logger.warning("processor.dlq.backlog", depth=dlq_len)
    else:
        logger.info("processor.dlq.empty")

    # Shutdown coordination: SIGTERM/SIGINT sets the event, run_worker drains
    # its current batch and exits cleanly within stop_grace_period (15s in compose).
    shutdown_event = asyncio.Event()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(
            sig,
            lambda s=sig: (
                logger.info("processor.shutdown_requested", signal=s.name),
                shutdown_event.set(),
            ),
        )

    logger.info("processor.ready", consumer_name=consumer_name)

    try:
        await run_worker(redis_client, pool, consumer_name, shutdown_event)
    finally:
        await redis_client.aclose()
        await pool.close()
        logger.info("processor.stopped", consumer_name=consumer_name)


if __name__ == "__main__":
    asyncio.run(main())