import asyncio
import signal

import structlog

from shared.logging import configure_logging
from shipper.docker_watcher import watch
from shipper.redis_client import create_client, ensure_group

configure_logging()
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

    # Graceful shutdown: SIGTERM/SIGINT cancels all container tasks before exit.
    # Without this, up to 200 buffered log lines per container are silently lost
    # when docker compose stops the shipper during a rolling restart.
    shutdown_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(
            sig,
            lambda s=sig: (
                logger.info("shipper.shutdown_requested", signal=s.name),
                shutdown_event.set(),
            ),
        )

    try:
        await watch(redis_client, shutdown_event)
    finally:
        await redis_client.aclose()
        logger.info("shipper.stopped")


if __name__ == "__main__":
    asyncio.run(main())