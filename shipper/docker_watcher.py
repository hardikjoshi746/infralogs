import asyncio
import queue as stdlib_queue
import threading

import docker
import structlog

from shipper.parser import parse_line
from shipper.redis_client import ship

logger = structlog.get_logger()

LABEL = "infralogs.collect"
RECONNECT_DELAY = 5  # seconds before retrying a failed container stream


def _get_containers(client: docker.DockerClient) -> list:
    """Return all running containers with the infralogs.collect=true label."""
    return client.containers.list(filters={"label": f"{LABEL}=true", "status": "running"})


def _read_logs_into_queue(container, q: stdlib_queue.Queue) -> None:
    """Runs in a background thread. Iterates the docker log stream and puts
    each line into the queue. Puts None when the stream ends (container stopped).
    Puts an Exception instance if the stream errors.
    """
    try:
        log_gen = container.logs(stream=True, follow=True, tail=0)
        for raw in log_gen:
            q.put(raw)
    except Exception as e:
        q.put(e)
    finally:
        q.put(None)  # signal: stream ended


async def _stream_container(container, redis_client) -> None:
    """Stream logs from a single container and ship to Redis indefinitely.

    Uses a background thread for the blocking docker log iteration and
    an asyncio-friendly queue to hand lines back to the event loop.
    Reconnects automatically if the stream drops.
    """
    name = container.name
    logger.info("shipper.container.start", container=name)

    while True:
        q: stdlib_queue.Queue = stdlib_queue.Queue(maxsize=200)

        thread = threading.Thread(
            target=_read_logs_into_queue,
            args=(container, q),
            daemon=True,
            name=f"log-reader-{name}",
        )
        thread.start()

        try:
            while True:
                # Block the thread pool, not the event loop, while waiting for a line
                item = await asyncio.to_thread(q.get)

                if item is None:
                    logger.info("shipper.container.stopped", container=name)
                    break

                if isinstance(item, Exception):
                    logger.warning(
                        "shipper.container.error",
                        container=name,
                        error=type(item).__name__,
                        detail=str(item)[:120],
                    )
                    break

                event = parse_line(item, name)
                if event is None:
                    continue

                await ship(redis_client, event.model_dump(mode="json"))

        except Exception as e:
            logger.warning(
                "shipper.container.error",
                container=name,
                error=type(e).__name__,
                detail=str(e)[:120],
            )
        finally:
            thread.join(timeout=5)

        logger.info("shipper.container.reconnecting", container=name, delay=RECONNECT_DELAY)
        await asyncio.sleep(RECONNECT_DELAY)

        # Refresh container handle in case it was recreated
        try:
            container.reload()
        except Exception:
            logger.warning("shipper.container.gone", container=name)
            return


async def watch(redis_client, shutdown_event: asyncio.Event) -> None:
    """Discover labeled containers and start a streaming task for each.

    Also watches for new containers starting after the shipper launches.
    Exits cleanly when shutdown_event is set, cancelling all active tasks
    so buffered log lines are not silently dropped on restart.
    """
    docker_client = docker.from_env()
    active: dict[str, asyncio.Task] = {}

    while not shutdown_event.is_set():
        try:
            containers = _get_containers(docker_client)
            current_ids = {c.id for c in containers}

            # Start tasks for newly discovered containers
            for container in containers:
                if container.id not in active:
                    task = asyncio.create_task(
                        _stream_container(container, redis_client),
                        name=f"stream-{container.name}",
                    )
                    active[container.id] = task
                    logger.info("shipper.watch.added", container=container.name)

            # Clean up tasks for containers that are gone
            for cid in list(active):
                if cid not in current_ids:
                    active[cid].cancel()
                    del active[cid]
                    logger.info("shipper.watch.removed", container_id=cid)

        except Exception as e:
            logger.warning("shipper.watch.error", error=type(e).__name__, detail=str(e)[:120])

        try:
            # Use wait_for so SIGTERM wakes us immediately instead of waiting 10s
            await asyncio.wait_for(
                asyncio.shield(shutdown_event.wait()),
                timeout=10.0,
            )
        except asyncio.TimeoutError:
            pass  # normal: no shutdown yet, loop back and poll containers

    # Cancel all active streaming tasks on shutdown
    for cid, task in list(active.items()):
        task.cancel()
    if active:
        await asyncio.gather(*active.values(), return_exceptions=True)
        logger.info("shipper.watch.tasks_cancelled", count=len(active))