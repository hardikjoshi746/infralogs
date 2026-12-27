import asyncio
import json
import time
from datetime import datetime, timezone

import asyncpg
import redis.asyncio as aredis
import structlog
from pydantic import ValidationError

from processor.db import insert_log
from shared.log_schema import LogEvent

logger = structlog.get_logger()

STREAM_NAME = "logs"
CONSUMER_GROUP = "processors"
DLQ_STREAM = "dlq"
BATCH_SIZE = 10
BLOCK_MS = 2000
MAX_DELIVERY_COUNT = 3


def parse_fields(fields: dict) -> LogEvent:
    """Deserialize flat Redis string fields back to typed LogEvent.

    Redis stores everything as strings. The shipper serialized dicts/lists
    via json.dumps, so payload comes back as a JSON string and must be
    decoded. timestamp is a float string. schema_version is an int string.
    """
    parsed = {
        "service": fields["service"],
        "event": fields["event"],
        "level": fields["level"],
        "timestamp": float(fields["timestamp"]),
        "schema_version": int(fields.get("schema_version", "1")),
        "trace_id": fields.get("trace_id") or None,
        "latency_ms": float(fields["latency_ms"]) if fields.get("latency_ms") else None,
        "status": fields.get("status") or None,
        "payload": json.loads(fields["payload"]) if fields.get("payload") else {},
    }
    # model_validate raises ValidationError on bad data — caller routes to DLQ
    return LogEvent.model_validate(parsed)


async def route_to_dlq(
    redis_client: aredis.Redis,
    message_id: str,
    fields: dict,
    reason: str,
) -> None:
    """Write a failed message to the dead-letter queue and ACK it from the main stream.

    After DLQ routing the message is ACKed so it leaves the PEL and stops
    being redelivered. The DLQ entry carries the original fields plus
    dlq_reason and dlq_original_id for diagnosis.
    """
    # Only preserve safe, non-PII metadata in the DLQ entry.
    # Writing raw fields verbatim would preserve any PII that slipped into
    # the payload, defeating the anonymization in the source services.
    dlq_entry = {
        "service": fields.get("service", "unknown"),
        "event": fields.get("event", "unknown"),
        "level": fields.get("level", "unknown"),
        "dlq_reason": reason,
        "dlq_original_id": message_id,
        "dlq_routed_at": datetime.now(tz=timezone.utc).isoformat(),
    }
    await redis_client.xadd(DLQ_STREAM, dlq_entry, maxlen=10_000, approximate=True)
    await redis_client.xack(STREAM_NAME, CONSUMER_GROUP, message_id)
    logger.warning(
        "processor.worker.dlq_routed",
        message_id=message_id,
        reason=reason,
    )


async def process_batch(
    redis_client: aredis.Redis,
    pool: asyncpg.Pool,
    consumer_name: str,
    messages: list,
) -> None:
    """Process one batch of messages from XREADGROUP.

    Per-message flow:
      1. Skip if fields is None (XAUTOCLAIM edge case — message was deleted mid-claim).
      2. Check delivery count via XPENDING. If > MAX_DELIVERY_COUNT, route to DLQ.
      3. Parse fields → LogEvent. ParseError → DLQ immediately (poison pill).
      4. Insert into Postgres. ON CONFLICT means duplicate = safe no-op.
      5. XACK only on successful insert (or confirmed duplicate). On Postgres
         error, do NOT ACK — let the message sit in PEL and be reclaimed later.
    """
    if not messages:
        return

    message_ids = [msg_id for msg_id, _ in messages]

    # Fetch delivery counts for the whole batch in one XPENDING call
    pending_entries = await redis_client.xpending_range(
        STREAM_NAME,
        CONSUMER_GROUP,
        min=message_ids[0],
        max=message_ids[-1],
        count=len(message_ids),
        consumername=consumer_name,
    )
    delivery_counts = {entry["message_id"]: entry["times_delivered"] for entry in pending_entries}

    for message_id, fields in messages:
        # Edge case: XAUTOCLAIM can return None fields for deleted messages
        if fields is None:
            logger.warning("processor.worker.nil_fields_skipped", message_id=message_id)
            continue

        log = structlog.contextvars.bind_contextvars(message_id=message_id)  # noqa: F841

        delivery_count = delivery_counts.get(message_id, 1)
        if delivery_count > MAX_DELIVERY_COUNT:
            await route_to_dlq(
                redis_client,
                message_id,
                fields,
                reason=f"exceeded_max_delivery_count:{delivery_count}",
            )
            structlog.contextvars.clear_contextvars()
            continue

        # Parse — validation errors are poison pills, no retry value
        try:
            event = parse_fields(fields)
        except (KeyError, ValueError, ValidationError) as exc:
            await route_to_dlq(
                redis_client,
                message_id,
                fields,
                # Omit exc message — Pydantic ValidationError messages can
                # include the field values that failed validation.
                reason=f"parse_error:{type(exc).__name__}",
            )
            structlog.contextvars.clear_contextvars()
            continue

        # Persist — do NOT ACK on Postgres error; let reclaim handle retry
        try:
            inserted = await insert_log(pool, event, message_id)
        except asyncpg.PostgresError as exc:
            # Log only the error class — asyncpg error messages can include
            # table names, column names, and partial query text.
            logger.error(
                "processor.worker.postgres_error",
                message_id=message_id,
                error_type=type(exc).__name__,
            )
            structlog.contextvars.clear_contextvars()
            continue

        await redis_client.xack(STREAM_NAME, CONSUMER_GROUP, message_id)

        if inserted:
            logger.info(
                "processor.worker.log_inserted",
                service=event.service,
                level=event.level,
                log_event=event.event,
            )
        else:
            logger.debug(
                "processor.worker.log_duplicate",
                service=event.service,
                log_event=event.event,
            )

        structlog.contextvars.clear_contextvars()


async def reclaim_stale_pending(
    redis_client: aredis.Redis,
    pool: asyncpg.Pool,
    consumer_name: str,
    min_idle_ms: int = 30_000,
) -> None:
    """Reclaim messages that have been pending (unACKed) for longer than min_idle_ms.

    This handles the crash-recovery case: a worker died after reading but
    before ACKing. XAUTOCLAIM transfers ownership of idle PEL entries to this
    consumer, then we process them through the same batch pipeline.

    The "0-0" cursor means start from the beginning of the PEL. We loop until
    the returned next_id is "0-0", which signals no more entries to claim.
    """
    cursor = "0-0"

    while True:
        result = await redis_client.xautoclaim(
            STREAM_NAME,
            CONSUMER_GROUP,
            consumer_name,
            min_idle_time=min_idle_ms,
            start_id=cursor,
            count=BATCH_SIZE,
        )

        # xautoclaim returns (next_id, messages, deleted_ids)
        next_id, messages, _deleted = result

        if messages:
            logger.info(
                "processor.worker.reclaiming_stale",
                count=len(messages),
                min_idle_ms=min_idle_ms,
            )
            await process_batch(redis_client, pool, consumer_name, messages)

        # "0-0" means we've scanned the full PEL
        if next_id == "0-0":
            break
        cursor = next_id


async def run_worker(
    redis_client: aredis.Redis,
    pool: asyncpg.Pool,
    consumer_name: str,
    shutdown_event: asyncio.Event,
) -> None:
    """Main XREADGROUP loop.

    On each iteration:
      1. Reclaim any stale pending messages from crashed workers.
      2. Read a fresh batch with XREADGROUP using ">" (new, undelivered messages).
      3. Process the batch.
      4. If shutdown was signaled and there's nothing left to process, exit cleanly.

    BLOCK_MS causes XREADGROUP to long-poll Redis rather than busy-loop, keeping
    CPU near zero during quiet periods. The shutdown_event check after each
    unblocked read allows graceful draining before the process exits.
    """
    logger.info(
        "processor.worker.started",
        consumer_name=consumer_name,
        stream=STREAM_NAME,
        group=CONSUMER_GROUP,
        batch_size=BATCH_SIZE,
    )

    last_reclaim_at: float = 0.0

    while not shutdown_event.is_set():
        # Reclaim stale pending messages from crashed workers.
        # Gated to every 30s — XAUTOCLAIM is a Redis round trip and stale
        # messages only appear after a crash, not on every batch.
        now = time.monotonic()
        if now - last_reclaim_at >= 30.0:
            try:
                await reclaim_stale_pending(redis_client, pool, consumer_name)
                last_reclaim_at = time.monotonic()
            except Exception as exc:
                logger.error("processor.worker.reclaim_error", error=str(exc))

        # Read fresh messages. ">" means "give me only messages not yet delivered
        # to any consumer in this group."
        try:
            response = await redis_client.xreadgroup(
                groupname=CONSUMER_GROUP,
                consumername=consumer_name,
                streams={STREAM_NAME: ">"},
                count=BATCH_SIZE,
                block=BLOCK_MS,
            )
        except aredis.RedisError as exc:
            logger.error("processor.worker.xreadgroup_error", error=str(exc))
            # Back off briefly to avoid a tight error loop on transient Redis issues
            await asyncio.sleep(1)
            continue

        if not response:
            # BLOCK_MS elapsed with no new messages — loop back to check shutdown
            continue

        # response shape: [(stream_name, [(message_id, fields), ...])]
        for _stream_name, messages in response:
            try:
                await process_batch(redis_client, pool, consumer_name, messages)
            except Exception as exc:
                logger.error(
                    "processor.worker.batch_error",
                    error=str(exc),
                    count=len(messages),
                    message_id=messages[0][0] if messages else None,
                )

    logger.info("processor.worker.shutdown", consumer_name=consumer_name)