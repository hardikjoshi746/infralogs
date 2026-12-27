import json
from datetime import datetime, timezone
from pathlib import Path

import asyncpg
import structlog

from shared.log_schema import LogEvent

logger = structlog.get_logger()


async def create_pool(dsn: str) -> asyncpg.Pool:
    """Create an asyncpg connection pool.

    min_size=2 keeps two warm connections at all times so the first batch
    after a quiet period doesn't pay connection-establishment latency.
    max_size=10 caps Postgres server connections per worker instance.
    """
    pool = await asyncpg.create_pool(
        dsn,
        min_size=2,
        max_size=10,
        command_timeout=30,
    )
    return pool


async def run_migrations(pool: asyncpg.Pool, migration_path: Path) -> None:
    """Apply SQL migration files idempotently.

    Uses pg_advisory_xact_lock so only one worker runs migrations at startup
    even when multiple processor replicas race. The lock is transaction-scoped
    and auto-releases on commit/rollback — no explicit unlock needed.
    """
    sql = migration_path.read_text()

    async with pool.acquire() as conn:
        async with conn.transaction():
            # Lock key 1234567 — arbitrary stable integer, unique to this migration
            await conn.execute("SELECT pg_advisory_xact_lock(1234567)")
            await conn.execute(sql)

    logger.info("processor.db.migrations_applied", path=str(migration_path))


async def insert_log(
    pool: asyncpg.Pool,
    event: LogEvent,
    redis_message_id: str,
) -> bool:
    """Insert a log event, skipping duplicates by redis_message_id.

    Returns True if the row was newly inserted, False if it already existed
    (idempotent replay). ON CONFLICT DO NOTHING ensures exactly-once storage
    even when a message is redelivered after a worker crash.
    """
    log_timestamp = datetime.fromtimestamp(event.timestamp, tz=timezone.utc)
    payload_json = json.dumps(event.payload)

    async with pool.acquire() as conn:
        result = await conn.execute(
            """
            INSERT INTO logs (
                redis_message_id,
                service,
                event,
                level,
                log_timestamp,
                trace_id,
                schema_version,
                payload
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb)
            ON CONFLICT (redis_message_id) DO NOTHING
            """,
            redis_message_id,
            event.service,
            event.event,
            event.level,
            log_timestamp,
            event.trace_id,
            event.schema_version,
            payload_json,
        )

    # asyncpg returns "INSERT 0 1" for a new row, "INSERT 0 0" on conflict
    inserted = result == "INSERT 0 1"
    return inserted