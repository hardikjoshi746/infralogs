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


async def run_migrations(pool: asyncpg.Pool, migrations_dir: Path) -> None:
    """Apply SQL migration files in lexicographic order, skipping already-applied ones.

    Tracks applied filenames in schema_migrations so each file runs exactly
    once across all restarts and replicas. pg_advisory_xact_lock ensures only
    one worker executes migrations even when replicas race at startup.
    """
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock(1234567)")

            await conn.execute("""
                CREATE TABLE IF NOT EXISTS schema_migrations (
                    filename   TEXT        PRIMARY KEY,
                    applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
                )
            """)

            applied = {
                row["filename"]
                for row in await conn.fetch("SELECT filename FROM schema_migrations")
            }

            for migration_file in sorted(migrations_dir.glob("*.sql")):
                if migration_file.name in applied:
                    logger.debug(
                        "processor.db.migration_skipped",
                        filename=migration_file.name,
                    )
                    continue

                await conn.execute(migration_file.read_text())
                await conn.execute(
                    "INSERT INTO schema_migrations (filename) VALUES ($1)",
                    migration_file.name,
                )
                logger.info(
                    "processor.db.migration_applied",
                    filename=migration_file.name,
                )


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
                latency_ms,
                status,
                payload
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10::jsonb)
            ON CONFLICT (redis_message_id) DO NOTHING
            """,
            redis_message_id,
            event.service,
            event.event,
            event.level,
            log_timestamp,
            event.trace_id,
            event.schema_version,
            event.latency_ms,
            event.status,
            payload_json,
        )

    # asyncpg returns "INSERT 0 1" for a new row, "INSERT 0 0" on conflict
    inserted = result == "INSERT 0 1"
    return inserted