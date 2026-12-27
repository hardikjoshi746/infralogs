"""Unit tests for processor/db.py — insert_log()."""
import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from processor.db import insert_log
from shared.log_schema import LogEvent


def _make_event(**overrides) -> LogEvent:
    base = dict(
        service="payment",
        event="payment.success",
        level="info",
        timestamp=1700000000.123,
        schema_version=1,
        trace_id="abc-123",
        latency_ms=213.4,
        status="success",
        payload={"amount": 49.99},
    )
    base.update(overrides)
    return LogEvent.model_validate(base)


def _make_pool(execute_return: str) -> MagicMock:
    """Build a fake asyncpg pool whose conn.execute() returns execute_return."""
    mock_conn = AsyncMock()
    mock_conn.execute = AsyncMock(return_value=execute_return)

    # pool.acquire() is used as an async context manager
    mock_pool = MagicMock()
    mock_pool.acquire = MagicMock(
        return_value=AsyncMock(
            __aenter__=AsyncMock(return_value=mock_conn),
            __aexit__=AsyncMock(return_value=False),
        )
    )
    return mock_pool, mock_conn


class TestInsertLog:
    async def test_returns_true_on_new_insert(self):
        pool, conn = _make_pool("INSERT 0 1")
        result = await insert_log(pool, _make_event(), "1700000000000-0")
        assert result is True

    async def test_returns_false_on_conflict(self):
        pool, conn = _make_pool("INSERT 0 0")
        result = await insert_log(pool, _make_event(), "1700000000000-0")
        assert result is False

    async def test_latency_ms_and_status_are_passed(self):
        pool, conn = _make_pool("INSERT 0 1")
        event = _make_event(latency_ms=99.5, status="error")
        await insert_log(pool, event, "1700000000000-0")

        args = conn.execute.call_args[0]
        # $8 = latency_ms (index 8), $9 = status (index 9)
        assert args[8] == 99.5
        assert args[9] == "error"

    async def test_latency_ms_and_status_none_passed_as_none(self):
        pool, conn = _make_pool("INSERT 0 1")
        event = _make_event(latency_ms=None, status=None)
        await insert_log(pool, event, "1700000000000-0")

        args = conn.execute.call_args[0]
        assert args[8] is None
        assert args[9] is None