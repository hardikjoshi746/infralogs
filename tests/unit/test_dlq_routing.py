"""Unit tests for processor/worker.py — route_to_dlq()."""
from datetime import datetime
from unittest.mock import AsyncMock, call

import pytest

from processor.worker import DLQ_STREAM, STREAM_NAME, CONSUMER_GROUP, route_to_dlq


def _make_redis() -> AsyncMock:
    client = AsyncMock()
    client.xadd = AsyncMock()
    client.xack = AsyncMock()
    return client


_SAMPLE_FIELDS = {
    "service": "payment",
    "event": "payment.failed",
    "level": "error",
    "timestamp": "1700000000.0",
    "payload": "{}",
}


class TestRouteToDlq:
    async def test_dlq_entry_contains_original_fields_plus_metadata(self):
        redis = _make_redis()
        await route_to_dlq(redis, "1700-0", _SAMPLE_FIELDS, reason="parse_error:ValueError:bad")

        xadd_kwargs = redis.xadd.call_args
        entry = xadd_kwargs[0][1]  # second positional arg is the fields dict

        # Original fields preserved
        assert entry["service"] == "payment"
        assert entry["event"] == "payment.failed"

        # DLQ metadata added
        assert entry["dlq_reason"] == "parse_error:ValueError:bad"
        assert entry["dlq_original_id"] == "1700-0"
        assert "dlq_routed_at" in entry

    async def test_dlq_routed_at_is_valid_iso_timestamp(self):
        redis = _make_redis()
        await route_to_dlq(redis, "1700-0", _SAMPLE_FIELDS, reason="test")

        entry = redis.xadd.call_args[0][1]
        # Should not raise — valid ISO 8601
        parsed = datetime.fromisoformat(entry["dlq_routed_at"])
        assert parsed.tzinfo is not None  # must be timezone-aware

    async def test_xadd_called_with_maxlen_and_approximate(self):
        redis = _make_redis()
        await route_to_dlq(redis, "1700-0", _SAMPLE_FIELDS, reason="test")

        _, kwargs = redis.xadd.call_args
        assert kwargs.get("maxlen") == 10_000
        assert kwargs.get("approximate") is True

    async def test_xadd_targets_dlq_stream(self):
        redis = _make_redis()
        await route_to_dlq(redis, "1700-0", _SAMPLE_FIELDS, reason="test")

        stream_arg = redis.xadd.call_args[0][0]
        assert stream_arg == DLQ_STREAM

    async def test_xack_called_after_xadd(self):
        redis = _make_redis()
        await route_to_dlq(redis, "1700-0", _SAMPLE_FIELDS, reason="test")

        redis.xack.assert_awaited_once_with(STREAM_NAME, CONSUMER_GROUP, "1700-0")

    async def test_xack_called_after_xadd_ordering(self):
        """xadd must complete before xack — ACK removes from PEL so DLQ write must succeed first."""
        call_order = []
        redis = _make_redis()
        redis.xadd = AsyncMock(side_effect=lambda *a, **kw: call_order.append("xadd"))
        redis.xack = AsyncMock(side_effect=lambda *a, **kw: call_order.append("xack"))

        await route_to_dlq(redis, "1700-0", _SAMPLE_FIELDS, reason="test")

        assert call_order == ["xadd", "xack"]