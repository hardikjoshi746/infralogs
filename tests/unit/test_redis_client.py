import json
import pytest
from unittest.mock import AsyncMock

from shipper.redis_client import ship, STREAM_NAME, STREAM_MAXLEN


@pytest.fixture
def mock_redis():
    client = AsyncMock()
    client.xadd = AsyncMock(return_value=b"1700000000-0")
    return client


class TestShipSerialization:
    async def test_flat_string_values_pass_through(self, mock_redis):
        await ship(mock_redis, {"service": "payment", "event": "ok", "level": "info"})
        fields = mock_redis.xadd.call_args.args[1]
        assert fields["service"] == "payment"

    async def test_nested_dict_serialized_to_json_string(self, mock_redis):
        event = {**{"service": "payment", "event": "ok", "level": "info"},
                 "payload": {"user_id": "u1", "amount": 50}}
        await ship(mock_redis, event)
        fields = mock_redis.xadd.call_args.args[1]
        assert isinstance(fields["payload"], str)
        assert json.loads(fields["payload"])["user_id"] == "u1"

    async def test_list_values_serialized_to_json_string(self, mock_redis):
        await ship(mock_redis, {"service": "order", "tags": ["urgent", "retry"]})
        fields = mock_redis.xadd.call_args.args[1]
        assert isinstance(fields["tags"], str)
        assert json.loads(fields["tags"]) == ["urgent", "retry"]

    async def test_none_values_dropped(self, mock_redis):
        await ship(mock_redis, {"service": "payment", "trace_id": None, "event": "ok"})
        fields = mock_redis.xadd.call_args.args[1]
        assert "trace_id" not in fields
        assert "service" in fields

    async def test_mixed_none_and_values(self, mock_redis):
        await ship(mock_redis, {"service": "user", "trace_id": None,
                                "level": "error", "payload": None})
        fields = mock_redis.xadd.call_args.args[1]
        assert "trace_id" not in fields
        assert "payload" not in fields
        assert fields["service"] == "user"

    async def test_xadd_called_with_correct_stream_and_maxlen(self, mock_redis):
        await ship(mock_redis, {"service": "x", "event": "y"})
        assert mock_redis.xadd.call_args.args[0] == STREAM_NAME
        assert mock_redis.xadd.call_args.kwargs["maxlen"] == STREAM_MAXLEN
        assert mock_redis.xadd.call_args.kwargs["approximate"] is True

    async def test_empty_event_produces_empty_xadd_fields(self, mock_redis):
        await ship(mock_redis, {})
        fields = mock_redis.xadd.call_args.args[1]
        assert fields == {}

    async def test_numeric_values_pass_through_unchanged(self, mock_redis):
        await ship(mock_redis, {"timestamp": 1700000000.0, "schema_version": 1})
        fields = mock_redis.xadd.call_args.args[1]
        assert fields["timestamp"] == 1700000000.0
        assert fields["schema_version"] == 1
