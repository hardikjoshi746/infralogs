"""Unit tests for processor/worker.py — parse_fields()."""
import json

import pytest
from pydantic import ValidationError

from processor.worker import parse_fields


def _base_fields(**overrides) -> dict:
    """Minimal valid flat Redis fields dict."""
    base = {
        "service": "payment",
        "event": "payment.success",
        "level": "info",
        "timestamp": "1700000000.123",
        "schema_version": "1",
        "trace_id": "abc-123",
        "latency_ms": "213.4",
        "status": "success",
        "payload": json.dumps({"amount": 49.99}),
    }
    base.update(overrides)
    return base


class TestParseFieldsHappyPath:
    def test_all_fields_present(self):
        event = parse_fields(_base_fields())
        assert event.service == "payment"
        assert event.event == "payment.success"
        assert event.level == "info"
        assert event.timestamp == 1700000000.123
        assert event.schema_version == 1
        assert event.trace_id == "abc-123"
        assert event.latency_ms == 213.4
        assert event.status == "success"
        assert event.payload == {"amount": 49.99}

    def test_timestamp_string_coerced_to_float(self):
        event = parse_fields(_base_fields(timestamp="1700000000.0"))
        assert isinstance(event.timestamp, float)
        assert event.timestamp == 1700000000.0

    def test_schema_version_string_coerced_to_int(self):
        event = parse_fields(_base_fields(schema_version="2"))
        assert isinstance(event.schema_version, int)
        assert event.schema_version == 2

    def test_payload_json_string_decoded_to_dict(self):
        event = parse_fields(_base_fields(payload=json.dumps({"key": "value", "n": 42})))
        assert event.payload == {"key": "value", "n": 42}

    def test_latency_ms_string_coerced_to_float(self):
        event = parse_fields(_base_fields(latency_ms="99.5"))
        assert isinstance(event.latency_ms, float)
        assert event.latency_ms == 99.5


class TestParseFieldsOptionalFields:
    def test_latency_ms_absent_becomes_none(self):
        fields = _base_fields()
        fields.pop("latency_ms")
        event = parse_fields(fields)
        assert event.latency_ms is None

    def test_status_absent_becomes_none(self):
        fields = _base_fields()
        fields.pop("status")
        event = parse_fields(fields)
        assert event.status is None

    def test_trace_id_empty_string_becomes_none(self):
        event = parse_fields(_base_fields(trace_id=""))
        assert event.trace_id is None

    def test_trace_id_absent_becomes_none(self):
        fields = _base_fields()
        fields.pop("trace_id")
        event = parse_fields(fields)
        assert event.trace_id is None

    def test_payload_absent_defaults_to_empty_dict(self):
        fields = _base_fields()
        fields.pop("payload")
        event = parse_fields(fields)
        assert event.payload == {}

    def test_schema_version_absent_defaults_to_1(self):
        fields = _base_fields()
        fields.pop("schema_version")
        event = parse_fields(fields)
        assert event.schema_version == 1


class TestParseFieldsErrors:
    @pytest.mark.parametrize("missing_key", ["service", "event", "level", "timestamp"])
    def test_missing_required_field_raises_key_error(self, missing_key):
        fields = _base_fields()
        fields.pop(missing_key)
        with pytest.raises(KeyError):
            parse_fields(fields)

    def test_bad_payload_json_raises_value_error(self):
        with pytest.raises((ValueError, json.JSONDecodeError)):
            parse_fields(_base_fields(payload="{not valid json"))

    def test_invalid_level_raises_validation_error(self):
        with pytest.raises(ValidationError):
            parse_fields(_base_fields(level="SUPER_CRITICAL"))

    def test_bad_latency_ms_raises_value_error(self):
        with pytest.raises(ValueError):
            parse_fields(_base_fields(latency_ms="not-a-float"))