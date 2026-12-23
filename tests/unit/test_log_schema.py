import pytest
from pydantic import ValidationError

from shared.log_schema import LogEvent


VALID = {
    "service": "payment",
    "event": "payment.processed",
    "level": "info",
    "timestamp": 1700000000.0,
}


class TestLogEventValid:
    def test_minimal_valid(self):
        e = LogEvent(**VALID)
        assert e.service == "payment"
        assert e.schema_version == 1
        assert e.trace_id is None
        assert e.payload == {}

    def test_all_levels_accepted(self):
        for level in ("debug", "info", "warning", "error", "critical"):
            e = LogEvent(**{**VALID, "level": level})
            assert e.level == level

    def test_extra_fields_ignored(self):
        e = LogEvent(**{**VALID, "unknown_field": "dropped"})
        assert not hasattr(e, "unknown_field")

    def test_payload_accepts_nested_dict(self):
        e = LogEvent(**{**VALID, "payload": {"user_id": "u1", "amount": 99.9}})
        assert e.payload["amount"] == 99.9

    def test_trace_id_accepts_string(self):
        e = LogEvent(**{**VALID, "trace_id": "abc-123"})
        assert e.trace_id == "abc-123"

    def test_schema_version_explicit(self):
        e = LogEvent(**{**VALID, "schema_version": 3})
        assert e.schema_version == 3


class TestLogEventInvalid:
    def test_missing_service(self):
        with pytest.raises(ValidationError):
            LogEvent(**{k: v for k, v in VALID.items() if k != "service"})

    def test_missing_event(self):
        with pytest.raises(ValidationError):
            LogEvent(**{k: v for k, v in VALID.items() if k != "event"})

    def test_missing_level(self):
        with pytest.raises(ValidationError):
            LogEvent(**{k: v for k, v in VALID.items() if k != "level"})

    def test_missing_timestamp(self):
        with pytest.raises(ValidationError):
            LogEvent(**{k: v for k, v in VALID.items() if k != "timestamp"})

    def test_invalid_level_rejected(self):
        with pytest.raises(ValidationError):
            LogEvent(**{**VALID, "level": "verbose"})

    def test_service_empty_string(self):
        with pytest.raises(ValidationError):
            LogEvent(**{**VALID, "service": ""})

    def test_service_too_long(self):
        with pytest.raises(ValidationError):
            LogEvent(**{**VALID, "service": "x" * 65})

    def test_event_empty_string(self):
        with pytest.raises(ValidationError):
            LogEvent(**{**VALID, "event": ""})

    def test_event_too_long(self):
        with pytest.raises(ValidationError):
            LogEvent(**{**VALID, "event": "x" * 129})

    def test_schema_version_zero_rejected(self):
        with pytest.raises(ValidationError):
            LogEvent(**{**VALID, "schema_version": 0})

    def test_schema_version_negative_rejected(self):
        with pytest.raises(ValidationError):
            LogEvent(**{**VALID, "schema_version": -1})
