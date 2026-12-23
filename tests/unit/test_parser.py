import json
import pytest

from shipper.parser import parse_line


VALID = {
    "service": "payment",
    "event": "payment.processed",
    "level": "info",
    "timestamp": 1700000000.0,
}


class TestParserValid:
    def test_valid_json_returns_log_event(self):
        result = parse_line(json.dumps(VALID).encode(), "payment")
        assert result is not None
        assert result.service == "payment"
        assert result.level == "info"

    def test_extra_fields_in_json_ignored(self):
        data = {**VALID, "docker_host": "moby", "stream": "stdout"}
        result = parse_line(json.dumps(data).encode(), "payment")
        assert result is not None

    def test_leading_trailing_whitespace_stripped(self):
        raw = b"   " + json.dumps(VALID).encode() + b"\n  "
        result = parse_line(raw, "payment")
        assert result is not None

    def test_all_valid_levels_parsed(self):
        for level in ("debug", "info", "warning", "error", "critical"):
            result = parse_line(json.dumps({**VALID, "level": level}).encode(), "payment")
            assert result is not None


class TestParserInvalid:
    def test_empty_bytes_returns_none(self):
        assert parse_line(b"", "payment") is None

    def test_whitespace_only_returns_none(self):
        assert parse_line(b"   \n  ", "payment") is None

    def test_non_json_text_returns_none(self):
        assert parse_line(b"this is plain text", "payment") is None

    def test_invalid_json_returns_none(self):
        assert parse_line(b"{broken json}", "payment") is None

    def test_json_array_returns_none(self):
        assert parse_line(b'["a", "b"]', "payment") is None

    def test_missing_required_field_returns_none(self):
        data = {k: v for k, v in VALID.items() if k != "level"}
        assert parse_line(json.dumps(data).encode(), "payment") is None

    def test_non_utf8_bytes_does_not_raise(self):
        raw = b"\xff\xfe" + b"not valid utf8"
        result = parse_line(raw, "payment")
        assert result is None

    def test_invalid_level_returns_none(self):
        data = {**VALID, "level": "verbose"}
        assert parse_line(json.dumps(data).encode(), "payment") is None

    def test_container_name_does_not_affect_parse(self):
        raw = json.dumps(VALID).encode()
        r1 = parse_line(raw, "payment")
        r2 = parse_line(raw, "order-service-prod")
        assert r1 is not None and r2 is not None
        assert r1.service == r2.service
