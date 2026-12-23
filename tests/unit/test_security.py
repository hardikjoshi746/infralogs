import pytest

import shared.security as sec
from shared.security import anonymize, safe_trace_id


class TestAnonymize:
    def test_returns_16_char_hex(self):
        result = anonymize("user@example.com")
        assert len(result) == 16
        assert all(c in "0123456789abcdef" for c in result)

    def test_deterministic_same_input(self):
        assert anonymize("alice") == anonymize("alice")

    def test_different_inputs_differ(self):
        assert anonymize("alice") != anonymize("bob")

    def test_empty_string_returns_hex(self):
        result = anonymize("")
        assert len(result) == 16

    def test_key_sensitivity(self):
        original_key = sec._ANONYMIZE_KEY
        sec._ANONYMIZE_KEY = b"key-a"
        result_a = sec.anonymize("alice")
        sec._ANONYMIZE_KEY = b"key-b"
        result_b = sec.anonymize("alice")
        sec._ANONYMIZE_KEY = original_key
        assert result_a != result_b

    def test_unicode_input(self):
        result = anonymize("用户@example.com")
        assert len(result) == 16


class TestSafeTraceId:
    @pytest.mark.parametrize("valid", [
        "abc123",
        "ABC-XYZ",
        "trace_id_001",
        "a" * 64,
        "A",
        "mix-of_BOTH-123",
    ])
    def test_valid_formats(self, valid):
        assert safe_trace_id(valid) is True

    @pytest.mark.parametrize("invalid", [
        "",
        "a" * 65,
        "has space",
        "has.dot",
        "has@symbol",
        "newline\n",
        "tab\t",
        "../traversal",
        "<script>",
    ])
    def test_invalid_formats(self, invalid):
        assert safe_trace_id(invalid) is False
