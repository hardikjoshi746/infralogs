import hmac
import os
import re

_ANONYMIZE_KEY = os.environ.get("ANONYMIZE_SECRET", "change-me-before-prod").encode()
_TRACE_RE = re.compile(r"^[a-zA-Z0-9_\-]{1,64}\Z")


def anonymize(value: str) -> str:
    """HMAC-SHA256 with a secret key — not reversible without the key."""
    return hmac.new(_ANONYMIZE_KEY, value.encode(), "sha256").hexdigest()[:16]


def safe_trace_id(value: str) -> bool:
    """Returns True if the client-supplied trace ID has a safe format."""
    return bool(_TRACE_RE.match(value))
