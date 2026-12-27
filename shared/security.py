import hmac
import os
import re

# ANONYMIZE_SECRET is mandatory — crash on startup rather than silently using
# a known key (which makes HMAC output trivially reversible via dictionary attack).
_raw_secret = os.environ.get("ANONYMIZE_SECRET", "")
if not _raw_secret:
    raise RuntimeError(
        "ANONYMIZE_SECRET env var is not set. "
        "Copy .env.example to .env and set a strong random value before starting."
    )
_ANONYMIZE_KEY = _raw_secret.encode()
_TRACE_RE = re.compile(r"^[a-zA-Z0-9_\-]{1,64}\Z")


def anonymize(value: str) -> str:
    """HMAC-SHA256 with a secret key — not reversible without the key."""
    return hmac.new(_ANONYMIZE_KEY, value.encode(), "sha256").hexdigest()[:16]


def safe_trace_id(value: str) -> bool:
    """Returns True if the client-supplied trace ID has a safe format."""
    return bool(_TRACE_RE.match(value))
