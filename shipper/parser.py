import json
import structlog

from shared.log_schema import LogEvent

logger = structlog.get_logger()


def parse_line(raw: bytes, container_name: str) -> LogEvent | None:
    """Parse a raw log line from a container into a LogEvent.

    Returns None if the line is malformed or fails schema validation.
    """
    try:
        text = raw.decode("utf-8", errors="replace").strip()
    except Exception:
        logger.warning("shipper.parse.decode_error", container=container_name)
        return None

    if not text:
        return None

    try:
        data = json.loads(text)
    except json.JSONDecodeError:
        # Do not log the raw line — it may contain PII from a debug print or
        # stack trace that bypasses the HMAC anonymization in the services.
        logger.warning("shipper.parse.not_json", container=container_name)
        return None

    try:
        return LogEvent.model_validate(data)
    except Exception:
        logger.warning("shipper.parse.schema_error", container=container_name)
        return None
