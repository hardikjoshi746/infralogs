import structlog


def configure_logging() -> None:
    """Configure structlog to emit JSON lines to stdout."""
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.TimeStamper(fmt=None),
            structlog.processors.add_log_level,
            structlog.processors.JSONRenderer(),
        ]
    )