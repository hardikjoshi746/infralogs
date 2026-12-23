from typing import Any, Literal
from pydantic import BaseModel, Field


class LogEvent(BaseModel):
    service: str = Field(..., min_length=1, max_length=64)
    event: str = Field(..., min_length=1, max_length=128)
    level: Literal["debug", "info", "warning", "error", "critical"]
    timestamp: float
    schema_version: int = Field(default=1, ge=1)
    trace_id: str | None = None
    payload: dict[str, Any] = Field(default_factory=dict)

    model_config = {"extra": "ignore"}
