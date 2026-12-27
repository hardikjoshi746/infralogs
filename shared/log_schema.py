import json
from typing import Any, Literal
from pydantic import BaseModel, Field, field_validator


class LogEvent(BaseModel):
    service: str = Field(..., min_length=1, max_length=64)
    event: str = Field(..., min_length=1, max_length=128)
    level: Literal["debug", "info", "warning", "error", "critical"]
    timestamp: float
    schema_version: int = Field(default=1, ge=1)
    trace_id: str | None = None
    # Promoted from payload so the Anomaly Detector rule engine can query them
    # with simple SQL (SELECT avg(latency_ms)) instead of JSONB extraction.
    latency_ms: float | None = None
    status: str | None = Field(default=None, max_length=64)
    payload: dict[str, Any] = Field(default_factory=dict)

    model_config = {"extra": "ignore"}

    @field_validator("payload")
    @classmethod
    def payload_max_size(cls, v: dict) -> dict:
        # 8KB cap: prevents oversized payloads from filling Redis, bloating Postgres,
        # and — critically — consuming the entire Claude API token budget in one LLM call.
        if len(json.dumps(v)) > 8192:
            raise ValueError("payload exceeds 8KB limit")
        return v
