"""
detector/models.py

Shared Pydantic models and response parser for the Anomaly Detector.
"""
import json
from typing import Optional

import structlog
from pydantic import BaseModel, ValidationError

logger = structlog.get_logger()


class AnomalyAnalysis(BaseModel):
    root_cause: str
    confidence: float
    affected_services: list[str]
    suggested_fix: str
    severity: str  # low | medium | high | critical


def _parse_response(text: str) -> Optional[AnomalyAnalysis]:
    """Extract the JSON object from a Claude response."""
    stripped = text.strip()
    if stripped.startswith("```"):
        lines = stripped.splitlines()
        stripped = "\n".join(lines[1:-1] if lines[-1].strip() == "```" else lines[1:])

    try:
        data = json.loads(stripped)
        return AnomalyAnalysis(**data)
    except (json.JSONDecodeError, ValidationError, TypeError) as exc:
        logger.warning("detector.models.parse_failed", error=str(exc), response=text[:200])
        return None
