"""
detector/haiku.py

Calls Claude via the Claude Agent SDK (uses Claude Code auth — no API key needed).

The SDK runs the `claude` CLI as a subprocess, so this module cannot run inside
Docker. The detector process must run locally alongside a Dockerized stack.

Returns None on failure so the caller writes a degraded alert instead.
"""
from typing import Optional

import structlog
from claude_agent_sdk import AssistantMessage, ClaudeAgentOptions, ResultMessage, TextBlock, query

from detector.prompts import SYSTEM_PROMPT, build_prompt
from .models import AnomalyAnalysis, _parse_response

logger = structlog.get_logger()


async def call_haiku(
    service: str,
    stats: dict,
    rule_triggered: str,
) -> Optional[AnomalyAnalysis]:
    """
    Call Claude via Agent SDK and return a parsed AnomalyAnalysis, or None on failure.
    record_call() is the caller's responsibility.
    """
    user_prompt = build_prompt(service, stats, rule_triggered)
    # Combine system + user since ClaudeAgentOptions has no system_prompt field
    full_prompt = f"{SYSTEM_PROMPT}\n\n{user_prompt}"

    text = ""
    try:
        async for message in query(
            prompt=full_prompt,
            options=ClaudeAgentOptions(allowed_tools=[]),
        ):
            if isinstance(message, AssistantMessage):
                for block in message.content:
                    if isinstance(block, TextBlock):
                        text += block.text
            elif isinstance(message, ResultMessage) and not text:
                text = message.result or ""
    except Exception as exc:
        logger.error("detector.haiku.sdk_error", service=service, error=str(exc))
        return None

    if not text:
        logger.warning("detector.haiku.empty_response", service=service)
        return None

    analysis = _parse_response(text)
    if analysis:
        logger.info(
            "detector.haiku.success",
            service=service,
            severity=analysis.severity,
            confidence=analysis.confidence,
        )
    return analysis
