"""
detector/prompts.py

Prompt templates for Claude Haiku anomaly classification.

Kept short — Haiku is fast and cheap, but every token costs.
The system prompt fixes the output schema so parse_haiku_response()
can rely on a stable JSON structure.
"""

SYSTEM_PROMPT = """\
You are an infrastructure anomaly detector. You receive a 5-minute window of
service metrics and must return a JSON object — nothing else.

Output schema (all fields required):
{
  "root_cause": "<one sentence>",
  "confidence": <0.0–1.0>,
  "affected_services": ["<service>", ...],
  "suggested_fix": "<one sentence>",
  "severity": "<low|medium|high|critical>"
}

Severity rules:
  critical — error_rate > 50% or p99 > 5000ms
  high     — error_rate > 25% or p99 > 2000ms
  medium   — error_rate > 10% or p99 > 1000ms
  low      — anything below medium thresholds

Be concise. Do not explain your reasoning outside the JSON object.\
"""


def build_prompt(service: str, stats: dict, rule_triggered: str) -> str:
    return (
        f"Service: {service}\n"
        f"Window: {stats['window_start'].strftime('%H:%M:%S')}–"
        f"{stats['window_end'].strftime('%H:%M:%S')} UTC\n"
        f"Total requests: {stats['total']}\n"
        f"Error count: {stats['errors']}\n"
        f"Error rate: {stats['error_rate']:.1%}\n"
        f"p99 latency: {stats['p99_latency_ms']:.0f}ms\n"
        f"Avg latency: {stats['avg_latency_ms']:.0f}ms\n"
        f"Rule triggered: {rule_triggered}\n"
        "\nClassify this anomaly."
    )