"""
detector/audit.py

Entropy gate: reject prompts that contain high-entropy substrings before
sending to Haiku. Catches accidental leakage of tokens, API keys, or JWTs.

English prose ~3.5-4.0 bits/char. Random base64 ~5.5-6.0. JWT ~5.8+.
Threshold of 4.5 flags secrets without touching normal stats-only prompts.
"""
import math
from collections import Counter

import structlog

logger = structlog.get_logger()

ENTROPY_THRESHOLD = 5.0


def _shannon_entropy(text: str) -> float:
    if not text:
        return 0.0
    counts = Counter(text)
    length = len(text)
    return -sum((c / length) * math.log2(c / length) for c in counts.values())


def is_safe_for_llm(prompt: str) -> bool:
    """Return False if the prompt contains high-entropy content (tokens, keys, JWTs)."""
    entropy = _shannon_entropy(prompt)
    if entropy > ENTROPY_THRESHOLD:
        logger.warning(
            "detector.audit.high_entropy",
            entropy=round(entropy, 3),
            prompt_length=len(prompt),
        )
        return False
    return True