"""Exponential backoff with optional full jitter."""

from __future__ import annotations

import random


def compute_backoff(
    attempt: int,
    base_seconds: float = 1.0,
    max_seconds: float = 300.0,
    *,
    jitter: bool = True,
    rng: random.Random | None = None,
) -> float:
    """Compute retry delay in seconds for a 1-indexed retry attempt.

    Uses full jitter: uniform(0, min(max_seconds, base_seconds * 2^(attempt-1))).
    """
    if attempt < 1:
        raise ValueError("attempt must be >= 1")
    if base_seconds <= 0 or max_seconds <= 0:
        raise ValueError("base_seconds and max_seconds must be > 0")

    capped = min(max_seconds, base_seconds * (2 ** (attempt - 1)))
    if not jitter:
        return float(capped)
    generator = rng or random
    return float(generator.uniform(0.0, capped))
