"""Unit tests for exponential backoff calculation."""

from __future__ import annotations

import random

import pytest

from taskqueue.backoff import compute_backoff


def test_backoff_deterministic_exponential() -> None:
    assert compute_backoff(1, base_seconds=2.0, max_seconds=100.0, jitter=False) == 2.0
    assert compute_backoff(2, base_seconds=2.0, max_seconds=100.0, jitter=False) == 4.0
    assert compute_backoff(3, base_seconds=2.0, max_seconds=100.0, jitter=False) == 8.0
    assert compute_backoff(10, base_seconds=2.0, max_seconds=30.0, jitter=False) == 30.0


def test_backoff_full_jitter_within_bounds() -> None:
    rng = random.Random(42)
    for attempt in range(1, 6):
        cap = min(20.0, 1.0 * (2 ** (attempt - 1)))
        val = compute_backoff(attempt, base_seconds=1.0, max_seconds=20.0, jitter=True, rng=rng)
        assert 0.0 <= val <= cap


def test_backoff_validation() -> None:
    with pytest.raises(ValueError):
        compute_backoff(0)
    with pytest.raises(ValueError):
        compute_backoff(1, base_seconds=0)
