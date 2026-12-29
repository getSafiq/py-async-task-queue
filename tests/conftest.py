"""Shared pytest fixtures supporting fakeredis locally and real Redis in CI."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from uuid import uuid4

import fakeredis.aioredis
import pytest
import redis.asyncio as aioredis

from taskqueue.broker import RedisBroker
from taskqueue.config import Settings


@pytest.fixture
async def broker() -> AsyncIterator[RedisBroker]:
    redis_url = os.getenv("TEST_REDIS_URL")
    prefix = f"tqtest:{uuid4().hex[:8]}"
    settings = Settings(
        queue_prefix=prefix,
        base_backoff_seconds=0.05,
        max_backoff_seconds=1.0,
        visibility_timeout_seconds=1.0,
        poll_interval_seconds=0.02,
        scheduler_interval_seconds=0.05,
    )
    if redis_url:
        client = aioredis.from_url(redis_url, decode_responses=True)
    else:
        client = fakeredis.aioredis.FakeRedis(decode_responses=True)

    b = RedisBroker(client, settings)
    try:
        yield b
    finally:
        keys = await client.keys(f"{prefix}:*")
        if keys:
            await client.delete(*keys)
        await b.close()
