"""Tests for Worker execution, retries, timeouts, DLQ, hooks, and scheduler."""

from __future__ import annotations

import asyncio

from taskqueue.broker import RedisBroker
from taskqueue.client import TaskQueue
from taskqueue.models import TaskStatus
from taskqueue.registry import TaskRegistry
from taskqueue.scheduler import TaskScheduler
from taskqueue.worker import Worker


async def test_async_and_sync_task_execution(broker: RedisBroker) -> None:
    registry = TaskRegistry()
    events: list[str] = []

    async def before(rec) -> None:  # type: ignore[no-untyped-def]
        events.append(f"before:{rec.name}")

    async def after(rec, res) -> None:  # type: ignore[no-untyped-def]
        events.append(f"after:{rec.name}:{res}")

    registry.before_hooks.append(before)
    registry.after_hooks.append(after)

    @registry.task(name="math.mul")
    async def mul(x: int, y: int) -> int:
        return x * y

    @registry.task(name="text.upper")
    def upper(s: str) -> str:
        return s.upper()

    queue = TaskQueue(broker, registry)
    t1 = await queue.enqueue("math.mul", args=[6, 7])
    t2 = await queue.enqueue("text.upper", kwargs={"s": "hello"})

    worker = Worker(broker, registry, use_jitter=False)
    assert await worker.process_one() is True
    assert await worker.process_one() is True
    assert await worker.process_one() is False

    r1 = await queue.get_task(t1.id)
    r2 = await queue.get_task(t2.id)
    assert r1 is not None and r1.status == TaskStatus.SUCCEEDED and r1.result == 42
    assert r2 is not None and r2.status == TaskStatus.SUCCEEDED and r2.result == "HELLO"
    assert "before:math.mul" in events
    assert "after:text.upper:HELLO" in events


async def test_retry_then_succeed(broker: RedisBroker) -> None:
    registry = TaskRegistry()
    calls = 0

    @registry.task(name="flaky", max_retries=2)
    async def flaky() -> str:
        nonlocal calls
        calls += 1
        if calls < 2:
            raise RuntimeError("transient network error")
        return "recovered"

    queue = TaskQueue(broker, registry)
    rec = await queue.enqueue("flaky")

    worker = Worker(broker, registry, use_jitter=False)
    scheduler = TaskScheduler(broker)

    await worker.process_one()
    mid = await queue.get_task(rec.id)
    assert mid is not None and mid.status == TaskStatus.RETRYING

    await asyncio.sleep(0.08)
    assert (await scheduler.tick())["promoted"] == 1

    await worker.process_one()
    done = await queue.get_task(rec.id)
    assert done is not None and done.status == TaskStatus.SUCCEEDED
    assert done.result == "recovered"
    assert done.attempt == 2


async def test_exhaust_retries_moves_to_dlq(broker: RedisBroker) -> None:
    registry = TaskRegistry()

    @registry.task(name="always_fails", max_retries=1)
    async def always_fails() -> None:
        raise ValueError("bad payload")

    queue = TaskQueue(broker, registry)
    rec = await queue.enqueue("always_fails")
    worker = Worker(broker, registry, use_jitter=False)
    scheduler = TaskScheduler(broker)

    await worker.process_one()
    await asyncio.sleep(0.08)
    await scheduler.tick()
    await worker.process_one()

    dead = await queue.get_task(rec.id)
    assert dead is not None and dead.status == TaskStatus.DEAD
    assert dead.error is not None and "ValueError: bad payload" in dead.error
    stats = await queue.get_stats()
    assert stats.dead == 1


async def test_task_timeout_handling(broker: RedisBroker) -> None:
    registry = TaskRegistry()

    @registry.task(name="too_slow", max_retries=0, timeout_seconds=0.05)
    async def too_slow() -> str:
        await asyncio.sleep(0.5)
        return "never"

    queue = TaskQueue(broker, registry)
    rec = await queue.enqueue("too_slow")
    worker = Worker(broker, registry, use_jitter=False)
    await worker.process_one()

    done = await queue.get_task(rec.id)
    assert done is not None and done.status == TaskStatus.DEAD
    assert done.error is not None and "timed out" in done.error


async def test_periodic_job_enqueuing(broker: RedisBroker) -> None:
    scheduler = TaskScheduler(broker)
    scheduler.add_periodic_job(
        name="cleanup",
        task_name="demo.echo",
        interval_seconds=0.05,
        kwargs={"message": "tick"},
    )
    res = await scheduler.tick()
    assert res["periodic_fired"] == 1
    stats = await broker.get_stats()
    assert stats.ready == 1
