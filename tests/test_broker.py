"""Integration tests for RedisBroker priority queues, scheduling, DLQ, and recovery."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from taskqueue.broker import RedisBroker
from taskqueue.models import Priority, TaskRecord, TaskStatus, WorkerHeartbeat


async def test_priority_ordering(broker: RedisBroker) -> None:
    low = await broker.enqueue(TaskRecord(name="job", priority=Priority.LOW))
    high = await broker.enqueue(TaskRecord(name="job", priority=Priority.HIGH))
    critical = await broker.enqueue(TaskRecord(name="job", priority=Priority.CRITICAL))

    first = await broker.claim_next(["default"], "w1")
    second = await broker.claim_next(["default"], "w1")
    third = await broker.claim_next(["default"], "w1")

    assert first is not None and first.id == critical.id
    assert second is not None and second.id == high.id
    assert third is not None and third.id == low.id


async def test_idempotency_deduplication(broker: RedisBroker) -> None:
    r1 = await broker.enqueue(TaskRecord(name="send_email", idempotency_key="order-123"))
    r2 = await broker.enqueue(TaskRecord(name="send_email", idempotency_key="order-123"))
    assert r1.id == r2.id
    stats = await broker.get_stats()
    assert stats.ready == 1


async def test_delayed_scheduling_and_promotion(broker: RedisBroker) -> None:
    future = datetime.now(UTC) + timedelta(seconds=60)
    rec = await broker.enqueue(TaskRecord(name="delayed", scheduled_for=future))
    assert rec.status == TaskStatus.SCHEDULED
    assert await broker.promote_due_tasks(["default"]) == 0

    # Backdate scheduled score to simulate time passing
    past = datetime.now(UTC) - timedelta(seconds=1)
    await broker.redis.zadd(broker._scheduled_key("default"), {rec.id: past.timestamp()})
    promoted = await broker.promote_due_tasks(["default"])
    assert promoted == 1

    claimed = await broker.claim_next(["default"], "w1")
    assert claimed is not None and claimed.id == rec.id


async def test_cancel_and_dlq_replay(broker: RedisBroker) -> None:
    rec = await broker.enqueue(TaskRecord(name="job"))
    cancelled = await broker.cancel_task(rec.id)
    assert cancelled is not None and cancelled.status == TaskStatus.CANCELLED
    assert await broker.claim_next(["default"], "w1") is None

    replayed = await broker.retry_dead_task(rec.id)
    assert replayed is not None and replayed.status == TaskStatus.PENDING
    claimed = await broker.claim_next(["default"], "w1")
    assert claimed is not None and claimed.id == rec.id


async def test_reclaim_stale_processing_task(broker: RedisBroker) -> None:
    rec = await broker.enqueue(TaskRecord(name="slow_job", max_retries=2))
    claimed = await broker.claim_next(["default"], "dead-worker")
    assert claimed is not None

    # Expire visibility deadline
    past = datetime.now(UTC).timestamp() - 5.0
    await broker.redis.zadd(broker._processing_key("default"), {claimed.id: past})

    reclaimed = await broker.reclaim_stale_tasks(["default"])
    assert reclaimed == 1
    reclaimed_task = await broker.claim_next(["default"], "healthy-worker")
    assert reclaimed_task is not None and reclaimed_task.id == rec.id
    assert reclaimed_task.attempt == 2


async def test_worker_heartbeats(broker: RedisBroker) -> None:
    hb = WorkerHeartbeat(
        worker_id="worker-a",
        queues=["default", "emails"],
        concurrency=4,
        active_tasks=1,
        processed_total=12,
        failed_total=1,
    )
    await broker.record_heartbeat(hb)
    workers = await broker.list_workers()
    assert len(workers) == 1
    assert workers[0].worker_id == "worker-a"
    assert workers[0].processed_total == 12
