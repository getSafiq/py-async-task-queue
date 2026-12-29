"""Integration tests for RedisBroker priority queues, scheduling, DLQ, and recovery."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from taskqueue.broker import RedisBroker
from taskqueue.config import Settings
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


async def test_ack_success_sets_result_ttl_when_configured(broker: RedisBroker) -> None:
    assert Settings().result_ttl_seconds is None
    assert Settings(result_ttl_seconds=30).result_ttl_seconds == 30

    # Without the setting, finished records stay in Redis indefinitely.
    rec = await broker.enqueue(TaskRecord(name="keep-forever"))
    claimed = await broker.claim_next(["default"], "w1")
    assert claimed is not None and claimed.id == rec.id
    await broker.ack_success(claimed, {"ok": True})
    assert await broker.redis.ttl(broker._task_key(rec.id)) == -1

    # With the setting, ack_success applies the TTL to the finished record.
    ttl_broker = RedisBroker(
        broker.redis, broker.settings.model_copy(update={"result_ttl_seconds": 60})
    )
    rec2 = await ttl_broker.enqueue(TaskRecord(name="expire-eventually"))
    claimed2 = await ttl_broker.claim_next(["default"], "w2")
    assert claimed2 is not None and claimed2.id == rec2.id
    finished = await ttl_broker.ack_success(claimed2, {"ok": True})
    assert finished.status == TaskStatus.SUCCEEDED

    ttl = await ttl_broker.redis.ttl(ttl_broker._task_key(rec2.id))
    assert 0 < ttl <= 60
    stored = await ttl_broker.get_task(rec2.id)
    assert stored is not None and stored.result == {"ok": True}


async def test_list_tasks_prunes_expired_result_ids_from_index(broker: RedisBroker) -> None:
    expired = await broker.enqueue(TaskRecord(name="expired"))
    live = await broker.enqueue(TaskRecord(name="live"))

    # Simulate Redis expiring the finished record's key.
    assert await broker.redis.delete(broker._task_key(expired.id)) == 1

    tasks = await broker.list_tasks()
    assert [task.id for task in tasks] == [live.id]
    assert await broker.redis.zscore(broker._task_index_key(), expired.id) is None
    assert await broker.redis.zscore(broker._task_index_key(), live.id) is not None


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
