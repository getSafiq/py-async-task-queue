"""Async Redis broker with priority queues, scheduling, DLQ, and crash recovery."""

from __future__ import annotations

import time
from datetime import UTC, datetime, timedelta
from typing import Any

import redis.asyncio as aioredis

from taskqueue.config import Settings
from taskqueue.models import QueueStats, TaskRecord, TaskStatus, WorkerHeartbeat, utc_now


def _priority_score(priority: int, timestamp_ms: int | None = None) -> float:
    """Compute sorted-set score where higher priority & earlier timestamp pop first."""
    ts = timestamp_ms if timestamp_ms is not None else int(time.time() * 1000)
    return float(-priority * 10**13 + ts)


class RedisBroker:
    """Redis-backed distributed queue broker."""

    def __init__(self, redis_client: aioredis.Redis, settings: Settings | None = None) -> None:
        self.redis = redis_client
        self.settings = settings or Settings()
        self.prefix = self.settings.queue_prefix

    @classmethod
    def from_settings(cls, settings: Settings) -> RedisBroker:
        client = aioredis.from_url(settings.redis_url, decode_responses=True)
        return cls(client, settings)

    def _ready_key(self, queue: str) -> str:
        return f"{self.prefix}:queue:{queue}:ready"

    def _scheduled_key(self, queue: str) -> str:
        return f"{self.prefix}:queue:{queue}:scheduled"

    def _processing_key(self, queue: str) -> str:
        return f"{self.prefix}:queue:{queue}:processing"

    def _dead_key(self, queue: str) -> str:
        return f"{self.prefix}:queue:{queue}:dead"

    def _task_key(self, task_id: str) -> str:
        return f"{self.prefix}:task:{task_id}"

    def _task_index_key(self) -> str:
        return f"{self.prefix}:tasks:index"

    def _queues_key(self) -> str:
        return f"{self.prefix}:queues"

    def _idem_key(self, key: str) -> str:
        return f"{self.prefix}:idem:{key}"

    def _worker_key(self, worker_id: str) -> str:
        return f"{self.prefix}:worker:{worker_id}"

    def _workers_set_key(self) -> str:
        return f"{self.prefix}:workers"

    async def ping(self) -> bool:
        return bool(await self.redis.ping())

    async def close(self) -> None:
        await self.redis.aclose()

    async def enqueue(self, record: TaskRecord) -> TaskRecord:
        """Persist and enqueue a task immediately or into the scheduled sorted set."""
        if record.idempotency_key:
            idem_redis_key = self._idem_key(record.idempotency_key)
            existing_id = await self.redis.get(idem_redis_key)
            if existing_id:
                existing = await self.get_task(existing_id)
                if existing is not None:
                    return existing
            acquired = await self.redis.set(
                idem_redis_key,
                record.id,
                nx=True,
                ex=self.settings.idempotency_ttl_seconds,
            )
            if not acquired:
                existing_id = await self.redis.get(idem_redis_key)
                if existing_id:
                    existing = await self.get_task(existing_id)
                    if existing is not None:
                        return existing

        now = utc_now()
        record.updated_at = now
        is_delayed = record.scheduled_for is not None and record.scheduled_for > now
        record.status = TaskStatus.SCHEDULED if is_delayed else TaskStatus.PENDING

        pipe = self.redis.pipeline(transaction=True)
        pipe.sadd(self._queues_key(), record.queue)
        pipe.set(self._task_key(record.id), record.model_dump_json())
        pipe.zadd(self._task_index_key(), {record.id: now.timestamp()})
        if is_delayed and record.scheduled_for is not None:
            pipe.zadd(
                self._scheduled_key(record.queue), {record.id: record.scheduled_for.timestamp()}
            )
        else:
            pipe.zadd(self._ready_key(record.queue), {record.id: _priority_score(record.priority)})
        await pipe.execute()
        return record

    async def get_task(self, task_id: str) -> TaskRecord | None:
        raw = await self.redis.get(self._task_key(task_id))
        if not raw:
            return None
        return TaskRecord.model_validate_json(raw)

    async def save_task(self, record: TaskRecord) -> None:
        record.updated_at = utc_now()
        await self.redis.set(self._task_key(record.id), record.model_dump_json())

    async def claim_next(self, queues: list[str], worker_id: str) -> TaskRecord | None:
        """Atomically pop the highest-priority task from the given queues and mark it running."""
        for queue in queues:
            popped = await self.redis.zpopmin(self._ready_key(queue), count=1)
            if not popped:
                continue
            task_id, _score = popped[0]
            record = await self.get_task(task_id)
            if record is None or record.status == TaskStatus.CANCELLED:
                continue
            now = utc_now()
            deadline = now.timestamp() + self.settings.visibility_timeout_seconds
            record.status = TaskStatus.RUNNING
            record.worker_id = worker_id
            record.started_at = now
            record.attempt += 1
            record.updated_at = now
            pipe = self.redis.pipeline(transaction=True)
            pipe.set(self._task_key(record.id), record.model_dump_json())
            pipe.zadd(self._processing_key(queue), {record.id: deadline})
            await pipe.execute()
            return record
        return None

    async def ack_success(self, record: TaskRecord, result: Any) -> TaskRecord:
        now = utc_now()
        record.status = TaskStatus.SUCCEEDED
        record.result = result
        record.error = None
        record.finished_at = now
        record.updated_at = now
        pipe = self.redis.pipeline(transaction=True)
        pipe.zrem(self._processing_key(record.queue), record.id)
        task_key = self._task_key(record.id)
        pipe.set(task_key, record.model_dump_json())
        if self.settings.result_ttl_seconds is not None:
            pipe.expire(task_key, self.settings.result_ttl_seconds)
        await pipe.execute()
        return record

    async def schedule_retry(
        self, record: TaskRecord, delay_seconds: float, error_message: str
    ) -> TaskRecord:
        now = utc_now()
        run_at = now + timedelta(seconds=delay_seconds)
        record.status = TaskStatus.RETRYING
        record.error = error_message
        record.scheduled_for = run_at
        record.updated_at = now
        pipe = self.redis.pipeline(transaction=True)
        pipe.zrem(self._processing_key(record.queue), record.id)
        pipe.zadd(self._scheduled_key(record.queue), {record.id: run_at.timestamp()})
        pipe.set(self._task_key(record.id), record.model_dump_json())
        await pipe.execute()
        return record

    async def move_to_dead_letter(self, record: TaskRecord, error_message: str) -> TaskRecord:
        now = utc_now()
        record.status = TaskStatus.DEAD
        record.error = error_message
        record.finished_at = now
        record.updated_at = now
        pipe = self.redis.pipeline(transaction=True)
        pipe.zrem(self._processing_key(record.queue), record.id)
        pipe.zadd(self._dead_key(record.queue), {record.id: now.timestamp()})
        pipe.set(self._task_key(record.id), record.model_dump_json())
        await pipe.execute()
        return record

    async def cancel_task(self, task_id: str) -> TaskRecord | None:
        record = await self.get_task(task_id)
        if record is None:
            return None
        if record.status in {TaskStatus.SUCCEEDED, TaskStatus.CANCELLED}:
            return record
        record.status = TaskStatus.CANCELLED
        record.finished_at = utc_now()
        record.updated_at = record.finished_at
        pipe = self.redis.pipeline(transaction=True)
        pipe.zrem(self._ready_key(record.queue), record.id)
        pipe.zrem(self._scheduled_key(record.queue), record.id)
        pipe.zrem(self._dead_key(record.queue), record.id)
        pipe.set(self._task_key(record.id), record.model_dump_json())
        await pipe.execute()
        return record

    async def retry_dead_task(self, task_id: str) -> TaskRecord | None:
        """Replay a dead or cancelled task back onto its ready queue."""
        record = await self.get_task(task_id)
        if record is None:
            return None
        if record.status not in {TaskStatus.DEAD, TaskStatus.CANCELLED}:
            return record
        now = utc_now()
        record.status = TaskStatus.PENDING
        record.attempt = 0
        record.error = None
        record.finished_at = None
        record.scheduled_for = None
        record.updated_at = now
        pipe = self.redis.pipeline(transaction=True)
        pipe.zrem(self._dead_key(record.queue), record.id)
        pipe.zadd(self._ready_key(record.queue), {record.id: _priority_score(record.priority)})
        pipe.set(self._task_key(record.id), record.model_dump_json())
        await pipe.execute()
        return record

    async def promote_due_tasks(
        self, queues: list[str] | None = None, batch_size: int = 100
    ) -> int:
        """Move scheduled/retrying tasks whose run time has arrived into the ready queue."""
        target_queues = queues or await self.list_queues()
        now_ts = datetime.now(UTC).timestamp()
        promoted = 0
        for queue in target_queues:
            due_ids = await self.redis.zrangebyscore(
                self._scheduled_key(queue), "-inf", now_ts, start=0, num=batch_size
            )
            for task_id in due_ids:
                removed = await self.redis.zrem(self._scheduled_key(queue), task_id)
                if not removed:
                    continue
                record = await self.get_task(task_id)
                if record is None or record.status == TaskStatus.CANCELLED:
                    continue
                record.status = TaskStatus.PENDING
                record.scheduled_for = None
                record.updated_at = utc_now()
                pipe = self.redis.pipeline(transaction=True)
                pipe.set(self._task_key(record.id), record.model_dump_json())
                pipe.zadd(
                    self._ready_key(queue),
                    {record.id: _priority_score(record.priority)},
                )
                await pipe.execute()
                promoted += 1
        return promoted

    async def reclaim_stale_tasks(self, queues: list[str] | None = None) -> int:
        """Re-enqueue tasks whose worker died past the visibility timeout."""
        target_queues = queues or await self.list_queues()
        now_ts = datetime.now(UTC).timestamp()
        reclaimed = 0
        for queue in target_queues:
            stale_ids = await self.redis.zrangebyscore(self._processing_key(queue), "-inf", now_ts)
            for task_id in stale_ids:
                removed = await self.redis.zrem(self._processing_key(queue), task_id)
                if not removed:
                    continue
                record = await self.get_task(task_id)
                if record is None or record.status != TaskStatus.RUNNING:
                    continue
                if record.attempt > record.max_retries:
                    await self.move_to_dead_letter(record, "Worker visibility timeout exceeded")
                else:
                    record.status = TaskStatus.PENDING
                    record.error = "Reclaimed after worker visibility timeout"
                    record.updated_at = utc_now()
                    pipe = self.redis.pipeline(transaction=True)
                    pipe.set(self._task_key(record.id), record.model_dump_json())
                    pipe.zadd(
                        self._ready_key(queue),
                        {record.id: _priority_score(record.priority)},
                    )
                    await pipe.execute()
                reclaimed += 1
        return reclaimed

    async def list_queues(self) -> list[str]:
        members = await self.redis.smembers(self._queues_key())
        queues = sorted(members)
        if self.settings.default_queue not in queues:
            queues.append(self.settings.default_queue)
        return sorted(set(queues))

    async def list_tasks(
        self,
        *,
        status: TaskStatus | None = None,
        queue: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[TaskRecord]:
        task_ids = await self.redis.zrevrange(self._task_index_key(), 0, 500)
        if not task_ids:
            return []
        raw_values = await self.redis.mget([self._task_key(tid) for tid in task_ids])
        records: list[TaskRecord] = []
        expired_ids: list[str] = []
        for task_id, raw in zip(task_ids, raw_values, strict=True):
            if not raw:
                expired_ids.append(task_id)
                continue
            rec = TaskRecord.model_validate_json(raw)
            if status is not None and rec.status != status:
                continue
            if queue is not None and rec.queue != queue:
                continue
            records.append(rec)
        if expired_ids:
            # Finished records expire from Redis on their own; drop their IDs from
            # the index so it does not grow forever.
            await self.redis.zrem(self._task_index_key(), *expired_ids)
        return records[offset : offset + limit]

    async def record_heartbeat(self, heartbeat: WorkerHeartbeat) -> None:
        pipe = self.redis.pipeline(transaction=True)
        pipe.sadd(self._workers_set_key(), heartbeat.worker_id)
        pipe.set(
            self._worker_key(heartbeat.worker_id),
            heartbeat.model_dump_json(),
            ex=self.settings.heartbeat_ttl_seconds,
        )
        await pipe.execute()

    async def list_workers(self) -> list[WorkerHeartbeat]:
        worker_ids = sorted(await self.redis.smembers(self._workers_set_key()))
        active: list[WorkerHeartbeat] = []
        stale: list[str] = []
        for wid in worker_ids:
            raw = await self.redis.get(self._worker_key(wid))
            if raw:
                active.append(WorkerHeartbeat.model_validate_json(raw))
            else:
                stale.append(wid)
        if stale:
            await self.redis.srem(self._workers_set_key(), *stale)
        return active

    async def get_stats(self) -> QueueStats:
        queues = await self.list_queues()
        ready = scheduled = processing = dead = 0
        for q in queues:
            ready += int(await self.redis.zcard(self._ready_key(q)))
            scheduled += int(await self.redis.zcard(self._scheduled_key(q)))
            processing += int(await self.redis.zcard(self._processing_key(q)))
            dead += int(await self.redis.zcard(self._dead_key(q)))

        tasks = await self.list_tasks(limit=500)
        status_counts: dict[str, int] = {s.value: 0 for s in TaskStatus}
        for t in tasks:
            status_counts[t.status.value] = status_counts.get(t.status.value, 0) + 1

        workers = await self.list_workers()
        return QueueStats(
            ready=ready,
            scheduled=scheduled,
            processing=processing,
            dead=dead,
            status_counts=status_counts,
            active_workers=len(workers),
        )
