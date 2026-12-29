"""High-level TaskQueue client facade."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

from taskqueue.broker import RedisBroker
from taskqueue.models import Priority, QueueStats, TaskRecord, TaskStatus
from taskqueue.registry import TaskRegistry


class TaskQueue:
    """Facade combining a TaskRegistry and RedisBroker for ergonomic task enqueuing."""

    def __init__(self, broker: RedisBroker, registry: TaskRegistry | None = None) -> None:
        self.broker = broker
        self.registry = registry or TaskRegistry()

    @property
    def task(self):  # type: ignore[no-untyped-def]
        return self.registry.task

    async def enqueue(
        self,
        name: str,
        *,
        args: list[Any] | None = None,
        kwargs: dict[str, Any] | None = None,
        queue: str | None = None,
        priority: int | None = None,
        delay_seconds: float | None = None,
        scheduled_for: datetime | None = None,
        max_retries: int | None = None,
        timeout_seconds: float | None = None,
        idempotency_key: str | None = None,
    ) -> TaskRecord:
        """Enqueue a task by registered name (or explicit overrides)."""
        reg = None
        if name in self.registry.list_names():
            reg = self.registry.get(name)

        run_at = scheduled_for
        if delay_seconds is not None and delay_seconds > 0:
            run_at = datetime.now(UTC) + timedelta(seconds=delay_seconds)

        record = TaskRecord(
            name=name,
            args=args or [],
            kwargs=kwargs or {},
            queue=queue or (reg.queue if reg else self.broker.settings.default_queue),
            priority=int(
                priority if priority is not None else (reg.priority if reg else Priority.NORMAL)
            ),
            max_retries=(
                max_retries
                if max_retries is not None
                else (reg.max_retries if reg else self.broker.settings.default_max_retries)
            ),
            timeout_seconds=(
                timeout_seconds
                if timeout_seconds is not None
                else (
                    reg.timeout_seconds
                    if reg
                    else self.broker.settings.default_task_timeout_seconds
                )
            ),
            scheduled_for=run_at,
            idempotency_key=idempotency_key,
        )
        return await self.broker.enqueue(record)

    async def get_task(self, task_id: str) -> TaskRecord | None:
        return await self.broker.get_task(task_id)

    async def list_tasks(
        self,
        *,
        status: TaskStatus | None = None,
        queue: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[TaskRecord]:
        return await self.broker.list_tasks(status=status, queue=queue, limit=limit, offset=offset)

    async def cancel_task(self, task_id: str) -> TaskRecord | None:
        return await self.broker.cancel_task(task_id)

    async def retry_dead_task(self, task_id: str) -> TaskRecord | None:
        return await self.broker.retry_dead_task(task_id)

    async def get_stats(self) -> QueueStats:
        return await self.broker.get_stats()
