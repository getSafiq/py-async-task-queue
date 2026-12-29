"""Background scheduler for delayed task promotion, crash recovery, and periodic jobs."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from taskqueue.broker import RedisBroker
from taskqueue.logging_config import log_event
from taskqueue.models import Priority, TaskRecord

logger = logging.getLogger(__name__)


@dataclass(slots=True)
class PeriodicJob:
    """In-memory definition for a recurring interval job."""

    name: str
    task_name: str
    interval_seconds: float
    queue: str = "default"
    priority: int = Priority.NORMAL
    args: list[Any] | None = None
    kwargs: dict[str, Any] | None = None
    last_enqueued_ts: float = 0.0


class TaskScheduler:
    """Promotes due delayed tasks, reclaims stale tasks, and triggers periodic jobs."""

    def __init__(self, broker: RedisBroker, queues: list[str] | None = None) -> None:
        self.broker = broker
        self.queues = queues
        self.periodic_jobs: list[PeriodicJob] = []
        self._stop_event = asyncio.Event()

    def add_periodic_job(
        self,
        *,
        name: str,
        task_name: str,
        interval_seconds: float,
        queue: str = "default",
        priority: int = Priority.NORMAL,
        args: list[Any] | None = None,
        kwargs: dict[str, Any] | None = None,
    ) -> PeriodicJob:
        if interval_seconds <= 0:
            raise ValueError("interval_seconds must be > 0")
        job = PeriodicJob(
            name=name,
            task_name=task_name,
            interval_seconds=interval_seconds,
            queue=queue,
            priority=int(priority),
            args=args or [],
            kwargs=kwargs or {},
        )
        self.periodic_jobs.append(job)
        return job

    async def tick(self) -> dict[str, int]:
        """Run one scheduler cycle: promote due tasks, reclaim stale tasks, fire periodic jobs."""
        promoted = await self.broker.promote_due_tasks(self.queues)
        reclaimed = await self.broker.reclaim_stale_tasks(self.queues)
        periodic_fired = 0

        now_ts = datetime.now(UTC).timestamp()
        for job in self.periodic_jobs:
            if now_ts - job.last_enqueued_ts >= job.interval_seconds:
                record = TaskRecord(
                    name=job.task_name,
                    args=list(job.args or []),
                    kwargs=dict(job.kwargs or {}),
                    queue=job.queue,
                    priority=job.priority,
                    max_retries=self.broker.settings.default_max_retries,
                    timeout_seconds=self.broker.settings.default_task_timeout_seconds,
                )
                await self.broker.enqueue(record)
                job.last_enqueued_ts = now_ts
                periodic_fired += 1

        if promoted or reclaimed or periodic_fired:
            log_event(
                logger,
                logging.INFO,
                "scheduler_tick",
                promoted=promoted,
                reclaimed=reclaimed,
                periodic_fired=periodic_fired,
            )
        return {"promoted": promoted, "reclaimed": reclaimed, "periodic_fired": periodic_fired}

    async def run_forever(self) -> None:
        self._stop_event.clear()
        interval = self.broker.settings.scheduler_interval_seconds
        while not self._stop_event.is_set():
            try:
                await self.tick()
            except Exception:
                logger.exception("scheduler_tick_failed")
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._stop_event.wait(), timeout=interval)

    def stop(self) -> None:
        self._stop_event.set()
