"""Background scheduler for delayed task promotion, crash recovery, and periodic jobs."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from taskqueue.broker import RedisBroker
from taskqueue.logging_config import log_event
from taskqueue.models import Priority, TaskRecord

logger = logging.getLogger(__name__)


def _next_cron_run(expression: str, after: datetime) -> float:
    """Return the next UTC occurrence strictly after the given instant."""
    if len(expression.split()) != 5:
        raise ValueError("cron must be a five-field expression")
    try:
        from croniter import croniter
    except ImportError as exc:
        raise ImportError("Install py-async-task-queue[cron] to use cron schedules") from exc
    return croniter(expression, after).get_next(float)


@dataclass(slots=True)
class PeriodicJob:
    """In-memory definition for an interval or UTC cron job."""

    name: str
    task_name: str
    interval_seconds: float | None = None
    queue: str = "default"
    priority: int = Priority.NORMAL
    args: list[Any] | None = None
    kwargs: dict[str, Any] | None = None
    last_enqueued_ts: float = 0.0
    cron: str | None = None
    _next_cron_ts: float = field(init=False, default=0.0, repr=False)

    def __post_init__(self) -> None:
        if (self.interval_seconds is None) == (self.cron is None):
            raise ValueError("Specify exactly one of interval_seconds or cron")
        if self.interval_seconds is not None and self.interval_seconds <= 0:
            raise ValueError("interval_seconds must be > 0")
        if self.cron is not None:
            self._next_cron_ts = _next_cron_run(self.cron, datetime.now(UTC))

    @property
    def next_run_ts(self) -> float:
        if self.interval_seconds is not None:
            return self.last_enqueued_ts + self.interval_seconds
        return self._next_cron_ts

    def mark_enqueued(self, now: datetime) -> None:
        self.last_enqueued_ts = now.timestamp()
        if self.cron is not None:
            # A late tick fires once, then resumes at the next matching wall-clock time.
            self._next_cron_ts = _next_cron_run(self.cron, now)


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
        interval_seconds: float | None = None,
        cron: str | None = None,
        queue: str = "default",
        priority: int = Priority.NORMAL,
        args: list[Any] | None = None,
        kwargs: dict[str, Any] | None = None,
    ) -> PeriodicJob:
        """Run at a fixed interval or at the next matching UTC minute for a cron expression."""
        job = PeriodicJob(
            name=name,
            task_name=task_name,
            interval_seconds=interval_seconds,
            cron=cron,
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

        now = datetime.now(UTC)
        now_ts = now.timestamp()
        for job in self.periodic_jobs:
            if now_ts >= job.next_run_ts:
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
                job.mark_enqueued(now)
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
