"""Concurrent async worker with timeouts, retries, heartbeats, and graceful shutdown."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import signal
import socket
import time
from uuid import uuid4

from taskqueue.backoff import compute_backoff
from taskqueue.broker import RedisBroker
from taskqueue.logging_config import log_event
from taskqueue.models import TaskRecord, WorkerHeartbeat
from taskqueue.registry import TaskRegistry

logger = logging.getLogger(__name__)


class Worker:
    """Pulls tasks from Redis queues and executes them concurrently."""

    def __init__(
        self,
        broker: RedisBroker,
        registry: TaskRegistry,
        *,
        queues: list[str] | None = None,
        concurrency: int | None = None,
        worker_id: str | None = None,
        use_jitter: bool = True,
    ) -> None:
        self.broker = broker
        self.registry = registry
        self.queues = queues or [broker.settings.default_queue]
        self.concurrency = concurrency or broker.settings.worker_concurrency
        self.worker_id = worker_id or f"{socket.gethostname()}-{uuid4().hex[:8]}"
        self.use_jitter = use_jitter

        self._stop_event = asyncio.Event()
        self._in_flight: set[asyncio.Task[None]] = set()
        self._sem = asyncio.Semaphore(self.concurrency)
        self.processed_total = 0
        self.failed_total = 0

    async def process_one(self) -> bool:
        """Attempt to claim and execute a single task. Returns True if a task was processed."""
        record = await self.broker.claim_next(self.queues, self.worker_id)
        if record is None:
            return False
        await self._execute_record(record)
        return True

    async def _execute_record(self, record: TaskRecord) -> None:
        start = time.perf_counter()
        log_event(
            logger,
            logging.INFO,
            "task_started",
            task_id=record.id,
            task_name=record.name,
            queue=record.queue,
            attempt=record.attempt,
            worker_id=self.worker_id,
        )
        try:
            result = await asyncio.wait_for(
                self.registry.execute(record),
                timeout=record.timeout_seconds,
            )
        except TimeoutError:
            await self._handle_failure(
                record,
                f"Task timed out after {record.timeout_seconds:.2f}s",
                start,
            )
        except Exception as exc:
            await self._handle_failure(record, f"{type(exc).__name__}: {exc}", start)
        else:
            await self.broker.ack_success(record, result)
            self.processed_total += 1
            duration_ms = round((time.perf_counter() - start) * 1000, 2)
            log_event(
                logger,
                logging.INFO,
                "task_succeeded",
                task_id=record.id,
                task_name=record.name,
                attempt=record.attempt,
                duration_ms=duration_ms,
                worker_id=self.worker_id,
            )

    async def _handle_failure(self, record: TaskRecord, error_msg: str, start: float) -> None:
        self.failed_total += 1
        duration_ms = round((time.perf_counter() - start) * 1000, 2)
        if record.attempt <= record.max_retries:
            delay = compute_backoff(
                record.attempt,
                base_seconds=self.broker.settings.base_backoff_seconds,
                max_seconds=self.broker.settings.max_backoff_seconds,
                jitter=self.use_jitter,
            )
            await self.broker.schedule_retry(record, delay, error_msg)
            log_event(
                logger,
                logging.WARNING,
                "task_retry_scheduled",
                task_id=record.id,
                task_name=record.name,
                attempt=record.attempt,
                max_retries=record.max_retries,
                delay_seconds=round(delay, 3),
                duration_ms=duration_ms,
                error=error_msg,
            )
        else:
            await self.broker.move_to_dead_letter(record, error_msg)
            log_event(
                logger,
                logging.ERROR,
                "task_moved_to_dlq",
                task_id=record.id,
                task_name=record.name,
                attempt=record.attempt,
                duration_ms=duration_ms,
                error=error_msg,
            )

    async def _heartbeat_loop(self) -> None:
        interval = self.broker.settings.heartbeat_interval_seconds
        while not self._stop_event.is_set():
            hb = WorkerHeartbeat(
                worker_id=self.worker_id,
                queues=self.queues,
                concurrency=self.concurrency,
                active_tasks=len(self._in_flight),
                processed_total=self.processed_total,
                failed_total=self.failed_total,
            )
            with contextlib.suppress(Exception):
                await self.broker.record_heartbeat(hb)
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._stop_event.wait(), timeout=interval)

    async def _run_guarded(self, record: TaskRecord) -> None:
        try:
            await self._execute_record(record)
        finally:
            self._sem.release()

    def stop(self) -> None:
        self._stop_event.set()

    def install_signal_handlers(self) -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            with contextlib.suppress(NotImplementedError):
                loop.add_signal_handler(sig, self.stop)

    async def run(self, *, drain_timeout: float = 15.0) -> None:
        """Main worker loop; drains in-flight tasks on graceful shutdown."""
        self._stop_event.clear()
        hb_task = asyncio.create_task(self._heartbeat_loop())
        poll = self.broker.settings.poll_interval_seconds
        log_event(
            logger,
            logging.INFO,
            "worker_started",
            worker_id=self.worker_id,
            queues=self.queues,
            concurrency=self.concurrency,
        )
        try:
            while not self._stop_event.is_set():
                await self._sem.acquire()
                if self._stop_event.is_set():
                    self._sem.release()
                    break
                record = await self.broker.claim_next(self.queues, self.worker_id)
                if record is None:
                    self._sem.release()
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(self._stop_event.wait(), timeout=poll)
                    continue
                task = asyncio.create_task(self._run_guarded(record))
                self._in_flight.add(task)
                task.add_done_callback(self._in_flight.discard)
        finally:
            self._stop_event.set()
            hb_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await hb_task
            if self._in_flight:
                await asyncio.wait(self._in_flight, timeout=drain_timeout)
            log_event(
                logger,
                logging.INFO,
                "worker_stopped",
                worker_id=self.worker_id,
                processed_total=self.processed_total,
                failed_total=self.failed_total,
            )
