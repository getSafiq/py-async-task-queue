"""Domain models for tasks, queues, and worker heartbeats."""

from __future__ import annotations

from datetime import UTC, datetime
from enum import IntEnum, StrEnum
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, Field


class TaskStatus(StrEnum):
    PENDING = "pending"
    SCHEDULED = "scheduled"
    RUNNING = "running"
    RETRYING = "retrying"
    SUCCEEDED = "succeeded"
    DEAD = "dead"
    CANCELLED = "cancelled"


class Priority(IntEnum):
    LOW = 1
    NORMAL = 5
    HIGH = 10
    CRITICAL = 20


def utc_now() -> datetime:
    return datetime.now(UTC)


class TaskRecord(BaseModel):
    """Persistent state of a queued, running, or completed task."""

    id: str = Field(default_factory=lambda: uuid4().hex)
    name: str
    args: list[Any] = Field(default_factory=list)
    kwargs: dict[str, Any] = Field(default_factory=dict)
    queue: str = "default"
    priority: int = Priority.NORMAL
    status: TaskStatus = TaskStatus.PENDING
    max_retries: int = 3
    attempt: int = 0
    timeout_seconds: float = 30.0
    idempotency_key: str | None = None
    worker_id: str | None = None
    created_at: datetime = Field(default_factory=utc_now)
    updated_at: datetime = Field(default_factory=utc_now)
    scheduled_for: datetime | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    result: Any = None
    error: str | None = None


class WorkerHeartbeat(BaseModel):
    """Live telemetry reported by a running worker."""

    worker_id: str
    queues: list[str]
    concurrency: int
    active_tasks: int
    processed_total: int
    failed_total: int
    last_seen: datetime = Field(default_factory=utc_now)


class QueueStats(BaseModel):
    """Aggregated counts for queues and task statuses."""

    ready: int = 0
    scheduled: int = 0
    processing: int = 0
    dead: int = 0
    status_counts: dict[str, int] = Field(default_factory=dict)
    active_workers: int = 0


class EnqueueRequest(BaseModel):
    """HTTP payload for enqueuing a task via the dashboard API."""

    name: str
    args: list[Any] = Field(default_factory=list)
    kwargs: dict[str, Any] = Field(default_factory=dict)
    queue: str = "default"
    priority: int = Field(default=Priority.NORMAL, ge=1, le=100)
    delay_seconds: float | None = Field(default=None, ge=0.0)
    max_retries: int | None = Field(default=None, ge=0, le=50)
    timeout_seconds: float | None = Field(default=None, gt=0.0)
    idempotency_key: str | None = None
