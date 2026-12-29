"""Task registry with decorator API and execution middleware hooks."""

from __future__ import annotations

import asyncio
import inspect
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from taskqueue.models import Priority, TaskRecord

TaskCallable = Callable[..., Any]
BeforeHook = Callable[[TaskRecord], Awaitable[None]]
AfterHook = Callable[[TaskRecord, Any], Awaitable[None]]
ErrorHook = Callable[[TaskRecord, Exception], Awaitable[None]]


class TaskNotRegisteredError(KeyError):
    """Raised when a worker or API receives an unknown task name."""


@dataclass(slots=True)
class RegisteredTask:
    name: str
    fn: TaskCallable
    queue: str
    priority: int
    max_retries: int
    timeout_seconds: float
    is_coroutine: bool


class TaskRegistry:
    """Stores registered task handlers and optional lifecycle hooks."""

    def __init__(self) -> None:
        self._tasks: dict[str, RegisteredTask] = {}
        self.before_hooks: list[BeforeHook] = []
        self.after_hooks: list[AfterHook] = []
        self.error_hooks: list[ErrorHook] = []

    def task(
        self,
        *,
        name: str | None = None,
        queue: str = "default",
        priority: int = Priority.NORMAL,
        max_retries: int = 3,
        timeout_seconds: float = 30.0,
    ) -> Callable[[TaskCallable], TaskCallable]:
        """Decorator that registers an async or sync callable as a task."""

        def decorator(fn: TaskCallable) -> TaskCallable:
            task_name = name or f"{fn.__module__}.{fn.__qualname__}"
            self._tasks[task_name] = RegisteredTask(
                name=task_name,
                fn=fn,
                queue=queue,
                priority=int(priority),
                max_retries=max_retries,
                timeout_seconds=timeout_seconds,
                is_coroutine=inspect.iscoroutinefunction(fn),
            )
            return fn

        return decorator

    def get(self, name: str) -> RegisteredTask:
        if name not in self._tasks:
            raise TaskNotRegisteredError(f"Task '{name}' is not registered")
        return self._tasks[name]

    def list_names(self) -> list[str]:
        return sorted(self._tasks.keys())

    async def execute(self, record: TaskRecord) -> Any:
        """Execute a registered task (async directly, sync in worker thread)."""
        registered = self.get(record.name)
        for hook in self.before_hooks:
            await hook(record)
        try:
            if registered.is_coroutine:
                result = await registered.fn(*record.args, **record.kwargs)
            else:
                result = await asyncio.to_thread(registered.fn, *record.args, **record.kwargs)
        except Exception as exc:
            for err_hook in self.error_hooks:
                await err_hook(record, exc)
            raise
        for after_hook in self.after_hooks:
            await after_hook(record, result)
        return result
