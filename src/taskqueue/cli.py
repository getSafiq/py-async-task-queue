"""Command-line entrypoint for running workers, scheduler, or dashboard."""

from __future__ import annotations

import argparse
import asyncio
import importlib
from typing import Any

import uvicorn

from taskqueue.broker import RedisBroker
from taskqueue.config import Settings
from taskqueue.dashboard.api import create_app
from taskqueue.logging_config import configure_logging
from taskqueue.registry import TaskRegistry
from taskqueue.scheduler import TaskScheduler
from taskqueue.worker import Worker


def build_demo_registry() -> TaskRegistry:
    """Built-in sample tasks for quick local testing and Docker Compose demos."""
    registry = TaskRegistry()

    @registry.task(name="demo.add")
    async def add(a: int, b: int) -> int:
        return a + b

    @registry.task(name="demo.echo")
    def echo(message: str) -> dict[str, Any]:
        return {"echo": message}

    return registry


def _load_registry(dotted_path: str | None) -> TaskRegistry:
    if not dotted_path:
        return build_demo_registry()
    module_name, attr = dotted_path.split(":", 1)
    module = importlib.import_module(module_name)
    reg = getattr(module, attr)
    if not isinstance(reg, TaskRegistry):
        raise TypeError(f"{dotted_path} is not a TaskRegistry instance")
    return reg


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="taskqueue", description="Async Redis task queue CLI")
    sub = parser.add_subparsers(dest="command", required=True)

    w_cmd = sub.add_parser("worker", help="Run a worker process")
    w_cmd.add_argument("--queues", nargs="+", default=["default"])
    w_cmd.add_argument("--concurrency", type=int, default=None)
    w_cmd.add_argument("--registry", type=str, default=None, help="module:attr for TaskRegistry")

    s_cmd = sub.add_parser("scheduler", help="Run the delayed-task promoter and stale reaper")
    s_cmd.add_argument("--queues", nargs="+", default=None)

    d_cmd = sub.add_parser("dashboard", help="Run the FastAPI dashboard and REST API")
    d_cmd.add_argument("--host", type=str, default=None)
    d_cmd.add_argument("--port", type=int, default=None)

    args = parser.parse_args(argv)
    settings = Settings()
    configure_logging(settings.log_level)

    if args.command == "worker":
        broker = RedisBroker.from_settings(settings)
        registry = _load_registry(args.registry)
        worker = Worker(broker, registry, queues=args.queues, concurrency=args.concurrency)

        async def _run_worker() -> None:
            worker.install_signal_handlers()
            try:
                await worker.run()
            finally:
                await broker.close()

        asyncio.run(_run_worker())
    elif args.command == "scheduler":
        broker = RedisBroker.from_settings(settings)
        scheduler = TaskScheduler(broker, queues=args.queues)

        async def _run_scheduler() -> None:
            try:
                await scheduler.run_forever()
            finally:
                await broker.close()

        asyncio.run(_run_scheduler())
    elif args.command == "dashboard":
        broker = RedisBroker.from_settings(settings)
        app = create_app(broker)
        uvicorn.run(
            app,
            host=args.host or settings.api_host,
            port=args.port or settings.api_port,
        )


if __name__ == "__main__":
    main()
