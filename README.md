# py-async-task-queue

[![CI](https://github.com/getSafiq/py-async-task-queue/actions/workflows/ci.yml/badge.svg)](https://github.com/getSafiq/py-async-task-queue/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Python 3.11+](https://img.shields.io/badge/python-3.11+-3776AB.svg)](https://www.python.org/downloads/)

A lightweight, production-minded **Redis-backed distributed async task queue** for Python 3.11+, featuring priority queues, delayed & periodic scheduling, exponential backoff with jitter, dead-letter queue (DLQ) replay, crash recovery via visibility timeouts, and a real-time FastAPI monitoring dashboard with Prometheus metrics.

---

## Why / Benefits

- **Native `asyncio` concurrency**: Execute high-throughput I/O-bound tasks concurrently on a single event loop while safely offloading CPU-bound or legacy sync functions to worker threads.
- **Zero heavy broker overhead**: Uses Redis Sorted Sets (`ZSET`) for atomic priority ordering, delayed execution, visibility-timeout tracking, and dead-letter queues—no RabbitMQ or complex broker cluster required.
- **Built-in resilience**: Full-jitter exponential backoff prevents retry storms, idempotency keys deduplicate duplicate webhook/API deliveries, and stale-task reclamation recovers work automatically if a worker crashes mid-job.
- **Day-one observability**: Ships with structured JSON logging, worker heartbeats, a live HTML dashboard, a REST control plane, and a `/metrics` Prometheus scrape endpoint.

## Real-World Use Cases

- **Webhook & notification delivery**: Enqueue outbound webhooks or transactional emails with automatic retries and DLQ inspection for permanently failing endpoints.
- **Document & AI processing pipelines**: Run OCR, PDF parsing, or LLM batch jobs in the background with per-task timeouts and priority lanes (e.g., interactive users at `CRITICAL`, batch backfills at `LOW`).
- **Scheduled & periodic maintenance**: Delay trial-expiry reminders by days or trigger recurring cache warmups and billing reconciliations without external cron daemons.
- **Microservice decoupling**: Absorb traffic spikes in FastAPI web services by offloading slow work to horizontally scalable worker replicas.

## Who It's For

- Backend engineers and teams building async Python / FastAPI applications who want a clean, hackable alternative to Celery when Redis is already in their stack.
- Architects evaluating lightweight distributed task processing patterns (priority queues, visibility timeouts, DLQ replay, idempotency).
- Contributors looking for a well-typed, thoroughly tested modern Python codebase to extend.

---

## Features

- **Priority queues** (`LOW`, `NORMAL`, `HIGH`, `CRITICAL`, or any integer priority) backed by Redis Sorted Sets
- **Delayed & scheduled execution** with a dedicated background promoter (`TaskScheduler`), fixed intervals and optional UTC cron schedules
- **Exponential backoff with full jitter** and configurable `max_retries`
- **Dead-letter queue (DLQ)** with one-click dashboard and API replay
- **Visibility-timeout crash recovery** to reclaim tasks from crashed workers
- **Idempotency keys** (`SET NX EX`) to prevent duplicate task execution
- **Async & sync task handlers** with lifecycle middleware hooks (`before`, `after`, `error`)
- **Graceful shutdown** draining in-flight tasks on `SIGINT` / `SIGTERM`
- **FastAPI dashboard, REST API, and Prometheus `/metrics`**

## Architecture

```mermaid
flowchart LR
    Client["Producer / FastAPI API"] -->|enqueue / idempotency| Redis[("Redis Sorted Sets\nready | scheduled | processing | dead")]
    Scheduler["TaskScheduler"] -->|promote due & reclaim stale| Redis
    Redis -->|ZPOPMIN by priority| Worker["Async Worker Pool\n(Semaphore + Timeouts)"]
    Worker -->|heartbeat & status| Redis
    Worker -->|retry w/ backoff| Redis
    Worker -->|exhausted retries| DLQ["Dead-Letter Queue"]
    Dashboard["FastAPI Dashboard & /metrics"] -->|inspect / cancel / replay| Redis
```

## Tech Stack

- **Python 3.11+** with strict type annotations
- **Redis 7** (`redis.asyncio`)
- **FastAPI** + **Uvicorn** + **Pydantic v2** / `pydantic-settings`
- **pytest**, **pytest-asyncio**, **fakeredis**, **httpx**
- **Ruff** for linting and formatting
- **Docker** & **Docker Compose**

---

## Quick Start

### Local Development

```bash
git clone https://github.com/getSafiq/py-async-task-queue.git
cd py-async-task-queue
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"

# Start Redis locally (or point TASKQUEUE_REDIS_URL to your instance)
# Run the dashboard:
taskqueue dashboard --port 8000

# In separate terminals, start the scheduler and a worker:
taskqueue scheduler
taskqueue worker --queues default --concurrency 8
```

Open `http://localhost:8000` for the live dashboard or `http://localhost:8000/docs` for OpenAPI docs.

### Docker Compose

```bash
docker compose up --build
```

This starts **Redis 7**, the **FastAPI dashboard** (`http://localhost:8000`), a **worker**, and the **scheduler**.

---

## Usage Examples

### Defining and Enqueuing Tasks in Python

```python
import asyncio
from taskqueue import Priority, RedisBroker, Settings, TaskQueue, Worker


async def main() -> None:
    broker = RedisBroker.from_settings(Settings())
    queue = TaskQueue(broker)

    @queue.task(name="emails.send", priority=Priority.HIGH, max_retries=3)
    async def send_email(to: str, subject: str) -> dict[str, str]:
        return {"sent_to": to, "subject": subject}

    record = await queue.enqueue(
        "emails.send",
        kwargs={"to": "client@example.com", "subject": "Invoice #1042"},
        idempotency_key="invoice-1042",
    )
    print("Enqueued:", record.id)

    worker = Worker(broker, queue.registry)
    await worker.process_one()
    print("Result:", (await queue.get_task(record.id)).result)
    await broker.close()


asyncio.run(main())
```

### Periodic jobs

Register jobs on the scheduler that will run them. Fixed intervals work with the base install.
For five-field cron expressions (minute, hour, day of month, month, day of week), install
`pip install -e ".[cron]"` from the project directory.

```python
from taskqueue import TaskScheduler


async def run_scheduler(broker):
    scheduler = TaskScheduler(broker)
    scheduler.add_periodic_job(name="cleanup", task_name="cache.clean", interval_seconds=600)
    scheduler.add_periodic_job(name="reports", task_name="reports.build", cron="0 9 * * 1-5")
    await scheduler.run_forever()
```

Choose exactly one schedule per job. The cleanup runs on the first tick and then every
ten minutes. The report first runs at the next weekday 09:00 UTC after registration.
If the scheduler misses several occurrences, it enqueues one task when it resumes and
returns to the original schedule. Job definitions live in memory, so register them again
when the scheduler starts.

### REST API Reference

| Method | Endpoint | Description |
| ------ | -------- | ----------- |
| `GET` | `/` | Live HTML monitoring dashboard |
| `GET` | `/health` | Health check (verifies Redis connectivity) |
| `GET` | `/api/stats` | Queue depths, status counts, active worker count |
| `GET` | `/api/workers` | Active worker heartbeats |
| `GET` | `/api/tasks` | List tasks (filter by `status`, `queue`, `limit`, `offset`) |
| `POST` | `/api/tasks` | Enqueue a new task (supports `priority`, `delay_seconds`, `idempotency_key`) |
| `GET` | `/api/tasks/{task_id}` | Fetch a single task record and result/error |
| `POST` | `/api/tasks/{task_id}/cancel` | Cancel a pending or scheduled task |
| `POST` | `/api/tasks/{task_id}/retry` | Replay a dead-letter or cancelled task |
| `GET` | `/metrics` | Prometheus exposition format metrics |

---

## Configuration

All settings are configured via environment variables prefixed with `TASKQUEUE_`:

| Variable | Default | Description |
| -------- | ------- | ----------- |
| `TASKQUEUE_REDIS_URL` | `redis://localhost:6379/0` | Redis connection URL |
| `TASKQUEUE_QUEUE_PREFIX` | `tq` | Namespace prefix for all Redis keys |
| `TASKQUEUE_DEFAULT_QUEUE` | `default` | Default queue name |
| `TASKQUEUE_DEFAULT_MAX_RETRIES` | `3` | Default retry count before DLQ |
| `TASKQUEUE_BASE_BACKOFF_SECONDS` | `1.0` | Base delay for exponential backoff |
| `TASKQUEUE_MAX_BACKOFF_SECONDS` | `300.0` | Maximum retry backoff cap |
| `TASKQUEUE_VISIBILITY_TIMEOUT_SECONDS` | `60.0` | Seconds before a crashed worker's task is reclaimed |
| `TASKQUEUE_DEFAULT_TASK_TIMEOUT_SECONDS` | `30.0` | Default per-task execution timeout |
| `TASKQUEUE_WORKER_CONCURRENCY` | `8` | Max concurrent tasks per worker |
| `TASKQUEUE_LOG_LEVEL` | `INFO` | Structured JSON log level |

---

## Testing

```bash
# Fast local suite using fakeredis
pytest -v

# Integration suite against a real Redis instance
TEST_REDIS_URL=redis://localhost:6379/0 pytest -v

# Linting & formatting
ruff check .
ruff format --check .
```

## Project Structure

```text
py-async-task-queue/
├── src/taskqueue/
│   ├── backoff.py          # Exponential backoff with full jitter
│   ├── broker.py           # Redis Sorted Set broker, DLQ, recovery, heartbeats
│   ├── cli.py              # CLI for worker, scheduler, dashboard
│   ├── client.py           # High-level TaskQueue facade
│   ├── config.py           # Pydantic Settings configuration
│   ├── logging_config.py   # Structured JSON logging
│   ├── models.py           # Pydantic v2 domain models
│   ├── registry.py         # Task decorator registry & middleware hooks
│   ├── scheduler.py        # Delayed task promoter & periodic jobs
│   ├── worker.py           # Concurrent async worker with graceful shutdown
│   └── dashboard/
│       └── api.py          # FastAPI dashboard, REST API, Prometheus metrics
├── tests/                  # Unit & integration tests (fakeredis + real Redis)
├── Dockerfile
├── docker-compose.yml
└── pyproject.toml
```

## Roadmap

- Task result TTL & automatic key compaction
- WebSocket push updates for the HTML dashboard
- Optional OpenTelemetry tracing middleware

---

## Contributing

Contributions of all sizes are warmly welcome! Whether you want to add cron expressions, improve the dashboard UI, expand test coverage, or refine documentation, we'd love to collaborate with you.

1. Read our [Contributing Guide](CONTRIBUTING.md) for local setup and PR conventions.
2. Browse [`good first issue`](https://github.com/getSafiq/py-async-task-queue/labels/good%20first%20issue) tickets to find a beginner-friendly starting point.
3. Open an issue if you have an idea or question before diving into a large PR.

## License

MIT License — see [LICENSE](LICENSE) for details.

## Author

**MD. Safiqul Islam Sumon** — Senior Software Developer (Dhaka, Bangladesh)
- GitHub: [github.com/getSafiq](https://github.com/getSafiq)
- LinkedIn: [linkedin.com/in/safiqul-islam-sumon](https://www.linkedin.com/in/safiqul-islam-sumon/)
