"""FastAPI monitoring dashboard, REST API, and Prometheus metrics endpoint."""

from __future__ import annotations

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse, PlainTextResponse

from taskqueue.broker import RedisBroker
from taskqueue.client import TaskQueue
from taskqueue.models import EnqueueRequest, QueueStats, TaskRecord, TaskStatus, WorkerHeartbeat
from taskqueue.registry import TaskRegistry

DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>py-async-task-queue Dashboard</title>
<style>
  body {
    font-family: system-ui, -apple-system, sans-serif;
    margin: 2rem auto;
    max-width: 1100px;
    color: #0f172a;
    background: #f8fafc;
    padding: 0 1rem;
  }
  h1 { margin-bottom: 0.25rem; }
  .subtitle { color: #475569; margin-bottom: 1.5rem; }
  .cards {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(160px, 1fr));
    gap: 1rem;
    margin-bottom: 2rem;
  }
  .card { background: #fff; border: 1px solid #e2e8f0; border-radius: 10px; padding: 1rem; }
  .card .label { font-size: 0.85rem; color: #64748b; }
  .card .value { font-size: 1.8rem; font-weight: 700; margin-top: 0.25rem; }
  table {
    width: 100%;
    border-collapse: collapse;
    background: #fff;
    border: 1px solid #e2e8f0;
    border-radius: 10px;
    overflow: hidden;
  }
  th, td {
    text-align: left;
    padding: 0.65rem 0.85rem;
    border-bottom: 1px solid #e2e8f0;
    font-size: 0.9rem;
  }
  th { background: #f1f5f9; font-weight: 600; }
  .badge { padding: 0.15rem 0.5rem; border-radius: 999px; font-size: 0.75rem; font-weight: 600; }
  .succeeded { background: #dcfce7; color: #166534; }
  .pending, .scheduled { background: #dbeafe; color: #1e40af; }
  .running, .retrying { background: #fef9c3; color: #854d0e; }
  .dead, .cancelled { background: #fee2e2; color: #991b1b; }
  button {
    padding: 0.3rem 0.65rem;
    border: 1px solid #cbd5e1;
    border-radius: 6px;
    background: #fff;
    cursor: pointer;
  }
  button:hover { background: #f1f5f9; }
</style>
</head>
<body>
  <h1>py-async-task-queue</h1>
  <div class="subtitle">Real-time Redis Distributed Async Task Queue Dashboard</div>
  <div class="cards" id="cards"></div>
  <h2>Recent Tasks</h2>
  <table>
    <thead>
      <tr>
        <th>ID</th><th>Task</th><th>Queue</th><th>Priority</th>
        <th>Status</th><th>Attempts</th><th>Actions</th>
      </tr>
    </thead>
    <tbody id="tasks"></tbody>
  </table>
<script>
async function refresh() {
  const [statsRes, tasksRes] = await Promise.all([
    fetch('/api/stats'),
    fetch('/api/tasks?limit=30')
  ]);
  const stats = await statsRes.json();
  const tasks = await tasksRes.json();
  const items = [
    ['Ready', stats.ready],
    ['Scheduled', stats.scheduled],
    ['Processing', stats.processing],
    ['Dead Letter', stats.dead],
    ['Active Workers', stats.active_workers]
  ];
  document.getElementById('cards').innerHTML = items.map(function(pair) {
    return '<div class="card"><div class="label">' + pair[0] +
      '</div><div class="value">' + pair[1] + '</div></div>';
  }).join('');
  document.getElementById('tasks').innerHTML = tasks.map(function(t) {
    var btns = '';
    if (t.status === 'dead') {
      btns += '<button onclick="replay(\'' + t.id + '\')">Replay</button>';
    }
    if (t.status === 'pending' || t.status === 'scheduled') {
      btns += '<button onclick="cancelTask(\'' + t.id + '\')">Cancel</button>';
    }
    return '<tr><td><code>' + t.id.slice(0, 8) + '</code></td><td>' + t.name +
      '</td><td>' + t.queue + '</td><td>' + t.priority +
      '</td><td><span class="badge ' + t.status + '">' + t.status +
      '</span></td><td>' + t.attempt + '/' + (t.max_retries + 1) +
      '</td><td>' + btns + '</td></tr>';
  }).join('');
}
async function replay(id) {
  await fetch('/api/tasks/' + id + '/retry', { method: 'POST' });
  refresh();
}
async function cancelTask(id) {
  await fetch('/api/tasks/' + id + '/cancel', { method: 'POST' });
  refresh();
}
refresh();
setInterval(refresh, 3000);
</script>
</body>
</html>
"""


def create_app(broker: RedisBroker, registry: TaskRegistry | None = None) -> FastAPI:
    """Create the FastAPI monitoring and control-plane application."""
    queue_client = TaskQueue(broker, registry or TaskRegistry())
    app = FastAPI(
        title="py-async-task-queue",
        version="0.1.0",
        description="Redis-backed distributed async task queue API and monitoring dashboard.",
    )

    @app.get("/", response_class=HTMLResponse, tags=["dashboard"])
    async def dashboard_home() -> str:
        return DASHBOARD_HTML

    @app.get("/health", tags=["system"])
    async def health() -> dict[str, str]:
        ok = await broker.ping()
        if not ok:
            raise HTTPException(status_code=503, detail="Redis unavailable")
        return {"status": "ok"}

    @app.get("/api/stats", response_model=QueueStats, tags=["monitoring"])
    async def get_stats() -> QueueStats:
        return await queue_client.get_stats()

    @app.get("/api/workers", response_model=list[WorkerHeartbeat], tags=["monitoring"])
    async def list_workers() -> list[WorkerHeartbeat]:
        return await broker.list_workers()

    @app.get("/api/tasks", response_model=list[TaskRecord], tags=["tasks"])
    async def list_tasks(
        status: TaskStatus | None = Query(default=None),
        queue: str | None = Query(default=None),
        limit: int = Query(default=50, ge=1, le=200),
        offset: int = Query(default=0, ge=0),
    ) -> list[TaskRecord]:
        return await queue_client.list_tasks(status=status, queue=queue, limit=limit, offset=offset)

    @app.post("/api/tasks", response_model=TaskRecord, status_code=201, tags=["tasks"])
    async def enqueue_task(payload: EnqueueRequest) -> TaskRecord:
        return await queue_client.enqueue(
            payload.name,
            args=payload.args,
            kwargs=payload.kwargs,
            queue=payload.queue,
            priority=payload.priority,
            delay_seconds=payload.delay_seconds,
            max_retries=payload.max_retries,
            timeout_seconds=payload.timeout_seconds,
            idempotency_key=payload.idempotency_key,
        )

    @app.get("/api/tasks/{task_id}", response_model=TaskRecord, tags=["tasks"])
    async def get_task(task_id: str) -> TaskRecord:
        record = await queue_client.get_task(task_id)
        if record is None:
            raise HTTPException(status_code=404, detail="Task not found")
        return record

    @app.post("/api/tasks/{task_id}/cancel", response_model=TaskRecord, tags=["tasks"])
    async def cancel_task(task_id: str) -> TaskRecord:
        record = await queue_client.cancel_task(task_id)
        if record is None:
            raise HTTPException(status_code=404, detail="Task not found")
        return record

    @app.post("/api/tasks/{task_id}/retry", response_model=TaskRecord, tags=["tasks"])
    async def retry_task(task_id: str) -> TaskRecord:
        record = await queue_client.retry_dead_task(task_id)
        if record is None:
            raise HTTPException(status_code=404, detail="Task not found")
        return record

    @app.get("/metrics", response_class=PlainTextResponse, tags=["monitoring"])
    async def prometheus_metrics() -> str:
        stats = await queue_client.get_stats()
        lines = [
            "# HELP taskqueue_ready_tasks Number of tasks waiting in ready queues",
            "# TYPE taskqueue_ready_tasks gauge",
            f"taskqueue_ready_tasks {stats.ready}",
            "# HELP taskqueue_scheduled_tasks Number of delayed/retrying tasks",
            "# TYPE taskqueue_scheduled_tasks gauge",
            f"taskqueue_scheduled_tasks {stats.scheduled}",
            "# HELP taskqueue_processing_tasks Number of currently running tasks",
            "# TYPE taskqueue_processing_tasks gauge",
            f"taskqueue_processing_tasks {stats.processing}",
            "# HELP taskqueue_dead_tasks Number of tasks in dead-letter queues",
            "# TYPE taskqueue_dead_tasks gauge",
            f"taskqueue_dead_tasks {stats.dead}",
            "# HELP taskqueue_active_workers Number of live workers reporting heartbeats",
            "# TYPE taskqueue_active_workers gauge",
            f"taskqueue_active_workers {stats.active_workers}",
        ]
        return "\n".join(lines) + "\n"

    return app
