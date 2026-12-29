"""FastAPI dashboard and REST control-plane tests."""

from __future__ import annotations

import httpx

from taskqueue.broker import RedisBroker
from taskqueue.dashboard.api import create_app


async def test_dashboard_and_rest_endpoints(broker: RedisBroker) -> None:
    app = create_app(broker)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        r_health = await client.get("/health")
        assert r_health.status_code == 200
        assert r_health.json() == {"status": "ok"}

        r_home = await client.get("/")
        assert r_home.status_code == 200
        assert "py-async-task-queue" in r_home.text

        r_enq = await client.post(
            "/api/tasks",
            json={
                "name": "demo.add",
                "args": [3, 4],
                "priority": 10,
                "idempotency_key": "api-idem-1",
            },
        )
        assert r_enq.status_code == 201
        task = r_enq.json()
        task_id = task["id"]

        r_get = await client.get(f"/api/tasks/{task_id}")
        assert r_get.status_code == 200
        assert r_get.json()["priority"] == 10

        r_list = await client.get("/api/tasks")
        assert r_list.status_code == 200
        assert len(r_list.json()) == 1

        r_cancel = await client.post(f"/api/tasks/{task_id}/cancel")
        assert r_cancel.status_code == 200
        assert r_cancel.json()["status"] == "cancelled"

        r_retry = await client.post(f"/api/tasks/{task_id}/retry")
        assert r_retry.status_code == 200
        assert r_retry.json()["status"] == "pending"

        r_stats = await client.get("/api/stats")
        assert r_stats.status_code == 200
        assert r_stats.json()["ready"] == 1

        r_metrics = await client.get("/metrics")
        assert r_metrics.status_code == 200
        assert "taskqueue_ready_tasks 1" in r_metrics.text

        r_missing = await client.get("/api/tasks/nonexistent")
        assert r_missing.status_code == 404
