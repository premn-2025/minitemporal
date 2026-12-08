from __future__ import annotations

from helpers import SPEC, running, wait_for_status

from minitemporal import ActivityRegistry, Worker


async def test_end_to_end_over_http(client, engine, H):
    r = await client.post("/v1/definitions", json=SPEC, headers=H)
    assert r.status_code == 201 and r.json() == {"name": "greet", "version": 1}

    r = await client.post("/v1/runs", json={"workflow": "greet", "input": {"name": "ada"}}, headers=H)
    assert r.status_code == 201
    run_id = r.json()["id"]

    reg = ActivityRegistry()

    @reg.activity()
    async def hello(ctx, p):
        return f"hello {p['input']['name']}"

    @reg.activity()
    async def shout(ctx, p):
        return p["deps"]["hello"].upper()

    async with running(Worker(engine, reg, poll_interval=0.01)):
        await wait_for_status(engine, run_id)

    r = await client.get(f"/v1/runs/{run_id}", headers=H)
    assert r.json()["status"] == "COMPLETED"
    assert r.json()["output"] == {"shout": "HELLO ADA"}

    r = await client.get(f"/v1/runs/{run_id}/events", headers=H)
    assert r.json()[-1]["type"] == "WorkflowCompleted"
    r = await client.get(f"/v1/runs/{run_id}/events?after_seq=3", headers=H)
    assert r.json()[0]["seq"] == 4

    r = await client.get(f"/v1/runs/{run_id}/tasks", headers=H)
    assert [t["status"] for t in r.json()] == ["COMPLETED", "COMPLETED"]

    r = await client.get("/v1/runs?status=COMPLETED", headers=H)
    assert [x["id"] for x in r.json()] == [run_id]


async def test_idempotency_key_header(client, H):
    await client.post("/v1/definitions", json=SPEC, headers=H)
    body = {"workflow": "greet", "input": {}}
    hdrs = {**H, "Idempotency-Key": "abc"}
    r1 = await client.post("/v1/runs", json=body, headers=hdrs)
    r2 = await client.post("/v1/runs", json=body, headers=hdrs)
    assert (r1.status_code, r2.status_code) == (201, 200)
    assert r1.json()["id"] == r2.json()["id"]


async def test_errors(client, H):
    bad = {"name": "loop", "steps": [{"id": "a", "activity": "x", "depends_on": ["a"]}]}
    assert (await client.post("/v1/definitions", json=bad, headers=H)).status_code == 422
    r = await client.post("/v1/runs", json={"workflow": "missing"}, headers=H)
    assert r.status_code == 404
    r = await client.get("/v1/runs/00000000-0000-0000-0000-000000000000", headers=H)
    assert r.status_code == 404


async def test_tenants_are_isolated_by_token(client, H, login_as):
    await client.post("/v1/definitions", json=SPEC, headers=H)
    run_id = (await client.post("/v1/runs", json={"workflow": "greet"}, headers=H)).json()["id"]
    other = await login_as("admin", tenant="t2")
    assert (await client.get(f"/v1/runs/{run_id}", headers=other)).status_code == 404
    assert (await client.get("/v1/runs", headers=other)).json() == []
    # A client-supplied tenant header is ignored: the tenant comes from the token.
    spoof = {**other, "X-Tenant-ID": "t1"}
    assert (await client.get("/v1/runs", headers=spoof)).json() == []


async def test_cancel_and_conflict(client, H):
    await client.post("/v1/definitions", json=SPEC, headers=H)
    run_id = (await client.post("/v1/runs", json={"workflow": "greet"}, headers=H)).json()["id"]
    r = await client.post(f"/v1/runs/{run_id}/cancel", headers=H)
    assert r.status_code == 200 and r.json()["status"] == "CANCELLED"
    assert (await client.post(f"/v1/runs/{run_id}/cancel", headers=H)).status_code == 409


async def test_tenant_rate_limit_returns_429_with_retry_after(client, login_as):
    hdrs = await login_as("admin", tenant="slow", rate_per_sec=0.5, burst=2)
    await client.post("/v1/definitions", json=SPEC, headers=hdrs)
    codes = [
        (await client.post("/v1/runs", json={"workflow": "greet"}, headers=hdrs)).status_code
        for _ in range(3)
    ]
    assert codes == [201, 201, 429]
    r = await client.post("/v1/runs", json={"workflow": "greet"}, headers=hdrs)
    assert r.status_code == 429 and r.headers["Retry-After"] == "2"
    # Other tenants are unaffected (no noisy-neighbour effect).
    fast = await login_as("admin", tenant="fast")
    await client.post("/v1/definitions", json=SPEC, headers=fast)
    assert (await client.post("/v1/runs", json={"workflow": "greet"}, headers=fast)).status_code == 201


async def test_stats_and_definition_lookup(client, engine, H):
    await client.post("/v1/definitions", json=SPEC, headers=H)
    run = (await client.post("/v1/runs", json={"workflow": "greet"}, headers=H)).json()
    await client.post(f"/v1/runs/{run['id']}/cancel", headers=H)
    await client.post("/v1/runs", json={"workflow": "greet"}, headers=H)

    s = (await client.get("/v1/stats?minutes=5", headers=H)).json()
    assert s["runs"] == {"RUNNING": 1, "COMPLETED": 0, "FAILED": 0, "CANCELLED": 1}
    assert s["tasks"] == {"SCHEDULED": 1, "RUNNING": 0}
    assert s["dlq_open"] == 0
    assert len(s["per_minute"]) == 5

    d = (await client.get("/v1/definitions/greet/1", headers=H)).json()
    assert [st["id"] for st in d["spec"]["steps"]] == ["hello", "shout"]
    assert (await client.get("/v1/definitions/greet/9", headers=H)).status_code == 404


async def test_prometheus_metrics(client, engine, H):
    from prometheus_client import REGISTRY

    def value(name, **labels):
        return REGISTRY.get_sample_value(name, labels) or 0.0

    started = value("mt_workflows_started_total", workflow="greet")
    await client.post("/v1/definitions", json=SPEC, headers=H)
    run_id = (await client.post("/v1/runs", json={"workflow": "greet", "input": {"name": "x"}}, headers=H)).json()["id"]
    await client.get(f"/v1/runs/{run_id}", headers=H)

    reg = ActivityRegistry()

    @reg.activity()
    async def hello(ctx, p):
        return "hi"

    @reg.activity()
    async def shout(ctx, p):
        return "HI"

    done_before = value("mt_workflows_finished_total", workflow="greet", status="COMPLETED")
    async with running(Worker(engine, reg, poll_interval=0.01)):
        await wait_for_status(engine, run_id)
    await engine.sample_gauges()

    assert value("mt_workflows_started_total", workflow="greet") == started + 1
    assert value("mt_workflows_finished_total", workflow="greet", status="COMPLETED") == done_before + 1
    assert value("mt_activity_attempts_total", activity="shout", outcome="completed") >= 1

    body = (await client.get("/metrics")).text
    # Routes are recorded as templates, never raw IDs (bounded cardinality).
    assert 'route="/v1/runs/{run_id}"' in body
    assert run_id not in body
    assert "mt_task_schedule_to_start_seconds_bucket" in body
    assert "mt_dead_letters_open" in body
