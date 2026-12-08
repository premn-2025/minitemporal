from __future__ import annotations

import httpx
import pytest
from helpers import running, wait_for_status

from minitemporal import ActivityRegistry, Worker
from minitemporal.api import create_app

H = {"X-Tenant-ID": "t1"}


@pytest.fixture
async def client(engine):
    transport = httpx.ASGITransport(app=create_app(engine))
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
        yield c


SPEC = {
    "name": "greet",
    "steps": [
        {"id": "hello", "activity": "hello"},
        {"id": "shout", "activity": "shout", "depends_on": ["hello"]},
    ],
}


async def test_end_to_end_over_http(client, engine):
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


async def test_idempotency_key_header(client):
    await client.post("/v1/definitions", json=SPEC, headers=H)
    body = {"workflow": "greet", "input": {}}
    hdrs = {**H, "Idempotency-Key": "abc"}
    r1 = await client.post("/v1/runs", json=body, headers=hdrs)
    r2 = await client.post("/v1/runs", json=body, headers=hdrs)
    assert (r1.status_code, r2.status_code) == (201, 200)
    assert r1.json()["id"] == r2.json()["id"]


async def test_errors(client):
    bad = {"name": "loop", "steps": [{"id": "a", "activity": "x", "depends_on": ["a"]}]}
    assert (await client.post("/v1/definitions", json=bad, headers=H)).status_code == 422
    r = await client.post("/v1/runs", json={"workflow": "missing"}, headers=H)
    assert r.status_code == 404
    r = await client.get("/v1/runs/00000000-0000-0000-0000-000000000000", headers=H)
    assert r.status_code == 404
    assert (await client.get("/v1/runs", headers={"X-Tenant-ID": "bad tenant!"})).status_code == 422


async def test_tenants_are_isolated(client):
    await client.post("/v1/definitions", json=SPEC, headers=H)
    run_id = (await client.post("/v1/runs", json={"workflow": "greet"}, headers=H)).json()["id"]
    other = {"X-Tenant-ID": "t2"}
    assert (await client.get(f"/v1/runs/{run_id}", headers=other)).status_code == 404
    assert (await client.get("/v1/runs", headers=other)).json() == []


async def test_cancel_and_conflict(client):
    await client.post("/v1/definitions", json=SPEC, headers=H)
    run_id = (await client.post("/v1/runs", json={"workflow": "greet"}, headers=H)).json()["id"]
    r = await client.post(f"/v1/runs/{run_id}/cancel", headers=H)
    assert r.status_code == 200 and r.json()["status"] == "CANCELLED"
    assert (await client.post(f"/v1/runs/{run_id}/cancel", headers=H)).status_code == 409
