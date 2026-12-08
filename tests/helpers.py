from __future__ import annotations

import asyncio
import contextlib
from typing import Any

from minitemporal import Engine, Worker, WorkflowSpec
from minitemporal.config import Settings

TENANT = "t1"
SETTINGS = Settings(
    jwt_secret="test-secret-" + "x" * 40, default_rate_per_sec=1000, default_burst=1000,
    refresh_reuse_grace=0,  # strict rotation by default; grace is tested explicitly
)
PASSWORD = "correct horse battery"

SPEC = {
    "name": "greet",
    "steps": [
        {"id": "hello", "activity": "hello"},
        {"id": "shout", "activity": "shout", "depends_on": ["hello"]},
    ],
}


async def define(engine: Engine, steps: list[dict[str, Any]], name: str = "wf") -> WorkflowSpec:
    spec = WorkflowSpec.model_validate({"name": name, "steps": steps})
    await engine.register_definition(TENANT, spec)
    return spec


async def wait_for_status(
    engine: Engine, run_id, statuses=("COMPLETED", "FAILED", "CANCELLED"), timeout: float = 10.0
) -> dict:
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        run = await engine.get_run(TENANT, run_id)
        if run["status"] in statuses:
            return run
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError(f"run stuck in {run['status']}")
        await asyncio.sleep(0.02)


@contextlib.asynccontextmanager
async def running(*workers: Worker):
    """Run workers in the background for the duration of the block."""
    stop = asyncio.Event()
    tasks = [asyncio.create_task(w.run(stop)) for w in workers]
    try:
        yield
    finally:
        stop.set()
        await asyncio.gather(*tasks)


async def events(engine: Engine, run_id) -> list[dict]:
    return await engine.get_events(TENANT, run_id)


def types(evts: list[dict], step_id: str | None = None) -> list[str]:
    return [e["type"] for e in evts if step_id is None or e["step_id"] == step_id]
