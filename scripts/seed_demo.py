"""Seed a demo tenant for the dashboard: one user per role, two workflows, and a
mix of runs (some of which will end up in the dead-letter queue).

    python scripts/seed_demo.py               # then run a worker for examples.order_workflow
Users (password "demo-password"): admin, operator, viewer in tenant "demo".
"""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from examples.order_workflow import WORKFLOW
from minitemporal import Conflict, Engine, WorkflowSpec
from minitemporal.auth import AuthService
from minitemporal.db import create_pool, migrate

TENANT = "demo"
PASSWORD = "demo-password"

# A workflow whose last step uses an activity no worker provides, so it
# exhausts its retries and lands in the DLQ: something to replay in the UI.
BROKEN = WorkflowSpec.model_validate({
    "name": "nightly-report",
    "steps": [
        {"id": "extract", "activity": "validate_order"},
        {"id": "publish", "activity": "publish_report", "depends_on": ["extract"],
         "retry": {"max_attempts": 2, "initial_interval": 0.5}},
    ],
})


async def main(runs: int) -> None:
    pool = await create_pool()
    await migrate(pool)
    auth, engine = AuthService(pool), Engine(pool)
    try:
        await auth.create_tenant(TENANT, "Demo Inc.", rate_per_sec=200, burst=400)
    except Conflict:
        pass
    for role in ("admin", "operator", "viewer"):
        try:
            await auth.create_user(TENANT, role, PASSWORD, role)
        except Conflict:
            pass
    await engine.register_definition(TENANT, WORKFLOW.spec())
    await engine.register_definition(TENANT, BROKEN)
    for i in range(runs):
        await engine.start_workflow(TENANT, "order", {"order_id": i, "amount": 10 + i})
    for i in range(3):
        await engine.start_workflow(TENANT, "nightly-report", {"order_id": i, "amount": 1})
    await engine.start_workflow(TENANT, "order", {"order_id": -1, "amount": 0})  # non-retryable
    await engine.drain()
    await pool.close()
    print(f"tenant {TENANT!r}: users admin/operator/viewer (password {PASSWORD!r}), {runs + 4} runs")


if __name__ == "__main__":
    asyncio.run(main(int(sys.argv[1]) if len(sys.argv) > 1 else 25))
