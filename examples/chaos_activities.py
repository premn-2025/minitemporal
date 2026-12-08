"""Activities for scripts/chaos_demo.py.

Each activity performs an external "side effect" (a row in demo_effects) keyed by
ctx.idempotency_key. `executions` counts how many times the activity actually ran
(at-least-once), while the row count shows side effects stay deduplicated.
"""

import asyncio
import random

from minitemporal import ActivityRegistry, Workflow
from minitemporal.db import create_pool

registry = ActivityRegistry()

WORKFLOW = Workflow("chaos")
prev = None
for i in range(3):
    prev = WORKFLOW.step(f"step{i}", "side_effect", after=[prev] if prev else [],
                         retry={"max_attempts": 10, "initial_interval": 0.2})

_pool = None


async def _get_pool():
    global _pool
    if _pool is None:
        _pool = await create_pool(max_size=4)
    return _pool


@registry.activity("side_effect")
async def side_effect(ctx, payload):
    await asyncio.sleep(random.uniform(0.2, 1.0))  # a window in which we may be killed
    pool = await _get_pool()
    await pool.execute(
        "INSERT INTO demo_effects (idempotency_key, executions) VALUES ($1, 1)"
        " ON CONFLICT (idempotency_key) DO UPDATE SET executions = demo_effects.executions + 1",
        ctx.idempotency_key,
    )
    await asyncio.sleep(random.uniform(0.0, 0.3))  # ... or killed after the side effect
    return {"step": ctx.step_id, "attempt": ctx.attempt}
