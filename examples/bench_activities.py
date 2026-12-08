"""Activities for load tests and benchmarks.

`noop` measures pure engine overhead (claim + complete transactions per step);
`io` simulates an I/O-bound call (input["io_ms"] milliseconds, default 10).
"""

import asyncio

from minitemporal import ActivityRegistry, Workflow

registry = ActivityRegistry()


def chain(name: str, activity: str, steps: int = 3) -> Workflow:
    wf = Workflow(name)
    prev = None
    for i in range(steps):
        prev = wf.step(f"s{i}", activity, after=[prev] if prev else [])
    return wf


BENCH = chain("bench", "io")
NOOP = chain("bench-noop", "noop")


@registry.activity("noop")
async def noop(ctx, payload):
    return None


@registry.activity("io")
async def io(ctx, payload):
    await asyncio.sleep((payload["input"] or {}).get("io_ms", 10) / 1000)
    return ctx.step_id
