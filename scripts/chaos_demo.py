"""Chaos demo: hard-kill worker processes mid-workflow and verify nothing is lost
and no state transition happens twice.

    docker compose up -d postgres
    python scripts/chaos_demo.py --runs 40 --workers 4 --chaos-seconds 15
"""

from __future__ import annotations

import argparse
import asyncio
import random
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from examples.chaos_activities import WORKFLOW
from minitemporal import Engine
from minitemporal.db import create_pool, migrate


def spawn_worker(lease: float, group: str | None = None) -> subprocess.Popen:
    cmd = [sys.executable, "-m", "minitemporal", "worker",
           "--activities", "examples.chaos_activities:registry",
           "--lease-seconds", str(lease), "--concurrency", "8"]
    if group:
        cmd += ["--group", group]
    return subprocess.Popen(
        cmd,
        cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )


async def main(args: argparse.Namespace) -> int:
    pool = await create_pool()
    await migrate(pool)
    await pool.execute(
        "CREATE TABLE IF NOT EXISTS demo_effects (idempotency_key text PRIMARY KEY, executions int NOT NULL)"
    )
    engine = Engine(pool)
    tenant = f"chaos-{int(time.time())}"
    await engine.register_definition(tenant, WORKFLOW.spec())
    run_ids = [(await engine.start_workflow(tenant, "chaos", {"i": i}))[0]["id"] for i in range(args.runs)]
    print(f"started {len(run_ids)} runs x 3 steps for tenant {tenant}")

    groups = [f"g{i % args.groups}" if args.groups else None for i in range(args.workers)]
    if args.groups:
        print(f"worker groups (consistent hashing): {groups}")
    workers = [spawn_worker(args.lease, g) for g in groups]
    kills = 0
    t0 = time.monotonic()
    try:
        while time.monotonic() - t0 < args.chaos_seconds:
            await asyncio.sleep(random.uniform(0.5, 1.5))
            victim = random.randrange(len(workers))
            workers[victim].kill()  # SIGKILL / TerminateProcess: no cleanup, no goodbye
            workers[victim].wait()
            workers[victim] = spawn_worker(args.lease, groups[victim])
            kills += 1
            print(f"  t={time.monotonic() - t0:5.1f}s  killed worker #{victim} (total kills: {kills})")

        print("chaos over; waiting for all runs to finish ...")
        deadline = time.monotonic() + args.timeout
        while True:
            pending = await pool.fetchval(
                "SELECT count(*) FROM workflow_runs WHERE tenant_id=$1 AND status='RUNNING'", tenant
            )
            if pending == 0:
                break
            if time.monotonic() > deadline:
                print(f"TIMEOUT: {pending} runs still running")
                return 1
            await asyncio.sleep(0.5)
    finally:
        for w in workers:
            w.kill()

    statuses = dict(await pool.fetch(
        "SELECT status, count(*) FROM workflow_runs WHERE tenant_id=$1 GROUP BY status", tenant
    ))
    dup_completions = await pool.fetchval(
        "SELECT count(*) FROM (SELECT e.run_id, e.step_id FROM workflow_events e"
        " JOIN workflow_runs r ON r.id=e.run_id WHERE r.tenant_id=$1 AND e.type='TaskCompleted'"
        " GROUP BY 1, 2 HAVING count(*) > 1) d", tenant,
    )
    lease_expiries = await pool.fetchval(
        "SELECT count(*) FROM workflow_events e JOIN workflow_runs r ON r.id=e.run_id"
        " WHERE r.tenant_id=$1 AND e.type='TaskLeaseExpired'", tenant,
    )
    effects = await pool.fetchrow(
        "SELECT count(*) AS unique_effects, coalesce(sum(executions), 0) AS executions"
        " FROM demo_effects WHERE split_part(idempotency_key, ':', 1)::uuid = ANY($1::uuid[])",
        run_ids,
    )
    await engine.drain()
    await pool.close()

    expected = args.runs * 3
    print("\n================ results ================")
    print(f"worker processes killed       : {kills}")
    print(f"leases expired & reclaimed    : {lease_expiries}")
    print(f"run statuses                  : {statuses}")
    print(f"activity executions           : {effects['executions']}  (at-least-once)")
    print(f"unique side effects           : {effects['unique_effects']} / {expected}  (deduped by idempotency key)")
    print(f"steps completed more than once: {dup_completions}")
    ok = (
        statuses == {"COMPLETED": args.runs}
        and dup_completions == 0
        and effects["unique_effects"] == expected
    )
    print("PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--runs", type=int, default=40)
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--lease", type=float, default=2.0)
    p.add_argument("--chaos-seconds", type=float, default=15.0)
    p.add_argument("--timeout", type=float, default=90.0)
    p.add_argument("--groups", type=int, default=0, help="spread workers over N hash-ring groups")
    sys.exit(asyncio.run(main(p.parse_args())))
