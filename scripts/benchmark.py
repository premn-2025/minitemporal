"""Engine throughput / latency benchmark.

Starts W worker processes, enqueues N workflow runs (3 chained steps each), and
measures how fast the engine drains them, using database timestamps:

  * throughput   = runs completed / (last completion - first start)
  * end-to-end   = completed_at - created_at per run (p50 / p95 / p99)
  * schedule-to-start = TaskStarted - (TaskScheduled or TaskRetryScheduled)

    docker compose up -d postgres
    python scripts/benchmark.py --runs 2000 --workers 1,2,4,8 --activity noop
"""

from __future__ import annotations

import argparse
import asyncio
import os
import platform
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from examples.bench_activities import chain
from minitemporal import Engine
from minitemporal.db import create_pool, migrate


def spawn(concurrency: int) -> subprocess.Popen:
    return subprocess.Popen(
        [sys.executable, "-m", "minitemporal", "worker", "--activities",
         "examples.bench_activities:registry", "--concurrency", str(concurrency)],
        cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )


async def run_one(pool, engine: Engine, n_runs: int, n_workers: int, concurrency: int, activity: str):
    tenant = f"bench-{n_workers}w-{int(time.time())}"
    wf = chain("bench", activity)
    await engine.register_definition(tenant, wf.spec())
    workers = [spawn(concurrency) for _ in range(n_workers)]
    await asyncio.sleep(2.5)  # let workers boot, connect and start listening
    try:
        sem = asyncio.Semaphore(32)

        async def start(i: int) -> None:
            async with sem:
                await engine.start_workflow(tenant, "bench", {"io_ms": 10, "i": i})

        t0 = time.perf_counter()
        await asyncio.gather(*(start(i) for i in range(n_runs)))
        enqueue_s = time.perf_counter() - t0
        while await pool.fetchval(
            "SELECT count(*) FROM workflow_runs WHERE tenant_id=$1 AND status='RUNNING'", tenant
        ):
            await asyncio.sleep(0.2)
    finally:
        for w in workers:
            w.kill()

    row = await pool.fetchrow(
        """
        SELECT count(*) AS runs,
               extract(epoch FROM max(completed_at) - min(created_at)) AS wall,
               percentile_cont(ARRAY[0.5, 0.95, 0.99]) WITHIN GROUP
                 (ORDER BY extract(epoch FROM completed_at - created_at)) AS e2e
        FROM workflow_runs WHERE tenant_id=$1 AND status='COMPLETED'
        """,
        tenant,
    )
    sts = await pool.fetchval(
        """
        WITH s AS (
          SELECT e.run_id, e.step_id, e.created_at,
                 lag(e.created_at) OVER (PARTITION BY e.run_id, e.step_id ORDER BY e.seq) AS prev,
                 e.type
          FROM workflow_events e JOIN workflow_runs r ON r.id = e.run_id
          WHERE r.tenant_id=$1 AND e.type IN ('TaskScheduled', 'TaskStarted')
        )
        SELECT percentile_cont(ARRAY[0.5, 0.95, 0.99]) WITHIN GROUP
                 (ORDER BY extract(epoch FROM created_at - prev))
        FROM s WHERE type='TaskStarted' AND prev IS NOT NULL
        """,
        tenant,
    )
    wall = float(row["wall"])
    return {
        "workers": n_workers,
        "runs": row["runs"],
        "enqueue_rps": n_runs / enqueue_s,
        "runs_per_s": row["runs"] / wall,
        "tasks_per_s": 3 * row["runs"] / wall,
        "e2e_ms": [1000 * v for v in row["e2e"]],
        "sts_ms": [1000 * v for v in sts],
    }


async def main(args: argparse.Namespace) -> None:
    pool = await create_pool(max_size=10)
    await migrate(pool)
    engine = Engine(pool)
    results = []
    for w in args.workers:
        print(f"-- {w} worker(s): {args.runs} runs x 3 '{args.activity}' steps ...", flush=True)
        results.append(await run_one(pool, engine, args.runs, w, args.concurrency, args.activity))
    await engine.drain()
    await pool.close()

    cpu = platform.processor() or platform.machine()
    print(f"\nHost: {platform.system()} {platform.release()}, {cpu}, {os.cpu_count()} logical CPUs; "
          f"activity={args.activity}, worker concurrency={args.concurrency}\n")
    print("| workers | runs | enqueue runs/s | completed runs/s | tasks/s | e2e p50 / p95 / p99 (ms) "
          "| schedule-to-start p50 / p95 / p99 (ms) |")
    print("|---|---|---|---|---|---|---|")
    for r in results:
        e2e = " / ".join(f"{v:.0f}" for v in r["e2e_ms"])
        sts = " / ".join(f"{v:.1f}" for v in r["sts_ms"])
        print(f"| {r['workers']} | {r['runs']} | {r['enqueue_rps']:.0f} | {r['runs_per_s']:.0f} "
              f"| {r['tasks_per_s']:.0f} | {e2e} | {sts} |")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--runs", type=int, default=2000)
    p.add_argument("--workers", type=lambda s: [int(x) for x in s.split(",")], default=[1, 2, 4])
    p.add_argument("--concurrency", type=int, default=20)
    p.add_argument("--activity", choices=["noop", "io"], default="noop")
    asyncio.run(main(p.parse_args()))
