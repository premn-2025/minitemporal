# Benchmarks

All numbers come from one developer machine. Treat them as relative, and reproduce them
before quoting them anywhere.

**Environment:** Windows 11, Intel Core (family 6 model 183), 24 logical CPUs.
PostgreSQL 16 runs in Docker Desktop (WSL2) with default settings plus
`max_connections=300`. The API, workers, Postgres and the load generator all share this
one machine. A single commit's fsync takes about 3.5 ms here, so this setup is
I/O-pessimistic.

## 1. HTTP API under open-model load (k6)

`k6/load.js` runs two scenarios at once:

* **start_runs:** a *constant arrival rate* of `POST /v1/runs` calls, each starting a
  3-step workflow whose steps each sleep 10 ms (simulated I/O).
* **dashboard:** 10 virtual users polling `/v1/stats` and `/v1/runs` every 2 s, like the dashboard does.

Setup: one API process (uvicorn) and 4 worker processes (concurrency 20 each).
End-to-end and schedule-to-start latencies come from the Prometheus histograms over the steady part of each run.

| target starts/s | achieved req/s | start p95 / p99 (ms) | errors | dropped iterations | workflows completed/s | workflow e2e p50 / p95 / p99 (ms) | schedule-to-start p50 / p95 / p99 (ms) |
|---|---|---|---|---|---|---|---|
| 100 | 105 | 13.6 / 18.1 | 0.00% | 0 | 98 | 75 / 98 / 100 | 8 / 17 / 23 |
| 200 | 203 | 23.5 / 111.2 | 0.00% | 0 | 193 | 76 / 100 / 222 | 8 / 19 / 32 |
| 300 | 299 | 109.2 / 136.7 | 0.00% | 2 | 292 | 85 / 224 / 245 | 9 / 32 / 48 |
| 400 | 328 | 4400 / 7201 | 0.00% | 3,690 | 326 | 181 / 333 / 492 | 19 / 89 / 187 |

The workflow e2e figure includes a 30 ms floor from the three 10 ms activity sleeps.

**Where it saturates.** At 400 starts/s, `docker stats` showed:

* API container: **102% CPU**, meaning one Python process is pinned to one core.
* Postgres: 490% CPU, with 24 cores available.
* Each worker: about 50% CPU.

The workers kept up (326 completed/s against 328 admitted/s). The bottleneck is the single
API process, so the fix is horizontal: more API replicas or processes behind a load
balancer. Two consequences of that:

* Each additional process gets its own in-memory rate limiter. Rate limits are per API
  process, as documented in [ARCHITECTURE.md](ARCHITECTURE.md).
* Each additional process needs its own `/metrics` scrape target.

## 2. Engine drain throughput (`scripts/benchmark.py`)

This test enqueues N runs (3 chained `noop` steps each) as fast as possible while W worker
processes drain them. It measures engine overhead per step: claim, execute and complete,
each in its own transaction. Timestamps come from the database.

```
python scripts/benchmark.py --runs 3000 --workers 1,2,4,8 --activity noop
```

| workers | enqueue runs/s | completed runs/s | **tasks/s** | e2e p50 / p95 / p99 (ms) | schedule-to-start p50 / p95 / p99 (ms) |
|---|---|---|---|---|---|
| 1 | 728 | 174 | 521 | 12625 / 13133 / 13165 | 4146 / 4991 / 5016 |
| 2 | 606 | 247 | 742 | 7338 / 7788 / 7831 | 2370 / 2940 / 2992 |
| 4 | 478 | 324 | 971 | 3270 / 3909 / 3935 | 997 / 1392 / 1424 |
| 8 | 353 | 349 | **1,047** | 274 / 609 / 673 | 33 / 127 / 156 |

With 1–4 workers, enqueueing outpaces draining, so the latency columns measure the queue
backlog, not engine overhead. With 8 workers, draining keeps up with enqueueing, and the
p99 for a 3-step workflow is 673 ms.

## 3. Bottlenecks found by measuring

### Postgres NOTIFY serializes commits (4.8x throughput)

The first benchmark plateaued at about 220–320 tasks/s, and adding workers made it *worse*.
A micro-benchmark on the same database (16 concurrent connections) isolated the cause:

| transaction | commits/s |
|---|---|
| `INSERT` | 2,295 |
| `INSERT` + `pg_notify(...)` | **436** |

Postgres makes every transaction that issued `NOTIFY` take one global lock at commit, and
holds it across the WAL flush. Every task completion was notifying inside its own
transaction, so all workers were serialized behind that lock.

**Fix** (`engine.Notifier`):

* Wake-ups are recorded during the transaction and released only after it commits.
* The notifier coalesces them to at most one `NOTIFY` per queue per 2 ms window.
* It sends them in a tiny transaction that writes no WAL.

Workers still never wake for rolled-back work. A wake-up lost to a crash between commit and
flush is covered by the fallback polling that already handled dropped listener connections.

| 8 workers | before | after |
|---|---|---|
| tasks/s | 217 | **1,047** (4.8x) |
| enqueue runs/s | 73 | 353 |

### Connection exhaustion turned into 30 s stalls

At 4 workers, the first run showed 920 "too many clients" errors and 862 lease
expirations. Each worker sized its pool at `concurrency + 4`, and a result that failed to
report was simply lost until its 30 s lease expired. Two fixes:

1. **Pools are capped at 10 connections per worker.** A connection is held only for the
   length of a transaction, never while an activity runs.
2. **Workers retry result reports on transient database errors, with backoff.** This is
   safe because reports are *fenced*: a retry of a report that actually committed is
   rejected as stale. Covered by
   `test_transient_db_error_while_reporting_is_retried_not_reexecuted`.

After both fixes, lease expirations under load dropped to **0**.

### Dashboard stats query: 723 ms → 47 ms

Grafana's "API p95 latency by route" panel showed `/v1/stats` near 1 s once the load-test
tenant reached 108k runs. `EXPLAIN ANALYZE` found a nested loop that scanned every run
once per minute bucket. Migration `005` adds an index on `(tenant_id, completed_at)`, and
the query now aggregates the time window first, then joins it to the minute series.

## Reproduce

```bash
docker compose up -d --build
docker compose exec api python -m minitemporal create-tenant loadtest --rate 100000 --burst 100000
docker compose exec -e MT_PASSWORD=load-test-password api \
    python -m minitemporal create-user --tenant loadtest --username k6 --role admin
RATE=300 DURATION=60s docker compose --profile load run --rm k6    # summary in k6/results/
open http://localhost:3001                                          # Grafana, while it runs
```
