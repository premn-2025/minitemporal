# Architecture

## Components

```
            HTTP (FastAPI)                        many worker processes
  client ──► /v1/runs, /v1/dlq ...          ┌──────────┐ ┌──────────┐
                  │                         │ Worker A │ │ Worker B │ ...
                  ▼                         └────┬─────┘ └────┬─────┘
            ┌──────────┐   claim / heartbeat /   │            │
            │  Engine  │◄── complete / fail ─────┴────────────┘
            └────┬─────┘
                 ▼
            PostgreSQL:  workflow_definitions · workflow_runs · tasks
                         workflow_events (append-only) · dead_letters
```

The API and workers are stateless. **PostgreSQL is the only source of truth.**
Any process can crash at any instant without losing or duplicating a state transition.

## Data model

| table | role |
|---|---|
| `workflow_definitions` | immutable, versioned DAG specs (per tenant) |
| `workflow_runs` | one row per run; its row lock serializes the run's state machine; `next_seq` allocates event numbers |
| `tasks` | one row per (run, step); retries reuse the row and bump `attempt`; holds the lease (`lease_owner`, `lease_token`, `lease_expires_at`) |
| `workflow_events` | append-only history, `(run_id, seq)` is gap-free |
| `dead_letters` | tasks that exhausted retries or hit non-retryable errors |

## State machines

```
Run:   RUNNING ──► COMPLETED
          │ ▲
          ▼ │ (DLQ replay)
        FAILED ──► CANCELLED ◄── RUNNING

Task:  SCHEDULED ──claim──► RUNNING ──► COMPLETED
           ▲                  │  │
           └──retry/lease─────┘  └──► DEAD ──replay──► SCHEDULED
                 expiry
       (SCHEDULED | RUNNING) ──cancel──► CANCELLED
```

Transitions are whitelisted in `state_machine.py` and checked before every write.

## Leases and fencing (why nothing commits twice)

1. **Claim**: `SELECT ... FOR UPDATE SKIP LOCKED` picks runnable tasks; competing workers
   skip rows others are claiming instead of blocking, so N workers partition the queue.
   The claim sets `status=RUNNING`, increments `attempt`, sets `lease_expires_at`, and
   generates a **new random `lease_token`**.
2. **Heartbeat**: workers extend `lease_expires_at` every `lease/3` seconds.
3. **Failure detection**: if heartbeats stop (crash, network partition, GC pause), the lease
   expires. Any worker's reaper converts expired leases into a failed attempt → retry.
4. **Fencing**: `complete_task` / `fail_task` / `heartbeat` only succeed if the caller's token
   equals the current `lease_token` and the task is `RUNNING`. A "zombie" worker that comes
   back after its task was re-claimed holds an old token and is rejected.

Fencing is token-based, not clock-based. A slow worker whose lease expired can still finish
if nobody has re-claimed the task. This avoids needless retries and does not depend on
synchronized clocks. All timestamps come from Postgres `now()`, never worker clocks.

### Delivery semantics, stated honestly

* **State transitions: exactly-once.** Proven by `test_stale_lease_holder_cannot_commit`
  and the chaos demo ("steps completed more than once: 0").
* **Activity execution: at-least-once.** A worker can die after doing a side effect but
  before committing. No system can avoid this without cooperation from the external system.
* **End-to-end: effectively-once.** Activities receive `ctx.idempotency_key`
  (`run_id:step_id`, stable across retries) to dedupe side effects, e.g. as a Stripe
  idempotency key or a unique constraint.

## Concurrency and deadlock freedom

* Every transition of a run happens while holding that run's row lock. This serializes
  completions of parallel branches (fan-in) so a join step is scheduled exactly once.
  It also makes event `seq` gap-free.
* Operations that **wait** for locks (complete, fail, cancel, replay) always lock
  run → task.
* Operations that touch many rows (claim, reap) use `SKIP LOCKED` on both and **never wait**,
  so they cannot be part of a wait-for cycle.
* `_advance` (schedule ready steps / complete the run) is idempotent:
  `INSERT ... ON CONFLICT (run_id, step_id) DO NOTHING`.
* Concurrent migrators are serialized with a Postgres advisory lock. Definition version
  allocation uses a transaction-scoped advisory lock.

## Retries

`delay(n) = min(max_interval, initial_interval * coefficient^(n-1))`, with optional
"equal jitter" (uniform in `[delay/2, delay]`) to avoid synchronized retry storms.
Errors listed in `non_retryable_errors`, or raised as `NonRetryableError`, go straight to the DLQ.
Timeouts are enforced per attempt (`timeout_seconds`).

## Roadmap

* **Phase 2 — Security & multi-tenancy:** JWT auth, RBAC (viewer/operator/admin), per-tenant token-bucket rate limiting.
* **Phase 3 — Algorithms:** heap-based delay scheduler (in-memory timer wheel for near-term
  retries, fewer DB polls), consistent hashing to shard queues across worker groups,
  `LISTEN/NOTIFY` for low-latency wakeups.
* **Phase 4 — Code workflows:** Python `async def` workflows replayed deterministically from the event log.
* **Phase 5 — Dashboard:** Next.js live view of runs, event timelines, and the DLQ.
* **Phase 6 — Ops:** Prometheus metrics + Grafana dashboards, k6 load tests, benchmarks.
