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

## Security (Phase 2)

**Authentication.** `POST /v1/auth/login` checks the password and returns:

* an **access token**: an HS256 JWT valid for 15 minutes. It carries `sub`, `tenant`,
  `role`, `iss`, `aud`, `exp` and `jti`. It is stateless, so every API instance can verify
  it without a database lookup.
* a **refresh token**: 256 random bits, opaque and valid for 7 days. Only its SHA-256 hash
  is stored, so a leaked database contains no usable tokens.

| concern | mitigation |
|---|---|
| password storage | `scrypt` (memory-hard), per-user salt, parameters stored in the hash so they can be raised later |
| blocking the event loop | scrypt is CPU-bound (~50 ms), so it runs in `asyncio.to_thread` |
| username enumeration | unknown users are checked against a dummy hash, so the timing and the 401 message are identical |
| brute force | token bucket per (tenant, username): 5 attempts, refilling at 5/minute |
| `alg=none` / algorithm confusion | the verifier pins `algorithms=["HS256"]` |
| token misuse | the verifier requires `iss`, `aud`, `exp` and `typ=access` |
| stolen refresh token | **rotation with reuse detection**: each refresh revokes the old token and issues a new one in the same *family*. Presenting a rotated token revokes the whole family, which logs out both the thief and the victim |
| revocation | short access-token TTL. Disabling a user revokes all of their refresh tokens. Role changes apply at the next refresh |

**Issuing is separate from verifying.** The API depends only on the `TokenVerifier`
protocol (`verify(token) -> Principal`). To use Auth0 or Keycloak instead, add a
JWKS/RS256 verifier that maps that provider's claims to a `Principal`. Nothing else changes.

**Authorization (RBAC).** Roles map to permission sets (`auth/rbac.py`):

| permission | viewer | operator | admin |
|---|:-:|:-:|:-:|
| read runs, definitions, DLQ | ✓ | ✓ | ✓ |
| start/cancel runs, replay DLQ | | ✓ | ✓ |
| register definitions, manage users | | | ✓ |

The tenant always comes from the verified token, never from the request. Every query is
scoped by it, and other tenants' resources return 404, not 403, so their existence isn't leaked.

**Per-tenant rate limiting.** Workflow starts pass through a token bucket per tenant
(`ratelimit.py`). `capacity` bounds bursts and `rate` bounds the sustained throughput.
Refill is computed lazily from elapsed monotonic time, so each check is O(1) with no
background timers. Rejected requests get a `429` with a `Retry-After` value computed from
the bucket's deficit. Limits are stored per tenant (`tenants` table) and cached for 30 s.
Buckets live in each API process's memory, so with K replicas the effective limit is
K × rate. A shared store could implement the same `check()` contract if an exact global
limit were needed.

Workers connect directly to Postgres and are trusted, internal components. Only the HTTP
API is exposed to clients.

## Queue partitioning and worker affinity (Phase 3)

**Consistent hashing** (`hashing.py`). Workers can join a named *group*
(`worker --group g1`). Each group is placed on a 64-bit hash ring at 128 virtual points.
Every task stores `route_hash = blake2b(run_id)` as a signed `bigint`. A worker claims only
tasks whose hash falls on its group's arcs, using a range predicate inside the normal
`SKIP LOCKED` claim query. All steps of a run share a hash, so a run sticks to one group.
That is useful when a group holds local state for the run, such as a cache, a GPU or
files on disk.

Measured in `tests/test_algorithms.py` (20k keys):

| change | keys moved | ideal |
|---|---|---|
| 2 → 3 groups | 30.4 % | 33.3 % |
| 4 → 5 groups | 21.9 % | 20.0 % |
| 8 → 9 groups | 10.6 % | 11.1 % |
| `hash % 4` → `hash % 5` (no ring) | 80 % | — |

Every moved key goes to the new group, never between existing groups. Virtual nodes cut
load imbalance across 5 groups from a 95% standard deviation (1 point each) to 8% (128 points each).

**Membership and failure detection.** Each worker upserts its group's `last_seen` every
`ttl/4`. Every worker builds its ring from the groups seen within the TTL, using database
time. When a group's workers all die, it drops out of the ring and its clockwise neighbours
take over its arcs (`test_dead_group_arcs_are_taken_over`).

**Why disagreement is safe.** Workers can briefly see different membership. That only
changes *preference*: if two groups both think they own an arc, the row locks still give
each task a single claimer. If no group thinks it owns an arc, those tasks wait at most one
TTL. Consistent hashing here handles affinity and load spreading. Correctness still comes
entirely from Postgres. This is queue partitioning inside one database, not sharding across databases.

## Wake-ups: LISTEN/NOTIFY plus a heap timer queue (Phase 3)

Pure polling forces a trade-off between latency and database load. Instead:

* **NOTIFY.** When the engine schedules a task, it runs `pg_notify('minitemporal_tasks',
  {queue, route_hash, delay})` in the same transaction. Postgres delivers notifications
  **only on commit**, so workers never wake for a task that was rolled back. Workers filter
  by queue and by their own arcs (an O(log n) `bisect` over owned ranges), which avoids a
  thundering herd across groups.
* **Heap scheduler** (`scheduler.py`). A delayed retry (`delay > 0`) becomes a timer in a
  binary min-heap keyed by local monotonic deadline. Schedule is O(log n), cancel is O(1)
  (lazy deletion with tombstones), and peek is amortized O(1). Timers within 10 ms
  coalesce. The worker sleeps until `min(next notification, heap top, fallback poll)`.
  The engine sends a *relative* delay, so worker and database clocks don't need to agree.
* **Fallback polling.** Notifications are not durable: they're lost while a listener is
  disconnected. So workers still poll with exponential backoff (up to 5 s), reconnect the
  listener, and do a full poll after reconnecting.

Measured in `tests/test_routing.py`: with fallback polling every 5 s, an idle worker picks
up a new task in under 1 s through NOTIFY, and a retry with a 0.5 s backoff starts about
0.5 s after the failure instead of at the next poll.

## Roadmap

* ~~Phase 2 — Security & multi-tenancy~~ ✓
* ~~Phase 3 — Algorithms: consistent hashing, heap delay scheduler, LISTEN/NOTIFY~~ ✓
* **Phase 4 — Code workflows:** Python `async def` workflows replayed deterministically from the event log.
* **Phase 5 — Dashboard:** Next.js live view of runs, event timelines, and the DLQ.
* **Phase 6 — Ops:** Prometheus metrics + Grafana dashboards, k6 load tests, benchmarks.
