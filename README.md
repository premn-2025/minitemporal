# mini-temporal

A durable workflow engine built from scratch on PostgreSQL, with a live Next.js dashboard and full observability.

You define multi-step workflows as DAGs. The engine runs them across many workers and
survives crashes. If a worker dies mid-workflow, another picks up where it left off, and
no step's result is ever committed twice.

![Dashboard overview](docs/img/dashboard-overview.png)

**By the numbers** (single dev machine; method and caveats in [docs/BENCHMARKS.md](docs/BENCHMARKS.md)):

- **About 300 workflow starts/s per API process** (≈ 900 activity executions/s), with start p99 at 137 ms and 0% errors under k6 open-model load.
- **1,047 tasks/s engine drain throughput** with 8 workers. That's 4.8x better after finding and removing a Postgres `NOTIFY` commit-serialization bottleneck.
- **0 duplicate completions** across repeated chaos runs that hard-kill worker processes mid-workflow.

```
$ python scripts/chaos_demo.py --runs 40 --workers 4
worker processes killed       : 11
leases expired & reclaimed    : 37
run statuses                  : {'COMPLETED': 40}
activity executions           : 128  (at-least-once)
unique side effects           : 120 / 120  (deduped by idempotency key)
steps completed more than once: 0
PASS
```

## Features

**Core engine (Python, PostgreSQL)**

- **Event log.** It is append-only and gap-free per run, and records every transition. Each transition runs as a transactional state machine with a whitelist of allowed moves.
- **Lease-based task claiming.** Claims use `FOR UPDATE SKIP LOCKED`, are activity-aware, workers heartbeat, and expired leases are reclaimed. **Fencing tokens** stop zombie workers from committing.
- **Retries.** They use exponential backoff with jitter, per-attempt timeouts and non-retryable errors. The **dead-letter queue** supports replay that resumes the failed run.
- **Idempotency keys** for starting workflows (race-safe), plus a stable per-step key that activities use to dedupe side effects.

**Security**

- **Self-contained login.** Passwords are hashed with scrypt, access tokens are 15-minute JWTs, and refresh tokens rotate with reuse detection plus a short grace window for concurrent tabs.
- **RBAC.** Roles are viewer, operator and admin. The tenant always comes from the verified token.
- **Per-tenant token-bucket rate limiting.** Over-limit requests get `429` with `Retry-After`. Logins are also rate-limited, against brute force.

**Algorithms**

- **Consistent hashing** with virtual nodes for queue partitioning and worker affinity. Adding a 5th group moves about 1/5 of keys (measured).
- **Heap-based delay scheduler** for retry wake-ups.
- **Post-commit, coalesced `LISTEN/NOTIFY` wake-ups**, with backoff polling as a fallback.

**Dashboard (Next.js 16, React 19, JavaScript)**

- **Live view** of runs, a per-run DAG, the event history, the DLQ, workflows and users.
- **Uses the same accounts and roles as the API:**
  - viewers get read-only pages
  - operators can replay dead letters and cancel runs
  - admins can also register workflows and manage users
- **Browser session handling:**
  - the access token is kept **in memory only**
  - the refresh token lives in an **httpOnly, SameSite=Strict cookie** scoped to `/api/v1/auth`
  - cookie refreshes require a CSRF header
  - refreshes are single-flight

**Ops**

- **Prometheus metrics:**
  - workflow and step latency histograms, schedule-to-start, claim latency
  - HTTP metrics by route template
  - retries, the DLQ, fencing rejections and 429s
- **A Grafana dashboard**, provisioned automatically.
- **k6 load tests** and an engine benchmark.
- **Docker Compose** for the full stack.
- **GitHub Actions CI:** lint, 115+ tests, JS tests and build, chaos tests, and a k6 performance gate.

| Live dashboard: run detail | Grafana under load |
|---|---|
| ![Run detail](docs/img/dashboard-run.png) | ![Grafana](docs/img/grafana.png) |

## Accuracy notes

These are true of the design and worth stating exactly in interviews:

- **Activities run at least once; state transitions happen exactly once.** If a worker
  crashes after a side effect but before reporting, the activity runs again. The engine
  never records a step's result twice, so the end-to-end behaviour is *effectively once*
  when activities use `ctx.idempotency_key`.
- **Consistent hashing only sets which worker group *prefers* a task.** Postgres row locks
  (`SKIP LOCKED`) and fencing tokens still guarantee correctness. Brief disagreement about
  group membership can delay a task, never duplicate it.
- **Rate limits are per API process.** Buckets live in memory, so with K API processes the
  effective limit is K × rate. A shared store could implement the same interface if an
  exact global limit were needed.
- **Metrics are for trends.** Counters can over-count by one if a transaction rolls back.
  The event log is the exact record.

## Quick start (Docker)

```bash
docker compose up -d --build                  # postgres, api, 4 workers, dashboard, prometheus, grafana
docker compose exec api python scripts/seed_demo.py   # demo tenant, 3 users, runs, some dead letters
```

| | URL | sign in |
|---|---|---|
| Dashboard | http://localhost:3000 | tenant `demo`; user `admin`, `operator` or `viewer`; password `demo-password` |
| API docs | http://localhost:8000/docs | |
| Grafana | http://localhost:3001 | anonymous viewer |
| Prometheus | http://localhost:9090 | |

Then run a load test with `docker compose --profile load run --rm k6`. See [docs/BENCHMARKS.md](docs/BENCHMARKS.md).

## Local development

```bash
docker compose up -d postgres
python -m venv .venv && .venv/Scripts/activate      # or: source .venv/bin/activate
pip install -e ".[dev]"
pytest -q                                            # Python unit + Postgres integration tests
python scripts/chaos_demo.py --workers 4 --groups 2  # kill workers while groups fail over

python scripts/seed_demo.py
python -m minitemporal worker --activities examples.registry:registry &
MT_REFRESH_COOKIE_PATH=/api/v1/auth python -m minitemporal api --port 8000 &
cd dashboard && npm install && npm test && npm run dev     # http://localhost:3000
```

## Defining a workflow

```python
from minitemporal import ActivityRegistry, Workflow

wf = Workflow("order")
v = wf.step("validate", "validate_order")
c = wf.step("charge", "charge_card", after=[v],
            retry={"max_attempts": 5, "non_retryable_errors": ["CardDeclined"]})
wf.step("ship", "ship_order", after=[c], timeout_seconds=10)

registry = ActivityRegistry()

@registry.activity("charge_card")
async def charge_card(ctx, payload):
    # payload = {"input": <workflow input>, "deps": {"validate": <its output>}}
    return stripe.charge(..., idempotency_key=ctx.idempotency_key)
```

Workflows can also be registered as JSON with `POST /v1/definitions`, or in the dashboard by an admin.

## API

| method | path | |
|---|---|---|
| POST | `/v1/auth/login` · `/refresh` · `/logout` | sessions (`use_cookie: true` for browsers) |
| GET | `/v1/auth/me` | the caller's identity |
| GET/POST | `/v1/users` · PUT `/v1/users/{id}/disabled` | user management (admin) |
| POST | `/v1/definitions` | register a new version of a workflow (admin) |
| GET | `/v1/definitions` · `/v1/definitions/{name}/{version}` | workflow specs |
| POST | `/v1/runs` | start a run (`Idempotency-Key` header or body field) |
| GET | `/v1/runs?status=` · `/v1/runs/{id}` · `/events?after_seq=` · `/tasks` | inspect runs |
| POST | `/v1/runs/{id}/cancel` | cancel (operator) |
| GET | `/v1/dlq` · POST `/v1/dlq/{id}/replay` | dead letters (replay: operator) |
| GET | `/v1/stats` | dashboard summary |
| GET | `/metrics` | Prometheus (internal) |

Design details are in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md), and measurements in [docs/BENCHMARKS.md](docs/BENCHMARKS.md).
