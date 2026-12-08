# mini-temporal

A durable workflow engine built from scratch on PostgreSQL.

You define multi-step workflows as DAGs. The engine runs them across many workers and
survives crashes. If a worker dies mid-workflow, another picks up where it left off, and
no step's result is ever committed twice.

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

## Features (Phase 1)

- **PostgreSQL event log.** It is append-only and gap-free per run, and records every transition.
- **Transactional state machine.** Transitions are whitelisted, and each one commits in a single transaction.
- **Lease-based task claiming.** Claims use `FOR UPDATE SKIP LOCKED`, workers heartbeat, and expired leases are reclaimed.
- **Fencing tokens.** Zombie workers can't commit stale results.
- **Retries.** They use exponential backoff with jitter, per-attempt timeouts, and non-retryable errors.
- **Dead-letter queue with replay.** Replay resumes the failed run.
- **Idempotency keys.** Workflow starts are deduplicated, even under concurrent races. Activities get a stable key to dedupe their side effects.
- **Multi-tenant API.** Definitions are versioned, and tenants are isolated.

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the design, guarantees and roadmap.

## Quick start

```bash
docker compose up -d postgres
python -m venv .venv && .venv/Scripts/activate      # or: source .venv/bin/activate
pip install -e ".[dev]"

pytest -q                                            # 48 tests (unit + Postgres integration)

python -m minitemporal register examples.order_workflow:WORKFLOW
python -m minitemporal worker --activities examples.order_workflow:registry &
python -m minitemporal api --port 8000
```

```bash
curl -X POST localhost:8000/v1/runs -H 'content-type: application/json' \
     -H 'Idempotency-Key: order-42' \
     -d '{"workflow": "order", "input": {"order_id": 42, "amount": 999}}'
curl localhost:8000/v1/runs/<id>/events
```

Interactive API docs: http://localhost:8000/docs. The whole stack runs with `docker compose up --build`.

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

Workflows can also be registered as JSON with `POST /v1/definitions`.

## API

| method | path | |
|---|---|---|
| POST | `/v1/definitions` | register a new version of a workflow |
| GET | `/v1/definitions` | latest version of each workflow |
| POST | `/v1/runs` | start a run (`Idempotency-Key` header or body field) |
| GET | `/v1/runs?status=` | list runs |
| GET | `/v1/runs/{id}` · `/events?after_seq=` · `/tasks` | inspect a run |
| POST | `/v1/runs/{id}/cancel` | cancel |
| GET | `/v1/dlq` | dead letters |
| POST | `/v1/dlq/{id}/replay` | retry a dead-lettered task and resume its run |

Requests are scoped by the `X-Tenant-ID` header. In Phase 2 this header is replaced by JWT claims.
