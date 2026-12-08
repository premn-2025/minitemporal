"""Integration tests for the engine's core guarantees (needs PostgreSQL)."""

from __future__ import annotations

import asyncio
from collections import Counter

import pytest
from helpers import TENANT, define, events, running, types, wait_for_status

from minitemporal import ActivityRegistry, NonRetryableError, NotFound, Worker

FAST_RETRY = {"max_attempts": 3, "initial_interval": 0, "jitter": False}


def fast_worker(engine, registry, **kw) -> Worker:
    kw.setdefault("poll_interval", 0.01)
    kw.setdefault("max_poll_interval", 0.05)
    kw.setdefault("reap_interval", 0.05)
    return Worker(engine, registry, **kw)


# ------------------------------------------------------------ happy path


async def test_diamond_dag_passes_outputs_and_completes(engine):
    await define(engine, [
        {"id": "a", "activity": "double"},
        {"id": "b", "activity": "add_one", "depends_on": ["a"]},
        {"id": "c", "activity": "double_dep", "depends_on": ["a"]},
        {"id": "d", "activity": "sum", "depends_on": ["b", "c"]},
    ])
    reg = ActivityRegistry()

    @reg.activity()
    async def double(ctx, p):
        return p["input"]["x"] * 2

    @reg.activity()
    async def add_one(ctx, p):
        return p["deps"]["a"] + 1

    @reg.activity()
    async def double_dep(ctx, p):
        return p["deps"]["a"] * 2

    @reg.activity()
    async def sum(ctx, p):
        return p["deps"]["b"] + p["deps"]["c"]

    run, created = await engine.start_workflow(TENANT, "wf", {"x": 5})
    assert created and run["status"] == "RUNNING"
    async with running(fast_worker(engine, reg)):
        run = await wait_for_status(engine, run["id"])

    assert run["status"] == "COMPLETED"
    assert run["output"] == {"d": 11 + 20}
    evts = await events(engine, run["id"])
    # Event log is gap-free and ordered.
    assert [e["seq"] for e in evts] == list(range(1, len(evts) + 1))
    assert evts[0]["type"] == "WorkflowStarted" and evts[-1]["type"] == "WorkflowCompleted"
    assert types(evts, "d") == ["TaskScheduled", "TaskStarted", "TaskCompleted"]
    # d is scheduled only after both b and c completed.
    seq = {(e["type"], e["step_id"]): e["seq"] for e in evts}
    assert seq[("TaskScheduled", "d")] > seq[("TaskCompleted", "b")]
    assert seq[("TaskScheduled", "d")] > seq[("TaskCompleted", "c")]


async def test_unknown_workflow_and_tenant_isolation(engine):
    with pytest.raises(NotFound):
        await engine.start_workflow(TENANT, "nope", {})
    await define(engine, [{"id": "a", "activity": "x"}])
    run, _ = await engine.start_workflow(TENANT, "wf", {})
    with pytest.raises(NotFound):
        await engine.get_run("other-tenant", run["id"])


async def test_definitions_are_versioned(engine):
    await define(engine, [{"id": "a", "activity": "x"}])
    await define(engine, [{"id": "a", "activity": "y"}])
    run, _ = await engine.start_workflow(TENANT, "wf", {})
    assert run["workflow_version"] == 2
    old, _ = await engine.start_workflow(TENANT, "wf", {}, version=1)
    assert old["workflow_version"] == 1


# ----------------------------------------------------------- idempotency


async def test_start_with_idempotency_key_is_deduplicated(engine):
    await define(engine, [{"id": "a", "activity": "x"}])
    first, created1 = await engine.start_workflow(TENANT, "wf", {}, idempotency_key="order-1")
    again, created2 = await engine.start_workflow(TENANT, "wf", {}, idempotency_key="order-1")
    assert created1 and not created2
    assert first["id"] == again["id"]


async def test_concurrent_starts_with_same_key_create_one_run(engine):
    await define(engine, [{"id": "a", "activity": "x"}])
    results = await asyncio.gather(*[
        engine.start_workflow(TENANT, "wf", {}, idempotency_key="race") for _ in range(10)
    ])
    assert len({r["id"] for r, _ in results}) == 1
    assert sum(created for _, created in results) == 1
    assert len(await engine.list_runs(TENANT)) == 1


# ------------------------------------------------------- retries and DLQ


async def test_retries_then_succeeds(engine):
    await define(engine, [{"id": "a", "activity": "flaky", "retry": FAST_RETRY}])
    reg, calls = ActivityRegistry(), []

    @reg.activity()
    async def flaky(ctx, p):
        calls.append(ctx.attempt)
        if ctx.attempt < 3:
            raise ConnectionError("boom")
        return "ok"

    run, _ = await engine.start_workflow(TENANT, "wf", {})
    async with running(fast_worker(engine, reg)):
        run = await wait_for_status(engine, run["id"])

    assert run["status"] == "COMPLETED" and run["output"] == {"a": "ok"}
    assert calls == [1, 2, 3]
    t = types(await events(engine, run["id"]), "a")
    assert t.count("TaskFailed") == 2 and t.count("TaskRetryScheduled") == 2
    assert t.count("TaskCompleted") == 1


async def test_retry_waits_for_backoff(engine):
    await define(engine, [{"id": "a", "activity": "x",
                           "retry": {"max_attempts": 3, "initial_interval": 5, "jitter": True}}])
    run, _ = await engine.start_workflow(TENANT, "wf", {})
    [task] = await engine.claim_tasks("w1", "default", 10, 30)
    assert await engine.fail_task(task.id, task.lease_token, "nope")
    # Backoff not elapsed: nothing to claim.
    assert await engine.claim_tasks("w1", "default", 10, 30) == []
    retry = [e for e in await events(engine, run["id"]) if e["type"] == "TaskRetryScheduled"]
    assert retry[0]["payload"] == {"next_attempt": 2, "delay_seconds": 5.0}  # rng=1.0 -> full delay


async def test_exhausted_retries_go_to_dead_letter_queue(engine):
    await define(engine, [{"id": "a", "activity": "always_fails",
                           "retry": {**FAST_RETRY, "max_attempts": 2}}])
    reg = ActivityRegistry()

    @reg.activity()
    async def always_fails(ctx, p):
        raise ValueError("bad data")

    run, _ = await engine.start_workflow(TENANT, "wf", {})
    async with running(fast_worker(engine, reg)):
        run = await wait_for_status(engine, run["id"])

    assert run["status"] == "FAILED"
    assert "'a' failed after 2 attempt(s): bad data" in run["error"]
    [dl] = await engine.list_dead_letters(TENANT)
    assert dl["step_id"] == "a" and dl["attempts"] == 2 and dl["error_type"] == "ValueError"


@pytest.mark.parametrize("mode", ["exception_class", "policy_list"])
async def test_non_retryable_errors_skip_retries(engine, mode):
    retry = {**FAST_RETRY, "max_attempts": 5, "non_retryable_errors": ["CardDeclined"]}
    await define(engine, [{"id": "a", "activity": "pay", "retry": retry}])
    reg = ActivityRegistry()

    class CardDeclined(Exception):
        pass

    @reg.activity()
    async def pay(ctx, p):
        if mode == "exception_class":
            raise NonRetryableError("invalid card number")
        raise CardDeclined("insufficient funds")

    run, _ = await engine.start_workflow(TENANT, "wf", {})
    async with running(fast_worker(engine, reg)):
        run = await wait_for_status(engine, run["id"])
    assert run["status"] == "FAILED"
    [dl] = await engine.list_dead_letters(TENANT)
    assert dl["attempts"] == 1


async def test_activity_timeout_counts_as_failure(engine):
    await define(engine, [{"id": "a", "activity": "slow", "timeout_seconds": 0.1,
                           "retry": {**FAST_RETRY, "max_attempts": 1}}])
    reg = ActivityRegistry()

    @reg.activity()
    async def slow(ctx, p):
        await asyncio.sleep(10)

    run, _ = await engine.start_workflow(TENANT, "wf", {})
    async with running(fast_worker(engine, reg)):
        run = await wait_for_status(engine, run["id"])
    assert run["status"] == "FAILED"
    [dl] = await engine.list_dead_letters(TENANT)
    assert dl["error_type"] == "ActivityTimeout"


async def test_dlq_replay_resumes_failed_run(engine):
    await define(engine, [
        {"id": "a", "activity": "step_a", "retry": {**FAST_RETRY, "max_attempts": 1}},
        {"id": "b", "activity": "step_b", "depends_on": ["a"]},
    ])
    reg, broken = ActivityRegistry(), {"value": True}

    @reg.activity()
    async def step_a(ctx, p):
        if broken["value"]:
            raise RuntimeError("downstream outage")
        return 1

    @reg.activity()
    async def step_b(ctx, p):
        return p["deps"]["a"] + 1

    run, _ = await engine.start_workflow(TENANT, "wf", {})
    async with running(fast_worker(engine, reg)):
        run = await wait_for_status(engine, run["id"])
        assert run["status"] == "FAILED"

        broken["value"] = False  # "deploy the fix"
        [dl] = await engine.list_dead_letters(TENANT)
        resumed = await engine.replay_dead_letter(TENANT, dl["id"])
        assert resumed["status"] == "RUNNING"
        run = await wait_for_status(engine, run["id"], statuses=("COMPLETED",))

    assert run["output"] == {"b": 2}
    assert await engine.list_dead_letters(TENANT) == []
    t = types(await events(engine, run["id"]))
    assert "TaskReplayed" in t and "WorkflowResumed" in t


async def test_run_with_two_dead_branches_resumes_only_after_both_replayed(engine):
    retry = {**FAST_RETRY, "max_attempts": 1}
    await define(engine, [{"id": "a", "activity": "x", "retry": retry},
                          {"id": "b", "activity": "x", "retry": retry}])
    _run, _ = await engine.start_workflow(TENANT, "wf", {})
    for t in await engine.claim_tasks("w", "default", 10, 30):
        await engine.fail_task(t.id, t.lease_token, "err")
    dls = await engine.list_dead_letters(TENANT)
    assert len(dls) == 2
    r = await engine.replay_dead_letter(TENANT, dls[0]["id"])
    assert r["status"] == "FAILED"
    # The replayed task must not run while the run is still FAILED.
    assert await engine.claim_tasks("w", "default", 10, 30) == []
    r = await engine.replay_dead_letter(TENANT, dls[1]["id"])
    assert r["status"] == "RUNNING"
    assert len(await engine.claim_tasks("w", "default", 10, 30)) == 2


# ---------------------------------------------- leases, fencing, crashes


async def test_stale_lease_holder_cannot_commit(engine):
    """The core exactly-once guarantee: a 'zombie' worker whose lease expired
    and whose task was re-claimed can never commit its result."""
    await define(engine, [{"id": "a", "activity": "x", "retry": FAST_RETRY}])
    run, _ = await engine.start_workflow(TENANT, "wf", {})

    [zombie] = await engine.claim_tasks("worker-A", "default", 1, lease_seconds=0.1)
    await asyncio.sleep(0.2)
    assert await engine.reap_expired_leases() == 1
    [fresh] = await engine.claim_tasks("worker-B", "default", 1, lease_seconds=30)
    assert fresh.id == zombie.id and fresh.attempt == 2
    assert fresh.lease_token != zombie.lease_token

    assert await engine.complete_task(zombie.id, zombie.lease_token, "zombie") is False
    assert await engine.heartbeat(zombie.id, zombie.lease_token, 30) is False
    assert await engine.complete_task(fresh.id, fresh.lease_token, "fresh") is True
    assert await engine.complete_task(fresh.id, fresh.lease_token, "dup") is False  # replayed RPC

    run = await engine.get_run(TENANT, run["id"])
    assert run["status"] == "COMPLETED" and run["output"] == {"a": "fresh"}
    t = types(await events(engine, run["id"]), "a")
    assert t.count("TaskCompleted") == 1 and "TaskLeaseExpired" in t


async def test_expired_but_unclaimed_lease_can_still_complete(engine):
    """Fencing is token-based, not clock-based: a slow worker wins if nobody took over."""
    await define(engine, [{"id": "a", "activity": "x"}])
    await engine.start_workflow(TENANT, "wf", {})
    [t] = await engine.claim_tasks("w", "default", 1, lease_seconds=0.05)
    await asyncio.sleep(0.1)
    assert await engine.complete_task(t.id, t.lease_token, 1) is True


async def test_crashed_worker_task_is_picked_up_by_another(engine):
    await define(engine, [{"id": "a", "activity": "work", "retry": FAST_RETRY},
                          {"id": "b", "activity": "work", "depends_on": ["a"]}])
    reg, calls = ActivityRegistry(), []
    first_call_started = asyncio.Event()

    @reg.activity()
    async def work(ctx, p):
        calls.append((ctx.step_id, ctx.attempt))
        if len(calls) == 1:
            first_call_started.set()
            await asyncio.sleep(60)  # the worker will "crash" in here
        return ctx.step_id

    run, _ = await engine.start_workflow(TENANT, "wf", {})
    doomed = fast_worker(engine, reg, worker_id="doomed", lease_seconds=0.3)
    stop = asyncio.Event()
    doomed_loop = asyncio.create_task(doomed.run(stop))
    await first_call_started.wait()
    doomed.kill()  # crash: no completion, no failure report, heartbeats stop
    stop.set()
    await doomed_loop

    survivor = fast_worker(engine, reg, worker_id="survivor", lease_seconds=5)
    async with running(survivor):
        run = await wait_for_status(engine, run["id"])

    assert run["status"] == "COMPLETED"
    assert calls == [("a", 1), ("a", 2), ("b", 1)]
    evts = await events(engine, run["id"])
    started = [e["payload"]["worker"] for e in evts if e["type"] == "TaskStarted"]
    assert started == ["doomed", "survivor", "survivor"]
    assert Counter(types(evts))["TaskCompleted"] == 2


async def test_heartbeats_keep_long_tasks_alive(engine):
    await define(engine, [{"id": "a", "activity": "long", "retry": FAST_RETRY}])
    reg = ActivityRegistry()

    @reg.activity()
    async def long(ctx, p):
        await asyncio.sleep(1.0)  # >3x the lease
        return ctx.attempt

    run, _ = await engine.start_workflow(TENANT, "wf", {})
    # A second worker aggressively reaps, but the heartbeats keep the lease fresh.
    async with running(fast_worker(engine, reg, lease_seconds=0.3),
                       fast_worker(engine, ActivityRegistry(), queue="other")):
        run = await wait_for_status(engine, run["id"])
    assert run["status"] == "COMPLETED" and run["output"] == {"a": 1}


async def test_many_workers_never_double_execute(engine):
    await define(engine, [{"id": "a", "activity": "count"}])
    reg, executed = ActivityRegistry(), Counter()

    @reg.activity()
    async def count(ctx, p):
        executed[str(ctx.run_id)] += 1
        await asyncio.sleep(0.005)
        return 1

    runs = [await engine.start_workflow(TENANT, "wf", {"i": i}) for i in range(60)]
    workers = [fast_worker(engine, reg, worker_id=f"w{i}", concurrency=4) for i in range(8)]
    async with running(*workers):
        for r, _ in runs:
            await wait_for_status(engine, r["id"], statuses=("COMPLETED",))
    assert len(executed) == 60
    assert set(executed.values()) == {1}


# ------------------------------------------------------------- cancellation


async def test_cancel_stops_work_and_fences_running_tasks(engine):
    await define(engine, [{"id": "a", "activity": "x"}, {"id": "b", "activity": "x"}])
    run, _ = await engine.start_workflow(TENANT, "wf", {})
    [t] = await engine.claim_tasks("w", "default", 1, 30)
    cancelled = await engine.cancel_run(TENANT, run["id"])
    assert cancelled["status"] == "CANCELLED"
    assert await engine.claim_tasks("w", "default", 10, 30) == []
    assert await engine.complete_task(t.id, t.lease_token, 1) is False
    assert {x["status"] for x in await engine.get_tasks(TENANT, run["id"])} == {"CANCELLED"}


async def test_transient_db_error_while_reporting_is_retried_not_reexecuted(engine, monkeypatch):
    await define(engine, [{"id": "a", "activity": "once", "retry": FAST_RETRY}])
    reg, calls = ActivityRegistry(), []

    @reg.activity()
    async def once(ctx, p):
        calls.append(ctx.attempt)
        return "done"

    real_complete, failures = engine.complete_task, {"left": 2}

    async def flaky_complete(*args, **kwargs):
        if failures["left"]:
            failures["left"] -= 1
            raise ConnectionResetError("connection to Postgres dropped")
        return await real_complete(*args, **kwargs)

    monkeypatch.setattr(engine, "complete_task", flaky_complete)
    run, _ = await engine.start_workflow(TENANT, "wf", {})
    async with running(fast_worker(engine, reg)):
        run = await wait_for_status(engine, run["id"])
    assert run["status"] == "COMPLETED" and calls == [1]  # reported on retry, never re-run


async def test_workers_only_claim_activities_they_have(engine):
    """Two worker fleets with different code share one queue without stealing
    (and failing) each other's tasks."""
    await define(engine, [{"id": "a", "activity": "billing", "retry": {"max_attempts": 1}}], name="bill")
    await define(engine, [{"id": "a", "activity": "email", "retry": {"max_attempts": 1}}], name="mail")
    billing, email = ActivityRegistry(), ActivityRegistry()

    @billing.activity("billing")
    async def charge(ctx, p):
        return "billed"

    @email.activity("email")
    async def send(ctx, p):
        return "sent"

    runs = [(await engine.start_workflow(TENANT, wf, {}))[0]["id"] for wf in ("bill", "mail") * 10]
    async with running(fast_worker(engine, billing), fast_worker(engine, email)):
        for r in runs:
            assert (await wait_for_status(engine, r))["status"] == "COMPLETED"
    assert await engine.list_dead_letters(TENANT) == []
