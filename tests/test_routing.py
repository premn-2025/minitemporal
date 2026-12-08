"""Integration tests: consistent-hash worker groups, LISTEN/NOTIFY wake-ups and
heap-scheduled delayed retries."""

from __future__ import annotations

import asyncio
import time
from collections import defaultdict

import pytest
from helpers import TENANT, define, running, wait_for_status

from minitemporal import ActivityRegistry, Worker
from minitemporal.hashing import HashRing, hash64


def recording_registry(log: dict) -> ActivityRegistry:
    reg = ActivityRegistry()

    @reg.activity()
    async def work(ctx, p):
        log[str(ctx.run_id)].add(ctx.worker_group)
        return ctx.step_id

    return reg


def group_worker(engine, reg, group, **kw) -> Worker:
    kw.setdefault("poll_interval", 0.01)
    kw.setdefault("max_poll_interval", 0.05)
    kw.setdefault("group_ttl", 2.0)
    kw.setdefault("membership_interval", 0.05)
    return Worker(engine, reg, group=group, worker_id=group, **kw)


async def join_all(engine, workers) -> None:
    """Make every group visible before work starts so all rings agree."""
    for w in workers:
        await engine.group_heartbeat(w.group)
    for w in workers:
        await w.refresh_membership()


async def test_claims_are_restricted_to_owned_arcs(engine):
    await define(engine, [{"id": "a", "activity": "x"}])
    runs = [(await engine.start_workflow(TENANT, "wf", {}))[0]["id"] for _ in range(40)]
    ring = HashRing(["g1", "g2"])
    claimed = await engine.claim_tasks("w", "default", 100, 30, ranges=ring.owned_ranges("g1"))
    expected = {r for r in runs if ring.get(hash64(str(r))) == "g1"}
    assert {t.run_id for t in claimed} == expected and 0 < len(expected) < 40
    assert await engine.claim_tasks("w", "default", 100, 30, ranges=[]) == []


async def test_worker_groups_get_run_affinity(engine):
    await define(engine, [{"id": "a", "activity": "work"},
                          {"id": "b", "activity": "work", "depends_on": ["a"]},
                          {"id": "c", "activity": "work", "depends_on": ["b"]}])
    seen: dict[str, set] = defaultdict(set)
    reg = recording_registry(seen)
    workers = [group_worker(engine, reg, g) for g in ("g1", "g2", "g3")]
    await join_all(engine, workers)

    runs = [(await engine.start_workflow(TENANT, "wf", {}))[0]["id"] for _ in range(60)]
    async with running(*workers):
        for r in runs:
            await wait_for_status(engine, r, statuses=("COMPLETED",))

    ring = HashRing(["g1", "g2", "g3"])
    for r in runs:
        # Every step of a run ran on exactly the group that owns the run's hash.
        assert seen[str(r)] == {ring.get(hash64(str(r)))}
    per_group = defaultdict(int)
    for groups in seen.values():
        per_group[next(iter(groups))] += 1
    assert set(per_group) == {"g1", "g2", "g3"}


async def test_dead_group_arcs_are_taken_over(engine):
    await define(engine, [{"id": "a", "activity": "work"}])
    seen: dict[str, set] = defaultdict(set)
    reg = recording_registry(seen)
    workers = [group_worker(engine, reg, g, group_ttl=0.6) for g in ("g1", "g2")]
    await engine.group_heartbeat("g3")  # g3 joins ... and then its workers all die
    await join_all(engine, workers)
    assert all("g3" in w._ring_members for w in workers)

    runs = [(await engine.start_workflow(TENANT, "wf", {}))[0]["id"] for _ in range(30)]
    orphaned = [r for r in runs if HashRing(["g1", "g2", "g3"]).get(hash64(str(r))) == "g3"]
    assert orphaned, "test needs some runs on g3's arcs"

    started = time.monotonic()
    async with running(*workers):
        for r in runs:
            await wait_for_status(engine, r, statuses=("COMPLETED",), timeout=10)
    # g3's runs waited for its heartbeat to expire (TTL), then failed over.
    assert time.monotonic() - started >= 0.3
    survivors = HashRing(["g1", "g2"])
    for r in orphaned:
        assert seen[str(r)] == {survivors.get(hash64(str(r)))}


async def test_notify_wakes_idle_worker_immediately(engine):
    await define(engine, [{"id": "a", "activity": "work"}])
    reg = recording_registry(defaultdict(set))
    # Fallback polling every 5 s: only a notification can explain a fast pickup.
    w = Worker(engine, reg, poll_interval=5, max_poll_interval=5, listen=True)
    async with running(w):
        await asyncio.sleep(0.3)  # let it go idle
        t0 = time.monotonic()
        run, _ = await engine.start_workflow(TENANT, "wf", {})
        await wait_for_status(engine, run["id"], statuses=("COMPLETED",), timeout=3)
        assert time.monotonic() - t0 < 1.0


async def test_without_notify_idle_worker_waits_for_poll(engine):
    await define(engine, [{"id": "a", "activity": "work"}])
    reg = recording_registry(defaultdict(set))
    w = Worker(engine, reg, poll_interval=5, max_poll_interval=5, listen=False)
    async with running(w):
        await asyncio.sleep(0.3)
        run, _ = await engine.start_workflow(TENANT, "wf", {})
        await asyncio.sleep(0.7)
        assert (await engine.get_run(TENANT, run["id"]))["status"] == "RUNNING"


async def test_delayed_retry_is_picked_up_by_heap_timer(engine):
    retry = {"max_attempts": 3, "initial_interval": 0.5, "jitter": False}
    await define(engine, [{"id": "a", "activity": "flaky", "retry": retry}])
    reg, attempts = ActivityRegistry(), []

    @reg.activity()
    async def flaky(ctx, p):
        attempts.append(time.monotonic())
        if ctx.attempt == 1:
            raise ConnectionError("try again later")
        return "ok"

    w = Worker(engine, reg, poll_interval=5, max_poll_interval=5, listen=True)
    async with running(w):
        await asyncio.sleep(0.2)
        run, _ = await engine.start_workflow(TENANT, "wf", {})
        await wait_for_status(engine, run["id"], statuses=("COMPLETED",), timeout=4)
    gap = attempts[1] - attempts[0]
    # Retried right after the 0.5 s backoff, not at the next 5 s poll.
    assert 0.45 <= gap < 1.5, gap
    assert len(w._timers) == 0


async def test_wakeups_are_sent_only_after_commit_and_coalesced(engine, pool):
    received = []
    conn = await pool.acquire()
    def on_note(*args):
        received.append(args[3])

    await conn.add_listener("minitemporal_tasks", on_note)
    try:
        # Rolled back: the wake-up must never be sent.
        with pytest.raises(RuntimeError):
            async with engine._tx() as tx:
                await engine._notify(tx, "default", 123)
                raise RuntimeError("rollback")
        await engine.notifier.drain()
        assert received == [] and engine.notifier.sent == 0

        # 40 concurrent starts schedule 40 tasks but need only a handful of NOTIFYs.
        await define(engine, [{"id": "a", "activity": "x"}])
        await asyncio.gather(*(engine.start_workflow(TENANT, "wf", {}) for _ in range(40)))
        await engine.notifier.drain()
        await asyncio.sleep(0.1)
        assert 1 <= engine.notifier.sent < 40
        assert len(received) == engine.notifier.sent
    finally:
        await conn.remove_listener("minitemporal_tasks", on_note)
        await pool.release(conn)
