"""Workers: poll for tasks, run activities, heartbeat leases, report results."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import socket
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

import asyncpg

from . import metrics as M
from .engine import NOTIFY_CHANNEL, Engine
from .hashing import HashRing, in_ranges
from .models import ClaimedTask
from .scheduler import DelayScheduler

log = logging.getLogger("minitemporal.worker")

# Errors after which re-sending the same fenced report is safe and sensible.
_TRANSIENT_DB_ERRORS = (
    asyncpg.PostgresConnectionError,
    asyncpg.TooManyConnectionsError,
    asyncpg.InterfaceError,
    OSError,
    TimeoutError,
)

ActivityFn = Callable[["ActivityContext", Any], Awaitable[Any]]


class NonRetryableError(Exception):
    """Raise from an activity to skip remaining retries and dead-letter immediately."""


@dataclass
class ActivityContext:
    task: ClaimedTask
    _worker: Worker

    @property
    def run_id(self):
        return self.task.run_id

    @property
    def step_id(self) -> str:
        return self.task.step_id

    @property
    def attempt(self) -> int:
        return self.task.attempt

    @property
    def idempotency_key(self) -> str:
        return self.task.idempotency_key

    @property
    def worker_group(self) -> str | None:
        return self._worker.group

    async def heartbeat(self) -> bool:
        """Optional manual heartbeat (the worker also heartbeats automatically)."""
        return await self._worker.engine.heartbeat(
            self.task.id, self.task.lease_token, self._worker.lease_seconds
        )


class ActivityRegistry:
    def __init__(self) -> None:
        self._fns: dict[str, ActivityFn] = {}

    def activity(self, name: str | None = None) -> Callable[[ActivityFn], ActivityFn]:
        def decorator(fn: ActivityFn) -> ActivityFn:
            key = name or fn.__name__
            if key in self._fns:
                raise ValueError(f"activity {key!r} registered twice")
            self._fns[key] = fn
            return fn

        return decorator

    def include(self, other: ActivityRegistry) -> ActivityRegistry:
        """Merge another registry's activities into this one (names must not clash)."""
        for name, fn in other._fns.items():
            self.activity(name)(fn)
        return self

    def get(self, name: str) -> ActivityFn | None:
        return self._fns.get(name)

    def names(self) -> list[str]:
        return sorted(self._fns)


class Worker:
    def __init__(
        self,
        engine: Engine,
        registry: ActivityRegistry,
        *,
        queue: str = "default",
        worker_id: str | None = None,
        concurrency: int = 10,
        lease_seconds: float = 30.0,
        poll_interval: float = 0.2,
        max_poll_interval: float = 2.0,
        reap_interval: float = 5.0,
        group: str | None = None,
        group_ttl: float = 10.0,
        membership_interval: float | None = None,
        vnodes: int = 128,
        listen: bool = True,
    ) -> None:
        """
        group:  join a consistent-hash worker group; the worker then only claims
                tasks on its group's arcs of the ring. None = claim anything.
        listen: use LISTEN/NOTIFY for instant wake-ups (polling remains as a fallback).
        """
        self.engine = engine
        self.registry = registry
        self.queue = queue
        self.worker_id = worker_id or f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:6]}"
        self.concurrency = concurrency
        self.lease_seconds = lease_seconds
        self.poll_interval = poll_interval
        self.max_poll_interval = max_poll_interval
        self.reap_interval = reap_interval
        self.group = group
        self.group_ttl = group_ttl
        self.membership_interval = membership_interval or group_ttl / 4
        self.vnodes = vnodes
        self.listen = listen
        self._inflight: set[asyncio.Task] = set()
        self._ranges: list[tuple[int, int]] | None = None  # owned arcs (None = everything)
        self._ring_members: list[str] = []
        self._timers: DelayScheduler[None] = DelayScheduler()
        # _signal interrupts the idle sleep; _woken says "there is probably work now"
        # (vs. merely "a new, earlier timer exists: recompute the deadline").
        self._signal = asyncio.Event()
        self._woken = False
        self._listen_conn = None

    # ----------------------------------------------------------- task execution

    async def _heartbeat_loop(self, task: ClaimedTask, lost: asyncio.Event) -> None:
        interval = self.lease_seconds / 3
        while True:
            await asyncio.sleep(interval)
            try:
                if not await self.engine.heartbeat(task.id, task.lease_token, self.lease_seconds):
                    lost.set()
                    return
            except Exception:  # DB blip: keep trying; fencing protects correctness
                log.warning("heartbeat failed for %s", task.id, exc_info=True)

    async def _report(self, fn, *args, **kwargs):
        """Report an outcome, retrying transient DB errors with backoff.

        Retrying is safe because reports are fenced: a retry of a report that
        actually committed (but whose reply was lost) is rejected as stale, so a
        transition still happens at most once. Giving up instead would strand
        the result until the lease expires and force a needless re-execution."""
        delay = 0.05
        for attempt in range(1, 7):
            try:
                return await fn(*args, **kwargs)
            except _TRANSIENT_DB_ERRORS:
                if attempt == 6:
                    raise
                log.warning("reporting result failed (attempt %d); retrying in %.2fs", attempt, delay)
                await asyncio.sleep(delay)
                delay = min(delay * 2, 2.0)

    async def execute(self, task: ClaimedTask) -> None:
        started = time.perf_counter()
        outcome = await self._execute(task)
        M.ACTIVITY_ATTEMPTS.labels(task.activity, outcome).inc()
        M.ACTIVITY_DURATION.labels(task.activity).observe(time.perf_counter() - started)

    async def _execute(self, task: ClaimedTask) -> str:
        """Run one attempt and report it. Returns the outcome label for metrics."""
        fn = self.registry.get(task.activity)
        if fn is None:
            # Retryable: a worker that does have this activity may pick it up.
            await self._report(self.engine.fail_task, 
                task.id, task.lease_token, f"no activity named {task.activity!r} on this worker",
                error_type="UnknownActivity",
            )
            return "unknown_activity"

        ctx = ActivityContext(task, self)
        lost = asyncio.Event()
        heartbeat = asyncio.create_task(self._heartbeat_loop(task, lost))
        activity = asyncio.create_task(
            asyncio.wait_for(fn(ctx, task.input), timeout=task.timeout_seconds)
        )
        lost_waiter = asyncio.create_task(lost.wait())
        try:
            await asyncio.wait({activity, lost_waiter}, return_when=asyncio.FIRST_COMPLETED)
            if not activity.done():
                activity.cancel()
                log.warning("lease lost for %s/%s, abandoning", task.run_id, task.step_id)
                return "lease_lost"
            try:
                result = activity.result()
            except TimeoutError:
                await self._report(self.engine.fail_task, 
                    task.id, task.lease_token,
                    f"activity timed out after {task.timeout_seconds}s", error_type="ActivityTimeout",
                )
                return "timeout"
            except NonRetryableError as e:
                await self._report(self.engine.fail_task, 
                    task.id, task.lease_token, str(e) or repr(e),
                    error_type=type(e).__name__, retryable=False,
                )
                return "non_retryable"
            except Exception as e:  # noqa: BLE001 - any activity error is a task failure
                await self._report(self.engine.fail_task, 
                    task.id, task.lease_token, str(e) or repr(e), error_type=type(e).__name__
                )
                return "failed"
            else:
                try:
                    accepted = await self._report(self.engine.complete_task, task.id, task.lease_token, result)
                except (TypeError, ValueError) as e:  # result not JSON-serializable
                    await self._report(self.engine.fail_task, 
                        task.id, task.lease_token, f"unserializable result: {e}",
                        error_type="SerializationError", retryable=False,
                    )
                    return "non_retryable"
                return "completed" if accepted else "stale"
        finally:
            heartbeat.cancel()
            lost_waiter.cancel()
            if not activity.done():
                activity.cancel()

    # --------------------------------------------------------------- main loop

    def _spawn(self, task: ClaimedTask) -> None:
        t = asyncio.create_task(self._safe_execute(task))
        self._inflight.add(t)
        M.WORKER_INFLIGHT.inc()
        t.add_done_callback(self._inflight.discard)
        t.add_done_callback(lambda _: M.WORKER_INFLIGHT.dec())

    async def _safe_execute(self, task: ClaimedTask) -> None:
        try:
            await self.execute(task)
        except Exception:
            # e.g. DB down while reporting: the lease will expire and the task retried.
            log.exception("error while executing %s/%s", task.run_id, task.step_id)

    # ------------------------------------------------- consistent-hash groups

    @property
    def owned_ranges(self) -> list[tuple[int, int]] | None:
        return self._ranges

    async def refresh_membership(self) -> None:
        """Heartbeat our group, read live groups, and recompute our arcs.
        Workers may briefly disagree on membership; that only shifts affinity
        (row locks still prevent double claims), and it converges within a TTL."""
        await self.engine.group_heartbeat(self.group)
        members = await self.engine.live_groups(self.group_ttl)
        if self.group not in members:
            members = sorted([*members, self.group])
        if members != self._ring_members:
            self._ranges = HashRing(members, vnodes=self.vnodes).owned_ranges(self.group)
            share = sum(hi - lo + 1 for lo, hi in self._ranges) / 2**64
            log.info("group %s: ring members %s, owning %.1f%% of the ring",
                     self.group, members, 100 * share)
            self._ring_members = members
            self._poke()  # we may own new arcs: look for work now

    # ------------------------------------------------------ LISTEN / NOTIFY

    def _on_notify(self, _conn: Any, _pid: int, _channel: str, payload: str) -> None:
        try:
            msg = json.loads(payload)
            queue, route_hash, delay = msg["q"], msg.get("h"), float(msg["d"])
        except (ValueError, KeyError, TypeError, AttributeError):
            return
        if queue != self.queue:
            return
        # h is None when one coalesced wake-up covers tasks on several arcs.
        mine = route_hash is None or self._ranges is None or in_ranges(int(route_hash), self._ranges)
        if not mine:
            return  # another group's task: don't stampede the database
        if delay <= 0:
            self._poke()
        else:
            # Relative delay -> local monotonic deadline: no cross-machine clock sync needed.
            due = asyncio.get_running_loop().time() + delay
            self._timers.schedule(round(due, 2), due)  # timers within 10 ms coalesce
            self._signal.set()  # re-arm: the sleeping loop must recompute its deadline

    def _poke(self) -> None:
        self._woken = True
        self._signal.set()

    async def _idle(self, idle_wait: float) -> bool:
        """Sleep until a notification, the earliest heap timer, or the fallback
        poll deadline. Returns True if there is probably work to claim."""
        loop = asyncio.get_running_loop()
        poll_deadline = loop.time() + idle_wait
        while True:
            next_due = self._timers.next_due()
            deadline = poll_deadline if next_due is None else min(poll_deadline, next_due)
            try:
                await asyncio.wait_for(self._signal.wait(), timeout=max(0.0, deadline - loop.time()))
            except TimeoutError:
                pass
            self._signal.clear()  # no await between wake-up and clear: nothing is lost
            if self._woken:
                return True
            if self._timers.pop_due(loop.time()):
                return True
            if loop.time() >= poll_deadline:
                return False

    async def _start_listener(self) -> None:
        conn = await self.engine.pool.acquire()
        try:
            await conn.add_listener(NOTIFY_CHANNEL, self._on_notify)
        except Exception:
            await self.engine.pool.release(conn)
            raise
        self._listen_conn = conn
        self._poke()  # we may have missed notifications while not listening

    async def _stop_listener(self) -> None:
        conn, self._listen_conn = self._listen_conn, None
        if conn is None:
            return
        try:
            if not conn.is_closed():
                await conn.remove_listener(NOTIFY_CHANNEL, self._on_notify)
            await self.engine.pool.release(conn)
        except Exception:
            log.debug("error releasing listener connection", exc_info=True)

    # ---------------------------------------------------------------- polling

    async def poll_once(self) -> int:
        """Claim as many tasks as there is free capacity for and start them."""
        free = self.concurrency - len(self._inflight)
        if free <= 0:
            return 0
        if self.group is not None and self._ranges is None:
            await self.refresh_membership()
        claimed = await self.engine.claim_tasks(
            self.worker_id, self.queue, free, self.lease_seconds, ranges=self._ranges,
            activities=self.registry.names(),
        )
        for t in claimed:
            self._spawn(t)
        return len(claimed)

    async def drain(self) -> None:
        """Wait for all in-flight tasks to finish."""
        while self._inflight:
            await asyncio.gather(*list(self._inflight), return_exceptions=True)

    async def _maintenance(self, now: float, due: dict[str, float]) -> None:
        if now >= due["reap"]:
            if reaped := await self.engine.reap_expired_leases():
                log.info("reaped %d expired lease(s)", reaped)
            due["reap"] = now + self.reap_interval
        if self.group is not None and now >= due["membership"]:
            await self.refresh_membership()
            due["membership"] = now + self.membership_interval
        listener_down = self._listen_conn is None or self._listen_conn.is_closed()
        if self.listen and listener_down and now >= due["listen"]:
            due["listen"] = now + 5.0
            if self._listen_conn is not None:
                await self._stop_listener()
            await self._start_listener()

    async def run(self, stop: asyncio.Event | None = None) -> None:
        stop = stop or asyncio.Event()
        loop = asyncio.get_running_loop()
        due = {"reap": 0.0, "membership": 0.0, "listen": 0.0}
        idle_wait = self.poll_interval
        log.info("worker %s on queue %r, group %s (activities: %s)",
                 self.worker_id, self.queue, self.group, ", ".join(self.registry.names()))

        async def relay_stop() -> None:
            await stop.wait()
            self._poke()

        relay = asyncio.create_task(relay_stop())
        try:
            while not stop.is_set():
                self._woken = False  # anything arriving from here on triggers another pass
                try:
                    await self._maintenance(loop.time(), due)
                    claimed = await self.poll_once()
                except Exception:
                    log.exception("poll failed; backing off")
                    claimed = 0
                    idle_wait = self.max_poll_interval

                if claimed:
                    idle_wait = self.poll_interval
                    continue
                if len(self._inflight) >= self.concurrency:
                    await asyncio.wait(self._inflight, return_when=asyncio.FIRST_COMPLETED)
                    continue

                woke = await self._idle(idle_wait)
                idle_wait = self.poll_interval if woke else min(idle_wait * 2, self.max_poll_interval)
        finally:
            relay.cancel()
            await self.drain()  # graceful shutdown: finish what we leased
            await self._stop_listener()
            log.info("worker %s stopped", self.worker_id)

    def kill(self) -> None:
        """Simulate a crash: drop every in-flight task without reporting anything."""
        for t in list(self._inflight):
            t.cancel()
