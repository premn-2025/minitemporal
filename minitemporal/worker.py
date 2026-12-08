"""Workers: poll for tasks, run activities, heartbeat leases, report results."""

from __future__ import annotations

import asyncio
import logging
import os
import socket
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from .engine import Engine
from .models import ClaimedTask

log = logging.getLogger("minitemporal.worker")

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
    ) -> None:
        self.engine = engine
        self.registry = registry
        self.queue = queue
        self.worker_id = worker_id or f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:6]}"
        self.concurrency = concurrency
        self.lease_seconds = lease_seconds
        self.poll_interval = poll_interval
        self.max_poll_interval = max_poll_interval
        self.reap_interval = reap_interval
        self._inflight: set[asyncio.Task] = set()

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

    async def execute(self, task: ClaimedTask) -> None:
        fn = self.registry.get(task.activity)
        if fn is None:
            # Retryable: a worker that does have this activity may pick it up.
            await self.engine.fail_task(
                task.id, task.lease_token, f"no activity named {task.activity!r} on this worker",
                error_type="UnknownActivity",
            )
            return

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
                return
            try:
                result = activity.result()
            except TimeoutError:
                await self.engine.fail_task(
                    task.id, task.lease_token,
                    f"activity timed out after {task.timeout_seconds}s", error_type="ActivityTimeout",
                )
            except NonRetryableError as e:
                await self.engine.fail_task(
                    task.id, task.lease_token, str(e) or repr(e),
                    error_type=type(e).__name__, retryable=False,
                )
            except Exception as e:  # noqa: BLE001 - any activity error is a task failure
                await self.engine.fail_task(
                    task.id, task.lease_token, str(e) or repr(e), error_type=type(e).__name__
                )
            else:
                try:
                    await self.engine.complete_task(task.id, task.lease_token, result)
                except (TypeError, ValueError) as e:  # result not JSON-serializable
                    await self.engine.fail_task(
                        task.id, task.lease_token, f"unserializable result: {e}",
                        error_type="SerializationError", retryable=False,
                    )
        finally:
            heartbeat.cancel()
            lost_waiter.cancel()
            if not activity.done():
                activity.cancel()

    # --------------------------------------------------------------- main loop

    def _spawn(self, task: ClaimedTask) -> None:
        t = asyncio.create_task(self._safe_execute(task))
        self._inflight.add(t)
        t.add_done_callback(self._inflight.discard)

    async def _safe_execute(self, task: ClaimedTask) -> None:
        try:
            await self.execute(task)
        except Exception:
            # e.g. DB down while reporting: the lease will expire and the task retried.
            log.exception("error while executing %s/%s", task.run_id, task.step_id)

    async def poll_once(self) -> int:
        """Claim as many tasks as there is free capacity for and start them."""
        free = self.concurrency - len(self._inflight)
        if free <= 0:
            return 0
        claimed = await self.engine.claim_tasks(self.worker_id, self.queue, free, self.lease_seconds)
        for t in claimed:
            self._spawn(t)
        return len(claimed)

    async def drain(self) -> None:
        """Wait for all in-flight tasks to finish."""
        while self._inflight:
            await asyncio.gather(*list(self._inflight), return_exceptions=True)

    async def run(self, stop: asyncio.Event | None = None) -> None:
        stop = stop or asyncio.Event()
        loop = asyncio.get_running_loop()
        next_reap = 0.0
        idle_wait = self.poll_interval
        log.info("worker %s polling queue %r (activities: %s)",
                 self.worker_id, self.queue, ", ".join(self.registry.names()))
        try:
            while not stop.is_set():
                try:
                    if loop.time() >= next_reap:
                        if reaped := await self.engine.reap_expired_leases():
                            log.info("reaped %d expired lease(s)", reaped)
                        next_reap = loop.time() + self.reap_interval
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
                try:
                    await asyncio.wait_for(stop.wait(), timeout=idle_wait)
                except TimeoutError:
                    pass
                idle_wait = min(idle_wait * 2, self.max_poll_interval)
        finally:
            await self.drain()  # graceful shutdown: finish what we leased
            log.info("worker %s stopped", self.worker_id)

    def kill(self) -> None:
        """Simulate a crash: drop every in-flight task without reporting anything."""
        for t in list(self._inflight):
            t.cancel()
