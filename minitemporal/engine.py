"""The durable workflow engine.

All state lives in PostgreSQL. Every public mutating method runs in a single
transaction, so a crash at any point leaves the database either before or after
a state transition, never in between.

Guarantees
----------
* **State transitions happen exactly once.** A task result is accepted only if
  the caller presents the task's current *fencing token* (`lease_token`), which
  is rotated on every claim. A worker that was presumed dead (lease expired and
  task re-claimed) can no longer commit anything.
* **Activities execute at-least-once.** A worker can crash after performing a
  side effect but before reporting it. Activities get a stable
  `idempotency_key` (run_id:step_id) to deduplicate external side effects,
  which makes the end-to-end behaviour effectively-once.
* **No lost work.** A task whose worker disappears is reclaimed once its lease
  expires (failure detection by timeout), and retried with backoff.

Locking discipline (deadlock freedom)
-------------------------------------
* Methods that *wait* for locks always lock the run row first, then task rows.
* `claim_tasks` / `reap_expired_leases` lock both with SKIP LOCKED and never wait.
"""

from __future__ import annotations

import json
import logging
import random
from collections.abc import Callable
from typing import Any
from uuid import UUID, uuid4

import asyncpg

from .backoff import compute_backoff
from .dag import RetryPolicy, WorkflowSpec
from .hashing import hash64
from .models import ClaimedTask, EventType, RunStatus, TaskStatus
from .state_machine import check_run, check_task

log = logging.getLogger("minitemporal.engine")

# LISTEN/NOTIFY channel announcing runnable (or soon-runnable) tasks.
NOTIFY_CHANNEL = "minitemporal_tasks"


class NotFound(Exception):
    pass


class Conflict(Exception):
    pass


def _row(record: asyncpg.Record | None) -> dict[str, Any] | None:
    return dict(record) if record is not None else None


class Engine:
    def __init__(self, pool: asyncpg.Pool, *, rng: Callable[[], float] = random.random) -> None:
        self.pool = pool
        self._rng = rng
        # Definitions are immutable once written, so caching them is always safe.
        self._spec_cache: dict[tuple[str, str, int], WorkflowSpec] = {}

    # ------------------------------------------------------------------ helpers

    async def _append_event(
        self,
        conn: asyncpg.Connection,
        run_id: UUID,
        type_: EventType,
        step_id: str | None = None,
        payload: dict[str, Any] | None = None,
    ) -> int:
        """Append to the run's event log. Caller must hold the run row lock
        (the UPDATE below would take it anyway), which makes `seq` gap-free."""
        seq = await conn.fetchval(
            "UPDATE workflow_runs SET next_seq = next_seq + 1, updated_at = now()"
            " WHERE id = $1 RETURNING next_seq - 1",
            run_id,
        )
        await conn.execute(
            "INSERT INTO workflow_events (run_id, seq, type, step_id, payload)"
            " VALUES ($1, $2, $3, $4, $5)",
            run_id, seq, str(type_), step_id, payload or {},
        )
        return seq

    async def _notify(
        self, conn: asyncpg.Connection, queue: str, route_hash: int, delay: float = 0.0
    ) -> None:
        """Wake idle workers. NOTIFY is transactional: it is delivered only if
        this transaction commits, so workers never wake for a phantom task.
        It is also not durable (lost if a listener is disconnected), which is
        why workers keep a slow polling fallback."""
        payload = json.dumps({"q": queue, "h": route_hash, "d": round(delay, 3)})
        await conn.execute("SELECT pg_notify($1, $2)", NOTIFY_CHANNEL, payload)

    async def _spec(self, conn: asyncpg.Connection, tenant_id: str, name: str, version: int) -> WorkflowSpec:
        key = (tenant_id, name, version)
        spec = self._spec_cache.get(key)
        if spec is None:
            raw = await conn.fetchval(
                "SELECT spec FROM workflow_definitions WHERE tenant_id=$1 AND name=$2 AND version=$3",
                tenant_id, name, version,
            )
            if raw is None:
                raise NotFound(f"workflow {name!r} v{version} not found")
            spec = WorkflowSpec.model_validate(raw)
            self._spec_cache[key] = spec
        return spec

    async def _lock_run(self, conn: asyncpg.Connection, run_id: UUID) -> asyncpg.Record:
        run = await conn.fetchrow("SELECT * FROM workflow_runs WHERE id = $1 FOR UPDATE", run_id)
        if run is None:
            raise NotFound(f"run {run_id} not found")
        return run

    async def _set_run_status(
        self, conn: asyncpg.Connection, run: asyncpg.Record, dst: RunStatus, *,
        output: Any = None, error: str | None = None,
    ) -> None:
        check_run(run["status"], dst)
        terminal = dst in (RunStatus.COMPLETED, RunStatus.CANCELLED, RunStatus.FAILED)
        await conn.execute(
            "UPDATE workflow_runs SET status=$2, output=$3, error=$4, updated_at=now(),"
            " completed_at = CASE WHEN $5 THEN now() ELSE NULL END WHERE id=$1",
            run["id"], str(dst), output, error, terminal,
        )

    async def _advance(self, conn: asyncpg.Connection, run_id: UUID) -> None:
        """Schedule every step whose dependencies are complete; complete the run
        when all steps are done. Idempotent: safe to call any number of times."""
        run = await conn.fetchrow("SELECT * FROM workflow_runs WHERE id=$1", run_id)
        if run["status"] != RunStatus.RUNNING:
            return
        spec = await self._spec(conn, run["tenant_id"], run["workflow_name"], run["workflow_version"])
        rows = await conn.fetch("SELECT step_id, status, output FROM tasks WHERE run_id=$1", run_id)
        existing = {r["step_id"] for r in rows}
        outputs = {r["step_id"]: r["output"] for r in rows if r["status"] == TaskStatus.COMPLETED}

        if len(outputs) == len(spec.steps):
            result = {leaf: outputs[leaf] for leaf in spec.leaves()}
            await self._set_run_status(conn, run, RunStatus.COMPLETED, output=result)
            await self._append_event(conn, run_id, EventType.WORKFLOW_COMPLETED)
            return

        route_hash = hash64(str(run_id))  # all steps of a run share an arc -> worker affinity
        for step in spec.ready_steps(set(outputs), existing):
            payload = {"input": run["input"], "deps": {d: outputs[d] for d in step.depends_on}}
            inserted = await conn.fetchval(
                "INSERT INTO tasks (id, run_id, tenant_id, step_id, activity, queue, status, input,"
                " max_attempts, retry_policy, timeout_seconds, route_hash)"
                " VALUES ($1, $2, $3, $4, $5, $6, 'SCHEDULED', $7, $8, $9, $10, $11)"
                " ON CONFLICT (run_id, step_id) DO NOTHING RETURNING id",
                uuid4(), run_id, run["tenant_id"], step.id, step.activity, step.queue, payload,
                step.retry.max_attempts, step.retry.model_dump(), step.timeout_seconds, route_hash,
            )
            if inserted is not None:
                await self._append_event(
                    conn, run_id, EventType.TASK_SCHEDULED, step.id,
                    {"activity": step.activity, "queue": step.queue},
                )
                await self._notify(conn, step.queue, route_hash)

    async def _handle_failure(
        self,
        conn: asyncpg.Connection,
        run_id: UUID,
        task: asyncpg.Record,
        *,
        error: str,
        error_type: str,
        retryable: bool,
        cause: EventType,
    ) -> None:
        """Retry with backoff, or dead-letter the task and fail the run."""
        policy = RetryPolicy.model_validate(task["retry_policy"])
        attempt = task["attempt"]
        await self._append_event(
            conn, run_id, cause, task["step_id"],
            {"attempt": attempt, "error": error, "error_type": error_type},
        )
        can_retry = (
            retryable
            and error_type not in policy.non_retryable_errors
            and attempt < task["max_attempts"]
        )
        if can_retry:
            check_task(task["status"], TaskStatus.SCHEDULED)
            delay = compute_backoff(
                attempt,
                initial_interval=policy.initial_interval,
                backoff_coefficient=policy.backoff_coefficient,
                max_interval=policy.max_interval,
                jitter=policy.jitter,
                rng=self._rng,
            )
            await conn.execute(
                "UPDATE tasks SET status='SCHEDULED', last_error=$2,"
                " available_at = now() + make_interval(secs => $3),"
                " lease_owner=NULL, lease_token=NULL, lease_expires_at=NULL, updated_at=now()"
                " WHERE id=$1",
                task["id"], error, delay,
            )
            await self._append_event(
                conn, run_id, EventType.TASK_RETRY_SCHEDULED, task["step_id"],
                {"next_attempt": attempt + 1, "delay_seconds": round(delay, 3)},
            )
            await self._notify(conn, task["queue"], task["route_hash"], delay)
            return

        check_task(task["status"], TaskStatus.DEAD)
        await conn.execute(
            "UPDATE tasks SET status='DEAD', last_error=$2,"
            " lease_owner=NULL, lease_token=NULL, lease_expires_at=NULL, updated_at=now()"
            " WHERE id=$1",
            task["id"], error,
        )
        await conn.execute(
            "INSERT INTO dead_letters (task_id, run_id, tenant_id, step_id, activity, error,"
            " error_type, attempts) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
            task["id"], run_id, task["tenant_id"], task["step_id"], task["activity"],
            error, error_type, attempt,
        )
        await self._append_event(
            conn, run_id, EventType.TASK_DEAD_LETTERED, task["step_id"], {"attempts": attempt}
        )
        run = await conn.fetchrow("SELECT * FROM workflow_runs WHERE id=$1", run_id)
        if run["status"] == RunStatus.RUNNING:
            msg = f"step {task['step_id']!r} failed after {attempt} attempt(s): {error}"
            await self._set_run_status(conn, run, RunStatus.FAILED, error=msg)
            await self._append_event(conn, run_id, EventType.WORKFLOW_FAILED, None, {"error": msg})

    # -------------------------------------------------------------- definitions

    async def register_definition(self, tenant_id: str, spec: WorkflowSpec) -> int:
        """Store a new immutable version of a workflow definition."""
        async with self.pool.acquire() as conn, conn.transaction():
            # Serialize version allocation per (tenant, name).
            await conn.execute(
                "SELECT pg_advisory_xact_lock(hashtext($1))", f"def:{tenant_id}:{spec.name}"
            )
            version = await conn.fetchval(
                "SELECT coalesce(max(version), 0) + 1 FROM workflow_definitions"
                " WHERE tenant_id=$1 AND name=$2",
                tenant_id, spec.name,
            )
            await conn.execute(
                "INSERT INTO workflow_definitions (tenant_id, name, version, spec)"
                " VALUES ($1, $2, $3, $4)",
                tenant_id, spec.name, version, spec.model_dump(),
            )
        return version

    async def list_definitions(self, tenant_id: str) -> list[dict[str, Any]]:
        rows = await self.pool.fetch(
            "SELECT DISTINCT ON (name) name, version, spec, created_at FROM workflow_definitions"
            " WHERE tenant_id=$1 ORDER BY name, version DESC",
            tenant_id,
        )
        return [dict(r) for r in rows]

    # -------------------------------------------------------------------- runs

    async def start_workflow(
        self,
        tenant_id: str,
        workflow_name: str,
        input: Any = None,
        *,
        idempotency_key: str | None = None,
        version: int | None = None,
    ) -> tuple[dict[str, Any], bool]:
        """Start a run. Returns (run, created). With an idempotency key, repeated
        calls (client retries, double submits) return the original run."""
        if input is None:
            input = {}  # asyncpg would send Python None as SQL NULL
        async with self.pool.acquire() as conn, conn.transaction():
            if idempotency_key is not None:
                existing = await conn.fetchrow(
                    "SELECT * FROM workflow_runs WHERE tenant_id=$1 AND idempotency_key=$2",
                    tenant_id, idempotency_key,
                )
                if existing is not None:
                    return dict(existing), False

            if version is None:
                version = await conn.fetchval(
                    "SELECT max(version) FROM workflow_definitions WHERE tenant_id=$1 AND name=$2",
                    tenant_id, workflow_name,
                )
                if version is None:
                    raise NotFound(f"workflow {workflow_name!r} not found")
            await self._spec(conn, tenant_id, workflow_name, version)  # validates existence

            run_id = uuid4()
            # ON CONFLICT handles the race of two concurrent starts with the same key:
            # the loser waits for the winner's commit, inserts nothing, and reads its row.
            created = await conn.fetchrow(
                "INSERT INTO workflow_runs (id, tenant_id, workflow_name, workflow_version,"
                " status, input, idempotency_key) VALUES ($1, $2, $3, $4, 'RUNNING', $5, $6)"
                " ON CONFLICT (tenant_id, idempotency_key) DO NOTHING RETURNING id",
                run_id, tenant_id, workflow_name, version, input, idempotency_key,
            )
            if created is None:
                existing = await conn.fetchrow(
                    "SELECT * FROM workflow_runs WHERE tenant_id=$1 AND idempotency_key=$2",
                    tenant_id, idempotency_key,
                )
                return dict(existing), False

            await self._append_event(
                conn, run_id, EventType.WORKFLOW_STARTED, None,
                {"workflow": workflow_name, "version": version},
            )
            await self._advance(conn, run_id)
            run = await conn.fetchrow("SELECT * FROM workflow_runs WHERE id=$1", run_id)
        return dict(run), True

    async def get_run(self, tenant_id: str, run_id: UUID) -> dict[str, Any]:
        run = await self.pool.fetchrow(
            "SELECT * FROM workflow_runs WHERE id=$1 AND tenant_id=$2", run_id, tenant_id
        )
        if run is None:
            raise NotFound(f"run {run_id} not found")
        return dict(run)

    async def list_runs(
        self, tenant_id: str, *, status: str | None = None, limit: int = 50, offset: int = 0
    ) -> list[dict[str, Any]]:
        rows = await self.pool.fetch(
            "SELECT * FROM workflow_runs WHERE tenant_id=$1 AND ($2::text IS NULL OR status=$2)"
            " ORDER BY created_at DESC LIMIT $3 OFFSET $4",
            tenant_id, status, limit, offset,
        )
        return [dict(r) for r in rows]

    async def get_events(self, tenant_id: str, run_id: UUID, *, after_seq: int = 0) -> list[dict[str, Any]]:
        await self.get_run(tenant_id, run_id)  # tenant check
        rows = await self.pool.fetch(
            "SELECT seq, type, step_id, payload, created_at FROM workflow_events"
            " WHERE run_id=$1 AND seq > $2 ORDER BY seq",
            run_id, after_seq,
        )
        return [dict(r) for r in rows]

    async def get_tasks(self, tenant_id: str, run_id: UUID) -> list[dict[str, Any]]:
        await self.get_run(tenant_id, run_id)
        rows = await self.pool.fetch(
            "SELECT id, step_id, activity, queue, status, attempt, max_attempts, output,"
            " last_error, available_at, lease_owner, lease_expires_at, updated_at"
            " FROM tasks WHERE run_id=$1 ORDER BY created_at",
            run_id,
        )
        return [dict(r) for r in rows]

    async def cancel_run(self, tenant_id: str, run_id: UUID) -> dict[str, Any]:
        async with self.pool.acquire() as conn, conn.transaction():
            run = await self._lock_run(conn, run_id)
            if run["tenant_id"] != tenant_id:
                raise NotFound(f"run {run_id} not found")
            if run["status"] in (RunStatus.COMPLETED, RunStatus.CANCELLED):
                raise Conflict(f"run is already {run['status']}")
            # Run lock is held, so lock order run -> tasks is preserved.
            cancelled = await conn.fetch(
                "UPDATE tasks SET status='CANCELLED', lease_owner=NULL, lease_token=NULL,"
                " lease_expires_at=NULL, updated_at=now()"
                " WHERE run_id=$1 AND status IN ('SCHEDULED', 'RUNNING') RETURNING step_id",
                run_id,
            )
            for r in cancelled:
                await self._append_event(conn, run_id, EventType.TASK_CANCELLED, r["step_id"])
            await self._set_run_status(conn, run, RunStatus.CANCELLED, error="cancelled by user")
            await self._append_event(conn, run_id, EventType.WORKFLOW_CANCELLED)
            return dict(await conn.fetchrow("SELECT * FROM workflow_runs WHERE id=$1", run_id))

    # ------------------------------------------------------------ worker API

    async def claim_tasks(
        self,
        worker_id: str,
        queue: str,
        limit: int,
        lease_seconds: float,
        *,
        ranges: list[tuple[int, int]] | None = None,
    ) -> list[ClaimedTask]:
        """Lease up to `limit` runnable tasks. Many workers can call this
        concurrently: SKIP LOCKED makes them partition the work instead of
        blocking on (or double-claiming) the same rows.

        `ranges` restricts the claim to tasks whose route_hash lies in the given
        inclusive ranges (the caller's arcs of the consistent-hash ring). This is
        affinity, not a correctness mechanism: overlapping ranges are harmless
        because the row locks still guarantee a single claimer."""
        if limit <= 0 or ranges == []:
            return []
        los = [lo for lo, _ in ranges] if ranges is not None else None
        his = [hi for _, hi in ranges] if ranges is not None else None
        async with self.pool.acquire() as conn, conn.transaction():
            picked = await conn.fetch(
                "SELECT t.id FROM tasks t JOIN workflow_runs r ON r.id = t.run_id"
                " WHERE t.queue=$1 AND t.status='SCHEDULED' AND t.available_at <= now()"
                "   AND r.status='RUNNING'"
                "   AND ($3::bigint[] IS NULL OR EXISTS ("
                "        SELECT 1 FROM unnest($3::bigint[], $4::bigint[]) AS rg(lo, hi)"
                "        WHERE t.route_hash BETWEEN rg.lo AND rg.hi))"
                " ORDER BY t.available_at LIMIT $2"
                " FOR UPDATE OF t, r SKIP LOCKED",
                queue, limit, los, his,
            )
            if not picked:
                return []
            rows = await conn.fetch(
                "UPDATE tasks SET status='RUNNING', attempt = attempt + 1, lease_owner=$2,"
                " lease_token = gen_random_uuid(),"
                " lease_expires_at = now() + make_interval(secs => $3), updated_at=now()"
                " WHERE id = ANY($1::uuid[]) RETURNING *",
                [r["id"] for r in picked], worker_id, float(lease_seconds),
            )
            claimed = []
            for t in rows:
                await self._append_event(
                    conn, t["run_id"], EventType.TASK_STARTED, t["step_id"],
                    {"attempt": t["attempt"], "worker": worker_id},
                )
                claimed.append(
                    ClaimedTask(
                        id=t["id"], run_id=t["run_id"], tenant_id=t["tenant_id"],
                        step_id=t["step_id"], activity=t["activity"], input=t["input"],
                        attempt=t["attempt"], max_attempts=t["max_attempts"],
                        timeout_seconds=t["timeout_seconds"], lease_token=t["lease_token"],
                        lease_expires_at=t["lease_expires_at"],
                    )
                )
            return claimed

    async def heartbeat(self, task_id: UUID, lease_token: UUID, lease_seconds: float) -> bool:
        """Extend a lease. False means the lease is lost (expired and re-claimed,
        or the run was cancelled) and the worker should abandon the task."""
        extended = await self.pool.fetchval(
            "UPDATE tasks SET lease_expires_at = now() + make_interval(secs => $3)"
            " WHERE id=$1 AND lease_token=$2 AND status='RUNNING' RETURNING id",
            task_id, lease_token, float(lease_seconds),
        )
        return extended is not None

    async def _lock_leased_task(
        self, conn: asyncpg.Connection, task_id: UUID, lease_token: UUID
    ) -> tuple[asyncpg.Record, asyncpg.Record] | None:
        run_id = await conn.fetchval("SELECT run_id FROM tasks WHERE id=$1", task_id)
        if run_id is None:
            return None
        run = await self._lock_run(conn, run_id)  # run first ...
        task = await conn.fetchrow("SELECT * FROM tasks WHERE id=$1 FOR UPDATE", task_id)  # ... then task
        # Fencing check: only the current lease holder may transition the task.
        # Note this is token-based, not clock-based: a slow worker whose lease
        # expired can still finish *if nobody else has claimed the task since*.
        if task["status"] != TaskStatus.RUNNING or task["lease_token"] != lease_token:
            return None
        return run, task

    async def complete_task(self, task_id: UUID, lease_token: UUID, output: Any) -> bool:
        """Record a task result. Returns False if the lease is stale (the result is
        discarded, so the transition still happens exactly once)."""
        async with self.pool.acquire() as conn, conn.transaction():
            locked = await self._lock_leased_task(conn, task_id, lease_token)
            if locked is None:
                log.info("rejected stale completion for task %s", task_id)
                return False
            run, task = locked
            check_task(task["status"], TaskStatus.COMPLETED)
            await conn.execute(
                "UPDATE tasks SET status='COMPLETED', output=$2, lease_owner=NULL,"
                " lease_token=NULL, lease_expires_at=NULL, updated_at=now() WHERE id=$1",
                task_id, output,
            )
            await self._append_event(
                conn, run["id"], EventType.TASK_COMPLETED, task["step_id"],
                {"attempt": task["attempt"]},
            )
            await self._advance(conn, run["id"])
            return True

    async def fail_task(
        self,
        task_id: UUID,
        lease_token: UUID,
        error: str,
        *,
        error_type: str = "Error",
        retryable: bool = True,
    ) -> bool:
        async with self.pool.acquire() as conn, conn.transaction():
            locked = await self._lock_leased_task(conn, task_id, lease_token)
            if locked is None:
                log.info("rejected stale failure report for task %s", task_id)
                return False
            run, task = locked
            await self._handle_failure(
                conn, run["id"], task, error=error, error_type=error_type,
                retryable=retryable, cause=EventType.TASK_FAILED,
            )
            return True

    async def reap_expired_leases(self, limit: int = 100) -> int:
        """Failure detector: treat tasks whose lease expired as failed attempts.
        Any worker may run this; SKIP LOCKED makes concurrent reapers cooperate."""
        async with self.pool.acquire() as conn, conn.transaction():
            expired = await conn.fetch(
                "SELECT t.id, t.run_id FROM tasks t JOIN workflow_runs r ON r.id = t.run_id"
                " WHERE t.status='RUNNING' AND t.lease_expires_at < now()"
                " ORDER BY t.lease_expires_at LIMIT $1"
                " FOR UPDATE OF t, r SKIP LOCKED",
                limit,
            )
            for e in expired:
                task = await conn.fetchrow("SELECT * FROM tasks WHERE id=$1", e["id"])
                await self._handle_failure(
                    conn, e["run_id"], task,
                    error=f"lease expired (worker {task['lease_owner']} presumed dead)",
                    error_type="LeaseExpired", retryable=True,
                    cause=EventType.TASK_LEASE_EXPIRED,
                )
            return len(expired)

    # ------------------------------------------------------------ worker groups

    async def group_heartbeat(self, group: str) -> None:
        await self.pool.execute(
            "INSERT INTO worker_groups (name, last_seen) VALUES ($1, now())"
            " ON CONFLICT (name) DO UPDATE SET last_seen = now()",
            group,
        )

    async def live_groups(self, ttl_seconds: float) -> list[str]:
        """Failure detection by timeout: a group is alive if it heartbeated recently.
        Uses the database clock, so worker clock skew does not matter."""
        rows = await self.pool.fetch(
            "SELECT name FROM worker_groups"
            " WHERE last_seen > now() - make_interval(secs => $1) ORDER BY name",
            float(ttl_seconds),
        )
        return [r["name"] for r in rows]

    # -------------------------------------------------------------- dead letters

    async def list_dead_letters(
        self, tenant_id: str, *, include_resolved: bool = False, limit: int = 100
    ) -> list[dict[str, Any]]:
        rows = await self.pool.fetch(
            "SELECT * FROM dead_letters WHERE tenant_id=$1 AND ($2 OR resolved_at IS NULL)"
            " ORDER BY created_at DESC LIMIT $3",
            tenant_id, include_resolved, limit,
        )
        return [dict(r) for r in rows]

    async def replay_dead_letter(self, tenant_id: str, dead_letter_id: int) -> dict[str, Any]:
        """Re-run a dead-lettered task with a fresh attempt budget. The run is
        resumed once no dead tasks remain in it."""
        async with self.pool.acquire() as conn, conn.transaction():
            dl = await conn.fetchrow(
                "SELECT * FROM dead_letters WHERE id=$1 AND tenant_id=$2", dead_letter_id, tenant_id
            )
            if dl is None:
                raise NotFound(f"dead letter {dead_letter_id} not found")
            if dl["resolved_at"] is not None:
                raise Conflict("dead letter already replayed")
            run = await self._lock_run(conn, dl["run_id"])
            if run["status"] == RunStatus.CANCELLED:
                raise Conflict("run was cancelled")
            task = await conn.fetchrow("SELECT * FROM tasks WHERE id=$1 FOR UPDATE", dl["task_id"])
            check_task(task["status"], TaskStatus.SCHEDULED)
            await conn.execute(
                "UPDATE tasks SET status='SCHEDULED', attempt=0, available_at=now(),"
                " updated_at=now() WHERE id=$1",
                task["id"],
            )
            await conn.execute("UPDATE dead_letters SET resolved_at=now() WHERE id=$1", dl["id"])
            await self._append_event(
                conn, run["id"], EventType.TASK_REPLAYED, task["step_id"],
                {"dead_letter_id": dl["id"]},
            )
            await self._notify(conn, task["queue"], task["route_hash"])
            still_dead = await conn.fetchval(
                "SELECT count(*) FROM tasks WHERE run_id=$1 AND status='DEAD'", run["id"]
            )
            if run["status"] == RunStatus.FAILED and still_dead == 0:
                await self._set_run_status(conn, run, RunStatus.RUNNING)
                await self._append_event(conn, run["id"], EventType.WORKFLOW_RESUMED)
                # Steps that completed while the run was FAILED may have unblocked others.
                await self._advance(conn, run["id"])
            return dict(await conn.fetchrow("SELECT * FROM workflow_runs WHERE id=$1", run["id"]))
