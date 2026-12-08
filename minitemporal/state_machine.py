"""Explicit state machines for runs and tasks.

Every status change in the engine goes through `check_run` / `check_task`, so an
illegal transition (e.g. COMPLETED -> RUNNING) is a loud bug, never silent corruption.
"""

from __future__ import annotations

from .models import RunStatus, TaskStatus


class IllegalTransition(Exception):
    pass


RUN_TRANSITIONS: dict[RunStatus, frozenset[RunStatus]] = {
    RunStatus.RUNNING: frozenset({RunStatus.COMPLETED, RunStatus.FAILED, RunStatus.CANCELLED}),
    # A failed run can be resumed by replaying its dead-lettered task, or abandoned.
    RunStatus.FAILED: frozenset({RunStatus.RUNNING, RunStatus.CANCELLED}),
    RunStatus.COMPLETED: frozenset(),
    RunStatus.CANCELLED: frozenset(),
}

TASK_TRANSITIONS: dict[TaskStatus, frozenset[TaskStatus]] = {
    TaskStatus.SCHEDULED: frozenset({TaskStatus.RUNNING, TaskStatus.CANCELLED}),
    TaskStatus.RUNNING: frozenset(
        {
            TaskStatus.COMPLETED,
            TaskStatus.SCHEDULED,  # retry after failure or lease expiry
            TaskStatus.DEAD,
            TaskStatus.CANCELLED,
        }
    ),
    TaskStatus.DEAD: frozenset({TaskStatus.SCHEDULED}),  # manual DLQ replay
    TaskStatus.COMPLETED: frozenset(),
    TaskStatus.CANCELLED: frozenset(),
}

TERMINAL_RUN_STATUSES = frozenset({RunStatus.COMPLETED, RunStatus.CANCELLED})


def check_run(src: str, dst: str) -> None:
    if RunStatus(dst) not in RUN_TRANSITIONS[RunStatus(src)]:
        raise IllegalTransition(f"run: {src} -> {dst}")


def check_task(src: str, dst: str) -> None:
    if TaskStatus(dst) not in TASK_TRANSITIONS[TaskStatus(src)]:
        raise IllegalTransition(f"task: {src} -> {dst}")
