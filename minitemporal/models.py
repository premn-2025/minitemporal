"""Core enums and value objects."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any
from uuid import UUID


class RunStatus(StrEnum):
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


class TaskStatus(StrEnum):
    SCHEDULED = "SCHEDULED"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    DEAD = "DEAD"
    CANCELLED = "CANCELLED"


class EventType(StrEnum):
    WORKFLOW_STARTED = "WorkflowStarted"
    WORKFLOW_COMPLETED = "WorkflowCompleted"
    WORKFLOW_FAILED = "WorkflowFailed"
    WORKFLOW_CANCELLED = "WorkflowCancelled"
    WORKFLOW_RESUMED = "WorkflowResumed"
    TASK_SCHEDULED = "TaskScheduled"
    TASK_STARTED = "TaskStarted"
    TASK_COMPLETED = "TaskCompleted"
    TASK_FAILED = "TaskFailed"
    TASK_LEASE_EXPIRED = "TaskLeaseExpired"
    TASK_RETRY_SCHEDULED = "TaskRetryScheduled"
    TASK_DEAD_LETTERED = "TaskDeadLettered"
    TASK_CANCELLED = "TaskCancelled"
    TASK_REPLAYED = "TaskReplayed"


@dataclass(frozen=True, slots=True)
class ClaimedTask:
    """A task leased to a worker. `lease_token` is the fencing token that
    must accompany heartbeat/complete/fail calls."""

    id: UUID
    run_id: UUID
    tenant_id: str
    step_id: str
    activity: str
    input: Any
    attempt: int
    max_attempts: int
    timeout_seconds: float
    lease_token: UUID
    lease_expires_at: datetime

    @property
    def idempotency_key(self) -> str:
        """Stable across retries: activities should use it to dedupe side effects."""
        return f"{self.run_id}:{self.step_id}"
