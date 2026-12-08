"""Prometheus metrics.

The API exposes them at GET /metrics; workers expose them on --metrics-port.

Accuracy note: engine counters are incremented inside the DB transaction that
performs the transition, so a transaction that later rolls back (only on DB
errors) can over-count by one. The event log is the exact record; metrics are
for rates, latencies and alerting.

Label cardinality is bounded: workflow and activity names come from registered
definitions, routes are path *templates*, never raw URLs or IDs.
"""

from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram

LATENCY_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300)

# --------------------------------------------------------------- workflows
WORKFLOWS_STARTED = Counter(
    "mt_workflows_started_total", "Workflow runs created", ["workflow"]
)
WORKFLOWS_FINISHED = Counter(
    "mt_workflows_finished_total", "Workflow runs reaching a final state", ["workflow", "status"]
)
WORKFLOW_DURATION = Histogram(
    "mt_workflow_duration_seconds", "Run creation to completion", ["workflow"], buckets=LATENCY_BUCKETS
)

# ------------------------------------------------------------------- tasks
TASKS_CLAIMED = Counter("mt_tasks_claimed_total", "Task attempts leased to workers", ["queue"])
SCHEDULE_TO_START = Histogram(
    "mt_task_schedule_to_start_seconds",
    "Time a runnable task waited in the queue before a worker claimed it",
    ["queue"], buckets=LATENCY_BUCKETS,
)
TASK_RETRIES = Counter("mt_task_retries_total", "Retries scheduled after a failed attempt", ["activity"])
DEAD_LETTERS = Counter("mt_dead_letters_total", "Tasks moved to the dead-letter queue", ["activity"])
LEASES_EXPIRED = Counter("mt_lease_expirations_total", "Leases reclaimed from presumed-dead workers")
STALE_REPORTS = Counter(
    "mt_stale_reports_rejected_total", "Completions/failures rejected by the fencing token"
)
CLAIM_QUERY = Histogram(
    "mt_claim_query_seconds", "Duration of the claim transaction", buckets=LATENCY_BUCKETS
)

# ------------------------------------------------------------------ worker
ACTIVITY_ATTEMPTS = Counter(
    "mt_activity_attempts_total", "Activity executions by outcome", ["activity", "outcome"]
)
ACTIVITY_DURATION = Histogram(
    "mt_activity_duration_seconds", "Activity execution time", ["activity"], buckets=LATENCY_BUCKETS
)
WORKER_INFLIGHT = Gauge("mt_worker_inflight_tasks", "Tasks currently executing in this worker")

# --------------------------------------------------------------------- API
HTTP_REQUESTS = Counter(
    "mt_http_requests_total", "HTTP requests", ["method", "route", "status"]
)
HTTP_LATENCY = Histogram(
    "mt_http_request_duration_seconds", "HTTP request latency", ["method", "route"],
    buckets=LATENCY_BUCKETS,
)
RATE_LIMITED = Counter("mt_rate_limited_total", "Requests rejected by a token bucket", ["kind"])

# Sampled from the database by the API every few seconds (all tenants).
QUEUE_DEPTH = Gauge("mt_queue_depth", "Tasks by queue and status", ["queue", "status"])
DLQ_OPEN = Gauge("mt_dead_letters_open", "Unresolved dead letters")
RUNS_ACTIVE = Gauge("mt_runs_active", "Workflow runs in RUNNING state")
