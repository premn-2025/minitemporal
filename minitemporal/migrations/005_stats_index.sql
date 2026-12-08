-- Dashboard "runs finished per minute": found via the API p95 panel in Grafana
-- (/v1/stats took ~700 ms with 100k runs: a nested loop over every run).
-- With this index the time-window aggregate is a range scan.
CREATE INDEX workflow_runs_tenant_completed ON workflow_runs (tenant_id, completed_at)
    WHERE completed_at IS NOT NULL;
