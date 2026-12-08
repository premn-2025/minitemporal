-- Phase 3: consistent-hash routing of tasks to worker groups.

-- hash64(run_id): all steps of a run land on the same arc of the ring, hence the
-- same worker group (affinity). Rows from before this migration hash to 0.
ALTER TABLE tasks ADD COLUMN route_hash bigint NOT NULL DEFAULT 0;
CREATE INDEX tasks_claimable_route ON tasks (queue, route_hash) WHERE status = 'SCHEDULED';

-- Group membership via heartbeats. A group is alive while any of its workers
-- refreshed last_seen within the TTL; dead groups drop off every worker's ring
-- and their arcs are taken over by their clockwise neighbours.
CREATE TABLE worker_groups (
    name        text        PRIMARY KEY,
    last_seen   timestamptz NOT NULL DEFAULT now()
);
