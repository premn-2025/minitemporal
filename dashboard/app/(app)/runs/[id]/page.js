"use client";

import Link from "next/link";
import { useParams } from "next/navigation";
import { useCallback, useEffect, useRef, useState } from "react";

import DagView from "@/components/DagView";
import StatusBadge from "@/components/StatusBadge";
import { clock, duration, json, timeAgo } from "@/lib/format";
import { useAction, usePoll, useSession } from "@/lib/hooks";
import { can, minimumRole } from "@/lib/rbac";
import { session } from "@/lib/session";

const TERMINAL = new Set(["COMPLETED", "CANCELLED"]);

/** Incrementally tails the event log (after_seq), so polling cost stays O(new events). */
function useEventLog(runId, active) {
  const [events, setEvents] = useState([]);
  const lastSeq = useRef(0);
  usePoll(async () => {
    const fresh = await session.api(`/v1/runs/${runId}/events?after_seq=${lastSeq.current}`);
    if (fresh.length) {
      lastSeq.current = fresh[fresh.length - 1].seq;
      setEvents((prev) => [...prev, ...fresh]);
    }
    return fresh.length;
  }, active ? 1500 : 0, [runId, active]);
  return events;
}

export default function RunDetail() {
  const { id } = useParams();
  const { user } = useSession();
  const run = usePoll(() => session.api(`/v1/runs/${id}`), 1500, [id]);
  const live = run.data ? !TERMINAL.has(run.data.status) : true;
  const tasks = usePoll(() => session.api(`/v1/runs/${id}/tasks`), live ? 1500 : 0, [id, live]);
  const events = useEventLog(id, live);
  const [spec, setSpec] = useState(null);

  const r = run.data;
  useEffect(() => {
    if (r && !spec) {
      session.api(`/v1/definitions/${r.workflow_name}/${r.workflow_version}`).then((d) => setSpec(d.spec), () => {});
    }
  }, [r, spec]);

  const refresh = useCallback(() => { run.reload(); tasks.reload(); }, [run, tasks]);
  const cancel = useAction(() => session.api(`/v1/runs/${id}/cancel`, { method: "POST" }), refresh);
  const mayCancel = can(user.role, "runs:write");

  if (run.error) return <div className="banner">{run.error.message}</div>;
  if (!r) return <p className="muted">Loading…</p>;

  return (
    <>
      <p><Link href="/runs">← Runs</Link></p>
      <div className="row">
        <h1 style={{ marginBottom: 0 }}>{r.workflow_name} <span className="muted">v{r.workflow_version}</span></h1>
        <StatusBadge status={r.status} />
        <div className="spacer" />
        {(r.status === "RUNNING" || r.status === "FAILED") && (
          <button
            className="danger"
            disabled={!mayCancel || cancel.pending}
            title={mayCancel ? "Cancel this run" : `Requires ${minimumRole("runs:write")} role`}
            onClick={() => cancel.run()}
          >
            Cancel run
          </button>
        )}
      </div>
      <p className="mono muted">{r.id}</p>
      {cancel.error && <div className="banner">{cancel.error.message}</div>}
      {r.error && <div className="banner">{r.error}</div>}

      <div className="tiles">
        <div className="tile"><div className="label">Started</div><div>{timeAgo(r.created_at)}</div></div>
        <div className="tile"><div className="label">Duration</div><div>{duration(r.created_at, r.completed_at)}</div></div>
        <div className="tile"><div className="label">Events</div><div>{events.length}</div></div>
        <div className="tile"><div className="label">Idempotency key</div><div className="mono truncate">{r.idempotency_key || "—"}</div></div>
      </div>

      {spec && (
        <div className="card">
          <h2>Graph</h2>
          <DagView spec={spec} tasks={tasks.data} />
        </div>
      )}

      <div className="card">
        <h2>Tasks</h2>
        <table>
          <thead><tr><th>Step</th><th>Activity</th><th>Status</th><th>Attempt</th><th>Worker</th><th>Last error</th></tr></thead>
          <tbody>
            {(tasks.data || []).map((t) => (
              <tr key={t.id}>
                <td>{t.step_id}</td>
                <td className="mono">{t.activity}</td>
                <td><StatusBadge status={t.status} /></td>
                <td>{t.attempt}/{t.max_attempts}</td>
                <td className="mono truncate">{t.lease_owner || "—"}</td>
                <td className="truncate error-text" title={t.last_error || ""}>{t.last_error}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>

      <div className="grid2">
        <div className="card"><h2>Input</h2><pre className="json">{json(r.input)}</pre></div>
        <div className="card"><h2>Output</h2><pre className="json">{r.output ? json(r.output) : "—"}</pre></div>
      </div>

      <div className="card">
        <h2>Event history</h2>
        <table>
          <thead><tr><th>#</th><th>Time</th><th>Event</th><th>Step</th><th>Details</th></tr></thead>
          <tbody>
            {events.map((e) => (
              <tr key={e.seq}>
                <td>{e.seq}</td>
                <td>{clock(e.created_at)}</td>
                <td>{e.type}</td>
                <td>{e.step_id || ""}</td>
                <td className="mono truncate" title={json(e.payload)}>
                  {Object.keys(e.payload || {}).length ? JSON.stringify(e.payload) : ""}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </>
  );
}
