"use client";

import Link from "next/link";

import RunsTable from "@/components/RunsTable";
import ThroughputChart from "@/components/ThroughputChart";
import { usePoll } from "@/lib/hooks";
import { session } from "@/lib/session";

const TILES = [
  ["RUNNING", "Running", "info"],
  ["COMPLETED", "Completed", "good"],
  ["FAILED", "Failed", "critical"],
  ["CANCELLED", "Cancelled", "neutral"],
];

export default function Overview() {
  const stats = usePoll(() => session.api("/v1/stats?minutes=30"), 2000);
  const recent = usePoll(() => session.api("/v1/runs?limit=10"), 2000);
  const failures = usePoll(() => session.api("/v1/runs?status=FAILED&limit=5"), 4000);
  const s = stats.data;

  return (
    <>
      <div className="row">
        <h1>Overview</h1>
        <div className="spacer" />
        <span className="hint">live · refreshes every 2 s</span>
      </div>
      {stats.error && <div className="banner">{stats.error.message}</div>}

      <div className="tiles">
        {TILES.map(([key, label, tone]) => (
          <div key={key} className="tile">
            <div className="label"><span className={`dot ${tone}`} aria-hidden="true" />{label} runs</div>
            <div className="value">{s ? s.runs[key] : "–"}</div>
          </div>
        ))}
        <div className="tile">
          <div className="label">Queue depth</div>
          <div className="value">{s ? s.tasks.SCHEDULED : "–"}</div>
        </div>
        <div className="tile">
          <div className="label">Tasks executing</div>
          <div className="value">{s ? s.tasks.RUNNING : "–"}</div>
        </div>
        <Link href="/dlq" className="tile" style={{ color: "inherit" }}>
          <div className="label"><span className={`dot ${s?.dlq_open ? "critical" : "neutral"}`} aria-hidden="true" />Dead letters</div>
          <div className="value">{s ? s.dlq_open : "–"}</div>
        </Link>
      </div>

      <div className="card">
        <h2>Runs finished per minute · last 30 min</h2>
        {s && <ThroughputChart points={s.per_minute} />}
      </div>

      <div className="grid2">
        <div className="card">
          <div className="row"><h2>Recent runs</h2><div className="spacer" /><Link href="/runs">All runs →</Link></div>
          <RunsTable runs={recent.data} />
        </div>
        <div className="card">
          <div className="row"><h2>Recent failures</h2><div className="spacer" /><Link href="/runs?status=FAILED">All failures →</Link></div>
          <RunsTable runs={failures.data} showError />
        </div>
      </div>
    </>
  );
}
