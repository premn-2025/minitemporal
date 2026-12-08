"use client";

import { useRouter } from "next/navigation";

import { duration, shortId, timeAgo } from "@/lib/format";

import StatusBadge from "./StatusBadge";

export default function RunsTable({ runs, showError = false }) {
  const router = useRouter();
  if (!runs?.length) return <p className="muted">No runs.</p>;
  return (
    <table>
      <thead>
        <tr>
          <th>Run</th><th>Workflow</th><th>Status</th><th>Started</th><th>Duration</th>
          {showError && <th>Error</th>}
        </tr>
      </thead>
      <tbody>
        {runs.map((r) => (
          <tr key={r.id} className="clickable" onClick={() => router.push(`/runs/${r.id}`)}>
            <td className="mono">{shortId(r.id)}</td>
            <td className="nowrap">{r.workflow_name} <span className="muted">v{r.workflow_version}</span></td>
            <td><StatusBadge status={r.status} /></td>
            <td className="nowrap" title={r.created_at}>{timeAgo(r.created_at)}</td>
            <td className="nowrap">{duration(r.created_at, r.completed_at)}</td>
            {showError && <td className="truncate error-text" title={r.error || ""}>{r.error}</td>}
          </tr>
        ))}
      </tbody>
    </table>
  );
}
