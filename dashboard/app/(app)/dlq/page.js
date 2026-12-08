"use client";

import Link from "next/link";
import { useState } from "react";

import { shortId, timeAgo } from "@/lib/format";
import { useAction, usePoll, useSession } from "@/lib/hooks";
import { can, minimumRole } from "@/lib/rbac";
import { session } from "@/lib/session";

export default function DeadLetters() {
  const { user } = useSession();
  const [showResolved, setShowResolved] = useState(false);
  const dlq = usePoll(
    () => session.api(`/v1/dlq?include_resolved=${showResolved}`),
    3000,
    [showResolved],
  );
  const [replayed, setReplayed] = useState(null);
  const replay = useAction(
    (dl) => session.api(`/v1/dlq/${dl.id}/replay`, { method: "POST" }).then((run) => ({ dl, run })),
    (res) => {
      setReplayed(res);
      dlq.reload();
    },
  );
  const mayReplay = can(user.role, "dlq:write");

  return (
    <>
      <div className="row">
        <h1>Dead letters</h1>
        <div className="spacer" />
        <label className="row hint">
          <input type="checkbox" checked={showResolved} onChange={(e) => setShowResolved(e.target.checked)} />
          show replayed
        </label>
      </div>
      {!mayReplay && (
        <p className="hint">
          You have the <strong>{user.role}</strong> role: replaying requires {minimumRole("dlq:write")} or above.
        </p>
      )}
      {replay.error && <div className="banner">{replay.error.message}</div>}
      {replayed && (
        <div className="card">
          Replayed <strong>{replayed.dl.step_id}</strong>; run{" "}
          <Link href={`/runs/${replayed.run.id}`} className="mono">{shortId(replayed.run.id)}</Link> is now{" "}
          <strong>{replayed.run.status}</strong>.
        </div>
      )}
      {dlq.error && <div className="banner">{dlq.error.message}</div>}
      <div className="card">
        {!dlq.data?.length ? (
          <p className="muted">{dlq.loading ? "Loading…" : "Nothing in the dead-letter queue."}</p>
        ) : (
          <table>
            <thead>
              <tr><th>Run</th><th>Step</th><th>Error</th><th>Attempts</th><th>Dead since</th><th /></tr>
            </thead>
            <tbody>
              {dlq.data.map((dl) => (
                <tr key={dl.id}>
                  <td><Link href={`/runs/${dl.run_id}`} className="mono">{shortId(dl.run_id)}</Link></td>
                  <td>{dl.step_id} <span className="muted mono">{dl.activity}</span></td>
                  <td className="truncate" title={dl.error}>
                    <span className="mono">{dl.error_type}</span> <span className="error-text">{dl.error}</span>
                  </td>
                  <td>{dl.attempts}</td>
                  <td>{timeAgo(dl.created_at)}</td>
                  <td>
                    {dl.resolved_at ? (
                      <span className="muted">replayed {timeAgo(dl.resolved_at)}</span>
                    ) : (
                      <button
                        className="primary"
                        disabled={!mayReplay || replay.pending}
                        title={mayReplay ? "Retry with a fresh attempt budget" : `Requires ${minimumRole("dlq:write")} role`}
                        onClick={() => replay.run(dl)}
                      >
                        Replay
                      </button>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </div>
    </>
  );
}
