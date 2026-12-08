"use client";

import { useRouter, useSearchParams } from "next/navigation";
import { Suspense } from "react";

import RunsTable from "@/components/RunsTable";
import { usePoll } from "@/lib/hooks";
import { session } from "@/lib/session";

const STATUSES = ["", "RUNNING", "COMPLETED", "FAILED", "CANCELLED"];
const PAGE = 25;

function Runs() {
  const router = useRouter();
  const params = useSearchParams();
  const status = params.get("status") || "";
  const offset = Number(params.get("offset") || 0);

  const qs = new URLSearchParams({ limit: String(PAGE), offset: String(offset) });
  if (status) qs.set("status", status);
  const { data, error } = usePoll(() => session.api(`/v1/runs?${qs}`), 3000, [status, offset]);

  const go = (next) => {
    const q = new URLSearchParams({ ...(status && { status }), ...next });
    if (!q.get("status")) q.delete("status");
    if (q.get("offset") === "0") q.delete("offset");
    router.push(`/runs${q.toString() ? `?${q}` : ""}`);
  };

  return (
    <>
      <h1>Runs</h1>
      <div className="tabs">
        {STATUSES.map((s) => (
          <button key={s || "all"} className={s === status ? "active" : ""} onClick={() => go({ status: s, offset: "0" })}>
            {s || "All"}
          </button>
        ))}
      </div>
      {error && <div className="banner">{error.message}</div>}
      <div className="card">
        <RunsTable runs={data} showError={status === "FAILED"} />
        <div className="row" style={{ marginTop: 12 }}>
          <button disabled={offset === 0} onClick={() => go({ offset: String(Math.max(0, offset - PAGE)) })}>← Newer</button>
          <span className="muted">{offset + 1}–{offset + (data?.length || 0)}</span>
          <button disabled={(data?.length || 0) < PAGE} onClick={() => go({ offset: String(offset + PAGE) })}>Older →</button>
        </div>
      </div>
    </>
  );
}

export default function RunsPage() {
  return (
    <Suspense>
      <Runs />
    </Suspense>
  );
}
