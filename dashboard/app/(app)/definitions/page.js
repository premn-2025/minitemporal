"use client";

import { useState } from "react";

import DagView from "@/components/DagView";
import { json, timeAgo } from "@/lib/format";
import { useAction, usePoll, useSession } from "@/lib/hooks";
import { can } from "@/lib/rbac";
import { session } from "@/lib/session";

const EXAMPLE = {
  name: "hello",
  steps: [
    { id: "greet", activity: "greet" },
    { id: "shout", activity: "shout", depends_on: ["greet"], retry: { max_attempts: 5 } },
  ],
};

function Register({ onDone }) {
  const [text, setText] = useState(json(EXAMPLE));
  const [parseError, setParseError] = useState(null);
  const register = useAction((spec) => session.api("/v1/definitions", { method: "POST", body: spec }), onDone);

  const submit = () => {
    let spec;
    try {
      spec = JSON.parse(text);
    } catch (e) {
      setParseError(e.message);
      return;
    }
    setParseError(null);
    register.run(spec);
  };
  const detail = register.error?.detail;
  return (
    <div className="card">
      <h2>Register a workflow version</h2>
      <textarea value={text} onChange={(e) => setText(e.target.value)} spellCheck={false} />
      {(parseError || register.error) && (
        <div className="banner" style={{ marginTop: 8 }}>
          {parseError ||
            (Array.isArray(detail) ? detail.map((d) => d.msg).join("; ") : register.error.message)}
        </div>
      )}
      <div className="row" style={{ marginTop: 8 }}>
        <button className="primary" disabled={register.pending} onClick={submit}>Register</button>
        <span className="hint">Validated server-side: unknown dependencies and cycles are rejected.</span>
      </div>
    </div>
  );
}

export default function Definitions() {
  const { user } = useSession();
  const defs = usePoll(() => session.api("/v1/definitions"), 10000);
  const [open, setOpen] = useState(null);

  return (
    <>
      <h1>Workflows</h1>
      {defs.error && <div className="banner">{defs.error.message}</div>}
      <div className="card">
        {!defs.data?.length ? (
          <p className="muted">No workflows registered.</p>
        ) : (
          <table>
            <thead><tr><th>Name</th><th>Latest version</th><th>Steps</th><th>Registered</th></tr></thead>
            <tbody>
              {defs.data.map((d) => (
                <tr key={d.name} className="clickable" onClick={() => setOpen(open === d.name ? null : d.name)}>
                  <td>{d.name}</td>
                  <td>v{d.version}</td>
                  <td>{d.spec.steps.length}</td>
                  <td>{timeAgo(d.created_at)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </div>
      {open && defs.data && (
        <div className="card">
          <h2>{open}</h2>
          <DagView spec={defs.data.find((d) => d.name === open).spec} tasks={[]} />
        </div>
      )}
      {can(user.role, "definitions:write") && <Register onDone={defs.reload} />}
    </>
  );
}
