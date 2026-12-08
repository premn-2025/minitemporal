"use client";

import { useState } from "react";

import { timeAgo } from "@/lib/format";
import { useAction, usePoll, useSession } from "@/lib/hooks";
import { can } from "@/lib/rbac";
import { session } from "@/lib/session";

export default function Users() {
  const { user } = useSession();
  const allowed = can(user.role, "users:admin");
  const users = usePoll(() => (allowed ? session.api("/v1/users") : Promise.resolve([])), 0, [allowed]);
  const [form, setForm] = useState({ username: "", password: "", role: "viewer" });
  const create = useAction(
    () => session.api("/v1/users", { method: "POST", body: form }),
    () => {
      setForm({ username: "", password: "", role: "viewer" });
      users.reload();
    },
  );
  const toggle = useAction(
    (u) => session.api(`/v1/users/${u.id}/disabled`, { method: "PUT", body: { disabled: !u.disabled } }),
    () => users.reload(),
  );

  if (!allowed) {
    return <div className="banner">403: user management requires the admin role.</div>;
  }
  const err = create.error || toggle.error;
  const detail = err?.detail;

  return (
    <>
      <h1>Users · {user.tenant}</h1>
      {err && (
        <div className="banner">{Array.isArray(detail) ? detail.map((d) => d.msg).join("; ") : err.message}</div>
      )}
      <div className="card">
        <table>
          <thead><tr><th>Username</th><th>Role</th><th>Status</th><th>Created</th><th /></tr></thead>
          <tbody>
            {(users.data || []).map((u) => (
              <tr key={u.id}>
                <td>{u.username}{u.id === user.id && <span className="muted"> (you)</span>}</td>
                <td>{u.role}</td>
                <td>
                  <span className="badge">
                    <span className={`dot ${u.disabled ? "neutral" : "good"}`} aria-hidden="true" />
                    {u.disabled ? "disabled" : "active"}
                  </span>
                </td>
                <td>{timeAgo(u.created_at)}</td>
                <td>
                  {u.id !== user.id && (
                    <button disabled={toggle.pending} onClick={() => toggle.run(u)}>
                      {u.disabled ? "Enable" : "Disable"}
                    </button>
                  )}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <form
        className="card row"
        onSubmit={(e) => {
          e.preventDefault();
          create.run();
        }}
      >
        <label className="field">Username
          <input required value={form.username} onChange={(e) => setForm({ ...form, username: e.target.value })} />
        </label>
        <label className="field">Password (8+ chars)
          <input required type="password" minLength={8} autoComplete="new-password" value={form.password}
            onChange={(e) => setForm({ ...form, password: e.target.value })} />
        </label>
        <label className="field">Role
          <select value={form.role} onChange={(e) => setForm({ ...form, role: e.target.value })}>
            <option value="viewer">viewer</option>
            <option value="operator">operator</option>
            <option value="admin">admin</option>
          </select>
        </label>
        <button className="primary" style={{ alignSelf: "flex-end" }} disabled={create.pending}>Add user</button>
      </form>
    </>
  );
}
