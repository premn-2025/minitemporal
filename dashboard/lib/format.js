export function shortId(id) {
  return String(id).slice(0, 8);
}

export function timeAgo(iso, now = Date.now()) {
  if (!iso) return "—";
  const s = Math.max(0, Math.round((now - new Date(iso).getTime()) / 1000));
  if (s < 60) return `${s}s ago`;
  if (s < 3600) return `${Math.floor(s / 60)}m ago`;
  if (s < 86400) return `${Math.floor(s / 3600)}h ago`;
  return `${Math.floor(s / 86400)}d ago`;
}

export function duration(startIso, endIso) {
  if (!startIso) return "—";
  const ms = (endIso ? new Date(endIso) : new Date()) - new Date(startIso);
  if (ms < 1000) return `${ms} ms`;
  if (ms < 60_000) return `${(ms / 1000).toFixed(1)} s`;
  return `${Math.floor(ms / 60_000)}m ${Math.round((ms % 60_000) / 1000)}s`;
}

export function clock(iso) {
  return iso ? new Date(iso).toLocaleTimeString([], { hour12: false }) : "—";
}

export function json(value) {
  return JSON.stringify(value, null, 2);
}

/** Longest-path layering of a DAG spec: [[stepId,...], ...] by column. */
export function layers(steps) {
  const byId = Object.fromEntries(steps.map((s) => [s.id, s]));
  const depth = {};
  const visit = (id) => {
    if (depth[id] !== undefined) return depth[id];
    const deps = byId[id].depends_on || [];
    depth[id] = deps.length ? 1 + Math.max(...deps.map(visit)) : 0;
    return depth[id];
  };
  steps.forEach((s) => visit(s.id));
  const cols = [];
  steps.forEach((s) => (cols[depth[s.id]] ||= []).push(s.id));
  return cols;
}
