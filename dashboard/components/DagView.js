import { layers } from "@/lib/format";

import { STATUS_COLOR, toneOf } from "./StatusBadge";

const NW = 150;
const NH = 46;
const GX = 60;
const GY = 18;

/** Renders the workflow DAG with each step colored (and labeled) by its task status. */
export default function DagView({ spec, tasks }) {
  const cols = layers(spec.steps);
  const status = Object.fromEntries((tasks || []).map((t) => [t.step_id, t]));
  const tallest = Math.max(...cols.map((c) => c.length));
  const width = cols.length * NW + (cols.length - 1) * GX + 4;
  const height = tallest * NH + (tallest - 1) * GY + 4;
  const pos = {};
  cols.forEach((col, ci) => {
    const offset = ((tallest - col.length) * (NH + GY)) / 2;
    col.forEach((id, ri) => {
      pos[id] = { x: 2 + ci * (NW + GX), y: 2 + offset + ri * (NH + GY) };
    });
  });

  return (
    <div className="dag">
      <svg viewBox={`0 0 ${width} ${height}`} width={width} role="img" aria-label="Workflow graph">
        {spec.steps.flatMap((s) =>
          (s.depends_on || []).map((d) => {
            const a = pos[d];
            const b = pos[s.id];
            const x1 = a.x + NW;
            const y1 = a.y + NH / 2;
            const x2 = b.x;
            const y2 = b.y + NH / 2;
            const mx = (x1 + x2) / 2;
            return <path key={`${d}-${s.id}`} className="edge" d={`M${x1},${y1} C${mx},${y1} ${mx},${y2} ${x2},${y2}`} />;
          }),
        )}
        {spec.steps.map((s) => {
          const t = status[s.id];
          const st = t?.status || "PENDING";
          const color = STATUS_COLOR[toneOf(t?.status)] || "var(--neutral)";
          const { x, y } = pos[s.id];
          return (
            <g key={s.id} className="node" transform={`translate(${x},${y})`}>
              <title>{`${s.id} (${s.activity}): ${st}${t?.last_error ? ` — ${t.last_error}` : ""}`}</title>
              <rect width={NW} height={NH} rx="6" style={t ? { stroke: color } : { strokeDasharray: "4 3" }} />
              <rect className="bar" width="4" height={NH - 12} x="6" y="6" rx="2" style={{ fill: t ? color : "var(--border)", stroke: "none" }} />
              <text x="18" y="19">{s.id}</text>
              <text className="sub" x="18" y="35">
                {st}
                {t && t.attempt > 1 ? ` · attempt ${t.attempt}` : ""}
              </text>
            </g>
          );
        })}
      </svg>
    </div>
  );
}
