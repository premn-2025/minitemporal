"use client";

import { useState } from "react";

// Stacked bars per minute: completed (series-1) + failed (series-2).
// One y-axis, recessive grid, 2px surface gap between stacked segments,
// 4px rounded top, hover tooltip per bar, legend + a table view.

const W = 720;
const H = 200;
const PAD = { top: 10, right: 8, bottom: 24, left: 34 };

function niceMax(v) {
  if (v <= 4) return 4;
  const p = 10 ** Math.floor(Math.log10(v));
  return Math.ceil(v / p / (v / p > 5 ? 2 : 1)) * p * (v / p > 5 ? 2 : 1);
}

function topRoundedRect(x, y, w, h, r) {
  if (h <= 0) return "";
  r = Math.min(r, w / 2, h);
  return `M${x},${y + h} V${y + r} Q${x},${y} ${x + r},${y} H${x + w - r} Q${x + w},${y} ${x + w},${y + r} V${y + h} Z`;
}

export default function ThroughputChart({ points }) {
  const [hover, setHover] = useState(null);
  const [showTable, setShowTable] = useState(false);
  if (!points?.length) return null;

  const max = niceMax(Math.max(1, ...points.map((p) => p.completed + p.failed)));
  const iw = W - PAD.left - PAD.right;
  const ih = H - PAD.top - PAD.bottom;
  const slot = iw / points.length;
  const bw = Math.max(2, slot * 0.7);
  const y = (v) => PAD.top + ih - (v / max) * ih;
  const ticks = [0, max / 2, max];
  const label = (iso) => new Date(iso).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", hour12: false });
  const total = points.reduce((a, p) => a + p.completed, 0);
  const failed = points.reduce((a, p) => a + p.failed, 0);

  return (
    <div className="chart">
      <div className="row">
        <div className="legend" role="list">
          <span role="listitem"><span className="swatch" style={{ background: "var(--series-1)" }} />Completed ({total})</span>
          <span role="listitem"><span className="swatch" style={{ background: "var(--series-2)" }} />Failed ({failed})</span>
        </div>
        <div className="spacer" />
        <button className="hint" onClick={() => setShowTable((s) => !s)}>{showTable ? "Chart" : "Table"}</button>
      </div>

      {showTable ? (
        <table>
          <thead><tr><th>Minute</th><th>Completed</th><th>Failed</th></tr></thead>
          <tbody>
            {points.map((p) => (
              <tr key={p.minute}><td>{label(p.minute)}</td><td>{p.completed}</td><td>{p.failed}</td></tr>
            ))}
          </tbody>
        </table>
      ) : (
        <>
          <svg viewBox={`0 0 ${W} ${H}`} role="img" aria-label={`Runs finished per minute: ${total} completed, ${failed} failed`}>
            <g className="axis">
              {ticks.map((t) => (
                <g key={t}>
                  <line className="gridline" x1={PAD.left} x2={W - PAD.right} y1={y(t)} y2={y(t)} />
                  <text x={PAD.left - 6} y={y(t) + 4} textAnchor="end">{t}</text>
                </g>
              ))}
              {points.map((p, i) =>
                i % Math.ceil(points.length / 6) === 0 ? (
                  <text key={p.minute} x={PAD.left + i * slot + slot / 2} y={H - 6} textAnchor="middle">{label(p.minute)}</text>
                ) : null,
              )}
            </g>
            {points.map((p, i) => {
              const x = PAD.left + i * slot + (slot - bw) / 2;
              const yc = y(p.completed);
              const hc = PAD.top + ih - yc;
              const hf = (p.failed / max) * ih;
              const gap = p.completed && p.failed ? 2 : 0;
              return (
                <g key={p.minute}>
                  {/* completed sits on the baseline; failed stacks on top (rounded end goes on the top segment) */}
                  <path d={p.failed ? `M${x},${yc + hc} V${yc} H${x + bw} V${yc + hc} Z` : topRoundedRect(x, yc, bw, hc, 4)} fill="var(--series-1)" />
                  {p.failed > 0 && <path d={topRoundedRect(x, yc - gap - hf, bw, hf, 4)} fill="var(--series-2)" />}
                  {/* hit target: full column, larger than the mark */}
                  <rect
                    x={PAD.left + i * slot} y={PAD.top} width={slot} height={ih} fill="transparent"
                    onMouseEnter={() => setHover({ i, x: ((PAD.left + i * slot + slot / 2) / W) * 100, y: ((y(p.completed + p.failed) - 6) / H) * 100 })}
                    onMouseLeave={() => setHover(null)}
                  />
                </g>
              );
            })}
          </svg>
          {hover && (
            <div className="tooltip" style={{ left: `${hover.x}%`, top: `${hover.y}%` }}>
              <strong>{label(points[hover.i].minute)}</strong>
              <div><span className="swatch" style={{ background: "var(--series-1)" }} />Completed {points[hover.i].completed}</div>
              <div><span className="swatch" style={{ background: "var(--series-2)" }} />Failed {points[hover.i].failed}</div>
            </div>
          )}
        </>
      )}
    </div>
  );
}
