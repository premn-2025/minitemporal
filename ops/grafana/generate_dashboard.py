"""Generates ops/grafana/dashboards/minitemporal.json (run after editing panels).

    python ops/grafana/generate_dashboard.py
"""

from __future__ import annotations

import json
from pathlib import Path

DS = {"type": "prometheus", "uid": "prometheus"}
OUT = Path(__file__).parent / "dashboards" / "minitemporal.json"


def quantiles(metric: str, by: str = "", window: str = "1m") -> list[tuple[str, str]]:
    group = "le" + (f", {by}" if by else "")
    return [
        (f"histogram_quantile({q}, sum by ({group}) (rate({metric}_bucket[{window}])))",
         f"p{round(q * 100)}" + (f" {{{{{by}}}}}" if by else ""))
        for q in (0.5, 0.95, 0.99)
    ]


class Builder:
    def __init__(self) -> None:
        self.panels: list[dict] = []

    def add(self, title: str, exprs: list[tuple[str, str]], *, x: int, y: int, w: int = 12, h: int = 8,
            unit: str = "short", kind: str = "timeseries", description: str = "") -> None:
        panel = {
            "id": len(self.panels) + 1,
            "type": kind,
            "title": title,
            "description": description,
            "datasource": DS,
            "gridPos": {"x": x, "y": y, "w": w, "h": h},
            "targets": [
                {"refId": chr(65 + i), "datasource": DS, "expr": expr, "legendFormat": legend}
                for i, (expr, legend) in enumerate(exprs)
            ],
            "fieldConfig": {"defaults": {"unit": unit}, "overrides": []},
            "options": {},
        }
        if kind == "timeseries":
            panel["fieldConfig"]["defaults"]["custom"] = {
                "lineWidth": 2, "fillOpacity": 8, "showPoints": "never",
            }
            panel["options"] = {
                "legend": {"displayMode": "list", "placement": "bottom"},
                "tooltip": {"mode": "multi"},
            }
        else:  # stat: neutral color, no alarming default thresholds
            panel["fieldConfig"]["defaults"]["color"] = {"mode": "fixed", "fixedColor": "text"}
            panel["fieldConfig"]["defaults"]["thresholds"] = {
                "mode": "absolute", "steps": [{"color": "text", "value": None}],
            }
            panel["options"] = {
                "reduceOptions": {"calcs": ["lastNotNull"]},
                "colorMode": "none",
                "graphMode": "area",
            }
        self.panels.append(panel)


b = Builder()
# Headline stats
b.add("Workflows completed / s",
      [('sum(rate(mt_workflows_finished_total{status="COMPLETED"}[1m]))', "")],
      x=0, y=0, w=6, h=4, unit="ops", kind="stat")
b.add("Active runs", [("sum(mt_runs_active)", "")], x=6, y=0, w=4, h=4, kind="stat")
b.add("Queue depth (scheduled)", [('sum(mt_queue_depth{status="SCHEDULED"})', "")],
      x=10, y=0, w=5, h=4, kind="stat")
b.add("Open dead letters", [("sum(mt_dead_letters_open)", "")], x=15, y=0, w=4, h=4, kind="stat")
b.add("Lease expirations (15m)", [("sum(increase(mt_lease_expirations_total[15m]))", "")],
      x=19, y=0, w=5, h=4, kind="stat",
      description="Tasks reclaimed from workers presumed dead (missed heartbeats).")
# Workflows
b.add("Workflow throughput by outcome",
      [("sum by (status) (rate(mt_workflows_finished_total[1m]))", "{{status}}")],
      x=0, y=4, unit="ops")
b.add("Workflow latency (start → finish)", quantiles("mt_workflow_duration_seconds"),
      x=12, y=4, unit="s")
# Tasks
b.add("Schedule-to-start latency", quantiles("mt_task_schedule_to_start_seconds"), x=0, y=12,
      unit="s", description="How long a runnable task waits before a worker claims it.")
b.add("Activity attempts by outcome",
      [("sum by (outcome) (rate(mt_activity_attempts_total[1m]))", "{{outcome}}")],
      x=12, y=12, unit="ops")
# API
b.add("API requests / s by route",
      [("sum by (route) (rate(mt_http_requests_total[1m]))", "{{route}}")],
      x=0, y=20, unit="reqps")
b.add("API p95 latency by route",
      [("histogram_quantile(0.95, sum by (le, route) (rate(mt_http_request_duration_seconds_bucket[1m])))",
        "{{route}}")],
      x=12, y=20, unit="s")
# Internals
b.add("Queue depth by status", [("sum by (status) (mt_queue_depth)", "{{status}}")], x=0, y=28, w=8)
b.add("Claim transaction latency", quantiles("mt_claim_query_seconds"), x=8, y=28, w=8, unit="s")
b.add("Retries, DLQ, fencing, 429s", [
    ("sum(rate(mt_task_retries_total[1m]))", "retries"),
    ("sum(rate(mt_dead_letters_total[1m]))", "dead-lettered"),
    ("sum(rate(mt_stale_reports_rejected_total[1m]))", "stale reports rejected"),
    ("sum by (kind) (rate(mt_rate_limited_total[1m]))", "429 {{kind}}"),
], x=16, y=28, w=8, unit="ops")

dashboard = {
    "uid": "minitemporal",
    "title": "mini-temporal",
    "tags": ["minitemporal"],
    "timezone": "browser",
    "schemaVersion": 39,
    "version": 1,
    "refresh": "5s",
    "time": {"from": "now-15m", "to": "now"},
    "panels": b.panels,
}

if __name__ == "__main__":
    OUT.write_text(json.dumps(dashboard, indent=2) + "\n")
    print(f"wrote {len(b.panels)} panels to {OUT}")
