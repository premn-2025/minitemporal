// k6 load test for the mini-temporal HTTP API.
//
// Two concurrent scenarios:
//   start_runs  - open-model load: RATE workflow starts per second regardless of
//                 latency (constant-arrival-rate), each a 3-step "bench" workflow
//                 that the workers then execute.
//   dashboard   - VUs polling the endpoints the dashboard uses (stats, run list).
//
//   docker compose --profile load run --rm k6            (see docs/BENCHMARKS.md)
//   RATE=200 DURATION=60s k6 run k6/load.js              (local k6 binary)
import http from "k6/http";
import { check, sleep } from "k6";

const BASE = __ENV.BASE_URL || "http://localhost:8000";
const RATE = Number(__ENV.RATE || 100);
const DURATION = __ENV.DURATION || "60s";
const TENANT = __ENV.TENANT || "loadtest";
const USERNAME = __ENV.USERNAME || "k6";
const PASSWORD = __ENV.PASSWORD || "load-test-password";

export const options = {
  scenarios: {
    start_runs: {
      executor: "constant-arrival-rate",
      rate: RATE,
      timeUnit: "1s",
      duration: DURATION,
      preAllocatedVUs: 50,
      maxVUs: 500,
      exec: "startRun",
    },
    dashboard: {
      executor: "constant-vus",
      vus: Number(__ENV.READERS || 10),
      duration: DURATION,
      exec: "readDashboard",
    },
  },
  thresholds: {
    http_req_failed: ["rate<0.01"],
    "http_req_duration{name:start_run}": ["p(95)<250", "p(99)<500"],
    "http_req_duration{name:stats}": ["p(95)<500"],
    "http_req_duration{name:list_runs}": ["p(95)<300"],
    dropped_iterations: ["count<10"],
  },
  summaryTrendStats: ["avg", "med", "p(90)", "p(95)", "p(99)", "max"],
};

const json = { headers: { "Content-Type": "application/json" } };

export function setup() {
  const res = http.post(`${BASE}/v1/auth/login`, JSON.stringify({ tenant: TENANT, username: USERNAME, password: PASSWORD }), json);
  check(res, { "login ok": (r) => r.status === 200 }) || fail(`login failed: ${res.status} ${res.body}`);
  const auth = { headers: { "Content-Type": "application/json", Authorization: `Bearer ${res.json("access_token")}` } };
  const steps = [0, 1, 2].map((i) => ({ id: `s${i}`, activity: "io", depends_on: i ? [`s${i - 1}`] : [] }));
  const def = http.post(`${BASE}/v1/definitions`, JSON.stringify({ name: "bench", steps }), auth);
  check(def, { "definition registered": (r) => r.status === 201 });
  return { auth };
}

function fail(msg) {
  throw new Error(msg);
}

export function startRun(data) {
  const body = JSON.stringify({ workflow: "bench", input: { io_ms: 10, vu: __VU, iter: __ITER } });
  const res = http.post(`${BASE}/v1/runs`, body, { ...data.auth, tags: { name: "start_run" } });
  check(res, { "run started (201)": (r) => r.status === 201 });
}

export function readDashboard(data) {
  const s = http.get(`${BASE}/v1/stats?minutes=30`, { ...data.auth, tags: { name: "stats" } });
  const l = http.get(`${BASE}/v1/runs?limit=25`, { ...data.auth, tags: { name: "list_runs" } });
  check(s, { "stats 200": (r) => r.status === 200 });
  check(l, { "list 200": (r) => r.status === 200 });
  sleep(2); // the dashboard polls every 2 s
}
