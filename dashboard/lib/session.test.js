import assert from "node:assert/strict";
import { test } from "node:test";

import { can, minimumRole } from "./rbac.js";
import { ApiError, createSession, decodeJwt } from "./session.js";

function jwt(claims) {
  const b64 = (o) => Buffer.from(JSON.stringify(o)).toString("base64url");
  return `${b64({ alg: "HS256" })}.${b64(claims)}.sig`;
}

const TOKEN = jwt({ sub: "u1", tenant: "acme", role: "operator", name: "alice" });
const TOKEN2 = jwt({ sub: "u1", tenant: "acme", role: "operator", name: "alice", v: 2 });

const json = (status, body) => ({ status, ok: status < 400, json: async () => body });

/** Fake API: records calls, answers via a route table. */
function fakeFetch(routes) {
  const calls = [];
  const fetch = async (url, init) => {
    calls.push({ url, ...init });
    const handler = routes[url];
    if (!handler) return json(404, { detail: "no route" });
    await new Promise((r) => setTimeout(r, 5)); // make concurrency observable
    return handler(init, calls);
  };
  return { fetch, calls };
}

test("decodeJwt reads base64url claims", () => {
  assert.equal(decodeJwt(TOKEN).tenant, "acme");
});

test("login uses cookie mode and never sees a refresh token", async () => {
  const { fetch, calls } = fakeFetch({
    "/api/v1/auth/login": () => json(200, { access_token: TOKEN, expires_in: 900 }),
  });
  const s = createSession({ fetch });
  const user = await s.login("acme", "alice", "pw");
  assert.deepEqual(user, { id: "u1", tenant: "acme", role: "operator", username: "alice" });
  assert.equal(JSON.parse(calls[0].body).use_cookie, true);
  assert.equal(calls[0].credentials, "same-origin");
});

test("concurrent requests share a single refresh (single-flight)", async () => {
  const { fetch, calls } = fakeFetch({
    "/api/v1/auth/refresh": () => json(200, { access_token: TOKEN, expires_in: 900 }),
    "/api/v1/runs": () => json(200, []),
  });
  const s = createSession({ fetch });
  await Promise.all([s.api("/v1/runs"), s.api("/v1/runs"), s.api("/v1/runs"), s.refresh()]);
  assert.equal(calls.filter((c) => c.url.endsWith("/refresh")).length, 1);
  const refreshCall = calls.find((c) => c.url.endsWith("/refresh"));
  assert.equal(refreshCall.headers["X-MT-CSRF"], "1");
});

test("a 401 triggers one refresh and a retry with the new token", async () => {
  let runsCalls = 0;
  const { fetch, calls } = fakeFetch({
    "/api/v1/auth/login": () => json(200, { access_token: TOKEN, expires_in: 900 }),
    "/api/v1/auth/refresh": () => json(200, { access_token: TOKEN2, expires_in: 900 }),
    "/api/v1/runs": () => (++runsCalls === 1 ? json(401, { detail: "expired" }) : json(200, ["ok"])),
  });
  const s = createSession({ fetch });
  await s.login("acme", "alice", "pw");
  assert.deepEqual(await s.api("/v1/runs"), ["ok"]);
  const runs = calls.filter((c) => c.url === "/api/v1/runs");
  assert.equal(runs[1].headers.Authorization, `Bearer ${TOKEN2}`);
});

test("failed refresh signs the user out", async () => {
  const { fetch } = fakeFetch({
    "/api/v1/auth/refresh": () => json(401, { detail: "session expired" }),
  });
  const s = createSession({ fetch });
  const seen = [];
  s.subscribe((u) => seen.push(u));
  await assert.rejects(s.api("/v1/runs"), (e) => e instanceof ApiError && e.status === 401);
  assert.equal(s.user, null);
});

test("expiring tokens are refreshed proactively", async () => {
  let t = 0;
  const { fetch, calls } = fakeFetch({
    "/api/v1/auth/login": () => json(200, { access_token: TOKEN, expires_in: 60 }),
    "/api/v1/auth/refresh": () => json(200, { access_token: TOKEN2, expires_in: 60 }),
    "/api/v1/runs": () => json(200, []),
  });
  const s = createSession({ fetch, now: () => t });
  await s.login("acme", "alice", "pw");
  await s.api("/v1/runs");
  assert.equal(calls.filter((c) => c.url.endsWith("/refresh")).length, 0);
  t = 45_000; // within 30 s of expiry
  await s.api("/v1/runs");
  assert.equal(calls.filter((c) => c.url.endsWith("/refresh")).length, 1);
});

test("API errors carry status and detail", async () => {
  const { fetch } = fakeFetch({
    "/api/v1/auth/login": () => json(200, { access_token: TOKEN, expires_in: 900 }),
    "/api/v1/dlq/1/replay": () => json(403, { detail: "role viewer lacks dlq:write" }),
  });
  const s = createSession({ fetch });
  await s.login("acme", "v", "pw");
  await assert.rejects(s.api("/v1/dlq/1/replay", { method: "POST" }), {
    status: 403,
    message: "role viewer lacks dlq:write",
  });
});

test("RBAC mirror matches the backend hierarchy", () => {
  assert.ok(can("viewer", "runs:read"));
  assert.ok(!can("viewer", "dlq:write"));
  assert.ok(can("operator", "dlq:write"));
  assert.ok(!can("operator", "users:admin"));
  assert.ok(can("admin", "users:admin"));
  assert.ok(!can(undefined, "runs:read"));
  assert.equal(minimumRole("dlq:write"), "operator");
  assert.equal(minimumRole("definitions:write"), "admin");
});
