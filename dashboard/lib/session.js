// Browser session management.
//
// * The access token (short-lived JWT) lives only in this module's memory: it is
//   never written to localStorage/sessionStorage, so it disappears on reload and
//   is not readable by other scripts scanning storage.
// * The refresh token lives in an httpOnly, SameSite=Strict cookie scoped to
//   /api/v1/auth. JavaScript can't read it; the browser attaches it only to the
//   auth endpoints. A page reload restores the session by calling /refresh.
// * Refreshes are single-flight: concurrent callers share one in-flight request.
//   The server rotates refresh tokens and treats reuse as theft, so two parallel
//   refreshes with the same cookie (React StrictMode double effects, many API
//   calls hitting 401 at once) must never happen from one tab.

export class ApiError extends Error {
  constructor(status, detail) {
    super(typeof detail === "string" ? detail : `HTTP ${status}`);
    this.status = status;
    this.detail = detail;
  }
}

export function decodeJwt(token) {
  const payload = token.split(".")[1];
  const json = atob(payload.replace(/-/g, "+").replace(/_/g, "/"));
  return JSON.parse(json);
}

const CSRF_HEADER = { "X-MT-CSRF": "1" };
const REFRESH_MARGIN_MS = 30_000;

export function createSession({ fetch: fetchImpl = globalThis.fetch, now = Date.now, base = "/api" } = {}) {
  let accessToken = null;
  let expiresAt = 0;
  let user = null;
  let inflight = null;
  const listeners = new Set();

  const emit = () => listeners.forEach((fn) => fn(user));

  function setTokens({ access_token, expires_in }) {
    accessToken = access_token;
    expiresAt = now() + expires_in * 1000;
    const c = decodeJwt(access_token);
    user = { id: c.sub, tenant: c.tenant, role: c.role, username: c.name };
    emit();
  }

  function clear() {
    accessToken = null;
    expiresAt = 0;
    if (user !== null) {
      user = null;
      emit();
    }
  }

  async function post(path, body, headers = {}) {
    return fetchImpl(`${base}${path}`, {
      method: "POST",
      credentials: "same-origin",
      headers: { "Content-Type": "application/json", ...headers },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
  }

  async function errorFrom(res) {
    let detail = `HTTP ${res.status}`;
    try {
      detail = (await res.json()).detail ?? detail;
    } catch {
      /* non-JSON error body */
    }
    return new ApiError(res.status, detail);
  }

  async function login(tenant, username, password) {
    const res = await post("/v1/auth/login", { tenant, username, password, use_cookie: true });
    if (!res.ok) throw await errorFrom(res);
    setTokens(await res.json());
    return user;
  }

  /** Single-flight refresh. Resolves true if a session is (now) active. */
  function refresh() {
    if (!inflight) {
      inflight = (async () => {
        try {
          const res = await post("/v1/auth/refresh", undefined, CSRF_HEADER);
          if (!res.ok) {
            clear();
            return false;
          }
          setTokens(await res.json());
          return true;
        } catch {
          return false; // network error: keep current state, caller decides
        } finally {
          inflight = null;
        }
      })();
    }
    return inflight;
  }

  async function logout() {
    try {
      await post("/v1/auth/logout", undefined, CSRF_HEADER);
    } finally {
      clear();
    }
  }

  /** Authenticated JSON request with lazy refresh and one retry after a 401. */
  async function api(path, { method = "GET", body } = {}) {
    if (!accessToken || now() > expiresAt - REFRESH_MARGIN_MS) {
      if (!(await refresh())) throw new ApiError(401, "not signed in");
    }
    const send = () =>
      fetchImpl(`${base}${path}`, {
        method,
        credentials: "same-origin",
        headers: {
          Authorization: `Bearer ${accessToken}`,
          ...(body !== undefined ? { "Content-Type": "application/json" } : {}),
        },
        body: body === undefined ? undefined : JSON.stringify(body),
      });
    let res = await send();
    if (res.status === 401 && (await refresh())) res = await send();
    if (res.status === 401) clear();
    if (!res.ok) throw await errorFrom(res);
    return res.status === 204 ? null : res.json();
  }

  return {
    login,
    logout,
    refresh,
    api,
    get user() {
      return user;
    },
    subscribe(fn) {
      listeners.add(fn);
      return () => listeners.delete(fn);
    },
  };
}

// The app-wide session (module singleton: one per browser tab).
export const session = createSession();
