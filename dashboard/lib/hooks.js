"use client";

import { createContext, useCallback, useContext, useEffect, useRef, useState, useSyncExternalStore } from "react";

import { session } from "./session";

// ------------------------------------------------------------------ session

const SessionContext = createContext(null);

export function SessionProvider({ children }) {
  const user = useSyncExternalStore(
    session.subscribe,
    () => session.user,
    () => null,
  );
  // "checking" until the first silent refresh (cookie -> access token) settles.
  const [checking, setChecking] = useState(true);
  useEffect(() => {
    let alive = true;
    // Single-flight inside session.refresh(): StrictMode's double effect is harmless.
    session.refresh().finally(() => alive && setChecking(false));
    return () => {
      alive = false;
    };
  }, []);
  return <SessionContext.Provider value={{ user, checking }}>{children}</SessionContext.Provider>;
}

export function useSession() {
  return useContext(SessionContext);
}

// ---------------------------------------------------------------- polling

/**
 * Re-runs `load` every `intervalMs` while the tab is visible ("live" view).
 * Polls are sequential (next one is scheduled after the previous finishes), so
 * a slow API never causes requests to pile up.
 */
export function usePoll(load, intervalMs, deps = []) {
  const [state, setState] = useState({ data: null, error: null, loading: true });
  const loadRef = useRef(load);
  loadRef.current = load;
  const [tick, setTick] = useState(0);

  useEffect(() => {
    let alive = true;
    let timer;
    const run = async () => {
      if (document.visibilityState === "visible") {
        try {
          const data = await loadRef.current();
          if (alive) setState({ data, error: null, loading: false });
        } catch (error) {
          if (alive) setState((s) => ({ ...s, error, loading: false }));
        }
      }
      if (alive && intervalMs) timer = setTimeout(run, intervalMs);
    };
    run();
    return () => {
      alive = false;
      clearTimeout(timer);
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [intervalMs, tick, ...deps]);

  const reload = useCallback(() => setTick((t) => t + 1), []);
  return { ...state, reload };
}

/** Wraps an async action with pending/error state for buttons. */
export function useAction(fn, onDone) {
  const [pending, setPending] = useState(false);
  const [error, setError] = useState(null);
  const run = useCallback(
    async (...args) => {
      setPending(true);
      setError(null);
      try {
        const result = await fn(...args);
        onDone?.(result);
        return result;
      } catch (e) {
        setError(e);
      } finally {
        setPending(false);
      }
    },
    [fn, onDone],
  );
  return { run, pending, error };
}
