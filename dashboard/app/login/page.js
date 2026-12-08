"use client";

import { useRouter, useSearchParams } from "next/navigation";
import { Suspense, useEffect, useState } from "react";

import { useSession } from "@/lib/hooks";
import { session } from "@/lib/session";

function LoginForm() {
  const router = useRouter();
  const params = useSearchParams();
  const { user, checking } = useSession();
  const [form, setForm] = useState({ tenant: "", username: "", password: "" });
  const [error, setError] = useState(null);
  const [pending, setPending] = useState(false);

  const next = params.get("next") || "/";
  useEffect(() => {
    if (!checking && user) router.replace(next);
  }, [checking, user, next, router]);

  async function submit(e) {
    e.preventDefault();
    setPending(true);
    setError(null);
    try {
      await session.login(form.tenant.trim(), form.username.trim(), form.password);
    } catch (err) {
      setError(err.status === 429 ? "Too many attempts. Try again in a minute." : err.message);
    } finally {
      setPending(false);
    }
  }

  const field = (name, type = "text", autoComplete) => (
    <label className="field">
      {name[0].toUpperCase() + name.slice(1)}
      <input
        name={name} type={type} required autoComplete={autoComplete}
        value={form[name]} onChange={(e) => setForm({ ...form, [name]: e.target.value })}
      />
    </label>
  );

  return (
    <div className="login-wrap">
      <form className="card login" onSubmit={submit}>
        <h1>mini-temporal</h1>
        {error && <div className="banner">{error}</div>}
        {field("tenant", "text", "organization")}
        {field("username", "text", "username")}
        {field("password", "password", "current-password")}
        <button className="primary" disabled={pending}>{pending ? "Signing in…" : "Sign in"}</button>
        <p className="hint">Sessions use an httpOnly refresh cookie; the access token is kept in memory only.</p>
      </form>
    </div>
  );
}

export default function LoginPage() {
  return (
    <Suspense>
      <LoginForm />
    </Suspense>
  );
}
