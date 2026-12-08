"use client";

import Link from "next/link";
import { usePathname, useRouter } from "next/navigation";
import { useEffect } from "react";

import { useSession } from "@/lib/hooks";
import { can } from "@/lib/rbac";
import { session } from "@/lib/session";

const NAV = [
  { href: "/", label: "Overview", perm: "runs:read" },
  { href: "/runs", label: "Runs", perm: "runs:read" },
  { href: "/dlq", label: "Dead letters", perm: "dlq:read" },
  { href: "/definitions", label: "Workflows", perm: "definitions:read" },
  { href: "/users", label: "Users", perm: "users:admin" },
];

export default function AppLayout({ children }) {
  const { user, checking } = useSession();
  const router = useRouter();
  const path = usePathname();

  useEffect(() => {
    if (!checking && !user) router.replace(`/login?next=${encodeURIComponent(path)}`);
  }, [checking, user, path, router]);

  if (!user) return <div className="login-wrap muted">{checking ? "Restoring session…" : "Redirecting…"}</div>;

  const active = (href) => (href === "/" ? path === "/" : path.startsWith(href));
  return (
    <div className="shell">
      <aside className="sidebar">
        <div className="brand">mini-temporal</div>
        <nav className="nav">
          {NAV.filter((n) => can(user.role, n.perm)).map((n) => (
            <Link key={n.href} href={n.href} className={active(n.href) ? "active" : ""}>{n.label}</Link>
          ))}
        </nav>
        <div className="whoami">
          <div><strong>{user.username}</strong></div>
          <div>{user.role} · {user.tenant}</div>
          <button style={{ marginTop: 8 }} onClick={() => session.logout().then(() => router.replace("/login"))}>
            Sign out
          </button>
        </div>
      </aside>
      <main className="main">{children}</main>
    </div>
  );
}
