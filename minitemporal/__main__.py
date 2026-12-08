"""CLI: python -m minitemporal {migrate|api|worker|register} ..."""

from __future__ import annotations

import argparse
import asyncio
import importlib
import logging
import signal
import sys

from .db import create_pool, migrate
from .engine import Engine
from .worker import Worker


def _load(ref: str):
    """Load 'package.module:attribute'."""
    module, _, attr = ref.partition(":")
    obj = importlib.import_module(module)
    return getattr(obj, attr) if attr else obj


async def _migrate() -> None:
    pool = await create_pool()
    try:
        applied = await migrate(pool)
        print(f"applied: {applied or 'nothing (up to date)'}")
    finally:
        await pool.close()


async def _register(ref: str, tenant: str) -> None:
    spec = _load(ref)
    if hasattr(spec, "spec"):
        spec = spec.spec()
    pool = await create_pool()
    try:
        await migrate(pool)
        engine = Engine(pool)
        version = await engine.register_definition(tenant, spec)
        await engine.drain()
        print(f"registered {spec.name} v{version} for tenant {tenant!r}")
    finally:
        await pool.close()


async def _create_tenant(args: argparse.Namespace) -> None:
    from .auth import AuthService

    pool = await create_pool()
    try:
        await migrate(pool)
        auth = AuthService(pool)
        await auth.create_tenant(args.id, args.name, rate_per_sec=args.rate, burst=args.burst)
        print(f"created tenant {args.id!r} (rate {args.rate}/s, burst {args.burst})")
    finally:
        await pool.close()


async def _create_user(args: argparse.Namespace) -> None:
    import getpass
    import os

    from .auth import AuthService

    password = os.environ.get("MT_PASSWORD") or getpass.getpass(f"password for {args.username}: ")
    pool = await create_pool()
    try:
        await migrate(pool)
        auth = AuthService(pool)
        user = await auth.create_user(args.tenant, args.username, password, args.role)
        print(f"created {user['role']} {user['username']!r} in tenant {args.tenant!r}")
    finally:
        await pool.close()


async def _worker(args: argparse.Namespace) -> None:
    registry = _load(args.activities)
    if args.metrics_port:
        from prometheus_client import start_http_server

        start_http_server(args.metrics_port)
    # Connections are held only for the duration of a transaction (never while an
    # activity runs), so a small pool serves many concurrent tasks.
    pool = await create_pool(max_size=min(args.concurrency, 8) + 2)
    await migrate(pool)
    worker = Worker(
        Engine(pool), registry, queue=args.queue, concurrency=args.concurrency,
        lease_seconds=args.lease_seconds, group=args.group, listen=not args.no_listen,
        max_poll_interval=5.0 if not args.no_listen else 2.0,
    )
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:  # Windows: rely on KeyboardInterrupt
            pass
    try:
        await worker.run(stop)
    finally:
        await worker.engine.drain()
        await pool.close()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="minitemporal")
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("migrate")

    api = sub.add_parser("api")
    api.add_argument("--host", default="127.0.0.1")
    api.add_argument("--port", type=int, default=8000)

    w = sub.add_parser("worker")
    w.add_argument("--activities", required=True, help="module:registry, e.g. examples.order_workflow:registry")
    w.add_argument("--queue", default="default")
    w.add_argument("--concurrency", type=int, default=10)
    w.add_argument("--lease-seconds", type=float, default=30.0)
    w.add_argument("--group", help="consistent-hash worker group to join (default: claim all tasks)")
    w.add_argument("--no-listen", action="store_true", help="disable LISTEN/NOTIFY wake-ups")
    w.add_argument("--metrics-port", type=int, default=0, help="serve Prometheus metrics on this port")

    r = sub.add_parser("register")
    r.add_argument("spec", help="module:WORKFLOW (a Workflow or WorkflowSpec)")
    r.add_argument("--tenant", default="default")

    t = sub.add_parser("create-tenant")
    t.add_argument("id")
    t.add_argument("--name")
    t.add_argument("--rate", type=float, default=10.0, help="workflow starts per second")
    t.add_argument("--burst", type=int, default=20)

    u = sub.add_parser("create-user", help="password from $MT_PASSWORD or prompt")
    u.add_argument("--tenant", required=True)
    u.add_argument("--username", required=True)
    u.add_argument("--role", choices=["admin", "operator", "viewer"], default="viewer")

    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    if args.cmd == "migrate":
        asyncio.run(_migrate())
    elif args.cmd == "api":
        import uvicorn

        from .api import create_app

        uvicorn.run(create_app(), host=args.host, port=args.port, access_log=False)
    elif args.cmd == "worker":
        try:
            asyncio.run(_worker(args))
        except KeyboardInterrupt:
            sys.exit(0)
    elif args.cmd == "register":
        asyncio.run(_register(args.spec, args.tenant))
    elif args.cmd == "create-tenant":
        asyncio.run(_create_tenant(args))
    elif args.cmd == "create-user":
        asyncio.run(_create_user(args))


if __name__ == "__main__":
    main()
