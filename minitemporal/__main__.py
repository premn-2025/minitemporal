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
        version = await Engine(pool).register_definition(tenant, spec)
        print(f"registered {spec.name} v{version} for tenant {tenant!r}")
    finally:
        await pool.close()


async def _worker(args: argparse.Namespace) -> None:
    registry = _load(args.activities)
    pool = await create_pool(max_size=args.concurrency + 4)
    await migrate(pool)
    worker = Worker(
        Engine(pool), registry, queue=args.queue, concurrency=args.concurrency,
        lease_seconds=args.lease_seconds,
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

    r = sub.add_parser("register")
    r.add_argument("spec", help="module:WORKFLOW (a Workflow or WorkflowSpec)")
    r.add_argument("--tenant", default="default")

    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    if args.cmd == "migrate":
        asyncio.run(_migrate())
    elif args.cmd == "api":
        import uvicorn

        from .api import create_app

        uvicorn.run(create_app(), host=args.host, port=args.port)
    elif args.cmd == "worker":
        try:
            asyncio.run(_worker(args))
        except KeyboardInterrupt:
            sys.exit(0)
    elif args.cmd == "register":
        asyncio.run(_register(args.spec, args.tenant))


if __name__ == "__main__":
    main()
