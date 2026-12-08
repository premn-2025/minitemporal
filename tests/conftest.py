"""Test fixtures. Integration tests run against a real PostgreSQL (docker compose
up -d postgres): the guarantees we test are about Postgres locking semantics, so
mocking the database would test nothing."""

from __future__ import annotations

import asyncio
import os

import asyncpg
import httpx
import pytest
from helpers import PASSWORD, SETTINGS

from minitemporal.api import create_app
from minitemporal.db import create_pool, migrate
from minitemporal.engine import Conflict, Engine

ADMIN_URL = os.environ.get(
    "MT_TEST_ADMIN_URL", "postgresql://minitemporal:minitemporal@localhost:5433/postgres"
)
TEST_DB = os.environ.get("MT_TEST_DB", "minitemporal_test")
TEST_URL = ADMIN_URL.rsplit("/", 1)[0] + f"/{TEST_DB}"


async def _create_test_db() -> None:
    conn = await asyncpg.connect(ADMIN_URL)
    try:
        await conn.execute(f'DROP DATABASE IF EXISTS "{TEST_DB}" WITH (FORCE)')
        await conn.execute(f'CREATE DATABASE "{TEST_DB}"')
    finally:
        await conn.close()
    pool = await create_pool(TEST_URL)
    try:
        await migrate(pool)
    finally:
        await pool.close()


@pytest.fixture(scope="session")
def database_url() -> str:
    try:
        asyncio.run(_create_test_db())
    except (OSError, asyncpg.PostgresError) as e:
        pytest.skip(f"PostgreSQL not available at {ADMIN_URL}: {e}")
    return TEST_URL


@pytest.fixture
async def pool(database_url):
    pool = await create_pool(database_url, max_size=20)
    await pool.execute(
        "TRUNCATE dead_letters, workflow_events, tasks, workflow_runs, workflow_definitions,"
        " refresh_tokens, users, tenants, worker_groups"
    )
    yield pool
    await pool.close()


@pytest.fixture
async def engine(pool) -> Engine:
    # Deterministic jitter so backoff assertions are stable.
    engine = Engine(pool, rng=lambda: 1.0)
    yield engine
    await engine.drain()


# ------------------------------------------------------------ HTTP fixtures


@pytest.fixture
async def app(engine):
    return create_app(engine, settings=SETTINGS)


@pytest.fixture
async def client(app):
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as c:
        yield c


@pytest.fixture
def login_as(app, client):
    """login_as(role, tenant="t1") -> auth headers for a fresh user with that role."""
    counter = {"n": 0}

    async def _login(role: str, tenant: str = "t1", **tenant_kw) -> dict[str, str]:
        auth = app.state.auth
        try:
            await auth.create_tenant(tenant, **tenant_kw)
        except Conflict:
            pass
        counter["n"] += 1
        username = f"{role}{counter['n']}"
        await auth.create_user(tenant, username, PASSWORD, role)
        r = await client.post(
            "/v1/auth/login", json={"tenant": tenant, "username": username, "password": PASSWORD}
        )
        assert r.status_code == 200, r.text
        return {"Authorization": f"Bearer {r.json()['access_token']}"}

    return _login


@pytest.fixture
async def H(login_as):
    return await login_as("admin")
