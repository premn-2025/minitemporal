"""Test fixtures. Integration tests run against a real PostgreSQL (docker compose
up -d postgres): the guarantees we test are about Postgres locking semantics, so
mocking the database would test nothing."""

from __future__ import annotations

import asyncio
import os

import asyncpg
import pytest

from minitemporal.db import create_pool, migrate
from minitemporal.engine import Engine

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
        "TRUNCATE dead_letters, workflow_events, tasks, workflow_runs, workflow_definitions"
    )
    yield pool
    await pool.close()


@pytest.fixture
async def engine(pool) -> Engine:
    # Deterministic jitter so backoff assertions are stable.
    return Engine(pool, rng=lambda: 1.0)
