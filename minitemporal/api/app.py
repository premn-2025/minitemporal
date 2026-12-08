"""HTTP API. Tenancy comes from the X-Tenant-ID header for now; Phase 2 replaces
it with JWT claims + RBAC."""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import Annotated, Any
from uuid import UUID

from fastapi import Depends, FastAPI, Header, Query, Request, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from ..dag import NAME_PATTERN, WorkflowSpec
from ..db import create_pool, migrate
from ..engine import Conflict, Engine, NotFound
from ..models import RunStatus
from ..state_machine import IllegalTransition


class StartRunRequest(BaseModel):
    workflow: str = Field(pattern=NAME_PATTERN)
    input: Any = None
    version: int | None = Field(None, ge=1)
    idempotency_key: str | None = Field(None, max_length=256)


def get_engine(request: Request) -> Engine:
    return request.app.state.engine


def get_tenant(
    x_tenant_id: Annotated[str, Header(pattern=NAME_PATTERN)] = "default",
) -> str:
    return x_tenant_id


EngineDep = Annotated[Engine, Depends(get_engine)]
TenantDep = Annotated[str, Depends(get_tenant)]


def create_app(engine: Engine | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        if engine is not None:
            yield
            return
        pool = await create_pool()
        await migrate(pool)
        app.state.engine = Engine(pool)
        try:
            yield
        finally:
            await pool.close()

    app = FastAPI(title="mini-temporal", version="0.1.0", lifespan=lifespan)
    if engine is not None:
        app.state.engine = engine

    @app.exception_handler(NotFound)
    async def _not_found(_: Request, exc: NotFound):
        return JSONResponse({"detail": str(exc)}, status_code=404)

    @app.exception_handler(Conflict)
    @app.exception_handler(IllegalTransition)
    async def _conflict(_: Request, exc: Exception):
        return JSONResponse({"detail": str(exc)}, status_code=409)

    @app.get("/healthz")
    async def healthz(engine: EngineDep) -> dict[str, str]:
        await engine.pool.fetchval("SELECT 1")
        return {"status": "ok"}

    # ---------------------------------------------------------- definitions
    @app.post("/v1/definitions", status_code=201)
    async def register_definition(spec: WorkflowSpec, engine: EngineDep, tenant: TenantDep):
        version = await engine.register_definition(tenant, spec)
        return {"name": spec.name, "version": version}

    @app.get("/v1/definitions")
    async def list_definitions(engine: EngineDep, tenant: TenantDep):
        return await engine.list_definitions(tenant)

    # ----------------------------------------------------------------- runs
    @app.post("/v1/runs", status_code=201)
    async def start_run(
        body: StartRunRequest,
        response: Response,
        engine: EngineDep,
        tenant: TenantDep,
        idempotency_key: Annotated[str | None, Header(max_length=256)] = None,
    ):
        run, created = await engine.start_workflow(
            tenant, body.workflow, body.input,
            idempotency_key=body.idempotency_key or idempotency_key,
            version=body.version,
        )
        if not created:
            response.status_code = 200
        return run

    @app.get("/v1/runs")
    async def list_runs(
        engine: EngineDep,
        tenant: TenantDep,
        status: RunStatus | None = None,
        limit: Annotated[int, Query(ge=1, le=500)] = 50,
        offset: Annotated[int, Query(ge=0)] = 0,
    ):
        return await engine.list_runs(
            tenant, status=str(status) if status else None, limit=limit, offset=offset
        )

    @app.get("/v1/runs/{run_id}")
    async def get_run(run_id: UUID, engine: EngineDep, tenant: TenantDep):
        return await engine.get_run(tenant, run_id)

    @app.get("/v1/runs/{run_id}/events")
    async def get_events(
        run_id: UUID, engine: EngineDep, tenant: TenantDep,
        after_seq: Annotated[int, Query(ge=0)] = 0,
    ):
        return await engine.get_events(tenant, run_id, after_seq=after_seq)

    @app.get("/v1/runs/{run_id}/tasks")
    async def get_tasks(run_id: UUID, engine: EngineDep, tenant: TenantDep):
        return await engine.get_tasks(tenant, run_id)

    @app.post("/v1/runs/{run_id}/cancel")
    async def cancel_run(run_id: UUID, engine: EngineDep, tenant: TenantDep):
        return await engine.cancel_run(tenant, run_id)

    # ------------------------------------------------------- dead letters
    @app.get("/v1/dlq")
    async def list_dlq(
        engine: EngineDep, tenant: TenantDep, include_resolved: bool = False,
        limit: Annotated[int, Query(ge=1, le=500)] = 100,
    ):
        return await engine.list_dead_letters(tenant, include_resolved=include_resolved, limit=limit)

    @app.post("/v1/dlq/{dead_letter_id}/replay")
    async def replay(dead_letter_id: int, engine: EngineDep, tenant: TenantDep):
        return await engine.replay_dead_letter(tenant, dead_letter_id)

    return app
