"""HTTP API.

Auth: `POST /v1/auth/login` returns a short-lived JWT access token and a rotating
refresh token. Every other endpoint needs `Authorization: Bearer <access>`; the
tenant is taken from the token's `tenant` claim (never from client input), and
each endpoint requires a permission that the caller's role must grant.
"""

from __future__ import annotations

import asyncio
import logging
import math
import time
from contextlib import asynccontextmanager
from typing import Annotated, Any
from uuid import UUID

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel, Field

from .. import metrics as M
from ..auth import (
    AccessTokenIssuer,
    AuthError,
    AuthService,
    HS256Verifier,
    Permission,
    Principal,
    Role,
    TokenError,
    TokenVerifier,
    has_permission,
)
from ..config import Settings
from ..dag import NAME_PATTERN, WorkflowSpec
from ..db import create_pool, migrate
from ..engine import Conflict, Engine, NotFound
from ..models import RunStatus
from ..ratelimit import RateLimiter
from ..state_machine import IllegalTransition

# ------------------------------------------------------------------ schemas


class StartRunRequest(BaseModel):
    workflow: str = Field(pattern=NAME_PATTERN)
    input: Any = None
    version: int | None = Field(None, ge=1)
    idempotency_key: str | None = Field(None, max_length=256)


class LoginRequest(BaseModel):
    tenant: str = Field(pattern=NAME_PATTERN)
    username: str = Field(min_length=1, max_length=128)
    password: str = Field(min_length=1, max_length=1024)
    # Browser clients: deliver the refresh token as an httpOnly cookie instead of
    # in the JSON body, so page JavaScript (and any XSS) can never read it.
    use_cookie: bool = False


class RefreshRequest(BaseModel):
    refresh_token: str | None = Field(None, min_length=1, max_length=512)


class CreateUserRequest(BaseModel):
    username: str = Field(pattern=NAME_PATTERN)
    password: str = Field(min_length=8, max_length=1024)
    role: Role


class SetDisabledRequest(BaseModel):
    disabled: bool


# ------------------------------------------------------------ dependencies

_bearer = HTTPBearer(auto_error=False)


def get_engine(request: Request) -> Engine:
    return request.app.state.engine


def get_auth(request: Request) -> AuthService:
    return request.app.state.auth


def get_principal(
    request: Request,
    creds: Annotated[HTTPAuthorizationCredentials | None, Depends(_bearer)],
) -> Principal:
    challenge = {"WWW-Authenticate": "Bearer"}
    if creds is None:
        raise HTTPException(401, "missing bearer token", headers=challenge)
    verifier: TokenVerifier = request.app.state.verifier
    try:
        return verifier.verify(creds.credentials)
    except TokenError:
        raise HTTPException(401, "invalid or expired token", headers=challenge) from None


def require(permission: Permission):
    def dependency(principal: Annotated[Principal, Depends(get_principal)]) -> Principal:
        if not has_permission(principal.role, permission):
            raise HTTPException(403, f"role {principal.role!s} lacks {permission!s}")
        return principal

    return Depends(dependency)


class TenantLimits:
    """Caches per-tenant limits from the DB for a short TTL."""

    def __init__(self, auth: AuthService, settings: Settings, ttl: float = 30.0) -> None:
        self._auth, self._settings, self._ttl = auth, settings, ttl
        self._cache: dict[str, tuple[float, tuple[float, int]]] = {}

    async def get(self, tenant_id: str) -> tuple[float, int]:
        hit = self._cache.get(tenant_id)
        now = time.monotonic()
        if hit and hit[0] > now:
            return hit[1]
        limits = await self._auth.tenant_limits(tenant_id) or (
            self._settings.default_rate_per_sec, self._settings.default_burst
        )
        self._cache[tenant_id] = (now + self._ttl, limits)
        return limits


log = logging.getLogger("minitemporal.api")


async def _sample_gauges_forever(engine: Engine, interval: float = 5.0) -> None:
    while True:
        try:
            await engine.sample_gauges()
        except Exception:
            log.warning("gauge sampling failed", exc_info=True)
        await asyncio.sleep(interval)


def _too_many(wait: float, what: str) -> HTTPException:
    M.RATE_LIMITED.labels(what).inc()
    retry_after = "3600" if math.isinf(wait) else str(max(1, math.ceil(wait)))
    return HTTPException(429, f"{what} rate limit exceeded", headers={"Retry-After": retry_after})


EngineDep = Annotated[Engine, Depends(get_engine)]
AuthDep = Annotated[AuthService, Depends(get_auth)]


# -------------------------------------------------------------------- app


def create_app(
    engine: Engine | None = None,
    *,
    settings: Settings | None = None,
    rate_limiter: RateLimiter | None = None,
    verifier: TokenVerifier | None = None,
) -> FastAPI:
    settings = settings or Settings.from_env()
    issuer = AccessTokenIssuer(
        settings.jwt_secret, issuer=settings.jwt_issuer, audience=settings.jwt_audience,
        ttl_seconds=settings.access_token_ttl,
    )
    limiter = rate_limiter or RateLimiter()

    def wire(app: FastAPI, eng: Engine) -> None:
        app.state.engine = eng
        app.state.auth = AuthService(
            eng.pool, issuer, refresh_ttl_seconds=settings.refresh_token_ttl,
            reuse_grace_seconds=settings.refresh_reuse_grace,
        )
        app.state.limits = TenantLimits(app.state.auth, settings)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        if engine is not None:
            yield
            return
        pool = await create_pool(max_size=20)
        await migrate(pool)
        eng = Engine(pool)
        wire(app, eng)
        sampler = asyncio.create_task(_sample_gauges_forever(eng))
        try:
            yield
        finally:
            sampler.cancel()
            await eng.drain()
            await pool.close()

    app = FastAPI(title="mini-temporal", version="0.3.0", lifespan=lifespan)
    app.state.verifier = verifier or HS256Verifier(
        settings.jwt_secret, issuer=settings.jwt_issuer, audience=settings.jwt_audience
    )
    app.state.limiter = limiter
    if engine is not None:
        wire(app, engine)
    if settings.cors_origins:
        app.add_middleware(
            CORSMiddleware, allow_origins=settings.cors_origins, allow_credentials=True,
            allow_methods=["*"], allow_headers=["*"],
        )

    @app.middleware("http")
    async def record_metrics(request: Request, call_next):
        started = time.perf_counter()
        status = 500
        try:
            response = await call_next(request)
            status = response.status_code
            return response
        finally:
            route = request.scope.get("route")
            # The path *template* (e.g. /v1/runs/{run_id}) keeps label cardinality bounded.
            path = getattr(route, "path", "unmatched")
            M.HTTP_REQUESTS.labels(request.method, path, str(status)).inc()
            M.HTTP_LATENCY.labels(request.method, path).observe(time.perf_counter() - started)

    @app.get("/metrics", include_in_schema=False)
    async def metrics() -> Response:
        # Internal endpoint: restrict at the network level in production.
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    @app.exception_handler(NotFound)
    async def _not_found(_: Request, exc: NotFound):
        return JSONResponse({"detail": str(exc)}, status_code=404)

    @app.exception_handler(Conflict)
    @app.exception_handler(IllegalTransition)
    async def _conflict(_: Request, exc: Exception):
        return JSONResponse({"detail": str(exc)}, status_code=409)

    @app.exception_handler(AuthError)
    async def _auth_error(_: Request, exc: AuthError):
        return JSONResponse(
            {"detail": str(exc)}, status_code=401, headers={"WWW-Authenticate": "Bearer"}
        )

    @app.get("/healthz")
    async def healthz(engine: EngineDep) -> dict[str, str]:
        await engine.pool.fetchval("SELECT 1")
        return {"status": "ok"}

    # ------------------------------------------------------------------ auth
    def set_refresh_cookie(response: Response, token: str) -> None:
        response.set_cookie(
            settings.refresh_cookie_name, token,
            max_age=int(settings.refresh_token_ttl),
            httponly=True,  # invisible to JavaScript
            secure=settings.refresh_cookie_secure,
            samesite="strict",  # never sent on cross-site requests
            path=settings.refresh_cookie_path,  # only sent to the auth endpoints
        )

    def cookie_session(pair, response: Response) -> dict[str, Any]:
        set_refresh_cookie(response, pair.refresh_token)
        return {"access_token": pair.access_token, "expires_in": pair.expires_in,
                "token_type": pair.token_type}

    def refresh_token_from(request: Request, body: RefreshRequest | None) -> tuple[str, bool]:
        """Returns (token, came_from_cookie). Cookie-based calls must carry a custom
        header: browsers can't add one cross-site without a CORS preflight, which
        blocks CSRF on top of SameSite=Strict."""
        if body is not None and body.refresh_token:
            return body.refresh_token, False
        token = request.cookies.get(settings.refresh_cookie_name)
        if not token:
            raise HTTPException(401, "missing refresh token")
        if request.headers.get("x-mt-csrf") != "1":
            raise HTTPException(403, "missing X-MT-CSRF header")
        return token, True

    @app.post("/v1/auth/login")
    async def login(body: LoginRequest, response: Response, auth: AuthDep):
        wait = limiter.check(
            f"login:{body.tenant}:{body.username}", settings.login_rate_per_sec, settings.login_burst
        )
        if wait:
            raise _too_many(wait, "login")
        pair = await auth.login(body.tenant, body.username, body.password)
        return cookie_session(pair, response) if body.use_cookie else pair

    @app.post("/v1/auth/refresh")
    async def refresh(
        request: Request, response: Response, auth: AuthDep, body: RefreshRequest | None = None
    ):
        token, from_cookie = refresh_token_from(request, body)
        try:
            pair = await auth.refresh(token)
        except AuthError:
            if from_cookie:
                response = JSONResponse({"detail": "session expired"}, status_code=401)
                response.delete_cookie(settings.refresh_cookie_name, path=settings.refresh_cookie_path)
                return response
            raise
        return cookie_session(pair, response) if from_cookie else pair

    @app.post("/v1/auth/logout", status_code=204)
    async def logout(
        request: Request, response: Response, auth: AuthDep, body: RefreshRequest | None = None
    ):
        token, from_cookie = refresh_token_from(request, body)
        await auth.logout(token)
        if from_cookie:
            response.delete_cookie(settings.refresh_cookie_name, path=settings.refresh_cookie_path)

    @app.get("/v1/auth/me")
    async def me(principal: Annotated[Principal, Depends(get_principal)]):
        return principal

    # ----------------------------------------------------------------- users
    @app.get("/v1/users")
    async def list_users(auth: AuthDep, p: Annotated[Principal, require(Permission.USERS_ADMIN)]):
        return await auth.list_users(p.tenant_id)

    @app.post("/v1/users", status_code=201)
    async def create_user(
        body: CreateUserRequest, auth: AuthDep, p: Annotated[Principal, require(Permission.USERS_ADMIN)]
    ):
        return await auth.create_user(p.tenant_id, body.username, body.password, body.role)

    @app.put("/v1/users/{user_id}/disabled", status_code=204)
    async def set_disabled(
        user_id: UUID, body: SetDisabledRequest, auth: AuthDep,
        p: Annotated[Principal, require(Permission.USERS_ADMIN)],
    ):
        if str(user_id) == p.user_id:
            raise HTTPException(400, "cannot disable yourself")
        await auth.set_user_disabled(p.tenant_id, user_id, body.disabled)

    # ----------------------------------------------------------- definitions
    @app.post("/v1/definitions", status_code=201)
    async def register_definition(
        spec: WorkflowSpec, engine: EngineDep,
        p: Annotated[Principal, require(Permission.DEFINITIONS_WRITE)],
    ):
        version = await engine.register_definition(p.tenant_id, spec)
        return {"name": spec.name, "version": version}

    @app.get("/v1/definitions")
    async def list_definitions(
        engine: EngineDep, p: Annotated[Principal, require(Permission.DEFINITIONS_READ)]
    ):
        return await engine.list_definitions(p.tenant_id)

    @app.get("/v1/definitions/{name}/{version}")
    async def get_definition(
        name: str, version: int, engine: EngineDep,
        p: Annotated[Principal, require(Permission.DEFINITIONS_READ)],
    ):
        return await engine.get_definition(p.tenant_id, name, version)

    @app.get("/v1/stats")
    async def stats(
        engine: EngineDep, p: Annotated[Principal, require(Permission.RUNS_READ)],
        minutes: Annotated[int, Query(ge=1, le=24 * 60)] = 30,
    ):
        return await engine.stats(p.tenant_id, minutes=minutes)

    # ------------------------------------------------------------------ runs
    @app.post("/v1/runs", status_code=201)
    async def start_run(
        body: StartRunRequest,
        request: Request,
        response: Response,
        engine: EngineDep,
        p: Annotated[Principal, require(Permission.RUNS_WRITE)],
        idempotency_key: Annotated[str | None, Header(max_length=256)] = None,
    ):
        rate, burst = await request.app.state.limits.get(p.tenant_id)
        wait = limiter.check(f"runs:{p.tenant_id}", rate, burst)
        if wait:
            raise _too_many(wait, "tenant")
        run, created = await engine.start_workflow(
            p.tenant_id, body.workflow, body.input,
            idempotency_key=body.idempotency_key or idempotency_key,
            version=body.version,
        )
        if not created:
            response.status_code = 200
        return run

    @app.get("/v1/runs")
    async def list_runs(
        engine: EngineDep,
        p: Annotated[Principal, require(Permission.RUNS_READ)],
        status: RunStatus | None = None,
        limit: Annotated[int, Query(ge=1, le=500)] = 50,
        offset: Annotated[int, Query(ge=0)] = 0,
    ):
        return await engine.list_runs(
            p.tenant_id, status=str(status) if status else None, limit=limit, offset=offset
        )

    @app.get("/v1/runs/{run_id}")
    async def get_run(run_id: UUID, engine: EngineDep, p: Annotated[Principal, require(Permission.RUNS_READ)]):
        return await engine.get_run(p.tenant_id, run_id)

    @app.get("/v1/runs/{run_id}/events")
    async def get_events(
        run_id: UUID, engine: EngineDep, p: Annotated[Principal, require(Permission.RUNS_READ)],
        after_seq: Annotated[int, Query(ge=0)] = 0,
    ):
        return await engine.get_events(p.tenant_id, run_id, after_seq=after_seq)

    @app.get("/v1/runs/{run_id}/tasks")
    async def get_tasks(run_id: UUID, engine: EngineDep, p: Annotated[Principal, require(Permission.RUNS_READ)]):
        return await engine.get_tasks(p.tenant_id, run_id)

    @app.post("/v1/runs/{run_id}/cancel")
    async def cancel_run(run_id: UUID, engine: EngineDep, p: Annotated[Principal, require(Permission.RUNS_WRITE)]):
        return await engine.cancel_run(p.tenant_id, run_id)

    # ---------------------------------------------------------- dead letters
    @app.get("/v1/dlq")
    async def list_dlq(
        engine: EngineDep, p: Annotated[Principal, require(Permission.DLQ_READ)],
        include_resolved: bool = False,
        limit: Annotated[int, Query(ge=1, le=500)] = 100,
    ):
        return await engine.list_dead_letters(p.tenant_id, include_resolved=include_resolved, limit=limit)

    @app.post("/v1/dlq/{dead_letter_id}/replay")
    async def replay(dead_letter_id: int, engine: EngineDep, p: Annotated[Principal, require(Permission.DLQ_WRITE)]):
        return await engine.replay_dead_letter(p.tenant_id, dead_letter_id)

    return app
