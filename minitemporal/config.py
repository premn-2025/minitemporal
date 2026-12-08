"""Settings loaded from environment variables."""

from __future__ import annotations

import logging
import os
import secrets
from dataclasses import dataclass, field

log = logging.getLogger("minitemporal.config")


def _env_float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


@dataclass(frozen=True)
class Settings:
    jwt_secret: str = ""
    jwt_issuer: str = "minitemporal"
    jwt_audience: str = "minitemporal-api"
    access_token_ttl: float = 15 * 60
    refresh_token_ttl: float = 7 * 24 * 3600
    # A just-rotated refresh token may be presented again within this window
    # (concurrent tabs / retries) without triggering reuse detection.
    refresh_reuse_grace: float = 10.0
    # Browser sessions: the refresh token lives in an httpOnly cookie.
    refresh_cookie_name: str = "mt_refresh"
    refresh_cookie_path: str = "/v1/auth"  # browser-visible path (behind a proxy: /api/v1/auth)
    refresh_cookie_secure: bool = False  # set True behind HTTPS
    # Defaults for tenants without a row in `tenants`.
    default_rate_per_sec: float = 10.0
    default_burst: int = 20
    # Brute-force protection: login attempts per (tenant, username).
    login_rate_per_sec: float = 5 / 60
    login_burst: int = 5
    cors_origins: list[str] = field(default_factory=list)

    @classmethod
    def from_env(cls) -> Settings:
        secret = os.environ.get("MT_JWT_SECRET", "")
        if not secret:
            secret = secrets.token_urlsafe(48)
            log.warning("MT_JWT_SECRET not set: using a random secret; tokens die on restart")
        origins = os.environ.get("MT_CORS_ORIGINS", "")
        return cls(
            jwt_secret=secret,
            access_token_ttl=_env_float("MT_ACCESS_TOKEN_TTL", 15 * 60),
            refresh_token_ttl=_env_float("MT_REFRESH_TOKEN_TTL", 7 * 24 * 3600),
            refresh_reuse_grace=_env_float("MT_REFRESH_REUSE_GRACE", 10.0),
            refresh_cookie_path=os.environ.get("MT_REFRESH_COOKIE_PATH", "/v1/auth"),
            refresh_cookie_secure=os.environ.get("MT_COOKIE_SECURE", "").lower() in ("1", "true", "yes"),
            default_rate_per_sec=_env_float("MT_DEFAULT_RATE_PER_SEC", 10.0),
            default_burst=int(_env_float("MT_DEFAULT_BURST", 20)),
            cors_origins=[o.strip() for o in origins.split(",") if o.strip()],
        )
