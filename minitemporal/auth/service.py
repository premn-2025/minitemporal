"""Tenants, users, login and refresh-token rotation."""

from __future__ import annotations

import asyncio
import hashlib
import logging
import secrets
from dataclasses import dataclass
from typing import Any
from uuid import UUID, uuid4

import asyncpg

from ..engine import Conflict, NotFound
from .passwords import dummy_hash, hash_password, verify_password
from .tokens import AccessTokenIssuer, Principal, Role

log = logging.getLogger("minitemporal.auth")
MIN_PASSWORD_LENGTH = 8


class AuthError(Exception):
    """Authentication failed. Messages are deliberately vague."""


@dataclass(frozen=True)
class TokenPair:
    access_token: str
    refresh_token: str
    expires_in: int
    token_type: str = "bearer"


def _hash_refresh(token: str) -> bytes:
    # Refresh tokens carry 256 bits of entropy, so a fast hash is fine here
    # (unlike passwords, they cannot be brute-forced from a dictionary).
    return hashlib.sha256(token.encode()).digest()


class AuthService:
    def __init__(
        self,
        pool: asyncpg.Pool,
        issuer: AccessTokenIssuer | None = None,
        *,
        refresh_ttl_seconds: float = 7 * 24 * 3600,
        reuse_grace_seconds: float = 10.0,
    ) -> None:
        self.pool = pool
        self.issuer = issuer
        self.refresh_ttl_seconds = refresh_ttl_seconds
        self.reuse_grace_seconds = reuse_grace_seconds

    # ---------------------------------------------------------- tenants/users

    async def create_tenant(
        self, tenant_id: str, name: str | None = None, *, rate_per_sec: float = 10.0, burst: int = 20
    ) -> dict[str, Any]:
        row = await self.pool.fetchrow(
            "INSERT INTO tenants (id, name, rate_limit_per_sec, rate_limit_burst)"
            " VALUES ($1, $2, $3, $4) ON CONFLICT (id) DO NOTHING RETURNING *",
            tenant_id, name or tenant_id, rate_per_sec, burst,
        )
        if row is None:
            raise Conflict(f"tenant {tenant_id!r} already exists")
        return dict(row)

    async def tenant_limits(self, tenant_id: str) -> tuple[float, int] | None:
        row = await self.pool.fetchrow(
            "SELECT rate_limit_per_sec, rate_limit_burst FROM tenants WHERE id=$1", tenant_id
        )
        return (row[0], row[1]) if row else None

    async def create_user(
        self, tenant_id: str, username: str, password: str, role: Role | str
    ) -> dict[str, Any]:
        role = Role(role)
        if len(password) < MIN_PASSWORD_LENGTH:
            raise ValueError(f"password must be at least {MIN_PASSWORD_LENGTH} characters")
        pw_hash = await asyncio.to_thread(hash_password, password)
        try:
            row = await self.pool.fetchrow(
                "INSERT INTO users (id, tenant_id, username, password_hash, role)"
                " VALUES ($1, $2, $3, $4, $5)"
                " RETURNING id, tenant_id, username, role, disabled, created_at",
                uuid4(), tenant_id, username, pw_hash, str(role),
            )
        except asyncpg.UniqueViolationError as e:
            raise Conflict(f"user {username!r} already exists") from e
        except asyncpg.ForeignKeyViolationError as e:
            raise NotFound(f"tenant {tenant_id!r} not found") from e
        return dict(row)

    async def list_users(self, tenant_id: str) -> list[dict[str, Any]]:
        rows = await self.pool.fetch(
            "SELECT id, tenant_id, username, role, disabled, created_at FROM users"
            " WHERE tenant_id=$1 ORDER BY username",
            tenant_id,
        )
        return [dict(r) for r in rows]

    async def set_user_disabled(self, tenant_id: str, user_id: UUID, disabled: bool) -> None:
        async with self.pool.acquire() as conn, conn.transaction():
            updated = await conn.fetchval(
                "UPDATE users SET disabled=$3 WHERE id=$1 AND tenant_id=$2 RETURNING id",
                user_id, tenant_id, disabled,
            )
            if updated is None:
                raise NotFound("user not found")
            if disabled:  # kill all sessions; access tokens die within their short TTL
                await conn.execute(
                    "UPDATE refresh_tokens SET revoked_at=now() WHERE user_id=$1 AND revoked_at IS NULL",
                    user_id,
                )

    # --------------------------------------------------------------- sessions

    async def _issue_pair(self, conn: asyncpg.Connection, user: asyncpg.Record, family_id: UUID) -> TokenPair:
        refresh = secrets.token_urlsafe(32)
        await conn.execute(
            "INSERT INTO refresh_tokens (id, user_id, family_id, token_hash, expires_at)"
            " VALUES ($1, $2, $3, $4, now() + make_interval(secs => $5))",
            uuid4(), user["id"], family_id, _hash_refresh(refresh), float(self.refresh_ttl_seconds),
        )
        if self.issuer is None:
            raise RuntimeError("AuthService was created without a token issuer")
        principal = Principal(
            user_id=str(user["id"]), tenant_id=user["tenant_id"], role=Role(user["role"]),
            username=user["username"],
        )
        access, expires_in = self.issuer.issue(principal)
        return TokenPair(access_token=access, refresh_token=refresh, expires_in=expires_in)

    async def login(self, tenant_id: str, username: str, password: str) -> TokenPair:
        user = await self.pool.fetchrow(
            "SELECT * FROM users WHERE tenant_id=$1 AND username=$2", tenant_id, username
        )
        stored = user["password_hash"] if user else dummy_hash()
        ok = await asyncio.to_thread(verify_password, password, stored)
        if user is None or not ok or user["disabled"]:
            raise AuthError("invalid credentials")
        async with self.pool.acquire() as conn, conn.transaction():
            return await self._issue_pair(conn, user, family_id=uuid4())

    async def refresh(self, refresh_token: str) -> TokenPair:
        """Rotate a refresh token. Re-reads the user, so role changes and
        disabling take effect at the next refresh."""
        reuse_detected = False
        async with self.pool.acquire() as conn, conn.transaction():
            row = await conn.fetchrow(
                "SELECT rt.id AS token_id, rt.family_id, rt.revoked_at, rt.expires_at > now() AS live,"
                "  (rt.rotated_at > now() - make_interval(secs => $2)) AS in_grace,"
                " u.* FROM refresh_tokens rt JOIN users u ON u.id = rt.user_id"
                " WHERE rt.token_hash=$1 FOR UPDATE OF rt",
                _hash_refresh(refresh_token), float(self.reuse_grace_seconds),
            )
            if row is None:
                raise AuthError("invalid refresh token")
            if row["revoked_at"] is not None and row["in_grace"] and row["live"] and not row["disabled"]:
                # Benign race: the token was rotated moments ago (another tab, a
                # retried request, React StrictMode). Issue a sibling token in the
                # same family, but only while the family is still alive (not
                # logged out / revoked), so logout and reuse detection still win.
                family_alive = await conn.fetchval(
                    "SELECT EXISTS (SELECT 1 FROM refresh_tokens"
                    " WHERE family_id=$1 AND revoked_at IS NULL)",
                    row["family_id"],
                )
                if family_alive:
                    return await self._issue_pair(conn, row, family_id=row["family_id"])
            if row["revoked_at"] is not None:
                # A rotated token was presented again: either the client is
                # buggy or the token was stolen. Revoke the whole family.
                await conn.execute(
                    "UPDATE refresh_tokens SET revoked_at=now()"
                    " WHERE family_id=$1 AND revoked_at IS NULL",
                    row["family_id"],
                )
                reuse_detected = True
            elif not row["live"] or row["disabled"]:
                raise AuthError("invalid refresh token")
            else:
                await conn.execute(
                    "UPDATE refresh_tokens SET revoked_at=now(), rotated_at=now() WHERE id=$1",
                    row["token_id"],
                )
                return await self._issue_pair(conn, row, family_id=row["family_id"])
        # Raised outside the transaction so the family revocation commits.
        assert reuse_detected
        log.warning("refresh token reuse detected for user %s; family revoked", row["id"])
        raise AuthError("refresh token reuse detected; please log in again")

    async def logout(self, refresh_token: str) -> None:
        await self.pool.execute(
            "UPDATE refresh_tokens SET revoked_at=now() WHERE revoked_at IS NULL AND family_id ="
            " (SELECT family_id FROM refresh_tokens WHERE token_hash=$1)",
            _hash_refresh(refresh_token),
        )
