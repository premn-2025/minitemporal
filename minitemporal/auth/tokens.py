"""Access-token issuing and verification, deliberately kept separate.

The API depends only on the `TokenVerifier` protocol. Today the verifier is
`HS256Verifier` for tokens we issue ourselves; an external identity provider
(Auth0, Keycloak, ...) would plug in as e.g. a JWKS/RS256 verifier that maps
its claims onto the same `Principal`.
"""

from __future__ import annotations

import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol

import jwt

ALGORITHM = "HS256"


class Role(StrEnum):
    VIEWER = "viewer"
    OPERATOR = "operator"
    ADMIN = "admin"


@dataclass(frozen=True, slots=True)
class Principal:
    user_id: str
    tenant_id: str
    role: Role
    username: str | None = None


class TokenError(Exception):
    pass


class TokenVerifier(Protocol):
    def verify(self, token: str) -> Principal: ...


def _check_secret(secret: str) -> None:
    if len(secret.encode()) < 32:
        raise ValueError("JWT secret must be at least 32 bytes for HS256")


class AccessTokenIssuer:
    def __init__(
        self, secret: str, *, issuer: str, audience: str, ttl_seconds: float = 900,
        clock: Callable[[], float] = time.time,
    ) -> None:
        _check_secret(secret)
        self._secret, self.issuer, self.audience = secret, issuer, audience
        self.ttl_seconds, self._clock = ttl_seconds, clock

    def issue(self, principal: Principal) -> tuple[str, int]:
        now = int(self._clock())
        claims = {
            "iss": self.issuer,
            "aud": self.audience,
            "sub": principal.user_id,
            "tenant": principal.tenant_id,
            "role": str(principal.role),
            "name": principal.username,
            "typ": "access",
            "iat": now,
            "exp": now + int(self.ttl_seconds),
            "jti": uuid.uuid4().hex,
        }
        return jwt.encode(claims, self._secret, algorithm=ALGORITHM), int(self.ttl_seconds)


class HS256Verifier:
    def __init__(self, secret: str, *, issuer: str, audience: str, leeway: float = 5) -> None:
        _check_secret(secret)
        self._secret, self.issuer, self.audience, self.leeway = secret, issuer, audience, leeway

    def verify(self, token: str) -> Principal:
        try:
            claims = jwt.decode(
                token,
                self._secret,
                algorithms=[ALGORITHM],  # pinned: rejects alg=none and algorithm confusion
                audience=self.audience,
                issuer=self.issuer,
                leeway=self.leeway,
                options={"require": ["exp", "iat", "sub", "iss", "aud"]},
            )
        except jwt.PyJWTError as e:
            raise TokenError(str(e)) from e
        if claims.get("typ") != "access":
            raise TokenError("not an access token")
        try:
            return Principal(
                user_id=claims["sub"], tenant_id=claims["tenant"], role=Role(claims["role"]),
                username=claims.get("name"),
            )
        except (KeyError, ValueError) as e:
            raise TokenError(f"malformed claims: {e}") from e
