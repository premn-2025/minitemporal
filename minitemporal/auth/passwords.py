"""Password hashing with scrypt (memory-hard, in the stdlib).

Stored format: scrypt$<n>$<r>$<p>$<salt b64>$<hash b64>, so parameters can be
raised later without invalidating existing hashes.

scrypt is deliberately slow (~50 ms) and CPU-bound: call these through
asyncio.to_thread so the event loop keeps serving other requests.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import secrets
from functools import lru_cache

N, R, P, DKLEN = 2**14, 8, 1, 32
_MAXMEM = 64 * 1024 * 1024


def _b64(b: bytes) -> str:
    return base64.b64encode(b).decode()


def hash_password(password: str) -> str:
    salt = secrets.token_bytes(16)
    dk = hashlib.scrypt(password.encode(), salt=salt, n=N, r=R, p=P, dklen=DKLEN, maxmem=_MAXMEM)
    return f"scrypt${N}${R}${P}${_b64(salt)}${_b64(dk)}"


def verify_password(password: str, stored: str) -> bool:
    try:
        algo, n, r, p, salt_b64, dk_b64 = stored.split("$")
        if algo != "scrypt":
            return False
        salt, expected = base64.b64decode(salt_b64), base64.b64decode(dk_b64)
        candidate = hashlib.scrypt(
            password.encode(), salt=salt, n=int(n), r=int(r), p=int(p),
            dklen=len(expected), maxmem=_MAXMEM,
        )
    except (ValueError, TypeError):
        return False
    return hmac.compare_digest(candidate, expected)  # constant time


@lru_cache(maxsize=1)
def dummy_hash() -> str:
    """Verified against when the user does not exist, so 'unknown user' and
    'wrong password' take the same time (no username enumeration via timing)."""
    return hash_password(secrets.token_urlsafe(16))
