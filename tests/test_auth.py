"""Authentication, refresh-token rotation and RBAC over HTTP."""

from __future__ import annotations

import asyncio
import time
from dataclasses import replace

import jwt
import pytest
from helpers import PASSWORD, SETTINGS, SPEC

from minitemporal.auth import AccessTokenIssuer, Principal, Role


async def _login(client, tenant, username, password=PASSWORD):
    return await client.post(
        "/v1/auth/login", json={"tenant": tenant, "username": username, "password": password}
    )


@pytest.fixture
async def alice(app):
    """An operator in tenant t1 (created directly, so we can log in ourselves)."""
    await app.state.auth.create_tenant("t1")
    user = await app.state.auth.create_user("t1", "alice", PASSWORD, "operator")
    return user


# ------------------------------------------------------------------- login


async def test_login_returns_working_tokens(client, alice):
    r = await _login(client, "t1", "alice")
    assert r.status_code == 200
    body = r.json()
    assert body["token_type"] == "bearer" and body["expires_in"] == SETTINGS.access_token_ttl
    me = await client.get("/v1/auth/me", headers={"Authorization": f"Bearer {body['access_token']}"})
    assert me.json() == {"user_id": str(alice["id"]), "tenant_id": "t1", "role": "operator", "username": "alice"}


@pytest.mark.parametrize("tenant,username,password", [
    ("t1", "alice", "wrong password"), ("t1", "nobody", PASSWORD), ("other", "alice", PASSWORD),
])
async def test_bad_credentials_get_identical_401(client, alice, tenant, username, password):
    r = await _login(client, tenant, username, password)
    assert r.status_code == 401 and r.json() == {"detail": "invalid credentials"}


async def test_login_is_rate_limited_per_user(client, alice):
    codes = [(await _login(client, "t1", "alice", "guess")).status_code for _ in range(6)]
    assert codes == [401] * 5 + [429]


# ------------------------------------------------------------ bad tokens


def _forge(**overrides) -> str:
    now = int(time.time())
    claims = {"iss": SETTINGS.jwt_issuer, "aud": SETTINGS.jwt_audience, "sub": "u", "tenant": "t1",
              "role": "admin", "typ": "access", "iat": now, "exp": now + 60}
    secret = overrides.pop("_secret", SETTINGS.jwt_secret)
    alg = overrides.pop("_alg", "HS256")
    claims.update(overrides)
    return jwt.encode(claims, secret, algorithm=alg)


@pytest.mark.parametrize("token", [
    "garbage",
    _forge(_secret="attacker-secret-" + "y" * 40),         # wrong key
    _forge(exp=int(time.time()) - 60),                    # expired
    _forge(aud="some-other-service"),                     # wrong audience
    _forge(iss="evil"),                                   # wrong issuer
    _forge(typ="refresh"),                                # wrong token type
    _forge(role="superuser"),                             # unknown role
    _forge(_alg="none", _secret=None),                    # alg=none attack
])
async def test_invalid_tokens_rejected(client, token):
    r = await client.get("/v1/runs", headers={"Authorization": f"Bearer {token}"})
    assert r.status_code == 401
    assert r.headers["WWW-Authenticate"] == "Bearer"


async def test_missing_token_rejected(client):
    assert (await client.get("/v1/runs")).status_code == 401


async def test_valid_forged_claims_only_work_with_real_secret(client):
    """Sanity check of the parametrized test above: the same claims signed
    with the right secret are accepted."""
    r = await client.get("/v1/runs", headers={"Authorization": f"Bearer {_forge()}"})
    assert r.status_code == 200


def test_issuer_tokens_expire():
    issuer = AccessTokenIssuer(SETTINGS.jwt_secret, issuer="i", audience="a", ttl_seconds=60,
                               clock=lambda: time.time() - 3600)
    token, _ = issuer.issue(Principal("u", "t", Role.ADMIN))
    with pytest.raises(jwt.ExpiredSignatureError):
        jwt.decode(token, SETTINGS.jwt_secret, algorithms=["HS256"], audience="a")


def test_short_secrets_refused():
    with pytest.raises(ValueError):
        AccessTokenIssuer("short", issuer="i", audience="a")


# ------------------------------------------------------- refresh tokens


async def test_refresh_rotates_tokens(client, alice):
    first = (await _login(client, "t1", "alice")).json()
    r = await client.post("/v1/auth/refresh", json={"refresh_token": first["refresh_token"]})
    assert r.status_code == 200
    second = r.json()
    assert second["refresh_token"] != first["refresh_token"]
    me = await client.get("/v1/auth/me", headers={"Authorization": f"Bearer {second['access_token']}"})
    assert me.status_code == 200


async def test_refresh_token_reuse_revokes_whole_family(client, alice):
    first = (await _login(client, "t1", "alice")).json()
    second = (await client.post("/v1/auth/refresh", json={"refresh_token": first["refresh_token"]})).json()
    # An attacker replays the stolen, already-rotated token ...
    r = await client.post("/v1/auth/refresh", json={"refresh_token": first["refresh_token"]})
    assert r.status_code == 401 and "reuse" in r.json()["detail"]
    # ... which also kills the legitimate client's current token.
    r = await client.post("/v1/auth/refresh", json={"refresh_token": second["refresh_token"]})
    assert r.status_code == 401
    # Other sessions (other families) survive.
    third = (await _login(client, "t1", "alice")).json()
    r = await client.post("/v1/auth/refresh", json={"refresh_token": third["refresh_token"]})
    assert r.status_code == 200


async def test_logout_revokes_refresh_token(client, alice):
    tokens = (await _login(client, "t1", "alice")).json()
    r = await client.post("/v1/auth/logout", json={"refresh_token": tokens["refresh_token"]})
    assert r.status_code == 204
    r = await client.post("/v1/auth/refresh", json={"refresh_token": tokens["refresh_token"]})
    assert r.status_code == 401


async def test_expired_refresh_token_rejected(client, alice, pool):
    tokens = (await _login(client, "t1", "alice")).json()
    await pool.execute("UPDATE refresh_tokens SET expires_at = now() - interval '1 second'")
    r = await client.post("/v1/auth/refresh", json={"refresh_token": tokens["refresh_token"]})
    assert r.status_code == 401


async def test_refresh_tokens_are_stored_hashed(client, alice, pool):
    tokens = (await _login(client, "t1", "alice")).json()
    stored = await pool.fetchval("SELECT token_hash FROM refresh_tokens")
    assert tokens["refresh_token"].encode() not in stored


async def test_disabled_user_cannot_login_or_refresh(client, alice, login_as):
    tokens = (await _login(client, "t1", "alice")).json()
    admin = await login_as("admin")
    r = await client.put(f"/v1/users/{alice['id']}/disabled", json={"disabled": True}, headers=admin)
    assert r.status_code == 204
    assert (await _login(client, "t1", "alice")).status_code == 401
    r = await client.post("/v1/auth/refresh", json={"refresh_token": tokens["refresh_token"]})
    assert r.status_code == 401


async def test_role_change_applies_on_refresh(client, alice, pool):
    tokens = (await _login(client, "t1", "alice")).json()
    await pool.execute("UPDATE users SET role='viewer' WHERE username='alice'")
    new = (await client.post("/v1/auth/refresh", json={"refresh_token": tokens["refresh_token"]})).json()
    me = await client.get("/v1/auth/me", headers={"Authorization": f"Bearer {new['access_token']}"})
    assert me.json()["role"] == "viewer"


# -------------------------------------------------------------------- RBAC

# (method, path, body) -> which roles may call it
ENDPOINTS = [
    ("GET", "/v1/runs", None, {"viewer", "operator", "admin"}),
    ("GET", "/v1/definitions", None, {"viewer", "operator", "admin"}),
    ("GET", "/v1/dlq", None, {"viewer", "operator", "admin"}),
    ("POST", "/v1/runs", {"workflow": "greet"}, {"operator", "admin"}),
    ("POST", "/v1/definitions", SPEC, {"admin"}),
    ("GET", "/v1/users", None, {"admin"}),
    ("POST", "/v1/users", {"username": "newbie", "password": PASSWORD, "role": "viewer"}, {"admin"}),
]


@pytest.mark.parametrize("role", ["viewer", "operator", "admin"])
async def test_rbac_matrix(client, login_as, role):
    admin = await login_as("admin")
    await client.post("/v1/definitions", json=SPEC, headers=admin)  # so POST /v1/runs can succeed
    hdrs = await login_as(role)
    for method, path, body, allowed in ENDPOINTS:
        r = await client.request(method, path, json=body, headers=hdrs)
        if role in allowed:
            assert r.status_code < 400, (role, method, path, r.status_code, r.text)
        else:
            assert r.status_code == 403, (role, method, path, r.status_code)


async def test_admin_manages_users_only_in_own_tenant(client, login_as):
    t1_admin = await login_as("admin", tenant="t1")
    t2_admin = await login_as("admin", tenant="t2")
    r = await client.post("/v1/users", json={"username": "bob", "password": PASSWORD, "role": "operator"},
                          headers=t1_admin)
    assert r.status_code == 201 and r.json()["tenant_id"] == "t1"
    names = {u["username"] for u in (await client.get("/v1/users", headers=t2_admin)).json()}
    assert "bob" not in names
    # t2's admin cannot disable t1's user.
    r = await client.put(f"/v1/users/{r.json()['id']}/disabled", json={"disabled": True}, headers=t2_admin)
    assert r.status_code == 404
    # Duplicate usernames conflict; short passwords are rejected.
    r = await client.post("/v1/users", json={"username": "bob", "password": PASSWORD, "role": "viewer"},
                          headers=t1_admin)
    assert r.status_code == 409
    r = await client.post("/v1/users", json={"username": "eve", "password": "short", "role": "viewer"},
                          headers=t1_admin)
    assert r.status_code == 422


# ------------------------------------------------------ browser (cookie) flow

CSRF = {"X-MT-CSRF": "1"}


async def _cookie_login(client, username="alice"):
    return await client.post("/v1/auth/login", json={
        "tenant": "t1", "username": username, "password": PASSWORD, "use_cookie": True})


async def test_cookie_login_hides_refresh_token_from_javascript(client, alice):
    r = await _cookie_login(client)
    assert r.status_code == 200
    assert "refresh_token" not in r.json() and r.json()["access_token"]
    cookie = r.headers["set-cookie"].lower()
    for attr in ("mt_refresh=", "httponly", "samesite=strict", "path=/v1/auth"):
        assert attr in cookie, cookie


async def test_cookie_refresh_requires_csrf_header_and_rotates(client, alice):
    await _cookie_login(client)
    old = client.cookies.get("mt_refresh")
    assert (await client.post("/v1/auth/refresh")).status_code == 403  # no CSRF header
    r = await client.post("/v1/auth/refresh", headers=CSRF)
    assert r.status_code == 200 and "refresh_token" not in r.json()
    assert client.cookies.get("mt_refresh") not in (None, old)
    me = await client.get("/v1/auth/me", headers={"Authorization": f"Bearer {r.json()['access_token']}"})
    assert me.json()["username"] == "alice"


async def test_cookie_logout_clears_session(client, alice):
    await _cookie_login(client)
    old = client.cookies.get("mt_refresh")
    assert (await client.post("/v1/auth/logout", headers=CSRF)).status_code == 204
    assert client.cookies.get("mt_refresh") is None
    client.cookies.set("mt_refresh", old, path="/v1/auth")  # attacker kept a copy
    assert (await client.post("/v1/auth/refresh", headers=CSRF)).status_code == 401


async def test_refresh_without_any_token_is_401(client):
    assert (await client.post("/v1/auth/refresh", headers=CSRF)).status_code == 401


# --------------------------------------------------------- reuse grace period


@pytest.fixture
async def grace_client(engine):
    import httpx

    from minitemporal.api import create_app

    app = create_app(engine, settings=replace(SETTINGS, refresh_reuse_grace=10))
    await app.state.auth.create_tenant("t1")
    await app.state.auth.create_user("t1", "alice", PASSWORD, "operator")
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as c:
        yield c


async def test_concurrent_refreshes_within_grace_do_not_log_out(grace_client):
    """Two tabs refresh with the same cookie at the same time: both must succeed."""
    tokens = (await _login(grace_client, "t1", "alice")).json()
    body = {"refresh_token": tokens["refresh_token"]}
    r1, r2 = await asyncio.gather(
        grace_client.post("/v1/auth/refresh", json=body),
        grace_client.post("/v1/auth/refresh", json=body),
    )
    assert (r1.status_code, r2.status_code) == (200, 200)
    for r in (r1, r2):  # both resulting sessions keep working
        nxt = await grace_client.post("/v1/auth/refresh", json={"refresh_token": r.json()["refresh_token"]})
        assert nxt.status_code == 200


async def test_grace_does_not_resurrect_logged_out_family(grace_client):
    tokens = (await _login(grace_client, "t1", "alice")).json()
    new = (await grace_client.post("/v1/auth/refresh", json={"refresh_token": tokens["refresh_token"]})).json()
    await grace_client.post("/v1/auth/logout", json={"refresh_token": new["refresh_token"]})
    r = await grace_client.post("/v1/auth/refresh", json={"refresh_token": tokens["refresh_token"]})
    assert r.status_code == 401


async def test_reuse_after_grace_still_revokes_family(grace_client, pool):
    tokens = (await _login(grace_client, "t1", "alice")).json()
    new = (await grace_client.post("/v1/auth/refresh", json={"refresh_token": tokens["refresh_token"]})).json()
    await pool.execute("UPDATE refresh_tokens SET rotated_at = now() - interval '1 minute'"
                       " WHERE rotated_at IS NOT NULL")
    r = await grace_client.post("/v1/auth/refresh", json={"refresh_token": tokens["refresh_token"]})
    assert r.status_code == 401 and "reuse" in r.json()["detail"]
    r = await grace_client.post("/v1/auth/refresh", json={"refresh_token": new["refresh_token"]})
    assert r.status_code == 401
