-- Phase 2: tenants, users, refresh tokens.

CREATE TABLE tenants (
    id                  text        PRIMARY KEY,
    name                text        NOT NULL,
    -- Token bucket parameters for starting workflow runs.
    rate_limit_per_sec  double precision NOT NULL DEFAULT 10 CHECK (rate_limit_per_sec >= 0),
    rate_limit_burst    integer     NOT NULL DEFAULT 20 CHECK (rate_limit_burst >= 1),
    created_at          timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE users (
    id             uuid        PRIMARY KEY,
    tenant_id      text        NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    username       text        NOT NULL,
    password_hash  text        NOT NULL,
    role           text        NOT NULL CHECK (role IN ('admin', 'operator', 'viewer')),
    disabled       boolean     NOT NULL DEFAULT false,
    created_at     timestamptz NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, username)
);

-- Refresh tokens are opaque random strings; only their SHA-256 is stored, so a
-- database leak does not leak usable tokens. Tokens rotate on every use and
-- share a family_id: presenting an already-rotated token revokes the family.
CREATE TABLE refresh_tokens (
    id           uuid        PRIMARY KEY,
    user_id      uuid        NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    family_id    uuid        NOT NULL,
    token_hash   bytea       NOT NULL UNIQUE,
    expires_at   timestamptz NOT NULL,
    revoked_at   timestamptz,
    created_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX refresh_tokens_family ON refresh_tokens (family_id);
