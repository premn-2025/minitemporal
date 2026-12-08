"""Role-based access control: roles map to permission sets; endpoints require permissions."""

from __future__ import annotations

from enum import StrEnum

from .tokens import Role


class Permission(StrEnum):
    DEFINITIONS_READ = "definitions:read"
    DEFINITIONS_WRITE = "definitions:write"
    RUNS_READ = "runs:read"
    RUNS_WRITE = "runs:write"  # start / cancel
    DLQ_READ = "dlq:read"
    DLQ_WRITE = "dlq:write"  # replay
    USERS_ADMIN = "users:admin"


_VIEWER = frozenset({Permission.DEFINITIONS_READ, Permission.RUNS_READ, Permission.DLQ_READ})
_OPERATOR = _VIEWER | {Permission.RUNS_WRITE, Permission.DLQ_WRITE}
_ADMIN = frozenset(Permission)

ROLE_PERMISSIONS: dict[Role, frozenset[Permission]] = {
    Role.VIEWER: _VIEWER,
    Role.OPERATOR: _OPERATOR,
    Role.ADMIN: _ADMIN,
}


def has_permission(role: Role, permission: Permission) -> bool:
    return permission in ROLE_PERMISSIONS[role]
