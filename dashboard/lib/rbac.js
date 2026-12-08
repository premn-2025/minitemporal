// Mirror of minitemporal/auth/rbac.py, used only to shape the UI (hide or
// disable controls). The API enforces every permission independently; the UI
// never relies on this for security.

const VIEWER = ["definitions:read", "runs:read", "dlq:read"];
const OPERATOR = [...VIEWER, "runs:write", "dlq:write"];
const ADMIN = [...OPERATOR, "definitions:write", "users:admin"];

export const ROLE_PERMISSIONS = {
  viewer: new Set(VIEWER),
  operator: new Set(OPERATOR),
  admin: new Set(ADMIN),
};

export function can(role, permission) {
  return ROLE_PERMISSIONS[role]?.has(permission) ?? false;
}

/** Lowest role that grants a permission, for "requires operator" hints. */
export function minimumRole(permission) {
  return ["viewer", "operator", "admin"].find((r) => can(r, permission)) ?? "admin";
}
