-- Distinguish "rotated" (replaced by a newer token) from "revoked" (logout,
-- reuse detection, disabled user). Only recently *rotated* tokens qualify for
-- the reuse grace period that absorbs benign races (two tabs refreshing at once).
ALTER TABLE refresh_tokens ADD COLUMN rotated_at timestamptz;
