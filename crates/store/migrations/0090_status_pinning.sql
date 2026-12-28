-- A status is pinned to its author's profile by recording when it was pinned.
-- NULL means unpinned; the pinning account is the status author.

ALTER TABLE status
    ADD COLUMN IF NOT EXISTS pinned_at timestamptz;

CREATE INDEX IF NOT EXISTS status_pinned_idx
    ON status (account_id, pinned_at DESC)
    WHERE pinned_at IS NOT NULL AND deleted_at IS NULL;
