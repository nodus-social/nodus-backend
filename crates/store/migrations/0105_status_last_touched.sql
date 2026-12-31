-- Track local activity on cached statuses so remote prune ages rows by when this instance
-- last saw or touched them, not by the post's original publication time. Backfilled old
-- posts inserted now are fresh cache entries and must survive until they have been
-- untouched for the retention window.

ALTER TABLE status
    ADD COLUMN IF NOT EXISTS last_touched_at timestamptz NOT NULL DEFAULT now();

CREATE INDEX IF NOT EXISTS status_last_touched_idx
    ON status (last_touched_at, id)
    WHERE NOT local AND deleted_at IS NULL;
