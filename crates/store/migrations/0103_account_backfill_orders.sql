-- Ordered/resumable remote profile backfill.
--
-- A profile can now be read in several orders (newest, oldest, most liked, most
-- boosted). Each order keeps its own durable state so paging one order never resets
-- the default outbox cursor, and a retry/rate-limit leaves a resumable cursor instead
-- of a terminal empty page.

ALTER TABLE status
    ADD COLUMN IF NOT EXISTS pin_rank integer;

CREATE INDEX IF NOT EXISTS status_pin_rank_idx
    ON status (account_id, pin_rank ASC NULLS LAST, pinned_at DESC)
    WHERE pinned_at IS NOT NULL AND deleted_at IS NULL;

CREATE TABLE IF NOT EXISTS account_backfill_order (
    account_id    text NOT NULL REFERENCES account (id) ON DELETE CASCADE,
    order_kind    text NOT NULL CHECK (order_kind IN ('newest', 'oldest', 'liked', 'boosted')),
    cursor        text,
    state         text NOT NULL DEFAULT 'pending'
                  CHECK (state IN ('pending', 'complete', 'failed')),
    failure_count integer NOT NULL DEFAULT 0,
    retry_after   timestamptz,
    last_error    text,
    updated_at    timestamptz NOT NULL DEFAULT now(),
    completed_at  timestamptz,
    PRIMARY KEY (account_id, order_kind)
);

CREATE INDEX IF NOT EXISTS account_backfill_order_pending_idx
    ON account_backfill_order (updated_at DESC)
    WHERE state <> 'complete';
