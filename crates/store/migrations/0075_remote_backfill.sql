-- Lazy remote-profile backfill.
--
-- A remote account row is created by the first activity that mentions it, and that
-- activity carries a note, not a follower count. Until something asks the peer, its
-- profile page answers with the local columns alone: `0` followers, `0` posts, no fields,
-- which a reader cannot tell from an account that really is empty.
--
-- Every count, profile and cursor column is nullable and means "the peer never told us"
-- when NULL, which is what lets the DTO fall back to the local counters instead of claiming
-- `0`. The two timestamps are the request-throttle: a profile load asks again only once they
-- are stale, so a busy profile costs one fetch per window rather than one per view, and a
-- failed one waits out its own shorter window instead of asking on every reload.
ALTER TABLE account
    ADD COLUMN IF NOT EXISTS remote_followers_count bigint,
    ADD COLUMN IF NOT EXISTS remote_following_count bigint,
    ADD COLUMN IF NOT EXISTS remote_statuses_count bigint,
    -- When the actor document (with its collections, or the Misskey API) was last read, and
    -- whether that read failed. Both pairs of columns work the same way: a failure is
    -- retried sooner than a success expires, and a failure that would otherwise be answered
    -- as an empty profile is reported instead.
    ADD COLUMN IF NOT EXISTS remote_backfill_at timestamptz,
    ADD COLUMN IF NOT EXISTS remote_backfill_failed boolean NOT NULL DEFAULT false,
    -- When the outbox was last walked, and whether that walk failed part-way.
    ADD COLUMN IF NOT EXISTS remote_outbox_at timestamptz,
    ADD COLUMN IF NOT EXISTS remote_outbox_failed boolean NOT NULL DEFAULT false,
    -- The `next` page of the remote outbox, validated to the account's own origin before
    -- it is written. NULL means the outbox ended, or was never walked.
    ADD COLUMN IF NOT EXISTS remote_outbox_next text;
