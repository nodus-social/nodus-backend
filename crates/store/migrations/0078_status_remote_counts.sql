-- Remote status counts.
--
-- A remote note's favourites, boosts and replies live on its origin, not in this
-- instance's `favourite`/`status` rows: a Misskey note with 28 reactions and 15 renotes
-- was answering `0, 0, 0` because the local derived columns only count what this
-- instance holds. The remote counters are stored beside them rather than replacing them:
-- the local columns keep their meaning (the rows this instance can see, and what local
-- interactions recompute), while the DTO prefers the origin's total for a remote status
-- when one has been read.
--
-- Every count is nullable and means "the peer never told us" when NULL, so a peer that
-- publishes no counts falls back to the local counters instead of claiming `0`. The
-- timestamp and failure flag are the same throttle the profile backfill uses: a good
-- read expires after a TTL, a failed read is retried sooner, and a page read never asks
-- the same dead peer again on every request.
ALTER TABLE status
    ADD COLUMN IF NOT EXISTS remote_favourites_count bigint,
    ADD COLUMN IF NOT EXISTS remote_reblogs_count bigint,
    ADD COLUMN IF NOT EXISTS remote_replies_count bigint,
    ADD COLUMN IF NOT EXISTS remote_counts_at timestamptz,
    ADD COLUMN IF NOT EXISTS remote_counts_failed boolean NOT NULL DEFAULT false;
