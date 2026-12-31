-- Cooldown state for on-demand re-federation of soft-deleted remote status links.
--
-- A pruned remote row keeps its id and canonical URI so a link to it can be resurrected
-- from the origin, but a dead link or a peer that does not answer must not trigger an
-- outbound fetch on every request. The state lives beside the status row rather than on
-- every status query: a failed attempt waits out the retry window, while a successful one
-- leaves the row live (and a later prune deletes it again immediately).
CREATE TABLE status_refetch (
    status_id    text PRIMARY KEY REFERENCES status (id) ON DELETE CASCADE,
    attempted_at timestamptz NOT NULL DEFAULT now(),
    failed       boolean NOT NULL DEFAULT false,
    last_error   text
);
