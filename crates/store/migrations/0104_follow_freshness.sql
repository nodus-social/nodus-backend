-- Last time a followed remote account was checked for newer posts.
--
-- The freshness worker rotates over followed remote accounts ordered by when they were
-- last checked, so a deployment with more accounts than one tick's batch covers everyone
-- without hammering the same peers, and two API replicas sharing the database agree on
-- whose turn it is.

CREATE TABLE follow_freshness (
    account_id  text PRIMARY KEY REFERENCES account (id) ON DELETE CASCADE,
    checked_at  timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX follow_freshness_checked_idx ON follow_freshness (checked_at);
