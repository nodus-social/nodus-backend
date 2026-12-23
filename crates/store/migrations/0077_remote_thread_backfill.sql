-- Lazy remote-thread backfill state.
--
-- Opening a remote post should show its conversation, not just the rows some delivery or
-- outbox walk happened to hold. The fetch of ancestors and replies is throttled per focal
-- status here rather than with columns on every `status` row query: a success is trusted
-- for fifteen minutes, and a failure is retried after one.
CREATE TABLE remote_thread_backfill (
    status_id  text PRIMARY KEY REFERENCES status (id) ON DELETE CASCADE,
    fetched_at timestamptz NOT NULL,
    failed     boolean NOT NULL DEFAULT false,
    last_error text
);
