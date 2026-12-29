-- Native boost graph: stores (status_id, account_id) edges independently of
-- whether a timeline wrapper status row was synthesized, plus remote backfill
-- progress so walks resume safely across restarts.

CREATE TABLE IF NOT EXISTS status_boost (
    status_id        text NOT NULL REFERENCES status (id) ON DELETE CASCADE,
    account_id       text NOT NULL REFERENCES account (id) ON DELETE CASCADE,
    boost_status_id  text REFERENCES status (id) ON DELETE SET NULL,
    activity_uri     text,
    local            boolean NOT NULL DEFAULT false,
    created_at       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (status_id, account_id)
);

CREATE INDEX IF NOT EXISTS status_boost_status_created_idx
    ON status_boost (status_id, created_at DESC, account_id DESC);

CREATE INDEX IF NOT EXISTS status_boost_account_created_idx
    ON status_boost (account_id, created_at DESC, status_id DESC);

CREATE INDEX IF NOT EXISTS status_boost_wrapper_idx
    ON status_boost (boost_status_id)
    WHERE boost_status_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS status_boost_backfill (
    status_id    text PRIMARY KEY REFERENCES status (id) ON DELETE CASCADE,
    next_cursor  text,
    completed_at timestamptz,
    updated_at   timestamptz NOT NULL DEFAULT now()
);

INSERT INTO status_boost (status_id, account_id, boost_status_id, activity_uri, local, created_at)
SELECT reblog_of_id, account_id, id, uri, local, created_at
FROM status
WHERE reblog_of_id IS NOT NULL
  AND deleted_at IS NULL
ON CONFLICT (status_id, account_id) DO NOTHING;
