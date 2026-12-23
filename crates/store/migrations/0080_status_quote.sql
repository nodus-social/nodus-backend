-- Quote posts: a status can quote one other status.
--
-- The quoted note is usually a remote note that was fetched when the quote arrived. When
-- that fetch fails (or the target is not stored yet), the row still records the URI so the
-- relation survives and can resolve later without re-ingesting the quoting note. The target
-- is nullable and `SET NULL` so pruning one post never deletes the post that quoted it;
-- the quoting status owns its relation and deleting it cascades.
CREATE TABLE status_quote (
    status_id        text PRIMARY KEY REFERENCES status (id) ON DELETE CASCADE,
    quoted_status_id text REFERENCES status (id) ON DELETE SET NULL,
    quoted_uri       text NOT NULL,
    created_at       timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT status_quote_not_self
        CHECK (quoted_status_id IS NULL OR quoted_status_id <> status_id)
);

CREATE INDEX status_quote_target_idx ON status_quote (quoted_status_id)
    WHERE quoted_status_id IS NOT NULL;
CREATE INDEX status_quote_uri_idx ON status_quote (quoted_uri);
