-- Link previews: the card a status paints for the first meaningful link it contains.
--
-- A card is stored per status so every surface can read it in one batch instead of
-- fetching the remote page while rendering a timeline. The URL-level table caches the
-- same card across posts that share a link, so a popular URL is fetched once per TTL.
-- `failed` marks a read that did not complete; a failed row is retried sooner than a
-- successful one expires and still carries the last usable (or fallback) card.
CREATE TABLE link_preview_url (
    url        text PRIMARY KEY,
    card       jsonb NOT NULL CHECK (jsonb_typeof(card) = 'object'),
    fetched_at timestamptz NOT NULL DEFAULT now(),
    failed     boolean NOT NULL DEFAULT false
);

CREATE INDEX link_preview_url_fetched_idx ON link_preview_url (fetched_at);

CREATE TABLE status_link_preview (
    status_id  text PRIMARY KEY REFERENCES status (id) ON DELETE CASCADE,
    url        text NOT NULL,
    card       jsonb NOT NULL CHECK (jsonb_typeof(card) = 'object'),
    fetched_at timestamptz NOT NULL DEFAULT now(),
    failed     boolean NOT NULL DEFAULT false
);

CREATE INDEX status_link_preview_fetched_idx ON status_link_preview (fetched_at);
