-- Indexes backing the image-proxy allowlist's derived Misskey emoji checks and the
-- reaction-map repair sweep.
--
-- A Misskey local custom emoji URL (`https://{host}/emoji/{name}.webp`) can be derived
-- from either a reaction key (`remote_reactions`) or a `:name:` token in the status text.
-- The GIN jsonb_path_ops index serves the reaction-key existence probe, the trigram
-- indexes serve the `%:name:%` text match, `account(domain)` narrows the author lookup
-- to one origin, and the partial status index keeps the background repair sweep from
-- scanning the whole table for rows that have a reaction map at all.

CREATE INDEX IF NOT EXISTS status_remote_reactions_gin_idx
    ON status USING gin (remote_reactions jsonb_path_ops)
    WHERE deleted_at IS NULL;

CREATE INDEX IF NOT EXISTS status_content_trgm_idx
    ON status USING gin (content gin_trgm_ops);

CREATE INDEX IF NOT EXISTS status_spoiler_text_trgm_idx
    ON status USING gin (spoiler_text gin_trgm_ops);

CREATE INDEX IF NOT EXISTS account_domain_idx
    ON account (domain);

CREATE INDEX IF NOT EXISTS status_remote_reactions_repair_idx
    ON status (id DESC)
    WHERE deleted_at IS NULL AND NOT local AND remote_reactions <> '{}'::jsonb;
