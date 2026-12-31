-- Indexes backing the image-proxy URL allowlist (`media_refs::url_referenced`).
--
-- The allowlist is an exact-URL lookup across every stored remote image reference, so
-- each source table gets an index matching the comparison the lookup runs: btree on the
-- scalar URL columns and expression indexes, GIN on the JSON arrays/documents that a
-- containment check probes.

CREATE INDEX IF NOT EXISTS account_avatar_url_idx
    ON account (avatar_url);

CREATE INDEX IF NOT EXISTS account_header_url_idx
    ON account (header_url);

CREATE INDEX IF NOT EXISTS account_emojis_gin_idx
    ON account USING gin (emojis);

CREATE INDEX IF NOT EXISTS account_roles_gin_idx
    ON account USING gin (roles);

CREATE INDEX IF NOT EXISTS account_avatar_decorations_gin_idx
    ON account USING gin (avatar_decorations);

CREATE INDEX IF NOT EXISTS account_style_public_regions_gin_idx
    ON account_style_public USING gin (regions);

CREATE INDEX IF NOT EXISTS custom_emoji_url_idx
    ON custom_emoji (url);

CREATE INDEX IF NOT EXISTS status_emoji_url_idx
    ON status_emoji (url);

CREATE INDEX IF NOT EXISTS media_attachment_remote_url_idx
    ON media_attachment ((meta->>'url'));

CREATE INDEX IF NOT EXISTS status_link_preview_image_idx
    ON status_link_preview ((card->>'image'));

CREATE INDEX IF NOT EXISTS status_link_preview_favicon_idx
    ON status_link_preview ((card->>'favicon'));

CREATE INDEX IF NOT EXISTS link_preview_url_image_idx
    ON link_preview_url ((card->>'image'));

CREATE INDEX IF NOT EXISTS link_preview_url_favicon_idx
    ON link_preview_url ((card->>'favicon'));

CREATE INDEX IF NOT EXISTS status_remote_reaction_emojis_nonempty_idx
    ON status (id)
    WHERE deleted_at IS NULL AND remote_reaction_emojis <> '{}'::jsonb;
