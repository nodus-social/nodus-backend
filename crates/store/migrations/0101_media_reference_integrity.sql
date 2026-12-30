-- Harden the media dependency graph:
--   * constrain `media_reference.holder_kind` to the holder kinds the graph validates;
--   * add indexes for custom-emoji holder and status link-preview lookups;
--   * index remote attachment metadata for orphan sweeps.
--
-- `status_link_preview` is the holder kind for a status's own persisted preview card, so a
-- card can keep its local `/media/{id}` image/favicon referenced even after the shared
-- seven-day `link_preview_url` cache entry expires.

DELETE FROM media_reference
 WHERE holder_kind NOT IN (
     'status_emoji',
     'status_reaction_emoji',
     'account_emoji',
     'account_role_icon',
     'account_decoration',
     'link_preview_image',
     'custom_emoji',
     'status_link_preview'
 );

ALTER TABLE media_reference
    DROP CONSTRAINT IF EXISTS media_reference_holder_kind_check;

ALTER TABLE media_reference
    ADD CONSTRAINT media_reference_holder_kind_check
    CHECK (holder_kind IN (
        'status_emoji',
        'status_reaction_emoji',
        'account_emoji',
        'account_role_icon',
        'account_decoration',
        'link_preview_image',
        'custom_emoji',
        'status_link_preview'
    ));

CREATE INDEX IF NOT EXISTS status_link_preview_url_idx
    ON status_link_preview (url);

CREATE INDEX IF NOT EXISTS custom_emoji_holder_ref_idx
    ON custom_emoji ((host || ':' || shortcode), media_id)
    WHERE media_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS media_attachment_remote_orphan_idx
    ON media_attachment (created_at, id)
    WHERE remote;
