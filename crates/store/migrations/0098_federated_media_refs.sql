-- First-class federated media deduplication and cross-surface reference tracking.
--
-- External attachments, avatars, headers, custom emojis, role icons, avatar decorations,
-- and link preview images are ingested into `media_attachment` (`remote = false`) and
-- served from `/media/{id}`. `federated_media_source` maps each canonical remote URL to
-- its ingested local row so re-references avoid redundant downloads. `media_reference`
-- tracks non-attachment holders (posts/reactions using an emoji, accounts using an
-- emoji/role icon/decoration, link previews using an image) so orphan pruning keeps
-- any media row still used by at least one live holder.

CREATE TABLE IF NOT EXISTS federated_media_source (
    remote_url text PRIMARY KEY,
    media_id   text NOT NULL REFERENCES media_attachment (id) ON DELETE CASCADE,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS federated_media_source_media_idx
    ON federated_media_source (media_id);

CREATE TABLE IF NOT EXISTS media_reference (
    media_id    text NOT NULL REFERENCES media_attachment (id) ON DELETE CASCADE,
    holder_kind text NOT NULL,
    holder_id   text NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (media_id, holder_kind, holder_id)
);

CREATE INDEX IF NOT EXISTS media_reference_holder_idx
    ON media_reference (holder_kind, holder_id);

ALTER TABLE custom_emoji
    ADD COLUMN IF NOT EXISTS media_id text REFERENCES media_attachment (id) ON DELETE SET NULL;

CREATE INDEX IF NOT EXISTS custom_emoji_media_idx
    ON custom_emoji (media_id)
    WHERE media_id IS NOT NULL;
