-- Remote account custom emoji.
--
-- An actor document declares custom emoji in its `tag` array so a profile can swap a
-- shortcode such as `:nsfw:` for the peer's image in the display name, bio and fields.
-- They are kept beside `fields` on the account row: every account read already selects
-- the row, so a profile page carries its emoji without a second table join.
ALTER TABLE account
    ADD COLUMN IF NOT EXISTS emojis jsonb NOT NULL DEFAULT '[]'::jsonb;
