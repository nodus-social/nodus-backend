-- Account roles and tags a Misskey profile publishes.
--
-- Misskey's `users/show` answer carries a `roles` array and the `badgeRoles` subset shown as
-- tags beside the name. They are kept on the account row beside `fields` and `emojis`:
-- every account read already selects the row, so a profile page carries its roles without
-- a second table join. Local accounts and Mastodon actors leave the default empty array.
ALTER TABLE account
    ADD COLUMN IF NOT EXISTS roles jsonb NOT NULL DEFAULT '[]'::jsonb;
