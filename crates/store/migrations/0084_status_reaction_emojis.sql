-- Custom emoji URLs the origin supplies for its reaction keys.
--
-- Misskey's `notes/show` answer carries a `reactionEmojis` map beside `reactions`: for a
-- custom emoji hosted on another instance the key is `name@host` and the value is the
-- picture URL on that instance's media host. The key's own host does not always serve the
-- `/emoji/{name}.webp` shortcut, so the origin's answer is kept beside the tally and
-- merged into the status's custom emoji on the way out.
ALTER TABLE status
    ADD COLUMN IF NOT EXISTS remote_reaction_emojis jsonb NOT NULL DEFAULT '{}'::jsonb;
