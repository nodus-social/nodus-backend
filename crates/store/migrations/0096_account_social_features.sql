ALTER TABLE account
    ADD COLUMN IF NOT EXISTS followers_visibility text NOT NULL DEFAULT 'public',
    ADD COLUMN IF NOT EXISTS following_visibility text NOT NULL DEFAULT 'public',
    ADD COLUMN IF NOT EXISTS is_cat boolean NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS online_status text NOT NULL DEFAULT 'unknown',
    ADD COLUMN IF NOT EXISTS online_status_visibility text NOT NULL DEFAULT 'public',
    ADD COLUMN IF NOT EXISTS last_active_at timestamptz;

ALTER TABLE custom_emoji
    ADD COLUMN IF NOT EXISTS owner_account_id text REFERENCES account(id) ON DELETE CASCADE;

CREATE INDEX IF NOT EXISTS custom_emoji_owner_idx
    ON custom_emoji (owner_account_id)
    WHERE owner_account_id IS NOT NULL;
