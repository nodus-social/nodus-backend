ALTER TABLE account ADD COLUMN IF NOT EXISTS avatar_decorations JSONB NOT NULL DEFAULT '[]'::jsonb;
