-- Prunable translation cache keyed by (content_hash, target_lang).
-- `last_accessed_at` lets `nodus-prune` evict cold translations after a retention window.

CREATE TABLE IF NOT EXISTS translations (
    content_hash      TEXT NOT NULL,
    target_lang       TEXT NOT NULL,
    detected_language TEXT,
    content           TEXT NOT NULL,
    spoiler           TEXT,
    provider          TEXT NOT NULL DEFAULT 'libretranslate',
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_accessed_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (content_hash, target_lang)
);

CREATE INDEX IF NOT EXISTS translations_last_accessed_idx
    ON translations (last_accessed_at ASC);
