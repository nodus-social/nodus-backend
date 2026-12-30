-- Nodus Sync Protocol v1 extensions: payload tiers and lease pacing caps.
-- Additive only: existing rows default to inline_compact / 16 KiB / unpaced.

ALTER TABLE sync_lease
    ADD COLUMN IF NOT EXISTS payload_tier TEXT NOT NULL DEFAULT 'inline_compact';

ALTER TABLE sync_lease
    ADD COLUMN IF NOT EXISTS max_inline_bytes INTEGER NOT NULL DEFAULT 16384;

ALTER TABLE sync_lease
    ADD COLUMN IF NOT EXISTS max_events_per_sec INTEGER;

ALTER TABLE sync_lease
    ADD COLUMN IF NOT EXISTS max_bytes_per_sec INTEGER;
