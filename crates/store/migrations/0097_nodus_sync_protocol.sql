-- Nodus Sync Protocol v1 (nodus.sync.v1):
--   * sync_meta: monotonic log_floor_seq advanced atomically when sync_event compacts.
--   * sync_entity_version: authoritative per-entity version & tombstone state on provider.
--   * sync_event: 7-day append-only mutation log for Level 2 streaming & delta catch-up.
--   * sync_lease: active provider leases and AP push suppression flags.
--   * sync_subscription: listener peer subscriptions, leases, and durable cursors.
--   * sync_remote_version: listener version & tombstone tracking for idempotent dedup.

CREATE TABLE IF NOT EXISTS sync_meta (
    id            SMALLINT PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    log_floor_seq BIGINT NOT NULL DEFAULT 0,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO sync_meta (id, log_floor_seq)
VALUES (1, 0)
ON CONFLICT (id) DO NOTHING;

CREATE TABLE IF NOT EXISTS sync_entity_version (
    entity_kind TEXT NOT NULL,
    entity_uri  TEXT NOT NULL,
    actor_uri   TEXT,
    origin_host TEXT NOT NULL,
    version     BIGINT NOT NULL DEFAULT 1,
    tombstoned  BOOLEAN NOT NULL DEFAULT false,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (entity_kind, entity_uri)
);

CREATE INDEX IF NOT EXISTS idx_sync_entity_version_origin
    ON sync_entity_version (origin_host, entity_kind, updated_at DESC);

CREATE TABLE IF NOT EXISTS sync_event (
    seq         BIGSERIAL PRIMARY KEY,
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    scope       TEXT NOT NULL,
    op          TEXT NOT NULL,
    entity_kind TEXT NOT NULL,
    entity_uri  TEXT NOT NULL,
    actor_uri   TEXT,
    origin_host TEXT NOT NULL,
    version     BIGINT NOT NULL,
    payload     JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS idx_sync_event_occurred_at
    ON sync_event (occurred_at);

CREATE INDEX IF NOT EXISTS idx_sync_event_actor_seq
    ON sync_event (actor_uri, seq)
    WHERE actor_uri IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_sync_event_origin_scope_seq
    ON sync_event (origin_host, scope, seq);

CREATE TABLE IF NOT EXISTS sync_lease (
    id               TEXT PRIMARY KEY,
    peer_domain      TEXT NOT NULL,
    granted_scopes   TEXT[] NOT NULL,
    filter           JSONB NOT NULL,
    batch_window_ms  INTEGER NOT NULL DEFAULT 0,
    suppress_ap_push BOOLEAN NOT NULL DEFAULT false,
    cursor_seq       BIGINT NOT NULL DEFAULT 0,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at       TIMESTAMPTZ NOT NULL,
    revoked_at       TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_sync_lease_peer_active
    ON sync_lease (peer_domain, expires_at)
    WHERE revoked_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_sync_lease_ap_suppress
    ON sync_lease (peer_domain, expires_at)
    WHERE revoked_at IS NULL AND suppress_ap_push = true;

CREATE TABLE IF NOT EXISTS sync_subscription (
    peer_domain        TEXT PRIMARY KEY,
    base_url           TEXT NOT NULL,
    conformance        TEXT NOT NULL DEFAULT 'stream',
    lease_id           TEXT,
    granted_scopes     TEXT[] NOT NULL DEFAULT '{}',
    filter             JSONB NOT NULL DEFAULT '{}'::jsonb,
    suppress_ap_push   BOOLEAN NOT NULL DEFAULT false,
    last_applied_seq   BIGINT NOT NULL DEFAULT 0,
    lease_expires_at   TIMESTAMPTZ,
    last_synced_at     TIMESTAMPTZ,
    last_reconciled_at TIMESTAMPTZ,
    status             TEXT NOT NULL DEFAULT 'active',
    last_error         TEXT,
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS sync_remote_version (
    peer_domain TEXT NOT NULL,
    entity_kind TEXT NOT NULL,
    entity_uri  TEXT NOT NULL,
    actor_uri   TEXT,
    version     BIGINT NOT NULL,
    tombstoned  BOOLEAN NOT NULL DEFAULT false,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (peer_domain, entity_kind, entity_uri)
);

CREATE INDEX IF NOT EXISTS idx_sync_remote_version_peer_kind
    ON sync_remote_version (peer_domain, entity_kind);
