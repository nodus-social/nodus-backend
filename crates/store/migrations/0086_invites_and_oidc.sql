-- Invitations and external OIDC identity bindings.

CREATE TABLE IF NOT EXISTS invites (
    id          TEXT PRIMARY KEY,
    code        TEXT NOT NULL UNIQUE,
    created_by  TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    max_uses    INTEGER NOT NULL DEFAULT 1 CHECK (max_uses > 0),
    uses        INTEGER NOT NULL DEFAULT 0 CHECK (uses >= 0),
    expires_at  TIMESTAMPTZ,
    note        TEXT NOT NULL DEFAULT '',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS invites_created_at_idx ON invites (created_at DESC);

CREATE TABLE IF NOT EXISTS oidc_identities (
    issuer      TEXT NOT NULL,
    subject     TEXT NOT NULL,
    account_id  TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    email       TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (issuer, subject)
);

CREATE INDEX IF NOT EXISTS oidc_identities_account_idx ON oidc_identities (account_id);
