-- Privacy-preserving known-network profile (truncated /24 or /48 prefixes + coarse device family only;
-- prunable by `nodus-prune` after 90 days) and suspicious-session quarantine flags to prevent
-- unrecognized sign-ins from revoking established sessions or app authorizations.

CREATE TABLE IF NOT EXISTS account_known_network (
    account_id    text NOT NULL REFERENCES account (id) ON DELETE CASCADE,
    ip_prefix     text NOT NULL,
    device_family text NOT NULL,
    first_seen_at timestamptz NOT NULL DEFAULT now(),
    last_seen_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (account_id, ip_prefix, device_family)
);

CREATE INDEX IF NOT EXISTS account_known_network_last_seen_idx
    ON account_known_network (last_seen_at ASC);

ALTER TABLE auth_session
    ADD COLUMN IF NOT EXISTS device_family text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS suspicious boolean NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS suspicious_reason text,
    ADD COLUMN IF NOT EXISTS verified_at timestamptz;

ALTER TABLE oauth_code
    ADD COLUMN IF NOT EXISTS suspicious boolean NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS suspicious_reason text;

ALTER TABLE oauth_token
    ADD COLUMN IF NOT EXISTS suspicious boolean NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS suspicious_reason text;
