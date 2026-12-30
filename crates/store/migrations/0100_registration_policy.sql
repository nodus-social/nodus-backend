-- The instance's registration policy: one row edited by administrators at runtime.
--
-- The row is optional by design: when it is absent, callers fall back to the configured
-- environment defaults, so an existing deployment keeps its behavior until an
-- administrator saves a policy.

CREATE TABLE IF NOT EXISTS registration_policy (
    id                        BOOLEAN PRIMARY KEY DEFAULT true CHECK (id),
    registrations_open        BOOLEAN NOT NULL DEFAULT false,
    approval_required         BOOLEAN NOT NULL DEFAULT false,
    require_email_confirmation BOOLEAN NOT NULL DEFAULT false,
    invites_enabled           BOOLEAN NOT NULL DEFAULT true,
    updated_at                TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_by                TEXT REFERENCES account(id) ON DELETE SET NULL
);
