//! The instance's runtime registration policy (`registration_policy` table).
//!
//! One singleton row describes whether registration is open, whether an account waits for
//! approval, whether an address must be confirmed, and whether invitation links may open a
//! closed instance. A missing row means "not configured yet": [`load`] answers the
//! deployment's defaults instead of inventing a policy, so startup flags keep working until
//! an administrator saves a row.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{FromRow, PgPool};

const COLUMNS: &str = "registrations_open, approval_required, require_email_confirmation, \
                       invites_enabled, updated_at, updated_by";

/// The effective registration policy.
#[allow(
    clippy::struct_excessive_bools,
    reason = "four independent policy switches, not states of one machine"
)]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, FromRow)]
pub struct RegistrationPolicy {
    pub registrations_open: bool,
    pub approval_required: bool,
    pub require_email_confirmation: bool,
    pub invites_enabled: bool,
    pub updated_at: DateTime<Utc>,
    pub updated_by: Option<String>,
}

impl RegistrationPolicy {
    /// The policy an unconfigured deployment serves: the two switches that have
    /// environment variables keep their configured defaults, approval is off, and
    /// invitation links are enabled.
    #[must_use]
    pub fn fallback(default_open: bool, default_require_email_confirmation: bool) -> Self {
        Self {
            registrations_open: default_open,
            approval_required: false,
            require_email_confirmation: default_require_email_confirmation,
            invites_enabled: true,
            updated_at: Utc::now(),
            updated_by: None,
        }
    }
}

/// Reads the singleton policy, falling back to the configured defaults when no row exists.
pub async fn load(
    pool: &PgPool,
    default_open: bool,
    default_require_email_confirmation: bool,
) -> Result<RegistrationPolicy, sqlx::Error> {
    let row = sqlx::query_as::<_, RegistrationPolicy>(&format!(
        "SELECT {COLUMNS} FROM registration_policy WHERE id"
    ))
    .fetch_optional(pool)
    .await?;
    Ok(row.unwrap_or_else(|| {
        RegistrationPolicy::fallback(default_open, default_require_email_confirmation)
    }))
}

/// Writes the singleton policy, creating the row on first save, and returns the stored row.
pub async fn save<'a>(
    pool: &PgPool,
    policy: &RegistrationPolicy,
    updated_by: impl Into<Option<&'a str>>,
) -> Result<RegistrationPolicy, sqlx::Error> {
    let updated_by = updated_by.into();
    sqlx::query_as::<_, RegistrationPolicy>(&format!(
        "INSERT INTO registration_policy \
             (id, registrations_open, approval_required, require_email_confirmation, \
              invites_enabled, updated_by, updated_at) \
         VALUES (true, $1, $2, $3, $4, $5, now()) \
         ON CONFLICT (id) DO UPDATE \
            SET registrations_open = EXCLUDED.registrations_open, \
                approval_required = EXCLUDED.approval_required, \
                require_email_confirmation = EXCLUDED.require_email_confirmation, \
                invites_enabled = EXCLUDED.invites_enabled, \
                updated_by = EXCLUDED.updated_by, \
                updated_at = now() \
         RETURNING {COLUMNS}"
    ))
    .bind(policy.registrations_open)
    .bind(policy.approval_required)
    .bind(policy.require_email_confirmation)
    .bind(policy.invites_enabled)
    .bind(updated_by)
    .fetch_one(pool)
    .await
}
