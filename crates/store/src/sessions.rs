//! Browser sessions a reader can see and sign out.
//!
//! The login page writes these rows; the settings API lists and removes them. The token
//! digest stays on the row so a request can name its own session without trusting a flag
//! the client sent.

use chrono::{DateTime, Utc};
use sqlx::{FromRow, PgPool};

#[derive(Debug, Clone, FromRow)]
pub struct SessionRow {
    pub id: String,
    /// The digest of the cookie that made this session. Never serialised.
    pub token_hash: String,
    pub created_at: DateTime<Utc>,
    pub last_used_at: Option<DateTime<Utc>>,
    pub user_agent: String,
    pub ip: Option<String>,
    pub suspicious: bool,
    pub suspicious_reason: Option<String>,
    pub verified_at: Option<DateTime<Utc>>,
}

/// Sessions that can still be presented, newest first.
pub async fn list(pool: &PgPool, account_id: &str) -> Result<Vec<SessionRow>, sqlx::Error> {
    sqlx::query_as::<_, SessionRow>(
        "SELECT id, token_hash, created_at, last_used_at, user_agent, ip, \
                suspicious, suspicious_reason, verified_at \
         FROM auth_session WHERE account_id = $1 AND expires_at > now() \
         ORDER BY created_at DESC",
    )
    .bind(account_id)
    .fetch_all(pool)
    .await
}

/// Returns a refusal message when revoking other sessions or authorizations from this
/// caller should be blocked to protect the account from an unrecognized sign-in.
pub async fn revocation_block_reason(
    pool: &PgPool,
    account_id: &str,
    bearer_digest: Option<&str>,
    cookie_digest: Option<&str>,
    caller_ip_prefix: Option<&str>,
) -> Result<Option<&'static str>, sqlx::Error> {
    const QUARANTINED_MSG: &str = "Revoking other sessions or apps is blocked for 24 hours from an unrecognized sign-in. Confirm this session on /auth/account or revoke from a trusted device.";
    const RAPID_NETWORK_MSG: &str = "Revoking other sessions from an unrecognized network while another network is active is blocked. Confirm your session on /auth/account or revoke from your usual network.";

    if let Some(digest) = bearer_digest {
        let blocked: bool = sqlx::query_scalar(
            "SELECT EXISTS ( \
                SELECT 1 FROM oauth_token \
                WHERE account_id = $1 AND token_hash = $2 AND revoked_at IS NULL \
                  AND suspicious = true AND created_at > now() - interval '24 hours' \
            )",
        )
        .bind(account_id)
        .bind(digest)
        .fetch_one(pool)
        .await?;
        if blocked {
            return Ok(Some(QUARANTINED_MSG));
        }
    }

    if let Some(digest) = cookie_digest {
        let blocked: bool = sqlx::query_scalar(
            "SELECT EXISTS ( \
                SELECT 1 FROM auth_session \
                WHERE account_id = $1 AND token_hash = $2 AND expires_at > now() \
                  AND suspicious = true AND verified_at IS NULL \
                  AND created_at > now() - interval '24 hours' \
            )",
        )
        .bind(account_id)
        .bind(digest)
        .fetch_one(pool)
        .await?;
        if blocked {
            return Ok(Some(QUARANTINED_MSG));
        }
    }

    if let Some(prefix) = caller_ip_prefix {
        let has_known: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM account_known_network WHERE account_id = $1)",
        )
        .bind(account_id)
        .fetch_one(pool)
        .await?;
        if has_known {
            let prefix_known: bool = sqlx::query_scalar(
                "SELECT EXISTS ( \
                    SELECT 1 FROM account_known_network \
                    WHERE account_id = $1 AND ip_prefix = $2 \
                )",
            )
            .bind(account_id)
            .bind(prefix)
            .fetch_one(pool)
            .await?;
            if !prefix_known {
                let other_active: bool = sqlx::query_scalar(
                    "SELECT EXISTS ( \
                        SELECT 1 FROM auth_session \
                        WHERE account_id = $1 AND expires_at > now() \
                          AND ip IS NOT NULL AND ip <> $2 \
                          AND COALESCE(last_used_at, created_at) > now() - interval '10 minutes' \
                    )",
                )
                .bind(account_id)
                .bind(prefix)
                .fetch_one(pool)
                .await?;
                if other_active {
                    return Ok(Some(RAPID_NETWORK_MSG));
                }
            }
        }
    }

    Ok(None)
}

/// Removes one session of this account. `false` means no such row for this account.
pub async fn revoke(pool: &PgPool, account_id: &str, id: &str) -> Result<bool, sqlx::Error> {
    let result = sqlx::query("DELETE FROM auth_session WHERE id = $1 AND account_id = $2")
        .bind(id)
        .bind(account_id)
        .execute(pool)
        .await?;
    Ok(result.rows_affected() > 0)
}

/// Removes every session except `keep`, the caller's own.
pub async fn revoke_others(
    pool: &PgPool,
    account_id: &str,
    keep: &str,
) -> Result<u64, sqlx::Error> {
    let result = sqlx::query("DELETE FROM auth_session WHERE account_id = $1 AND id <> $2")
        .bind(account_id)
        .bind(keep)
        .execute(pool)
        .await?;
    Ok(result.rows_affected())
}

/// Removes every session of the account, including the caller's.
pub async fn revoke_all(pool: &PgPool, account_id: &str) -> Result<u64, sqlx::Error> {
    let result = sqlx::query("DELETE FROM auth_session WHERE account_id = $1")
        .bind(account_id)
        .execute(pool)
        .await?;
    Ok(result.rows_affected())
}
