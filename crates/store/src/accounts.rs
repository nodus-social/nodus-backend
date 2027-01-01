//! Accounts and token verification.
//!
//! Token verification is here rather than in a middleware crate because the same
//! query answers two questions that must not disagree: *who is this* and *what may
//! they do*. A suspended account's token is rejected in the same predicate that
//! resolves its scopes.

use chrono::{DateTime, Utc};
use serde_json::{Map, Value};
use sqlx::{FromRow, PgPool};

use nodus_server_core::client_metadata::{validate_key, ClientMetadataError};
use nodus_server_core::limits::{
    CLIENT_METADATA_MAX_BYTES, CLIENT_METADATA_MAX_KEYS, PAGE_MAX_ACCOUNTS,
};
use nodus_server_core::{Id, PageOrder, PageParams, PageSize};

/// A row of `account`, with `citext` cast to `text`.
///
/// The cast is not cosmetic: sqlx has no codec for `citext`, and a `String` column
/// read through a `citext` OID fails at runtime rather than at compile time.
#[derive(Debug, Clone, PartialEq, FromRow)]
#[allow(clippy::struct_excessive_bools)]
pub struct AccountRow {
    pub id: String,
    pub username: String,
    pub domain: Option<String>,
    pub display_name: String,
    pub note: String,
    pub avatar_ref: Option<String>,
    pub header_ref: Option<String>,
    pub avatar_url: Option<String>,
    pub header_url: Option<String>,
    /// The preferred language tag a peer published (`lang`), when one was stored.
    pub language: Option<String>,
    /// The free-form location a peer published, when one was stored.
    pub location: Option<String>,
    /// The birthday a peer published, in its own spelling (Misskey uses `YYYY-MM-DD`).
    pub birthday: Option<String>,
    /// Blurhash placeholders for the avatar and header image, when a peer published them.
    pub avatar_blurhash: Option<String>,
    pub banner_blurhash: Option<String>,
    pub fields: Value,
    /// Custom emoji the account's actor document published, stored as a JSONB array of
    /// `{shortcode, url}`. Local accounts start empty; remote actors replace it on refresh.
    pub emojis: Value,
    /// Roles/tags a profile carries, stored as a JSONB array of
    /// `{name, color, icon_url, icon_blurhash, description, badge}`. Remote accounts get them from the
    /// actor document or Misskey's `users/show`; local accounts carry the tags their
    /// owner set through `update_credentials`.
    pub roles: Value,
    /// Avatar decorations a profile carries (e.g. Misskey's `avatarDecorations`), stored
    /// as a JSONB array preserving duplicate decoration ids.
    pub avatar_decorations: Value,
    pub followers_visibility: String,
    pub following_visibility: String,
    pub is_cat: bool,
    pub online_status: String,
    pub online_status_visibility: String,
    pub last_active_at: Option<DateTime<Utc>>,
    pub client_metadata: Value,
    pub locked: bool,
    pub bot: bool,
    pub local: bool,
    pub uri: Option<String>,
    pub inbox_url: Option<String>,
    pub shared_inbox_url: Option<String>,
    pub public_key_pem: Option<String>,
    pub private_key_pem: Option<String>,
    pub discoverable: bool,
    pub indexable: bool,
    pub admin: bool,
    /// `none`, `moderator` or `admin`. The role decides which doors open; the token's
    /// scopes say what may be done once one does. `admin` above is kept as its mirror.
    pub staff_role: String,
    pub approved: bool,
    pub lossless_images_default: bool,
    pub lossless_videos_default: bool,
    pub lossless_images_allowed: bool,
    pub lossless_videos_allowed: bool,
    pub followers_count: i64,
    pub following_count: i64,
    pub statuses_count: i64,
    /// What a remote account publishes about itself, when a backfill has read it.
    ///
    /// `None` is "the peer never told us", which is not `0`: the counters above hold only
    /// what this instance has stored, so the DTO prefers these for a remote account and
    /// falls back to the stored columns when they are absent.
    pub remote_followers_count: Option<i64>,
    pub remote_following_count: Option<i64>,
    pub remote_statuses_count: Option<i64>,
    /// When the actor document (and its collections, or the Misskey API) was last read,
    /// and whether that read failed. A failed read is retried sooner than a good one
    /// expires, so a dead peer does not cost every reload its full fetch budget.
    pub remote_backfill_at: Option<DateTime<Utc>>,
    pub remote_backfill_failed: bool,
    /// When the account's outbox was last walked, and whether that walk failed part-way.
    /// A failed walk is retried sooner than a successful one expires.
    pub remote_outbox_at: Option<DateTime<Utc>>,
    pub remote_outbox_failed: bool,
    /// The `next` page of the remote outbox, validated to the account's own origin before
    /// it is stored. `None` means the outbox ended, or was never walked.
    pub remote_outbox_next: Option<String>,
    /// Whether the remote history walk reached the end of the source once. Reported totals
    /// may include hidden/deleted notes, so a count shortfall alone is not missing history.
    pub remote_history_complete: bool,
    pub last_status_at: Option<DateTime<Utc>>,
    pub suspended_at: Option<DateTime<Utc>>,
    pub silenced_at: Option<DateTime<Utc>>,
    /// The account's media is marked sensitive without restricting the account itself.
    pub sensitized_at: Option<DateTime<Utc>>,
    pub moved_to: Option<String>,
    pub also_known_as: Vec<String>,
    pub deleted_at: Option<DateTime<Utc>>,
    pub purge_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
}

pub(crate) const ACCOUNT_COLUMNS_ALIASED: &str = "a.id, a.username::text AS username, a.domain::text AS domain, \
     a.display_name, a.note, a.avatar_ref, a.header_ref, a.avatar_url, a.header_url, \
     a.language, a.location, a.birthday, a.avatar_blurhash, a.banner_blurhash, \
     a.fields, a.emojis, a.roles, a.avatar_decorations, \
     a.followers_visibility, a.following_visibility, a.is_cat, a.online_status, a.online_status_visibility, a.last_active_at, \
     a.client_metadata, a.locked, a.bot, a.local, a.uri, \
     a.inbox_url, a.shared_inbox_url, a.public_key_pem, a.private_key_pem, a.discoverable, a.indexable, a.admin, a.staff_role, a.approved, \
     a.lossless_images_default, a.lossless_videos_default, a.lossless_images_allowed, \
     a.lossless_videos_allowed, a.followers_count, a.following_count, a.statuses_count, \
     a.remote_followers_count, a.remote_following_count, a.remote_statuses_count, \
     a.remote_backfill_at, a.remote_backfill_failed, a.remote_outbox_at, a.remote_outbox_failed, \
     a.remote_outbox_next, a.remote_history_complete, \
     a.last_status_at, a.suspended_at, a.silenced_at, a.sensitized_at, a.moved_to, a.also_known_as, \
     a.deleted_at, a.purge_at, a.created_at";

pub(crate) const ACCOUNT_COLUMNS: &str = "id, username::text AS username, domain::text AS domain, \
     display_name, note, avatar_ref, header_ref, avatar_url, header_url, \
     language, location, birthday, avatar_blurhash, banner_blurhash, \
     fields, emojis, roles, avatar_decorations, \
     followers_visibility, following_visibility, is_cat, online_status, online_status_visibility, last_active_at, \
     client_metadata, locked, bot, local, uri, \
     inbox_url, shared_inbox_url, public_key_pem, private_key_pem, discoverable, indexable, admin, staff_role, approved, \
     lossless_images_default, lossless_videos_default, lossless_images_allowed, \
     lossless_videos_allowed, followers_count, following_count, statuses_count, \
     remote_followers_count, remote_following_count, remote_statuses_count, \
     remote_backfill_at, remote_backfill_failed, remote_outbox_at, remote_outbox_failed, \
     remote_outbox_next, remote_history_complete, \
     last_status_at, suspended_at, silenced_at, sensitized_at, moved_to, also_known_as, deleted_at, purge_at, created_at";

impl crate::Store {
    /// One account by id, local or remote.
    ///
    /// This is for a *single subject*: the token's own account, the actor a request
    /// addresses, an authorisation target. For a page, ask for its authors once:
    /// [`Store::batch`] with [`Batch::accounts`](crate::Batch::accounts). Looping this
    /// call over a page's rows is the per-row read the store no longer accepts — it
    /// compiles only as a deliberate, visible exception.
    ///
    /// # Errors
    ///
    /// A database error, unchanged.
    pub async fn account(&self, id: &str) -> Result<Option<AccountRow>, sqlx::Error> {
        by_id(&self.pool, id).await
    }
}

/// A token verified against an account.
#[derive(Debug, Clone, FromRow)]
pub struct Authenticated {
    #[sqlx(flatten)]
    pub account: AccountRow,
    pub scopes: Vec<String>,
}

impl Authenticated {
    /// Mastodon's scopes are hierarchical: `write` implies `write:statuses`. A token
    /// without the exact scope but with its family is accepted, which is what clients
    /// that request only `write` expect.
    #[must_use]
    pub fn allows(&self, scope: &str) -> bool {
        self.scopes.iter().any(|granted| {
            granted == scope
                || granted == "read write follow push"
                || (scope.starts_with(granted.as_str())
                    && scope
                        .get(granted.len()..)
                        .is_some_and(|rest| rest.starts_with(':')))
        })
    }
}

/// Resolves a bearer token by its SHA-256 digest, refusing a restricted account.
pub async fn verify_token(
    pool: &PgPool,
    token_hash: &str,
) -> Result<Option<Authenticated>, sqlx::Error> {
    let sql = format!(
        "SELECT {ACCOUNT_COLUMNS_ALIASED}, t.scopes FROM oauth_token t \
         JOIN account a ON a.id = t.account_id \
         WHERE t.token_hash = $1 AND t.revoked_at IS NULL AND a.suspended_at IS NULL \
           AND a.deleted_at IS NULL AND a.approved"
    );
    resolve_token(pool, &sql, token_hash).await
}

/// The same resolution with the state predicates dropped.
///
/// Only the appeal endpoints use this: a suspended or refused person still owns the
/// token and must be able to read and answer their own appeal, while every other route
/// keeps refusing the token through [`verify_token`]. Silence never blocked the token in
/// the first place, so this only widens it for suspension and refusal.
pub async fn verify_token_any_state(
    pool: &PgPool,
    token_hash: &str,
) -> Result<Option<Authenticated>, sqlx::Error> {
    let sql = format!(
        "SELECT {ACCOUNT_COLUMNS_ALIASED}, t.scopes FROM oauth_token t \
         JOIN account a ON a.id = t.account_id \
         WHERE t.token_hash = $1 AND t.revoked_at IS NULL"
    );
    resolve_token(pool, &sql, token_hash).await
}

async fn resolve_token(
    pool: &PgPool,
    sql: &str,
    token_hash: &str,
) -> Result<Option<Authenticated>, sqlx::Error> {
    let row = sqlx::query_as::<_, Authenticated>(sql)
        .bind(token_hash)
        .fetch_optional(pool)
        .await?;
    if row.is_some() {
        // Best-effort: a failed stamp must not fail the request it authenticates.
        //
        // A client that reuses one token sends every request through here, and the
        // settings page only needs "last used" to be true to a minute. The conditional
        // UPDATE matches nothing while the stored value is fresh, so requests inside the
        // interval take no row lock at all; when the value is stale one request writes and
        // the rest recheck against the committed row and skip. The timestamp still moves
        // for any token that is being used.
        let _ = sqlx::query(
            "UPDATE oauth_token SET last_used_at = now() \
             WHERE token_hash = $1 \
               AND (last_used_at IS NULL OR last_used_at < now() - interval '60 seconds')",
        )
        .bind(token_hash)
        .execute(pool)
        .await;
    }
    Ok(row)
}

/// One account by id, local or remote.
///
/// Deliberately not `pub`: a page's authors are one read ([`Store::batch`] with
/// [`Batch::accounts`](crate::Batch::accounts)), and the only sanctioned way to read a
/// single account from outside this crate is [`Store::account`]. A per-row loop over
/// `account` ids is the shape this crate's read seam exists to make unrepresentable.
pub(crate) async fn by_id(pool: &PgPool, id: &str) -> Result<Option<AccountRow>, sqlx::Error> {
    let sql = format!("SELECT {ACCOUNT_COLUMNS} FROM account WHERE id = $1");
    sqlx::query_as::<_, AccountRow>(&sql)
        .bind(id)
        .fetch_optional(pool)
        .await
}

/// Removes an account and everything it owns.
///
/// Every table that points at `account` either cascades or nulls out, so the single
/// delete is the whole purge; the transaction exists so a foreign key added later that
/// does neither fails the purge instead of leaving half an account behind.
pub async fn purge(pool: &PgPool, id: &str) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;
    crate::link_previews::purge_for_account(&mut tx, id).await?;
    crate::media_refs::purge_account_media(&mut tx, id).await?;
    let removed = sqlx::query("DELETE FROM account WHERE id = $1")
        .bind(id)
        .execute(&mut *tx)
        .await?
        .rows_affected()
        == 1;
    tx.commit().await?;
    Ok(removed)
}

/// Marks a local account deleted and cuts its access immediately.
///
/// The row survives: it is the tombstone that keeps a stale activity from creating a new
/// account under the same URI, and the profile fields are erased later by
/// [`purge_due`]. Tokens and sessions die now, because a deleted account must not act while
/// it waits for the purge.
pub async fn request_deletion(
    pool: &PgPool,
    id: &str,
    purge_at: DateTime<Utc>,
) -> Result<Option<AccountRow>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let sql = format!(
        "UPDATE account SET deleted_at = COALESCE(deleted_at, now()), \
             purge_at = CASE WHEN deleted_at IS NULL THEN $2 ELSE purge_at END, \
             updated_at = now() \
          WHERE id = $1 AND local RETURNING {ACCOUNT_COLUMNS}"
    );
    let row = sqlx::query_as::<_, AccountRow>(&sql)
        .bind(id)
        .bind(purge_at)
        .fetch_optional(&mut *tx)
        .await?;
    if row.is_some() {
        crate::link_previews::purge_for_account(&mut tx, id).await?;
        sqlx::query(
            "UPDATE oauth_token SET revoked_at = COALESCE(revoked_at, now()) WHERE account_id = $1",
        )
        .bind(id)
        .execute(&mut *tx)
        .await?;
        sqlx::query("DELETE FROM auth_session WHERE account_id = $1")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM oauth_code WHERE account_id = $1 AND consumed_at IS NULL")
            .bind(id)
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    Ok(row)
}

/// Reverses a deletion inside the grace window.
///
/// Only the tombstone is cleared. Tokens stay revoked and sessions stay gone: undoing a
/// deletion with the token that performed it would make the deletion reversible by theft.
pub async fn undelete(pool: &PgPool, id: &str) -> Result<Option<AccountRow>, sqlx::Error> {
    let sql = format!(
        "UPDATE account SET deleted_at = NULL, purge_at = NULL, updated_at = now() \
          WHERE id = $1 AND local AND deleted_at IS NOT NULL RETURNING {ACCOUNT_COLUMNS}"
    );
    sqlx::query_as::<_, AccountRow>(&sql)
        .bind(id)
        .fetch_optional(pool)
        .await
}

/// Erases the profile, media references, credentials and tokens of due tombstones.
///
/// Returns the number of accounts erased, so the prune worker can log a non-zero pass and
/// stay quiet otherwise. Running it twice is safe: the second pass has nothing left to
/// select.
pub async fn purge_due(pool: &PgPool, limit: i64) -> Result<u64, sqlx::Error> {
    let ids: Vec<String> = sqlx::query_scalar(
        "SELECT a.id FROM account a \
          WHERE a.deleted_at IS NOT NULL AND a.purge_at IS NOT NULL AND a.purge_at <= now() \
            AND (a.display_name <> '' OR a.note <> '' OR a.avatar_ref IS NOT NULL \
                 OR a.header_ref IS NOT NULL OR a.avatar_url IS NOT NULL \
                 OR a.header_url IS NOT NULL \
                 OR a.language IS NOT NULL OR a.location IS NOT NULL \
                 OR a.birthday IS NOT NULL OR a.avatar_blurhash IS NOT NULL \
                 OR a.banner_blurhash IS NOT NULL OR a.fields <> '[]'::jsonb \
                 OR a.emojis <> '[]'::jsonb OR a.roles <> '[]'::jsonb \
                 OR a.avatar_decorations <> '[]'::jsonb \
                 OR a.client_metadata <> '{}'::jsonb OR a.inbox_url IS NOT NULL \
                 OR a.shared_inbox_url IS NOT NULL OR a.public_key_pem IS NOT NULL \
                 OR a.private_key_pem IS NOT NULL OR a.moved_to IS NOT NULL \
                 OR a.also_known_as <> '{}' OR a.discoverable OR a.indexable \
                 OR EXISTS (SELECT 1 FROM account_credential c WHERE c.account_id = a.id) \
                 OR EXISTS (SELECT 1 FROM auth_session s WHERE s.account_id = a.id) \
                 OR EXISTS (SELECT 1 FROM oauth_token t WHERE t.account_id = a.id) \
                 OR EXISTS (SELECT 1 FROM oauth_code c WHERE c.account_id = a.id) \
                 OR EXISTS (SELECT 1 FROM media_attachment m WHERE m.account_id = a.id)) \
          ORDER BY a.purge_at LIMIT $1",
    )
    .bind(limit)
    .fetch_all(pool)
    .await?;
    let mut erased = 0_u64;
    for id in ids {
        let mut tx = pool.begin().await?;
        crate::link_previews::purge_for_account(&mut tx, &id).await?;
        crate::media_refs::purge_account_media(&mut tx, &id).await?;
        let row = sqlx::query(
            "UPDATE account SET display_name = '', note = '', avatar_ref = NULL, \
                 header_ref = NULL, avatar_url = NULL, header_url = NULL, \
                 language = NULL, location = NULL, birthday = NULL, \
                 avatar_blurhash = NULL, banner_blurhash = NULL, \
                 fields = '[]'::jsonb, emojis = '[]'::jsonb, roles = '[]'::jsonb, \
                 avatar_decorations = '[]'::jsonb, \
                 client_metadata = '{}'::jsonb, \
                 discoverable = false, indexable = false, moved_to = NULL, \
                 also_known_as = '{}', inbox_url = NULL, shared_inbox_url = NULL, \
                 public_key_pem = NULL, private_key_pem = NULL, updated_at = now() \
              WHERE id = $1 AND deleted_at IS NOT NULL",
        )
        .bind(&id)
        .execute(&mut *tx)
        .await?;
        sqlx::query("DELETE FROM account_credential WHERE account_id = $1")
            .bind(&id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM auth_session WHERE account_id = $1")
            .bind(&id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM oauth_code WHERE account_id = $1")
            .bind(&id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM oauth_token WHERE account_id = $1")
            .bind(&id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        if row.rows_affected() == 1 {
            erased += 1;
        }
    }
    Ok(erased)
}

/// Whether an account has requested deletion. Used by read paths that only have an id.
pub async fn is_deleted(pool: &PgPool, id: &str) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM account WHERE id = $1 AND deleted_at IS NOT NULL)",
    )
    .bind(id)
    .fetch_one(pool)
    .await
}

/// Whether deletion or suspension has taken an account out of the public read paths.
/// One query so a per-status visibility check pays for both flags together.
pub async fn is_deleted_or_suspended(pool: &PgPool, id: &str) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM account WHERE id = $1 \
           AND (deleted_at IS NOT NULL OR suspended_at IS NOT NULL))",
    )
    .bind(id)
    .fetch_one(pool)
    .await
}

/// Whether moderation hides a remote account row from public reads.
///
/// The row's own `suspended_at`/`deleted_at` are checked by the caller from the row it
/// already holds; this covers the joins that are not columns on `account`: an active
/// `remote_moderation` suspend, an instance block of suspend severity, and the viewer's
/// personal domain block. Silence and a domain pause leave a direct profile readable, so
/// they are deliberately not here.
pub async fn remote_account_blocked(
    pool: &PgPool,
    account_id: &str,
    viewer: Option<&str>,
) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM account a WHERE a.id = $1 AND ( \
           EXISTS (SELECT 1 FROM remote_moderation m WHERE m.actor_uri = a.uri \
                   AND m.action = 'suspend' \
                   AND (m.expires_at IS NULL OR m.expires_at > now())) \
           OR EXISTS (SELECT 1 FROM instance_block b WHERE b.domain = a.domain \
                      AND b.severity = 'suspend') \
           OR ($2::text IS NOT NULL AND EXISTS (SELECT 1 FROM account_domain_block d \
                   WHERE d.account_id = $2 AND d.host = a.domain)) \
        ))",
    )
    .bind(account_id)
    .bind(viewer)
    .fetch_one(pool)
    .await
}

/// Whether moderation hides an account row from a public listing such as search.
///
/// Public listings apply the wider gate: deleted/suspended rows, silence, a paused or
/// blocked domain, and the viewer's own domain block all keep an account out. Direct
/// references such as a profile link use [`remote_account_blocked`] instead so a
/// silenced actor remains reachable there.
pub async fn public_listing_blocked(
    pool: &PgPool,
    account_id: &str,
    viewer: Option<&str>,
) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM account a WHERE a.id = $1 AND ( \
           a.deleted_at IS NOT NULL OR a.suspended_at IS NOT NULL OR a.silenced_at IS NOT NULL \
           OR EXISTS (SELECT 1 FROM instance_block b WHERE b.domain = a.domain \
                      AND b.severity IN ('suspend', 'silence')) \
           OR EXISTS (SELECT 1 FROM domain_pause p WHERE p.domain = a.domain \
                      AND (p.expires_at IS NULL OR p.expires_at > now())) \
           OR EXISTS (SELECT 1 FROM remote_moderation m WHERE m.actor_uri = a.uri \
                      AND m.action IN ('silence', 'suspend') \
                      AND (m.expires_at IS NULL OR m.expires_at > now())) \
           OR ($2::text IS NOT NULL AND EXISTS (SELECT 1 FROM account_domain_block d \
                      WHERE d.account_id = $2 AND d.host = a.domain)) \
        ))",
    )
    .bind(account_id)
    .bind(viewer)
    .fetch_one(pool)
    .await
}

/// Whether the account's email address has been confirmed.
///
/// `None` means the account has no credential row at all — a remote account every time,
/// and a bootstrap account on a fresh instance. Callers must treat that as "not gated":
/// there is no address to confirm, so refusing the action would lock an operator out of
/// their own instance.
pub async fn credential_confirmed(pool: &PgPool, id: &str) -> Result<Option<bool>, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT confirmed_at IS NOT NULL FROM account_credential WHERE account_id = $1",
    )
    .bind(id)
    .fetch_optional(pool)
    .await
}

/// One account by its canonical `ActivityPub` actor URL.
pub async fn by_uri(pool: &PgPool, uri: &str) -> Result<Option<AccountRow>, sqlx::Error> {
    let sql = format!("SELECT {ACCOUNT_COLUMNS} FROM account WHERE uri = $1");
    sqlx::query_as::<_, AccountRow>(&sql)
        .bind(uri)
        .fetch_optional(pool)
        .await
}

/// A remote actor learned from an inbound activity.
#[derive(Debug, Clone)]
pub struct RemoteAccount<'a> {
    pub uri: &'a str,
    pub username: &'a str,
    pub domain: &'a str,
    pub display_name: &'a str,
    pub note: &'a str,
    /// A picture URL on the account's own instance; `avatar_ref` names a file we host.
    pub avatar_url: Option<&'a str>,
    pub header_url: Option<&'a str>,
    pub inbox_url: Option<&'a str>,
    pub shared_inbox_url: Option<&'a str>,
    pub public_key_pem: Option<&'a str>,
    pub locked: bool,
    pub bot: bool,
}

/// Inserts or refreshes a remote actor by its canonical URI.
pub async fn upsert_remote(
    pool: &PgPool,
    remote: &RemoteAccount<'_>,
) -> Result<AccountRow, sqlx::Error> {
    let sql = format!(
        "INSERT INTO account (id, username, domain, display_name, note, avatar_url, header_url, \
             local, uri, inbox_url, shared_inbox_url, public_key_pem, locked, bot) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, false, $8, $9, $10, $11, $12, $13) \
         ON CONFLICT (uri) DO UPDATE SET display_name = EXCLUDED.display_name, note = EXCLUDED.note, \
             avatar_url = COALESCE(EXCLUDED.avatar_url, account.avatar_url), \
             header_url = COALESCE(EXCLUDED.header_url, account.header_url), \
             inbox_url = COALESCE(EXCLUDED.inbox_url, account.inbox_url), \
             shared_inbox_url = COALESCE(EXCLUDED.shared_inbox_url, account.shared_inbox_url), \
             public_key_pem = COALESCE(EXCLUDED.public_key_pem, account.public_key_pem), \
             locked = EXCLUDED.locked, bot = EXCLUDED.bot, updated_at = now() \
         RETURNING {ACCOUNT_COLUMNS}"
    );
    sqlx::query_as::<_, AccountRow>(&sql)
        .bind(Id::new().to_string())
        .bind(remote.username)
        .bind(remote.domain)
        .bind(remote.display_name)
        .bind(remote.note)
        .bind(remote.avatar_url)
        .bind(remote.header_url)
        .bind(remote.uri)
        .bind(remote.inbox_url)
        .bind(remote.shared_inbox_url)
        .bind(remote.public_key_pem)
        .bind(remote.locked)
        .bind(remote.bot)
        .fetch_one(pool)
        .await
}

/// Replaces the published signing key of a remote account we already hold.
///
/// A peer that rotates its key is only known through its actor document, and a signed
/// read must not create an account row for a URI it has no relationship with: the update
/// touches an existing remote row and reports whether one was there.
pub async fn set_public_key(pool: &PgPool, uri: &str, pem: &str) -> Result<bool, sqlx::Error> {
    let result = sqlx::query(
        "UPDATE account SET public_key_pem = $2, updated_at = now() \
          WHERE uri = $1 AND NOT local",
    )
    .bind(uri)
    .bind(pem)
    .execute(pool)
    .await?;
    Ok(result.rows_affected() == 1)
}

/// A remote actor's changed profile fields; `None` leaves a field as it was.
#[derive(Debug, Clone, Default)]
pub struct RemoteProfile<'a> {
    pub display_name: Option<&'a str>,
    pub note: Option<&'a str>,
    pub avatar_url: Option<&'a str>,
    pub header_url: Option<&'a str>,
    pub emojis: Option<&'a Value>,
    pub roles: Option<&'a Value>,
    pub avatar_decorations: Option<&'a Value>,
    pub language: Option<&'a str>,
    pub location: Option<&'a str>,
    pub birthday: Option<&'a str>,
    pub avatar_blurhash: Option<&'a str>,
    pub banner_blurhash: Option<&'a str>,
    pub is_cat: Option<bool>,
    pub online_status: Option<&'a str>,
    pub followers_visibility: Option<&'a str>,
    pub following_visibility: Option<&'a str>,
}

/// The aliases a remote actor published in its document, replacing what we had.
pub async fn set_also_known_as(
    pool: &PgPool,
    uri: &str,
    aliases: &[String],
) -> Result<Option<AccountRow>, sqlx::Error> {
    let sql = format!(
        "UPDATE account SET also_known_as = $2 WHERE uri = $1 AND NOT local RETURNING {ACCOUNT_COLUMNS}"
    );
    sqlx::query_as::<_, AccountRow>(&sql)
        .bind(uri)
        .bind(aliases.to_vec())
        .fetch_optional(pool)
        .await
}

/// Replaces the custom emoji an actor document published for a remote account.
pub async fn set_emojis(
    pool: &PgPool,
    uri: &str,
    emojis: &Value,
) -> Result<Option<AccountRow>, sqlx::Error> {
    let sql = format!(
        "UPDATE account SET emojis = $2, updated_at = now() \
          WHERE uri = $1 AND NOT local RETURNING {ACCOUNT_COLUMNS}"
    );
    sqlx::query_as::<_, AccountRow>(&sql)
        .bind(uri)
        .bind(emojis)
        .fetch_optional(pool)
        .await
}

/// Replaces the roles/tags a Misskey profile published for a remote account.
pub async fn set_roles(
    pool: &PgPool,
    uri: &str,
    roles: &Value,
) -> Result<Option<AccountRow>, sqlx::Error> {
    let sql = format!(
        "UPDATE account SET roles = $2, updated_at = now() \
          WHERE uri = $1 AND NOT local RETURNING {ACCOUNT_COLUMNS}"
    );
    sqlx::query_as::<_, AccountRow>(&sql)
        .bind(uri)
        .bind(roles)
        .fetch_optional(pool)
        .await
}

/// Replaces the avatar decorations a profile published for a remote account.
pub async fn set_avatar_decorations(
    pool: &PgPool,
    uri: &str,
    decorations: &Value,
) -> Result<Option<AccountRow>, sqlx::Error> {
    let sql = format!(
        "UPDATE account SET avatar_decorations = $2, updated_at = now() \
          WHERE uri = $1 AND NOT local RETURNING {ACCOUNT_COLUMNS}"
    );
    sqlx::query_as::<_, AccountRow>(&sql)
        .bind(uri)
        .bind(decorations)
        .fetch_optional(pool)
        .await
}

/// Replaces the owner-set tags on a local account.
///
/// Stored in `account.roles` in the same shape remote roles use. `None` means the id
/// names no live local account; remote rows are never written through this path.
pub async fn set_local_tags(
    pool: &PgPool,
    id: &str,
    roles: &Value,
) -> Result<Option<AccountRow>, sqlx::Error> {
    let sql = format!(
        "UPDATE account SET roles = $2, updated_at = now() \
          WHERE id = $1 AND local AND deleted_at IS NULL RETURNING {ACCOUNT_COLUMNS}"
    );
    sqlx::query_as::<_, AccountRow>(&sql)
        .bind(id)
        .bind(roles)
        .fetch_optional(pool)
        .await
}

/// Records where a remote account moved, or clears it when `moved_to` is `None`.
pub async fn set_moved_to(
    pool: &PgPool,
    id: &str,
    moved_to: Option<&str>,
) -> Result<Option<AccountRow>, sqlx::Error> {
    let sql = format!(
        "UPDATE account SET moved_to = $2, updated_at = now() \
          WHERE id = $1 AND NOT local RETURNING {ACCOUNT_COLUMNS}"
    );
    sqlx::query_as::<_, AccountRow>(&sql)
        .bind(id)
        .bind(moved_to)
        .fetch_optional(pool)
        .await
}

/// Adds one actor URI to a local account's `also_known_as` list.
///
/// The cap and the duplicate check live in the statement, not only in the handler: a
/// retried request must not grow the list past the five a remote peer will read. `None`
/// means the account is gone, already lists the URI, or has no room left.
pub async fn add_alias(
    pool: &PgPool,
    id: &str,
    alias: &str,
) -> Result<Option<AccountRow>, sqlx::Error> {
    let sql = format!(
        "UPDATE account SET also_known_as = array_append(also_known_as, $2), \
             updated_at = now() \
          WHERE id = $1 AND local AND deleted_at IS NULL \
            AND cardinality(also_known_as) < 5 AND NOT ($2 = ANY(also_known_as)) \
         RETURNING {ACCOUNT_COLUMNS}"
    );
    sqlx::query_as::<_, AccountRow>(&sql)
        .bind(id)
        .bind(alias)
        .fetch_optional(pool)
        .await
}

/// Removes one actor URI from a local account's `also_known_as` list.
///
/// `None` means the URI was not on the list, so a delete of somebody else's alias cannot
/// answer as if it succeeded.
pub async fn remove_alias(
    pool: &PgPool,
    id: &str,
    alias: &str,
) -> Result<Option<AccountRow>, sqlx::Error> {
    let sql = format!(
        "UPDATE account SET also_known_as = array_remove(also_known_as, $2), \
             updated_at = now() \
          WHERE id = $1 AND local AND deleted_at IS NULL AND $2 = ANY(also_known_as) \
         RETURNING {ACCOUNT_COLUMNS}"
    );
    sqlx::query_as::<_, AccountRow>(&sql)
        .bind(id)
        .bind(alias)
        .fetch_optional(pool)
        .await
}

/// Records recent authenticated activity for a local account's online status.
pub async fn touch_active(pool: &PgPool, id: &str) -> Result<bool, sqlx::Error> {
    let result = sqlx::query(
        "UPDATE account SET last_active_at = now() WHERE id = $1 AND local AND deleted_at IS NULL",
    )
    .bind(id)
    .execute(pool)
    .await?;
    Ok(result.rows_affected() == 1)
}

/// Local account social/privacy preferences editable from Nodus settings.
#[derive(Debug, Clone, Default)]
pub struct SocialPreferences<'a> {
    pub is_cat: Option<bool>,
    pub online_status_visibility: Option<&'a str>,
    pub followers_visibility: Option<&'a str>,
    pub following_visibility: Option<&'a str>,
    pub avatar_decorations: Option<&'a Value>,
}

/// Updates a local account's social and privacy preferences.
pub async fn update_social_preferences(
    pool: &PgPool,
    id: &str,
    prefs: &SocialPreferences<'_>,
) -> Result<Option<AccountRow>, sqlx::Error> {
    let sql = format!(
        "UPDATE account SET \
             is_cat = COALESCE($2, is_cat), \
             online_status_visibility = COALESCE($3, online_status_visibility), \
             followers_visibility = COALESCE($4, followers_visibility), \
             following_visibility = COALESCE($5, following_visibility), \
             avatar_decorations = COALESCE($6, avatar_decorations), \
             updated_at = now() \
          WHERE id = $1 AND local AND deleted_at IS NULL \
         RETURNING {ACCOUNT_COLUMNS}"
    );
    sqlx::query_as::<_, AccountRow>(&sql)
        .bind(id)
        .bind(prefs.is_cat)
        .bind(prefs.online_status_visibility)
        .bind(prefs.followers_visibility)
        .bind(prefs.following_visibility)
        .bind(prefs.avatar_decorations)
        .fetch_optional(pool)
        .await
}

/// Records that a local account moved to `moved_to`.
///
/// The `moved_to IS NULL` guard is what makes a second move a refusal rather than a
/// redirect that silently replaces the first one. `None` means the account was already
/// moved (or no longer exists).
pub async fn record_move(
    pool: &PgPool,
    id: &str,
    moved_to: &str,
) -> Result<Option<AccountRow>, sqlx::Error> {
    let sql = format!(
        "UPDATE account SET moved_to = $2, updated_at = now() \
          WHERE id = $1 AND local AND deleted_at IS NULL AND moved_to IS NULL \
         RETURNING {ACCOUNT_COLUMNS}"
    );
    sqlx::query_as::<_, AccountRow>(&sql)
        .bind(id)
        .bind(moved_to)
        .fetch_optional(pool)
        .await
}

/// Refreshes the profile of a remote actor we already know.
///
/// Returns `None` when the URI names no remote account, so a peer cannot reach a local
/// profile through an `Update`.
pub async fn update_remote_profile(
    pool: &PgPool,
    uri: &str,
    profile: &RemoteProfile<'_>,
) -> Result<Option<AccountRow>, sqlx::Error> {
    let sql = format!(
        "UPDATE account SET display_name = COALESCE($2, display_name), \
             note = COALESCE($3, note), avatar_url = COALESCE($4, avatar_url), \
             header_url = COALESCE($5, header_url), emojis = COALESCE($6, emojis), \
             roles = COALESCE($7, roles), language = COALESCE($8, language), \
             location = COALESCE($9, location), birthday = COALESCE($10, birthday), \
             avatar_blurhash = COALESCE($11, avatar_blurhash), \
             banner_blurhash = COALESCE($12, banner_blurhash), \
             avatar_decorations = COALESCE($13, avatar_decorations), \
             is_cat = COALESCE($14, is_cat), \
             online_status = COALESCE($15, online_status), \
             followers_visibility = COALESCE($16, followers_visibility), \
             following_visibility = COALESCE($17, following_visibility), \
             updated_at = now() \
          WHERE uri = $1 AND NOT local RETURNING {ACCOUNT_COLUMNS}"
    );
    sqlx::query_as::<_, AccountRow>(&sql)
        .bind(uri)
        .bind(profile.display_name)
        .bind(profile.note)
        .bind(profile.avatar_url)
        .bind(profile.header_url)
        .bind(profile.emojis)
        .bind(profile.roles)
        .bind(profile.language)
        .bind(profile.location)
        .bind(profile.birthday)
        .bind(profile.avatar_blurhash)
        .bind(profile.banner_blurhash)
        .bind(profile.avatar_decorations)
        .bind(profile.is_cat)
        .bind(profile.online_status)
        .bind(profile.followers_visibility)
        .bind(profile.following_visibility)
        .fetch_optional(pool)
        .await
}

/// What one fetch of a remote profile found, to be stored against the account.
///
/// Every member is optional and written with `COALESCE`: a peer that answers without a
/// number, or a collection that answers `403`, leaves what was stored before rather than
/// replacing it with `0`. `None` never means "clear this".
#[derive(Debug, Clone, Default)]
pub struct RemoteBackfill<'a> {
    pub followers_count: Option<i64>,
    pub following_count: Option<i64>,
    pub statuses_count: Option<i64>,
    /// The whole row array, already reduced to plain text by the caller.
    pub fields: Option<&'a Value>,
    pub display_name: Option<&'a str>,
    pub note: Option<&'a str>,
    pub avatar_url: Option<&'a str>,
    pub header_url: Option<&'a str>,
    pub locked: Option<bool>,
    pub bot: Option<bool>,
    /// Custom emoji from the actor's `tag` (and Misskey's API), already sanitised.
    pub emojis: Option<&'a Value>,
    /// Roles/tags from Misskey's `users/show`, already sanitised.
    pub roles: Option<&'a Value>,
    /// Avatar decorations from Misskey's `users/show` or an actor document, already sanitised.
    pub avatar_decorations: Option<&'a Value>,
    /// Optional profile details from Misskey's `users/show` or an actor document.
    pub language: Option<&'a str>,
    pub location: Option<&'a str>,
    pub birthday: Option<&'a str>,
    pub avatar_blurhash: Option<&'a str>,
    pub banner_blurhash: Option<&'a str>,
    /// Account creation timestamp from the peer; only moves `created_at` earlier via `LEAST`.
    pub created_at: Option<DateTime<Utc>>,
    pub is_cat: Option<bool>,
    pub online_status: Option<&'a str>,
    pub followers_visibility: Option<&'a str>,
    pub following_visibility: Option<&'a str>,
}

/// Stores a remote profile backfill and stamps `remote_backfill_at`.
///
/// `None` means the id names no remote account: a local profile is never written through
/// this path, the same guard [`update_remote_profile`] keeps.
pub async fn save_remote_backfill(
    pool: &PgPool,
    id: &str,
    found: &RemoteBackfill<'_>,
) -> Result<Option<AccountRow>, sqlx::Error> {
    let sql = format!(
        "UPDATE account SET \
             remote_followers_count = COALESCE($2, remote_followers_count), \
             remote_following_count = COALESCE($3, remote_following_count), \
             remote_statuses_count = COALESCE($4, remote_statuses_count), \
             fields = COALESCE($5, fields), display_name = COALESCE($6, display_name), \
             note = COALESCE($7, note), avatar_url = COALESCE($8, avatar_url), \
             header_url = COALESCE($9, header_url), locked = COALESCE($10, locked), \
             bot = COALESCE($11, bot), emojis = COALESCE($12, emojis), \
             roles = COALESCE($13, roles), language = COALESCE($14, language), \
             location = COALESCE($15, location), birthday = COALESCE($16, birthday), \
             avatar_blurhash = COALESCE($17, avatar_blurhash), \
             banner_blurhash = COALESCE($18, banner_blurhash), \
             avatar_decorations = COALESCE($19, avatar_decorations), \
             created_at = CASE WHEN $20 IS NOT NULL THEN LEAST(created_at, $20) ELSE created_at END, \
             is_cat = COALESCE($21, is_cat), \
             online_status = COALESCE($22, online_status), \
             followers_visibility = COALESCE($23, followers_visibility), \
             following_visibility = COALESCE($24, following_visibility), \
             remote_backfill_at = now(), \
             remote_backfill_failed = false, updated_at = now() \
          WHERE id = $1 AND NOT local RETURNING {ACCOUNT_COLUMNS}"
    );
    sqlx::query_as::<_, AccountRow>(&sql)
        .bind(id)
        .bind(found.followers_count)
        .bind(found.following_count)
        .bind(found.statuses_count)
        .bind(found.fields)
        .bind(found.display_name)
        .bind(found.note)
        .bind(found.avatar_url)
        .bind(found.header_url)
        .bind(found.locked)
        .bind(found.bot)
        .bind(found.emojis)
        .bind(found.roles)
        .bind(found.language)
        .bind(found.location)
        .bind(found.birthday)
        .bind(found.avatar_blurhash)
        .bind(found.banner_blurhash)
        .bind(found.avatar_decorations)
        .bind(found.created_at)
        .bind(found.is_cat)
        .bind(found.online_status)
        .bind(found.followers_visibility)
        .bind(found.following_visibility)
        .fetch_optional(pool)
        .await
}

/// Records that a remote profile fetch failed.
///
/// The timestamp still moves: it is what keeps a dead peer from being asked again on every
/// reload, and the flag makes the next attempt wait out the shorter retry window. `None`
/// means the id names no remote account.
pub async fn mark_remote_backfill_failed(
    pool: &PgPool,
    id: &str,
) -> Result<Option<AccountRow>, sqlx::Error> {
    let sql = format!(
        "UPDATE account SET remote_backfill_at = now(), remote_backfill_failed = true, \
             updated_at = now() \
          WHERE id = $1 AND NOT local RETURNING {ACCOUNT_COLUMNS}"
    );
    sqlx::query_as::<_, AccountRow>(&sql)
        .bind(id)
        .fetch_optional(pool)
        .await
}

/// Records one walk of a remote account's outbox.
///
/// `next` is the page a later walk continues from, `None` when the outbox ended. A failed
/// walk passes the `next` it started from, so the retry resumes at the page that broke
/// instead of starting the history over. `None` means the id names no remote account.
pub async fn save_remote_outbox(
    pool: &PgPool,
    id: &str,
    next: Option<&str>,
    failed: bool,
) -> Result<Option<AccountRow>, sqlx::Error> {
    let sql = format!(
        "UPDATE account SET remote_outbox_next = $2, remote_outbox_at = now(), \
             remote_outbox_failed = $3, updated_at = now() \
          WHERE id = $1 AND NOT local RETURNING {ACCOUNT_COLUMNS}"
    );
    sqlx::query_as::<_, AccountRow>(&sql)
        .bind(id)
        .bind(next)
        .bind(failed)
        .fetch_optional(pool)
        .await
}

/// A local account by username (`@alice`, without the domain).
/// Marks the account's remote history walk complete and returns the updated row.
pub async fn mark_remote_history_complete(
    pool: &PgPool,
    id: &str,
) -> Result<Option<AccountRow>, sqlx::Error> {
    let sql = format!(
        "UPDATE account SET remote_history_complete = true, updated_at = now() \
          WHERE id = $1 AND NOT local AND NOT remote_history_complete RETURNING {ACCOUNT_COLUMNS}"
    );
    sqlx::query_as::<_, AccountRow>(&sql)
        .bind(id)
        .fetch_optional(pool)
        .await
}

pub async fn local_by_username<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    username: &str,
) -> Result<Option<AccountRow>, sqlx::Error> {
    let sql = format!(
        "SELECT {ACCOUNT_COLUMNS} FROM account \
          WHERE domain IS NULL AND username = $1 AND deleted_at IS NULL"
    );
    sqlx::query_as::<_, AccountRow>(&sql)
        .bind(username)
        .fetch_optional(executor)
        .await
}

/// What creating a local account needs. The id is minted here, not in the caller.
#[derive(Debug, Clone)]
pub struct NewAccount<'a> {
    pub username: &'a str,
    pub display_name: &'a str,
    pub note: &'a str,
    pub bot: bool,
    pub locked: bool,
}

/// Creates a local account.
pub async fn insert<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    new: &NewAccount<'_>,
) -> Result<AccountRow, sqlx::Error> {
    let id = Id::new().to_string();
    let sql = format!(
        "INSERT INTO account (id, username, display_name, note, bot, locked, local) \
         VALUES ($1, $2, $3, $4, $5, $6, true) RETURNING {ACCOUNT_COLUMNS}"
    );
    sqlx::query_as::<_, AccountRow>(&sql)
        .bind(&id)
        .bind(new.username)
        .bind(new.display_name)
        .bind(new.note)
        .bind(new.bot)
        .bind(new.locked)
        .fetch_one(executor)
        .await
}

/// Writes the actor identity a local account needs to be resolvable by a peer.
///
/// The URI is written once. Changing it after a remote server has cached the actor
/// would break every existing follow, so a later call leaves an existing URI alone.
pub async fn set_actor_identity(
    pool: &PgPool,
    id: &str,
    uri: &str,
    public_key_pem: &str,
    private_key_pem: &str,
    inbox_url: &str,
    shared_inbox_url: Option<&str>,
) -> Result<AccountRow, sqlx::Error> {
    let sql = format!(
        "UPDATE account SET uri = COALESCE(uri, $2), public_key_pem = $3, \
             private_key_pem = $4, inbox_url = COALESCE(inbox_url, $5), \
             shared_inbox_url = COALESCE(shared_inbox_url, $6), updated_at = now() \
         WHERE id = $1 RETURNING {ACCOUNT_COLUMNS}"
    );
    sqlx::query_as::<_, AccountRow>(&sql)
        .bind(id)
        .bind(uri)
        .bind(public_key_pem)
        .bind(private_key_pem)
        .bind(inbox_url)
        .bind(shared_inbox_url)
        .fetch_one(pool)
        .await
}

/// Updates the two discovery switches Mastodon's account settings expose: whether the
/// profile may be recommended, and whether search engines may index it.
pub async fn update_discovery(
    pool: &PgPool,
    id: &str,
    discoverable: bool,
    indexable: bool,
) -> Result<AccountRow, sqlx::Error> {
    let sql = format!(
        "UPDATE account SET discoverable = $2, indexable = $3, updated_at = now() \
         WHERE id = $1 RETURNING {ACCOUNT_COLUMNS}"
    );
    sqlx::query_as::<_, AccountRow>(&sql)
        .bind(id)
        .bind(discoverable)
        .bind(indexable)
        .fetch_one(pool)
        .await
}

/// Update the account's default lossless preference per media kind.
pub async fn set_media_preferences(
    pool: &PgPool,
    id: &str,
    lossless_images: bool,
    lossless_videos: bool,
) -> Result<Option<AccountRow>, sqlx::Error> {
    let sql = format!(
        "UPDATE account SET lossless_images_default = $2, lossless_videos_default = $3 \
         WHERE id = $1 RETURNING {ACCOUNT_COLUMNS}"
    );
    sqlx::query_as::<_, AccountRow>(&sql)
        .bind(id)
        .bind(lossless_images)
        .bind(lossless_videos)
        .fetch_optional(pool)
        .await
}

/// Grant or revoke administrator access.
///
/// The boolean is no longer the grant: it mirrors the role, so granting means
/// administrator and revoking means no staff role at all.
pub async fn set_admin<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    id: &str,
    admin: bool,
) -> Result<bool, sqlx::Error> {
    let result = sqlx::query(
        "UPDATE account SET admin = $2, \
             staff_role = CASE WHEN $2 THEN 'admin' ELSE 'none' END \
         WHERE id = $1",
    )
    .bind(id)
    .bind(admin)
    .execute(executor)
    .await?;
    Ok(result.rows_affected() == 1)
}

/// Sets the staff role and keeps the `admin` mirror in step.
pub async fn set_staff_role<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    id: &str,
    role: &str,
) -> Result<bool, sqlx::Error> {
    let result =
        sqlx::query("UPDATE account SET admin = $2 <> 'none', staff_role = $2 WHERE id = $1")
            .bind(id)
            .bind(role)
            .execute(executor)
            .await?;
    Ok(result.rows_affected() == 1)
}

/// How many accounts hold a role, used to refuse the last administrator's demotion.
pub async fn count_role(pool: &PgPool, role: &str) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar("SELECT count(*)::bigint FROM account WHERE staff_role = $1")
        .bind(role)
        .fetch_one(pool)
        .await
}

/// Limit or grant lossless uploads per media kind.
pub async fn set_lossless_permissions(
    pool: &PgPool,
    id: &str,
    images: bool,
    videos: bool,
) -> Result<bool, sqlx::Error> {
    let result = sqlx::query(
        "UPDATE account SET lossless_images_allowed = $2, lossless_videos_allowed = $3 \
         WHERE id = $1",
    )
    .bind(id)
    .bind(images)
    .bind(videos)
    .execute(pool)
    .await?;
    Ok(result.rows_affected() == 1)
}

/// A page of accounts from a follow list, with the `follow.id` cursor or offset for the next page.
#[derive(Debug, Clone)]
pub struct FollowPage {
    pub items: Vec<AccountRow>,
    pub next_max_id: Option<String>,
    pub next_offset: Option<u32>,
}

/// Filter applied to followers/following lists in SQL.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FollowListFilter {
    #[default]
    All,
    Mutuals,
    FollowsYou,
    YouFollow,
    Local,
    Remote,
}

impl FollowListFilter {
    #[must_use]
    pub fn from_opt(value: Option<&str>) -> Self {
        match value {
            Some("mutuals") => Self::Mutuals,
            Some("follows_you") => Self::FollowsYou,
            Some("you_follow") => Self::YouFollow,
            Some("local") => Self::Local,
            Some("remote") => Self::Remote,
            _ => Self::All,
        }
    }

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Mutuals => "mutuals",
            Self::FollowsYou => "follows_you",
            Self::YouFollow => "you_follow",
            Self::Local => "local",
            Self::Remote => "remote",
        }
    }
}

/// Sort order applied to followers/following lists in SQL.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FollowListSort {
    #[default]
    Default,
    FollowersDesc,
    FollowersAsc,
    Name,
    Recent,
}

impl FollowListSort {
    #[must_use]
    pub fn from_opt(value: Option<&str>) -> Self {
        match value {
            Some("followers_desc") => Self::FollowersDesc,
            Some("followers_asc") => Self::FollowersAsc,
            Some("name") => Self::Name,
            Some("recent") => Self::Recent,
            _ => Self::Default,
        }
    }

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::FollowersDesc => "followers_desc",
            Self::FollowersAsc => "followers_asc",
            Self::Name => "name",
            Self::Recent => "recent",
        }
    }
}

/// Maximum offset allowed for offset-paginated follow lists.
pub const MAX_FOLLOW_OFFSET: u32 = 10_000;

#[derive(Debug, FromRow)]
struct FollowAccountRow {
    follow_id: String,
    #[sqlx(flatten)]
    account: AccountRow,
}

/// Followers or following, ordered by the follow edge id (`f.id`). Full account rows so
/// the API can reuse `AccountDto` without a second query per row.
pub async fn follow_page(
    pool: &PgPool,
    account_id: &str,
    followers: bool,
    params: PageParams,
    q: Option<&str>,
) -> Result<FollowPage, sqlx::Error> {
    follow_page_filtered(
        pool,
        account_id,
        followers,
        params,
        q,
        FollowListFilter::All,
        FollowListSort::Default,
        None,
        None,
    )
    .await
}

/// Followers or following with optional SQL search, relationship/origin filter, sort order,
/// and keyset or offset pagination.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub async fn follow_page_filtered(
    pool: &PgPool,
    account_id: &str,
    followers: bool,
    params: PageParams,
    q: Option<&str>,
    filter: FollowListFilter,
    sort: FollowListSort,
    offset: Option<u32>,
    viewer: Option<&str>,
) -> Result<FollowPage, sqlx::Error> {
    let filter_clause = match filter {
        FollowListFilter::All => "",
        FollowListFilter::Local => "AND a.domain IS NULL",
        FollowListFilter::Remote => "AND a.domain IS NOT NULL",
        FollowListFilter::FollowsYou => {
            if viewer.is_none() {
                return Ok(FollowPage {
                    items: Vec::new(),
                    next_max_id: None,
                    next_offset: None,
                });
            }
            "AND EXISTS (SELECT 1 FROM follow fv \
                         WHERE fv.account_id = a.id AND fv.target_account_id = $viewer \
                           AND fv.state = 'accepted')"
        }
        FollowListFilter::YouFollow => {
            if viewer.is_none() {
                return Ok(FollowPage {
                    items: Vec::new(),
                    next_max_id: None,
                    next_offset: None,
                });
            }
            "AND EXISTS (SELECT 1 FROM follow fv \
                         WHERE fv.account_id = $viewer AND fv.target_account_id = a.id \
                           AND fv.state = 'accepted')"
        }
        FollowListFilter::Mutuals => {
            if viewer.is_some() {
                "AND EXISTS (SELECT 1 FROM follow fv1 \
                             WHERE fv1.account_id = $viewer AND fv1.target_account_id = a.id \
                               AND fv1.state = 'accepted') \
                 AND EXISTS (SELECT 1 FROM follow fv2 \
                             WHERE fv2.account_id = a.id AND fv2.target_account_id = $viewer \
                               AND fv2.state = 'accepted')"
            } else if followers {
                "AND EXISTS (SELECT 1 FROM follow f2 \
                             WHERE f2.account_id = $1 AND f2.target_account_id = a.id \
                               AND f2.state = 'accepted')"
            } else {
                "AND EXISTS (SELECT 1 FROM follow f2 \
                             WHERE f2.account_id = a.id AND f2.target_account_id = $1 \
                               AND f2.state = 'accepted')"
            }
        }
    };
    let pattern = q.map(str::trim).filter(|s| !s.is_empty()).map(|s| {
        let escaped = s
            .replace('\\', "\\\\")
            .replace('%', "\\%")
            .replace('_', "\\_");
        format!("%{escaped}%")
    });
    let size = PageSize::clamp(params.limit, PAGE_MAX_ACCOUNTS);
    let limit = usize::try_from(size.get()).unwrap_or(usize::from(u16::MAX));
    let (join_col, filter_col) = if followers {
        ("f.account_id", "f.target_account_id")
    } else {
        ("f.target_account_id", "f.account_id")
    };
    let use_offset = sort != FollowListSort::Default || offset.is_some();

    if !use_offset {
        let max_id = params.max_id.map(|id| id.to_string());
        let lower_id = params.lower_bound().map(|id| id.to_string());
        let order = match params.order() {
            PageOrder::NewestFirst => "DESC",
            PageOrder::OldestFirst => "ASC",
        };
        let extra = filter_clause.replace("$viewer", "$6");
        let sql = format!(
            "SELECT f.id AS follow_id, {ACCOUNT_COLUMNS_ALIASED} \
               FROM follow f JOIN account a ON a.id = {join_col} \
              WHERE {filter_col} = $1 AND f.state = 'accepted' \
                AND ($2::text IS NULL OR f.id < $2) \
                AND ($3::text IS NULL OR f.id > $3) \
                AND ($5::text IS NULL OR a.username ILIKE $5 \
                     OR (a.username || '@' || COALESCE(a.domain, '')) ILIKE $5 \
                     OR a.display_name ILIKE $5) \
                AND ($6::text IS NULL OR TRUE) \
                {extra} \
              ORDER BY f.id {order} LIMIT $4"
        );
        let mut rows = sqlx::query_as::<_, FollowAccountRow>(&sql)
            .bind(account_id)
            .bind(max_id)
            .bind(lower_id)
            .bind(size.as_i64() + 1)
            .bind(pattern)
            .bind(viewer)
            .fetch_all(pool)
            .await?;
        let next_max_id = if rows.len() > limit {
            rows.truncate(limit);
            rows.last().map(|row| row.follow_id.clone())
        } else {
            None
        };
        return Ok(FollowPage {
            items: rows.into_iter().map(|row| row.account).collect(),
            next_max_id,
            next_offset: None,
        });
    }

    let off = offset.unwrap_or(0).min(MAX_FOLLOW_OFFSET);
    let order_by = match sort {
        FollowListSort::Default => "f.id DESC",
        FollowListSort::FollowersDesc => {
            "COALESCE(a.remote_followers_count, a.followers_count) DESC, f.id DESC"
        }
        FollowListSort::FollowersAsc => {
            "COALESCE(a.remote_followers_count, a.followers_count) ASC, f.id DESC"
        }
        FollowListSort::Name => {
            "LOWER(COALESCE(NULLIF(a.display_name, ''), a.username)) ASC, f.id DESC"
        }
        FollowListSort::Recent => "a.last_status_at DESC NULLS LAST, f.id DESC",
    };
    let extra = filter_clause.replace("$viewer", "$5");
    let sql = format!(
        "SELECT f.id AS follow_id, {ACCOUNT_COLUMNS_ALIASED} \
           FROM follow f JOIN account a ON a.id = {join_col} \
          WHERE {filter_col} = $1 AND f.state = 'accepted' \
            AND ($4::text IS NULL OR a.username ILIKE $4 \
                 OR (a.username || '@' || COALESCE(a.domain, '')) ILIKE $4 \
                 OR a.display_name ILIKE $4) \
            AND ($5::text IS NULL OR TRUE) \
            {extra} \
          ORDER BY {order_by} LIMIT $2 OFFSET $3"
    );
    let mut rows = sqlx::query_as::<_, FollowAccountRow>(&sql)
        .bind(account_id)
        .bind(size.as_i64() + 1)
        .bind(i64::from(off))
        .bind(pattern)
        .bind(viewer)
        .fetch_all(pool)
        .await?;
    let next_offset = if rows.len() > limit {
        rows.truncate(limit);
        let next = off.saturating_add(size.get());
        (next <= MAX_FOLLOW_OFFSET).then_some(next)
    } else {
        None
    };
    Ok(FollowPage {
        items: rows.into_iter().map(|row| row.account).collect(),
        next_max_id: None,
        next_offset,
    })
}

/// One account by the parts of its handle, against any executor.
///
/// `domain == None` means the account is local. The caller splits the handle rather than
/// this function because whether a host names the local instance is a fact of the
/// instance, not of the store.
///
/// # Errors
///
/// A database error, unchanged.
pub async fn by_handle<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    username: &str,
    domain: Option<&str>,
) -> Result<Option<AccountRow>, sqlx::Error> {
    let sql = format!(
        "SELECT {ACCOUNT_COLUMNS} FROM account \
          WHERE username = $1 AND (($2::text IS NULL AND domain IS NULL) OR domain = $2) \
            AND deleted_at IS NULL"
    );
    sqlx::query_as::<_, AccountRow>(&sql)
        .bind(username)
        .bind(domain)
        .fetch_optional(executor)
        .await
}

/// Resolves `user` or `user@domain` to a local account.
///
/// # Errors
///
/// A database error, unchanged.
pub async fn lookup(pool: &PgPool, acct: &str) -> Result<Option<AccountRow>, sqlx::Error> {
    let mut parts = acct.trim_start_matches('@').split('@');
    let username = parts.next().unwrap_or_default();
    by_handle(pool, username, parts.next()).await
}

/// Local account search by username, display name and bio.
pub async fn search_local(
    pool: &PgPool,
    query: &str,
    limit: i64,
) -> Result<Vec<AccountRow>, sqlx::Error> {
    let pattern = format!("%{}%", query.trim());
    let sql = format!(
        "SELECT {ACCOUNT_COLUMNS} FROM account \
          WHERE domain IS NULL AND suspended_at IS NULL \
            AND (username ILIKE $1 OR display_name ILIKE $1 OR note ILIKE $1) \
          ORDER BY (username ILIKE $2) DESC, followers_count DESC, username ASC LIMIT $3"
    );
    sqlx::query_as::<_, AccountRow>(&sql)
        .bind(&pattern)
        .bind(format!("{}%", query.trim()))
        .bind(limit)
        .fetch_all(pool)
        .await
}

/// The parts of a profile its owner may change.
///
/// Every field is optional: a client sends the ones the reader touched, and `None` means
/// "leave it alone" rather than "clear it", which is what a partial update means.
#[derive(Debug, Default, Clone)]
pub struct ProfileUpdate<'a> {
    pub display_name: Option<&'a str>,
    pub note: Option<&'a str>,
    pub locked: Option<bool>,
    pub bot: Option<bool>,
    pub discoverable: Option<bool>,
    pub indexable: Option<bool>,
    /// A reference under `/media/`, such as `{id}/preview`, or `None` to keep the current
    /// picture.
    pub avatar_ref: Option<&'a str>,
    pub header_ref: Option<&'a str>,
    /// The whole profile-row array, which the caller has already validated, trimmed and
    /// checked for duplicates. A profile form edits a list, so the list is replaced rather
    /// than merged row by row.
    pub fields: Option<&'a Value>,
}

/// Writes the parts of a profile that were sent.
pub async fn update_profile(
    pool: &PgPool,
    id: &str,
    update: &ProfileUpdate<'_>,
) -> Result<AccountRow, sqlx::Error> {
    let sql = format!(
        "UPDATE account SET \
            display_name = COALESCE($2, display_name), \
            note = COALESCE($3, note), \
            locked = COALESCE($4, locked), \
            bot = COALESCE($5, bot), \
            discoverable = COALESCE($6, discoverable), \
            indexable = COALESCE($7, indexable), \
            avatar_ref = COALESCE($8, avatar_ref), \
            header_ref = COALESCE($9, header_ref), \
            fields = COALESCE($10, fields), \
            updated_at = now() \
          WHERE id = $1 RETURNING {ACCOUNT_COLUMNS}"
    );
    sqlx::query_as::<_, AccountRow>(&sql)
        .bind(id)
        .bind(update.display_name)
        .bind(update.note)
        .bind(update.locked)
        .bind(update.bot)
        .bind(update.discoverable)
        .bind(update.indexable)
        .bind(update.avatar_ref)
        .bind(update.header_ref)
        .bind(update.fields)
        .fetch_one(pool)
        .await
}

/// Accounts the instance suggests, for the directory screen.
///
/// `order = "active"` puts the accounts that actually post first, which is what a reader
/// opening a directory wants; the default is by sign-up date, so a fresh profile with
/// nothing in it does not lead the list.
pub async fn directory(
    pool: &PgPool,
    local_only: bool,
    active_first: bool,
    offset: i64,
    limit: i64,
) -> Result<Vec<AccountRow>, sqlx::Error> {
    let order = if active_first {
        "last_status_at DESC NULLS LAST, followers_count DESC, username ASC"
    } else {
        "created_at DESC, username ASC"
    };
    let sql = format!(
        "SELECT {ACCOUNT_COLUMNS} FROM account \
          WHERE suspended_at IS NULL AND deleted_at IS NULL AND discoverable \
            AND ($1 = false OR domain IS NULL) \
          ORDER BY {order} OFFSET $2 LIMIT $3"
    );
    sqlx::query_as::<_, AccountRow>(&sql)
        .bind(local_only)
        .bind(offset)
        .bind(limit)
        .fetch_all(pool)
        .await
}

/// Errors from updating or clearing per-account client metadata.
#[derive(Debug, thiserror::Error)]
pub enum ClientMetadataStoreError {
    #[error("account not found")]
    AccountNotFound,
    #[error(transparent)]
    Validation(#[from] ClientMetadataError),
    #[error(transparent)]
    Sqlx(#[from] sqlx::Error),
}

fn validate_metadata_map(map: &Map<String, Value>) -> Result<Value, ClientMetadataStoreError> {
    if map.len() > CLIENT_METADATA_MAX_KEYS {
        return Err(ClientMetadataError::TooManyKeys.into());
    }
    let json_value = Value::Object(map.clone());
    let serialized = serde_json::to_vec(&json_value).map_err(|error| {
        sqlx::Error::Protocol(format!("failed to serialize client metadata: {error}"))
    })?;
    if serialized.len() > CLIENT_METADATA_MAX_BYTES {
        return Err(ClientMetadataError::PayloadTooLarge.into());
    }
    Ok(json_value)
}

/// Reads all client metadata entries for an account.
pub async fn client_metadata_all(
    pool: &PgPool,
    account_id: &str,
) -> Result<Option<Map<String, Value>>, sqlx::Error> {
    let raw: Option<Value> =
        sqlx::query_scalar("SELECT client_metadata FROM account WHERE id = $1")
            .bind(account_id)
            .fetch_optional(pool)
            .await?;
    Ok(raw.map(|value| match value {
        Value::Object(map) => map,
        _ => Map::new(),
    }))
}

/// Reads a requested subset of client metadata keys for an account.
pub async fn client_metadata_get_keys(
    pool: &PgPool,
    account_id: &str,
    keys: &[String],
) -> Result<Option<Map<String, Value>>, sqlx::Error> {
    let Some(all) = client_metadata_all(pool, account_id).await? else {
        return Ok(None);
    };
    let mut filtered = Map::new();
    for key in keys {
        if let Some(value) = all.get(key).filter(|value| !value.is_null()) {
            filtered.insert(key.clone(), value.clone());
        }
    }
    Ok(Some(filtered))
}

/// Reads a single client metadata key for an account.
/// The key we sign outgoing federation reads with.
///
/// `None` means no local account carries a private key yet, in which case callers send
/// unsigned requests and instances in authorised-fetch mode refuse them.
pub async fn local_signer(
    pool: &PgPool,
) -> Result<Option<(String, Option<String>, String)>, sqlx::Error> {
    sqlx::query_as::<_, (String, Option<String>, String)>(
        "SELECT username, uri, private_key_pem FROM account \
          WHERE domain IS NULL AND private_key_pem IS NOT NULL \
            AND suspended_at IS NULL AND deleted_at IS NULL \
          ORDER BY admin DESC, created_at ASC LIMIT 1",
    )
    .fetch_optional(pool)
    .await
}

pub async fn client_metadata_get_key(
    pool: &PgPool,
    account_id: &str,
    key: &str,
) -> Result<Option<Value>, sqlx::Error> {
    let value: Option<Option<Value>> =
        sqlx::query_scalar("SELECT client_metadata -> $2 FROM account WHERE id = $1")
            .bind(account_id)
            .bind(key)
            .fetch_optional(pool)
            .await?;
    Ok(value.flatten().filter(|val| !val.is_null()))
}

/// Atomically merges client metadata entries for an account (`null` values remove keys).
pub async fn client_metadata_patch(
    pool: &PgPool,
    account_id: &str,
    entries: &Map<String, Value>,
) -> Result<Map<String, Value>, ClientMetadataStoreError> {
    for key in entries.keys() {
        validate_key(key)?;
    }
    let mut tx = pool.begin().await?;
    let current: Option<Value> =
        sqlx::query_scalar("SELECT client_metadata FROM account WHERE id = $1 FOR UPDATE")
            .bind(account_id)
            .fetch_optional(&mut *tx)
            .await?;
    let Some(current) = current else {
        return Err(ClientMetadataStoreError::AccountNotFound);
    };
    let mut map = match current {
        Value::Object(map) => map,
        _ => Map::new(),
    };
    for (key, value) in entries {
        if value.is_null() {
            map.remove(key);
        } else {
            map.insert(key.clone(), value.clone());
        }
    }
    let json_value = validate_metadata_map(&map)?;
    sqlx::query("UPDATE account SET client_metadata = $2, updated_at = now() WHERE id = $1")
        .bind(account_id)
        .bind(json_value)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(map)
}

/// Replaces all client metadata entries for an account (top-level `null` values are omitted).
pub async fn client_metadata_replace(
    pool: &PgPool,
    account_id: &str,
    entries: &Map<String, Value>,
) -> Result<Map<String, Value>, ClientMetadataStoreError> {
    let mut map = Map::new();
    for (key, value) in entries {
        validate_key(key)?;
        if !value.is_null() {
            map.insert(key.clone(), value.clone());
        }
    }
    let json_value = validate_metadata_map(&map)?;
    let updated =
        sqlx::query("UPDATE account SET client_metadata = $2, updated_at = now() WHERE id = $1")
            .bind(account_id)
            .bind(json_value)
            .execute(pool)
            .await?;
    if updated.rows_affected() == 0 {
        return Err(ClientMetadataStoreError::AccountNotFound);
    }
    Ok(map)
}

/// Sets or updates a single client metadata key for an account.
pub async fn client_metadata_set_key(
    pool: &PgPool,
    account_id: &str,
    key: &str,
    value: Value,
) -> Result<Map<String, Value>, ClientMetadataStoreError> {
    let mut entries = Map::new();
    entries.insert(key.to_owned(), value);
    client_metadata_patch(pool, account_id, &entries).await
}

/// Removes the specified client metadata keys for an account.
pub async fn client_metadata_delete_keys(
    pool: &PgPool,
    account_id: &str,
    keys: &[String],
) -> Result<Map<String, Value>, ClientMetadataStoreError> {
    let mut entries = Map::new();
    for key in keys {
        entries.insert(key.clone(), Value::Null);
    }
    client_metadata_patch(pool, account_id, &entries).await
}

/// Clears all client metadata entries for an account.
pub async fn client_metadata_clear(
    pool: &PgPool,
    account_id: &str,
) -> Result<(), ClientMetadataStoreError> {
    let updated = sqlx::query(
        "UPDATE account SET client_metadata = '{}'::jsonb, updated_at = now() WHERE id = $1",
    )
    .bind(account_id)
    .execute(pool)
    .await?;
    if updated.rows_affected() == 0 {
        return Err(ClientMetadataStoreError::AccountNotFound);
    }
    Ok(())
}

/// Updates profile local refs (`avatar_ref`, `header_ref`) and optional blurhashes
/// after federating remote profile pictures.
pub async fn set_profile_refs(
    pool: &PgPool,
    id: &str,
    avatar_ref: Option<&str>,
    header_ref: Option<&str>,
    avatar_blurhash: Option<&str>,
    banner_blurhash: Option<&str>,
) -> Result<bool, sqlx::Error> {
    let result = sqlx::query(
        "UPDATE account \
         SET avatar_ref = COALESCE($2, avatar_ref), \
             header_ref = COALESCE($3, header_ref), \
             avatar_blurhash = COALESCE($4, avatar_blurhash), \
             banner_blurhash = COALESCE($5, banner_blurhash), \
             updated_at = now() \
         WHERE id = $1",
    )
    .bind(id)
    .bind(avatar_ref)
    .bind(header_ref)
    .bind(avatar_blurhash)
    .bind(banner_blurhash)
    .execute(pool)
    .await?;
    Ok(result.rows_affected() == 1)
}

/// Lists active accounts that carry an avatar, header, custom emojis, roles, or avatar
/// decorations, ordered by id for keyset pagination.
pub async fn list_for_blurhash_recompute(
    pool: &PgPool,
    after_id: Option<&str>,
    limit: i64,
) -> Result<Vec<AccountRow>, sqlx::Error> {
    let sql = format!(
        "SELECT {ACCOUNT_COLUMNS} FROM account \
         WHERE deleted_at IS NULL \
           AND (avatar_url IS NOT NULL OR header_url IS NOT NULL \
                OR avatar_ref IS NOT NULL OR header_ref IS NOT NULL \
                OR (emojis IS NOT NULL AND emojis <> '[]'::jsonb) \
                OR (roles IS NOT NULL AND roles <> '[]'::jsonb) \
                OR (avatar_decorations IS NOT NULL AND avatar_decorations <> '[]'::jsonb)) \
           AND ($1::text IS NULL OR id > $1) \
         ORDER BY id ASC \
         LIMIT $2"
    );
    sqlx::query_as::<_, AccountRow>(&sql)
        .bind(after_id)
        .bind(limit)
        .fetch_all(pool)
        .await
}

/// Unconditionally updates profile blurhash fields when new hashes are supplied.
pub async fn overwrite_profile_blurhashes(
    pool: &PgPool,
    id: &str,
    avatar_blurhash: Option<&str>,
    banner_blurhash: Option<&str>,
) -> Result<bool, sqlx::Error> {
    if avatar_blurhash.is_none() && banner_blurhash.is_none() {
        return Ok(false);
    }
    let result = sqlx::query(
        "UPDATE account \
         SET avatar_blurhash = COALESCE($2, avatar_blurhash), \
             banner_blurhash = COALESCE($3, banner_blurhash), \
             updated_at = now() \
         WHERE id = $1",
    )
    .bind(id)
    .bind(avatar_blurhash)
    .bind(banner_blurhash)
    .execute(pool)
    .await?;
    Ok(result.rows_affected() == 1)
}

/// Accounts worth following, for `GET /api/v2/suggestions`.
///
/// This is deliberately a simple query rather than a call into the recommender: a
/// suggestion endpoint that 404s is worse than one that ranks recently active local
/// accounts by follower count, and it stays correct when the recommender is down. The
/// viewer is never suggested, and neither is anyone either side has blocked or muted,
/// anyone already followed, or an account that moderation has suspended, silenced,
/// deleted or left unapproved.
pub async fn suggestions(
    pool: &PgPool,
    viewer_id: &str,
    limit: i64,
) -> Result<Vec<AccountRow>, sqlx::Error> {
    let sql = format!(
        "SELECT {ACCOUNT_COLUMNS_ALIASED} FROM account a \
          WHERE a.id <> $1 AND a.local AND a.approved AND a.discoverable \
            AND a.suspended_at IS NULL AND a.silenced_at IS NULL AND a.deleted_at IS NULL \
            AND NOT EXISTS ( \
                SELECT 1 FROM follow f \
                 WHERE f.account_id = $1 AND f.target_account_id = a.id) \
            AND NOT EXISTS ( \
                SELECT 1 FROM account_relation r \
                 WHERE r.kind IN ('block', 'mute') \
                   AND ((r.account_id = $1 AND r.target_account_id = a.id) \
                     OR (r.account_id = a.id AND r.target_account_id = $1))) \
          ORDER BY a.last_status_at DESC NULLS LAST, a.followers_count DESC, a.username ASC \
          LIMIT $2",
    );
    sqlx::query_as(&sql)
        .bind(viewer_id)
        .bind(limit)
        .fetch_all(pool)
        .await
}
