//! Feed groups: membership, roles, group posts and message channels.

use chrono::{DateTime, Utc};
use sqlx::{FromRow, PgPool};

use nodus_server_core::{Id, PageOrder, PageParams, PageSize};

use crate::statuses::{StatusPage, StatusRow, STATUS_COLUMNS};

/// One group as the API lists it, with the viewer's role and member tally.
#[derive(Debug, Clone, FromRow)]
pub struct GroupRow {
    pub id: String,
    pub name: String,
    pub slug: String,
    pub description: String,
    pub visibility: String,
    pub owner_id: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub member_count: i64,
    pub viewer_role: Option<String>,
}

/// One membership row.
#[derive(Debug, Clone, FromRow)]
pub struct GroupMemberRow {
    pub group_id: String,
    pub account_id: String,
    pub role: String,
    pub joined_at: DateTime<Utc>,
}

/// One channel inside a group.
#[derive(Debug, Clone, FromRow)]
pub struct ChannelRow {
    pub id: String,
    pub group_id: String,
    pub name: String,
    pub description: String,
    pub created_at: DateTime<Utc>,
}

/// One message in a channel.
#[derive(Debug, Clone, FromRow)]
pub struct MessageRow {
    pub id: String,
    pub channel_id: String,
    pub account_id: String,
    pub content: String,
    pub created_at: DateTime<Utc>,
}

/// A page of channel messages with the cursor for the next page.
#[derive(Debug, Clone)]
pub struct MessagePage {
    pub items: Vec<MessageRow>,
    pub next_cursor: Option<String>,
}

/// The columns and joins every group read returns.
const GROUP_COLUMNS: &str = "g.id, g.name, g.slug, g.description, g.visibility, \
     g.owner_id, g.created_at, g.updated_at, \
     (SELECT count(*) FROM group_member m WHERE m.group_id = g.id)::bigint AS member_count, \
     (SELECT m.role FROM group_member m WHERE m.group_id = g.id AND m.account_id = $1) AS viewer_role";

/// Groups a viewer can see: every public group plus the private ones they belong to.
pub async fn list_for_viewer(
    pool: &PgPool,
    viewer_id: &str,
    limit: i64,
) -> Result<Vec<GroupRow>, sqlx::Error> {
    let sql = format!(
        "SELECT {GROUP_COLUMNS} FROM feed_group g \
          WHERE g.visibility = 'public' \
             OR EXISTS (SELECT 1 FROM group_member m \
                         WHERE m.group_id = g.id AND m.account_id = $1) \
          ORDER BY g.created_at DESC, g.id DESC LIMIT $2"
    );
    sqlx::query_as::<_, GroupRow>(&sql)
        .bind(viewer_id)
        .bind(limit)
        .fetch_all(pool)
        .await
}

/// One group with its member count and the viewer's role, if they have one.
pub async fn by_id(
    pool: &PgPool,
    viewer_id: Option<&str>,
    id: &str,
) -> Result<Option<GroupRow>, sqlx::Error> {
    let sql = format!("SELECT {GROUP_COLUMNS} FROM feed_group g WHERE g.id = $2");
    sqlx::query_as::<_, GroupRow>(&sql)
        .bind(viewer_id)
        .bind(id)
        .fetch_optional(pool)
        .await
}

async fn fetch_group_in<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    viewer_id: Option<&str>,
    id: &str,
) -> Result<Option<GroupRow>, sqlx::Error> {
    let sql = format!("SELECT {GROUP_COLUMNS} FROM feed_group g WHERE g.id = $2");
    sqlx::query_as::<_, GroupRow>(&sql)
        .bind(viewer_id)
        .bind(id)
        .fetch_optional(executor)
        .await
}

/// The fields needed to insert a group.
#[derive(Debug, Clone)]
pub struct NewGroup<'a> {
    pub name: &'a str,
    pub slug: &'a str,
    pub description: &'a str,
    pub visibility: &'a str,
    pub owner_id: &'a str,
    /// Optional initial channel created in the same transaction.
    pub channel: Option<&'a str>,
}

/// Creates a group and makes `owner_id` its owner.
pub async fn create(pool: &PgPool, new: &NewGroup<'_>) -> Result<GroupRow, sqlx::Error> {
    let id = Id::new().to_string();
    let mut tx = pool.begin().await?;
    sqlx::query(
        "INSERT INTO feed_group (id, name, slug, description, visibility, owner_id) \
         VALUES ($1, $2, $3, $4, $5, $6)",
    )
    .bind(&id)
    .bind(new.name)
    .bind(new.slug)
    .bind(new.description)
    .bind(new.visibility)
    .bind(new.owner_id)
    .execute(&mut *tx)
    .await?;
    sqlx::query("INSERT INTO group_member (group_id, account_id, role) VALUES ($1, $2, 'owner')")
        .bind(&id)
        .bind(new.owner_id)
        .execute(&mut *tx)
        .await?;
    if let Some(channel) = new.channel {
        sqlx::query("INSERT INTO group_channel (id, group_id, name) VALUES ($1, $2, $3)")
            .bind(Id::new().to_string())
            .bind(&id)
            .bind(channel)
            .execute(&mut *tx)
            .await?;
    }
    let row = fetch_group_in(&mut *tx, Some(new.owner_id), &id)
        .await?
        .ok_or(sqlx::Error::RowNotFound)?;
    tx.commit().await?;
    Ok(row)
}

/// Whether a slug is already taken.
pub async fn slug_exists(pool: &PgPool, slug: &str) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM feed_group WHERE slug = $1)")
        .bind(slug)
        .fetch_one(pool)
        .await
}

/// Applies the provided fields to a group, returning the refreshed row.
pub async fn update(
    pool: &PgPool,
    id: &str,
    name: Option<&str>,
    description: Option<&str>,
    visibility: Option<&str>,
    viewer_id: Option<&str>,
) -> Result<Option<GroupRow>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let updated: Option<String> = sqlx::query_scalar(
        "UPDATE feed_group \
            SET name = COALESCE($2, name), \
                description = COALESCE($3, description), \
                visibility = COALESCE($4, visibility), \
                updated_at = now() \
          WHERE id = $1 \
         RETURNING id",
    )
    .bind(id)
    .bind(name)
    .bind(description)
    .bind(visibility)
    .fetch_optional(&mut *tx)
    .await?;
    let row = match updated {
        Some(id) => fetch_group_in(&mut *tx, viewer_id, &id).await?,
        None => None,
    };
    tx.commit().await?;
    Ok(row)
}

/// Deletes a group and everything owned by it.
///
/// Statuses posted into the group are tombstoned first: the `status.group_id` foreign key
/// is `ON DELETE SET NULL`, so leaving them live would turn a private group's posts into
/// ordinary public posts the moment the group disappeared.
pub async fn delete(pool: &PgPool, id: &str) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;
    sqlx::query(
        "UPDATE status SET deleted_at = now() \
          WHERE group_id = $1 AND deleted_at IS NULL",
    )
    .bind(id)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "DELETE FROM timeline_entry \
          WHERE status_id IN (SELECT id FROM status WHERE group_id = $1)",
    )
    .bind(id)
    .execute(&mut *tx)
    .await?;
    let done = sqlx::query("DELETE FROM feed_group WHERE id = $1")
        .bind(id)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(done.rows_affected() > 0)
}

/// Whether a viewer may read content belonging to a group.
///
/// A public group is visible to everyone; a private group is visible only to members.
pub async fn group_visible_to(
    pool: &PgPool,
    group_id: &str,
    viewer_id: Option<&str>,
) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT EXISTS ( \
             SELECT 1 FROM feed_group g \
              WHERE g.id = $1 \
                AND (g.visibility = 'public' \
                     OR ($2::text IS NOT NULL AND EXISTS ( \
                         SELECT 1 FROM group_member m \
                          WHERE m.group_id = g.id AND m.account_id = $2))) \
         )",
    )
    .bind(group_id)
    .bind(viewer_id)
    .fetch_one(pool)
    .await
}

/// The viewer's role in a group, or `None` when they are not a member.
pub async fn role_of(
    pool: &PgPool,
    group_id: &str,
    account_id: &str,
) -> Result<Option<String>, sqlx::Error> {
    sqlx::query_scalar("SELECT role FROM group_member WHERE group_id = $1 AND account_id = $2")
        .bind(group_id)
        .bind(account_id)
        .fetch_optional(pool)
        .await
}

/// All members of a group, oldest membership first.
pub async fn members(
    pool: &PgPool,
    group_id: &str,
    limit: i64,
) -> Result<Vec<GroupMemberRow>, sqlx::Error> {
    sqlx::query_as(
        "SELECT group_id, account_id, role, joined_at FROM group_member \
          WHERE group_id = $1 \
          ORDER BY joined_at ASC, account_id ASC LIMIT $2",
    )
    .bind(group_id)
    .bind(limit)
    .fetch_all(pool)
    .await
}

/// Adds one member, returning the inserted row.
pub async fn add_member(
    pool: &PgPool,
    group_id: &str,
    account_id: &str,
    role: &str,
) -> Result<GroupMemberRow, sqlx::Error> {
    sqlx::query_as(
        "INSERT INTO group_member (group_id, account_id, role) VALUES ($1, $2, $3) \
         RETURNING group_id, account_id, role, joined_at",
    )
    .bind(group_id)
    .bind(account_id)
    .bind(role)
    .fetch_one(pool)
    .await
}

/// Changes one member's role, or `None` when the membership does not exist.
pub async fn set_member_role(
    pool: &PgPool,
    group_id: &str,
    account_id: &str,
    role: &str,
) -> Result<Option<GroupMemberRow>, sqlx::Error> {
    sqlx::query_as(
        "UPDATE group_member SET role = $3 \
          WHERE group_id = $1 AND account_id = $2 \
         RETURNING group_id, account_id, role, joined_at",
    )
    .bind(group_id)
    .bind(account_id)
    .bind(role)
    .fetch_optional(pool)
    .await
}

/// Removes one member; `false` when they were not a member.
pub async fn remove_member(
    pool: &PgPool,
    group_id: &str,
    account_id: &str,
) -> Result<bool, sqlx::Error> {
    let done = sqlx::query("DELETE FROM group_member WHERE group_id = $1 AND account_id = $2")
        .bind(group_id)
        .bind(account_id)
        .execute(pool)
        .await?;
    Ok(done.rows_affected() > 0)
}

/// Channels of a group, oldest first.
pub async fn channels(pool: &PgPool, group_id: &str) -> Result<Vec<ChannelRow>, sqlx::Error> {
    sqlx::query_as(
        "SELECT id, group_id, name, description, created_at FROM group_channel \
          WHERE group_id = $1 ORDER BY created_at ASC, id ASC",
    )
    .bind(group_id)
    .fetch_all(pool)
    .await
}

/// One channel by id, scoped to its group.
pub async fn channel(
    pool: &PgPool,
    group_id: &str,
    channel_id: &str,
) -> Result<Option<ChannelRow>, sqlx::Error> {
    sqlx::query_as(
        "SELECT id, group_id, name, description, created_at FROM group_channel \
          WHERE group_id = $1 AND id = $2",
    )
    .bind(group_id)
    .bind(channel_id)
    .fetch_optional(pool)
    .await
}

/// Creates a channel in a group.
pub async fn create_channel(
    pool: &PgPool,
    group_id: &str,
    name: &str,
    description: &str,
) -> Result<ChannelRow, sqlx::Error> {
    sqlx::query_as(
        "INSERT INTO group_channel (id, group_id, name, description) \
         VALUES ($1, $2, $3, $4) \
         RETURNING id, group_id, name, description, created_at",
    )
    .bind(Id::new().to_string())
    .bind(group_id)
    .bind(name)
    .bind(description)
    .fetch_one(pool)
    .await
}

/// Deletes a channel from a group; `false` when it did not belong to it.
pub async fn delete_channel(
    pool: &PgPool,
    group_id: &str,
    channel_id: &str,
) -> Result<bool, sqlx::Error> {
    let done = sqlx::query("DELETE FROM group_channel WHERE group_id = $1 AND id = $2")
        .bind(group_id)
        .bind(channel_id)
        .execute(pool)
        .await?;
    Ok(done.rows_affected() > 0)
}

/// A page of channel messages, newest first by default or oldest first when asked.
pub async fn messages_page(
    pool: &PgPool,
    channel_id: &str,
    params: PageParams,
    force_oldest: bool,
) -> Result<MessagePage, sqlx::Error> {
    let size = PageSize::default_max(params.limit);
    let max_id = params.max_id.map(|id| id.to_string());
    let lower_id = params.lower_bound().map(|id| id.to_string());
    let ascending = force_oldest || matches!(params.order(), PageOrder::OldestFirst);
    let order = if ascending { "ASC" } else { "DESC" };
    let sql = format!(
        "SELECT id, channel_id, account_id, content, created_at \
           FROM group_channel_message \
          WHERE channel_id = $1 \
            AND ($2::text IS NULL OR id < $2) \
            AND ($3::text IS NULL OR id > $3) \
          ORDER BY id {order} LIMIT $4"
    );
    let mut rows = sqlx::query_as::<_, MessageRow>(&sql)
        .bind(channel_id)
        .bind(max_id)
        .bind(lower_id)
        .bind(size.as_i64() + 1)
        .fetch_all(pool)
        .await?;
    let limit = usize::try_from(size.get()).unwrap_or(usize::from(u16::MAX));
    let next_cursor = if rows.len() > limit {
        rows.truncate(limit);
        rows.last().map(|row| row.id.clone())
    } else {
        None
    };
    Ok(MessagePage {
        items: rows,
        next_cursor,
    })
}

/// Adds one message to a channel.
pub async fn create_message(
    pool: &PgPool,
    channel_id: &str,
    account_id: &str,
    content: &str,
) -> Result<MessageRow, sqlx::Error> {
    sqlx::query_as(
        "INSERT INTO group_channel_message (id, channel_id, account_id, content) \
         VALUES ($1, $2, $3, $4) \
         RETURNING id, channel_id, account_id, content, created_at",
    )
    .bind(Id::new().to_string())
    .bind(channel_id)
    .bind(account_id)
    .bind(content)
    .fetch_one(pool)
    .await
}

/// A page of statuses posted into one group.
pub async fn statuses_page(
    pool: &PgPool,
    group_id: &str,
    params: PageParams,
) -> Result<StatusPage, sqlx::Error> {
    let size = PageSize::default_max(params.limit);
    let max_id = params.max_id.map(|id| id.to_string());
    let lower_id = params.lower_bound().map(|id| id.to_string());
    let order = match params.order() {
        PageOrder::NewestFirst => "DESC",
        PageOrder::OldestFirst => "ASC",
    };
    let sql = format!(
        "SELECT {STATUS_COLUMNS} FROM status s \
           JOIN account a ON a.id = s.account_id \
          WHERE s.group_id = $1 AND s.deleted_at IS NULL \
            AND s.quarantined_at IS NULL \
            AND a.deleted_at IS NULL AND a.suspended_at IS NULL \
            AND ($2::text IS NULL OR s.id < $2) \
            AND ($3::text IS NULL OR s.id > $3) \
          ORDER BY s.id {order} LIMIT $4"
    );
    let mut rows = sqlx::query_as::<_, StatusRow>(&sql)
        .bind(group_id)
        .bind(max_id)
        .bind(lower_id)
        .bind(size.as_i64() + 1)
        .fetch_all(pool)
        .await?;
    let limit = usize::try_from(size.get()).unwrap_or(usize::from(u16::MAX));
    let next_max_id = if rows.len() > limit {
        rows.truncate(limit);
        rows.last().map(|row| row.id.clone())
    } else {
        None
    };
    Ok(StatusPage {
        items: rows,
        next_max_id,
    })
}

/// The SQL predicate keeping private group statuses out of a status query for a viewer.
///
/// `alias` is the status table alias and `viewer_expr` is the bound viewer expression
/// (for example `$5::text` or `NULL::text` for an anonymous read).
pub(crate) fn status_group_visible_clause(alias: &str, viewer_expr: &str) -> String {
    format!(
        "({alias}.group_id IS NULL OR EXISTS ( \
            SELECT 1 FROM feed_group fg \
             WHERE fg.id = {alias}.group_id \
               AND (fg.visibility = 'public' \
                    OR ({viewer_expr} IS NOT NULL AND EXISTS ( \
                        SELECT 1 FROM group_member gm \
                         WHERE gm.group_id = fg.id AND gm.account_id = {viewer_expr}))) \
         ))"
    )
}
