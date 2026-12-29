//! Best-effort local event emission into `sync_event` for Nodus Sync Protocol v1.
//!
//! Strictly enforces the public-only invariant: statuses whose visibility is not
//! `public` are never recorded into `sync_event`.

use chrono::SecondsFormat;
use nodus_server_sdk::sync::{EntityKind, SyncOp, SyncScope};
use nodus_server_store::accounts::AccountRow;
use nodus_server_store::statuses::StatusRow;
use nodus_server_store::sync;
use serde_json::json;

use crate::state::AppState;

/// Emits an `upsert` event for a public local status (no-op for non-public statuses).
pub async fn emit_status_upsert(state: &AppState, account: &AccountRow, row: &StatusRow) {
    if row.visibility != "public" {
        return;
    }
    let entity_uri = crate::activitypub::status_url(state, row);
    let actor_uri = crate::activitypub::actor_url(state, account);
    let payload = json!({
        "entity_kind": "status",
        "entity_uri": entity_uri,
        "actor_uri": actor_uri,
        "origin_host": state.instance().domain,
        "username": account.username,
        "display_name": account.display_name,
        "content": row.content,
        "content_html": row.content_html,
        "spoiler_text": row.spoiler_text,
        "sensitive": row.sensitive,
        "language": row.language,
        "created_at": row.created_at.to_rfc3339_opts(SecondsFormat::Secs, true),
        "edited_at": row.edited_at.map(|dt| dt.to_rfc3339_opts(SecondsFormat::Secs, true)),
        "favourites_count": row.favourites_count,
        "reblogs_count": row.reblogs_count,
        "replies_count": row.replies_count,
    });
    if let Err(error) = sync::record_event(
        state.store().pool(),
        SyncScope::Statuses,
        SyncOp::Upsert,
        EntityKind::Status,
        &entity_uri,
        Some(&actor_uri),
        &state.instance().domain,
        payload,
    )
    .await
    {
        tracing::warn!(%error, status_id = %row.id, "failed recording NSP status upsert event");
    }
}

/// Emits a `tombstone` event for a deleted public local status.
pub async fn emit_status_delete(state: &AppState, account: &AccountRow, row: &StatusRow) {
    if row.visibility != "public" {
        return;
    }
    let entity_uri = crate::activitypub::status_url(state, row);
    let actor_uri = crate::activitypub::actor_url(state, account);
    let payload = json!({
        "entity_kind": "status",
        "entity_uri": entity_uri,
        "actor_uri": actor_uri,
        "origin_host": state.instance().domain,
        "op": "tombstone",
    });
    if let Err(error) = sync::record_event(
        state.store().pool(),
        SyncScope::Deletes,
        SyncOp::Tombstone,
        EntityKind::Status,
        &entity_uri,
        Some(&actor_uri),
        &state.instance().domain,
        payload,
    )
    .await
    {
        tracing::warn!(%error, status_id = %row.id, "failed recording NSP status tombstone event");
    }
}

/// Emits an `upsert` event for a local profile update.
pub async fn emit_profile_upsert(state: &AppState, account: &AccountRow) {
    let actor_uri = crate::activitypub::actor_url(state, account);
    let payload = json!({
        "entity_kind": "account",
        "entity_uri": actor_uri,
        "actor_uri": actor_uri,
        "origin_host": state.instance().domain,
        "username": account.username,
        "display_name": account.display_name,
        "note": account.note,
        "locked": account.locked,
        "bot": account.bot,
    });
    if let Err(error) = sync::record_event(
        state.store().pool(),
        SyncScope::Profiles,
        SyncOp::Upsert,
        EntityKind::Account,
        &actor_uri,
        Some(&actor_uri),
        &state.instance().domain,
        payload,
    )
    .await
    {
        tracing::warn!(%error, account_id = %account.id, "failed recording NSP profile upsert event");
    }
}

/// Emits a `counters` event for a public local status (globally coalesced by provider).
pub async fn emit_interactions_update(state: &AppState, account: &AccountRow, row: &StatusRow) {
    if row.visibility != "public" {
        return;
    }
    let entity_uri = crate::activitypub::status_url(state, row);
    let actor_uri = crate::activitypub::actor_url(state, account);
    let payload = json!({
        "entity_kind": "status",
        "entity_uri": entity_uri,
        "favourites_count": row.favourites_count,
        "reblogs_count": row.reblogs_count,
        "replies_count": row.replies_count,
    });
    if let Err(error) = sync::record_event(
        state.store().pool(),
        SyncScope::Interactions,
        SyncOp::Counters,
        EntityKind::Status,
        &entity_uri,
        Some(&actor_uri),
        &state.instance().domain,
        payload,
    )
    .await
    {
        tracing::warn!(%error, status_id = %row.id, "failed recording NSP interactions event");
    }
}
