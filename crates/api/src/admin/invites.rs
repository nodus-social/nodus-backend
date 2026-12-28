//! Moderation/Admin invitation management (`/api/v1/admin/invites`).

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::routing::{delete, get};
use axum::{Json, Router};
use chrono::{DateTime, Duration, Utc};
use rand::Rng as _;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::auth::Auth;
use crate::error::ApiResult;
use crate::state::AppState;

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/api/v1/admin/invites", get(list).post(create))
        .route("/api/v1/admin/invites/{id}", delete(revoke))
}

#[derive(Debug, Deserialize)]
struct CreateInviteRequest {
    #[serde(default = "default_max_uses")]
    max_uses: i32,
    /// Optional expiry in hours from now.
    expires_in_hours: Option<i64>,
    #[serde(default)]
    note: String,
}

fn default_max_uses() -> i32 {
    1
}

fn generate_code() -> String {
    const ALPHABET: &[u8] = b"abcdefghjkmnpqrstuvwxyz23456789";
    let mut rng = rand::rng();
    (0..16)
        .map(|_| ALPHABET[rng.random_range(0..ALPHABET.len())] as char)
        .collect()
}

async fn list(State(state): State<AppState>, auth: Auth) -> ApiResult<Json<Value>> {
    auth.require_admin("admin:read")?;
    let rows = nodus_server_store::invites::list(state.store().pool()).await?;
    let domain = &state.instance().domain;
    let items: Vec<Value> = rows
        .into_iter()
        .map(|row| {
            let url = format!("https://{domain}/auth/register?invite={}", row.code);
            json!({
                "id": row.id,
                "code": row.code,
                "url": url,
                "created_by": row.created_by,
                "max_uses": row.max_uses,
                "uses": row.uses,
                "expires_at": row.expires_at,
                "note": row.note,
                "created_at": row.created_at,
            })
        })
        .collect();
    Ok(Json(json!(items)))
}

async fn create(
    State(state): State<AppState>,
    auth: Auth,
    Json(body): Json<CreateInviteRequest>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    auth.require_admin("admin:write")?;
    let id = uuid::Uuid::now_v7().to_string();
    let code = generate_code();
    let max_uses = body.max_uses.clamp(1, 1000);
    let expires_at: Option<DateTime<Utc>> = body
        .expires_in_hours
        .filter(|&h| h > 0)
        .map(|h| Utc::now() + Duration::hours(h.min(24 * 365)));
    let note = body.note.trim();
    let row = nodus_server_store::invites::create(
        state.store().pool(),
        &id,
        &code,
        &auth.0.account.id,
        max_uses,
        expires_at,
        note,
    )
    .await?;
    let url = format!(
        "https://{}/auth/register?invite={}",
        state.instance().domain,
        row.code
    );
    Ok((
        StatusCode::CREATED,
        Json(json!({
            "id": row.id,
            "code": row.code,
            "url": url,
            "created_by": row.created_by,
            "max_uses": row.max_uses,
            "uses": row.uses,
            "expires_at": row.expires_at,
            "note": row.note,
            "created_at": row.created_at,
        })),
    ))
}

async fn revoke(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
) -> ApiResult<StatusCode> {
    auth.require_admin("admin:write")?;
    let removed = nodus_server_store::invites::revoke(state.store().pool(), &id).await?;
    if removed {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Ok(StatusCode::NOT_FOUND)
    }
}
