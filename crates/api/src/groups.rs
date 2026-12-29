//! Groups: public/private spaces, membership roles, group posts and message channels.
//!
//! Visibility is checked in the handler before a row is read, and the status read paths
//! apply the same private-group membership predicate so a group post cannot escape its
//! audience through timelines, profiles, search, trends or direct links.

use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, patch};
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use nodus_server_core::{Id, PageParams, PageSize};
use nodus_server_store::groups::{self, ChannelRow, GroupMemberRow, GroupRow, MessageRow};

use crate::auth::Auth;
use crate::body::JsonOrForm;
use crate::dto::AccountDto;
use crate::error::{ApiError, ApiResult};
use crate::mastodon::PageQuery;
use crate::state::AppState;

/// A group as listed and embedded in a detail response.
#[derive(Debug, Serialize)]
pub struct GroupDto {
    pub id: String,
    pub name: String,
    pub slug: String,
    pub description: String,
    pub visibility: String,
    pub owner_id: String,
    pub member_count: i64,
    pub viewer_role: Option<String>,
}

impl From<GroupRow> for GroupDto {
    fn from(row: GroupRow) -> Self {
        Self {
            id: row.id,
            name: row.name,
            slug: row.slug,
            description: row.description,
            visibility: row.visibility,
            owner_id: row.owner_id,
            member_count: row.member_count,
            viewer_role: row.viewer_role,
        }
    }
}

/// One member with the account summary the client renders.
#[derive(Debug, Serialize)]
pub struct MemberDto {
    pub account: AccountDto,
    pub role: String,
    pub joined_at: DateTime<Utc>,
}

/// A group detail with its member list flattened beside the group fields.
#[derive(Debug, Serialize)]
pub struct GroupDetailDto {
    #[serde(flatten)]
    pub group: GroupDto,
    pub members: Vec<MemberDto>,
}

/// One message channel in a group.
#[derive(Debug, Serialize)]
pub struct ChannelDto {
    pub id: String,
    pub group_id: String,
    pub name: String,
    pub description: String,
    pub created_at: DateTime<Utc>,
}

impl From<ChannelRow> for ChannelDto {
    fn from(row: ChannelRow) -> Self {
        Self {
            id: row.id,
            group_id: row.group_id,
            name: row.name,
            description: row.description,
            created_at: row.created_at,
        }
    }
}

/// One channel message with its author summary.
#[derive(Debug, Serialize)]
pub struct MessageDto {
    pub id: String,
    pub channel_id: String,
    pub account: AccountDto,
    pub content: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
pub struct CreateGroupForm {
    #[serde(default)]
    name: String,
    #[serde(default)]
    slug: Option<String>,
    #[serde(default)]
    description: Option<String>,
    #[serde(default = "default_visibility")]
    visibility: String,
    #[serde(default)]
    channel: Option<String>,
}

fn default_visibility() -> String {
    "public".to_owned()
}

#[derive(Debug, Deserialize)]
pub struct UpdateGroupForm {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    visibility: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct AddMemberForm {
    #[serde(default)]
    account_id: String,
    #[serde(default)]
    role: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct UpdateMemberForm {
    #[serde(default)]
    role: String,
}

#[derive(Debug, Deserialize)]
pub struct CreateChannelForm {
    #[serde(default)]
    name: String,
    #[serde(default)]
    description: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct CreateMessageForm {
    #[serde(default)]
    content: String,
}

#[derive(Debug, Default, Deserialize)]
pub struct MessagesQuery {
    max_id: Option<String>,
    since_id: Option<String>,
    min_id: Option<String>,
    limit: Option<u32>,
    #[serde(default)]
    order: Option<String>,
}

const MAX_GROUP_NAME_CHARS: usize = 120;
const MAX_GROUP_DESCRIPTION_CHARS: usize = 2000;
const MAX_CHANNEL_NAME_CHARS: usize = 100;
const MAX_CHANNEL_DESCRIPTION_CHARS: usize = 500;
const MAX_MESSAGE_CONTENT_CHARS: usize = 4000;

fn validate_group_name(raw: &str) -> ApiResult<String> {
    let name = raw.trim();
    if name.is_empty() {
        return Err(ApiError::unprocessable(
            "Validation failed: name must not be empty",
        ));
    }
    if name.chars().count() > MAX_GROUP_NAME_CHARS {
        return Err(ApiError::unprocessable(
            "Validation failed: name is too long",
        ));
    }
    Ok(name.to_owned())
}

fn validate_group_description(raw: &str) -> ApiResult<&str> {
    let description = raw.trim();
    if description.chars().count() > MAX_GROUP_DESCRIPTION_CHARS {
        return Err(ApiError::unprocessable(
            "Validation failed: description is too long",
        ));
    }
    Ok(description)
}

fn validate_channel_name(raw: &str) -> ApiResult<&str> {
    let name = raw.trim();
    if name.is_empty() {
        return Err(ApiError::unprocessable(
            "Validation failed: channel name must not be empty",
        ));
    }
    if name.chars().count() > MAX_CHANNEL_NAME_CHARS {
        return Err(ApiError::unprocessable(
            "Validation failed: channel name is too long",
        ));
    }
    Ok(name)
}

fn validate_channel_description(raw: &str) -> ApiResult<&str> {
    let description = raw.trim();
    if description.chars().count() > MAX_CHANNEL_DESCRIPTION_CHARS {
        return Err(ApiError::unprocessable(
            "Validation failed: channel description is too long",
        ));
    }
    Ok(description)
}

fn validate_message_content(raw: &str) -> ApiResult<&str> {
    let content = raw.trim();
    if content.is_empty() {
        return Err(ApiError::unprocessable(
            "Validation failed: content must not be empty",
        ));
    }
    if content.chars().count() > MAX_MESSAGE_CONTENT_CHARS {
        return Err(ApiError::unprocessable(
            "Validation failed: content is too long",
        ));
    }
    Ok(content)
}

fn validate_visibility(raw: &str) -> ApiResult<String> {
    let visibility = raw.trim().to_ascii_lowercase();
    if !matches!(visibility.as_str(), "public" | "private") {
        return Err(ApiError::unprocessable(
            "Validation failed: visibility must be public or private",
        ));
    }
    Ok(visibility)
}

fn slugify(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    let mut pending_dash = false;
    for ch in name.chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_lowercase());
            pending_dash = false;
        } else if !pending_dash && !out.is_empty() {
            out.push('-');
            pending_dash = true;
        }
    }
    while out.ends_with('-') {
        out.pop();
    }
    out
}

fn normalize_slug(name: &str, provided: Option<&str>) -> ApiResult<String> {
    let slug = match provided {
        Some(raw) => raw.trim().to_ascii_lowercase(),
        None => slugify(name),
    };
    if slug.is_empty() {
        return Err(ApiError::unprocessable(
            "Validation failed: slug must not be empty",
        ));
    }
    if slug.len() > 80 {
        return Err(ApiError::unprocessable(
            "Validation failed: slug is too long",
        ));
    }
    if !slug
        .chars()
        .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '-')
    {
        return Err(ApiError::unprocessable(
            "Validation failed: slug may contain only lowercase letters, digits and hyphens",
        ));
    }
    Ok(slug)
}

fn map_unique_error(error: sqlx::Error, unique_message: &str) -> ApiError {
    if let Some(db) = error.as_database_error() {
        if db.is_unique_violation() {
            return ApiError::unprocessable(unique_message);
        }
        if db.is_foreign_key_violation() {
            return ApiError::unprocessable("Validation failed: referenced account does not exist");
        }
    }
    ApiError::from(error)
}

async fn visible_group(state: &AppState, id: &str, viewer: &str) -> ApiResult<GroupRow> {
    let group = groups::by_id(state.store().pool(), Some(viewer), id)
        .await?
        .ok_or_else(|| ApiError::not_found("Record not found"))?;
    if group.visibility == "private" && group.viewer_role.is_none() {
        return Err(ApiError::not_found("Record not found"));
    }
    Ok(group)
}

async fn member_group(state: &AppState, id: &str, viewer: &str) -> ApiResult<GroupRow> {
    let group = groups::by_id(state.store().pool(), Some(viewer), id)
        .await?
        .ok_or_else(|| ApiError::not_found("Record not found"))?;
    if group.viewer_role.is_none() {
        if group.visibility == "private" {
            return Err(ApiError::not_found("Record not found"));
        }
        return Err(ApiError::forbidden("You must be a member of this group"));
    }
    Ok(group)
}

fn require_group_role(group: &GroupRow, allowed: &[&str], message: &str) -> ApiResult<()> {
    let permitted = group
        .viewer_role
        .as_deref()
        .is_some_and(|role| allowed.contains(&role));
    if permitted {
        Ok(())
    } else {
        Err(ApiError::forbidden(message))
    }
}

async fn member_dto(state: &AppState, row: GroupMemberRow) -> ApiResult<Option<MemberDto>> {
    let Some(account) = state.store().account(&row.account_id).await? else {
        return Ok(None);
    };
    let pictures = state
        .store()
        .batch()
        .profile_pictures(std::slice::from_ref(&row.account_id))
        .run()
        .await?;
    let account = AccountDto::from_row(&account, state.instance())
        .with_pictures(pictures.profile_pictures.get(&row.account_id));
    Ok(Some(MemberDto {
        account,
        role: row.role,
        joined_at: row.joined_at,
    }))
}

async fn members_dto(state: &AppState, group_id: &str) -> ApiResult<Vec<MemberDto>> {
    let rows = groups::members(state.store().pool(), group_id, 500).await?;
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let ids: Vec<String> = rows.iter().map(|row| row.account_id.clone()).collect();
    let outcome = state
        .store()
        .batch()
        .accounts(&ids)
        .profile_pictures(&ids)
        .run()
        .await?;
    let mut members = Vec::with_capacity(rows.len());
    for row in rows {
        let Some(account) = outcome.accounts.get(&row.account_id) else {
            continue;
        };
        members.push(MemberDto {
            account: AccountDto::from_row(account, state.instance())
                .with_pictures(outcome.profile_pictures.get(&row.account_id)),
            role: row.role,
            joined_at: row.joined_at,
        });
    }
    Ok(members)
}

async fn message_dto(state: &AppState, row: MessageRow) -> ApiResult<Option<MessageDto>> {
    let Some(account) = state.store().account(&row.account_id).await? else {
        return Ok(None);
    };
    let pictures = state
        .store()
        .batch()
        .profile_pictures(std::slice::from_ref(&row.account_id))
        .run()
        .await?;
    let account = AccountDto::from_row(&account, state.instance())
        .with_pictures(pictures.profile_pictures.get(&row.account_id));
    Ok(Some(MessageDto {
        id: row.id,
        channel_id: row.channel_id,
        account,
        content: row.content,
        created_at: row.created_at,
    }))
}

/// `GET /api/v1/groups`
pub async fn list(State(state): State<AppState>, auth: Auth) -> ApiResult<Json<Vec<GroupDto>>> {
    auth.require_scope("read:statuses")?;
    let rows = groups::list_for_viewer(state.store().pool(), &auth.0.account.id, 200).await?;
    Ok(Json(rows.into_iter().map(GroupDto::from).collect()))
}

/// `POST /api/v1/groups`
pub async fn create(
    State(state): State<AppState>,
    auth: Auth,
    JsonOrForm(form): JsonOrForm<CreateGroupForm>,
) -> ApiResult<Json<GroupDto>> {
    auth.require_scope("write:statuses")?;
    let name = validate_group_name(&form.name)?;
    let visibility = validate_visibility(&form.visibility)?;
    let slug = normalize_slug(&name, form.slug.as_deref())?;
    let description = match form.description.as_deref() {
        Some(raw) => validate_group_description(raw)?,
        None => "",
    };
    let channel = match form.channel.as_deref() {
        Some(raw) => Some(validate_channel_name(raw)?),
        None => None,
    };
    if groups::slug_exists(state.store().pool(), &slug).await? {
        return Err(ApiError::unprocessable("slug has already been taken"));
    }
    let row = groups::create(
        state.store().pool(),
        &groups::NewGroup {
            name: &name,
            slug: &slug,
            description,
            visibility: &visibility,
            owner_id: &auth.0.account.id,
            channel,
        },
    )
    .await
    .map_err(|error| map_unique_error(error, "slug has already been taken"))?;
    Ok(Json(GroupDto::from(row)))
}

/// `GET /api/v1/groups/{id}`
pub async fn show(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
) -> ApiResult<Json<GroupDetailDto>> {
    auth.require_scope("read:statuses")?;
    let group = visible_group(&state, &id, &auth.0.account.id).await?;
    let members = members_dto(&state, &id).await?;
    Ok(Json(GroupDetailDto {
        group: GroupDto::from(group),
        members,
    }))
}

/// `PATCH /api/v1/groups/{id}`
pub async fn update(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
    JsonOrForm(form): JsonOrForm<UpdateGroupForm>,
) -> ApiResult<Json<GroupDto>> {
    auth.require_scope("write:statuses")?;
    let group = visible_group(&state, &id, &auth.0.account.id).await?;
    require_group_role(
        &group,
        &["owner", "admin"],
        "Only the group owner or an admin can update this group",
    )?;
    let name = match form.name.as_deref() {
        Some(raw) => Some(validate_group_name(raw)?),
        None => None,
    };
    let visibility = match form.visibility.as_deref() {
        Some(raw) => Some(validate_visibility(raw)?),
        None => None,
    };
    let description = match form.description.as_deref() {
        Some(raw) => Some(validate_group_description(raw)?),
        None => None,
    };
    let updated = groups::update(
        state.store().pool(),
        &id,
        name.as_deref(),
        description,
        visibility.as_deref(),
        Some(&auth.0.account.id),
    )
    .await?
    .ok_or_else(|| ApiError::not_found("Record not found"))?;
    Ok(Json(GroupDto::from(updated)))
}

/// `DELETE /api/v1/groups/{id}`
pub async fn destroy(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
) -> ApiResult<StatusCode> {
    auth.require_scope("write:statuses")?;
    let group = visible_group(&state, &id, &auth.0.account.id).await?;
    require_group_role(
        &group,
        &["owner"],
        "Only the group owner can delete this group",
    )?;
    if !groups::delete(state.store().pool(), &id).await? {
        return Err(ApiError::not_found("Record not found"));
    }
    Ok(StatusCode::NO_CONTENT)
}

/// `GET /api/v1/groups/{id}/members`
pub async fn list_members(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
) -> ApiResult<Json<Vec<MemberDto>>> {
    auth.require_scope("read:statuses")?;
    let _group = visible_group(&state, &id, &auth.0.account.id).await?;
    Ok(Json(members_dto(&state, &id).await?))
}

/// `POST /api/v1/groups/{id}/members`
pub async fn add_member(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
    JsonOrForm(form): JsonOrForm<AddMemberForm>,
) -> ApiResult<Json<MemberDto>> {
    auth.require_scope("write:statuses")?;
    let group = visible_group(&state, &id, &auth.0.account.id).await?;
    let account_id = form.account_id.trim();
    if account_id.is_empty() {
        return Err(ApiError::unprocessable(
            "Validation failed: account_id is required",
        ));
    }
    let role = form
        .role
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("member")
        .to_ascii_lowercase();
    if role == "owner" {
        return Err(ApiError::forbidden(
            "The group owner role cannot be granted",
        ));
    }
    if !matches!(role.as_str(), "member" | "admin") {
        return Err(ApiError::unprocessable(
            "Validation failed: role must be member or admin",
        ));
    }
    let is_self = account_id == auth.0.account.id;
    if is_self && role == "admin" {
        return Err(ApiError::forbidden(
            "You cannot grant yourself the admin role",
        ));
    }
    let is_public_self_join = is_self && group.visibility == "public" && role == "member";
    if !is_public_self_join {
        require_group_role(
            &group,
            &["owner", "admin"],
            "Only the group owner or an admin can add members",
        )?;
        if role == "admin" && group.viewer_role.as_deref() != Some("owner") {
            return Err(ApiError::forbidden(
                "Only the group owner can grant the admin role",
            ));
        }
    }
    if state.store().account(account_id).await?.is_none() {
        return Err(ApiError::not_found("Record not found"));
    }
    let member = groups::add_member(state.store().pool(), &id, account_id, &role)
        .await
        .map_err(|error| map_unique_error(error, "account is already a member"))?;
    let dto = member_dto(&state, member)
        .await?
        .ok_or_else(|| ApiError::not_found("Record not found"))?;
    Ok(Json(dto))
}

/// `PATCH /api/v1/groups/{id}/members/{account_id}`
pub async fn update_member(
    State(state): State<AppState>,
    auth: Auth,
    Path((id, account_id)): Path<(String, String)>,
    JsonOrForm(form): JsonOrForm<UpdateMemberForm>,
) -> ApiResult<Json<MemberDto>> {
    auth.require_scope("write:statuses")?;
    let group = visible_group(&state, &id, &auth.0.account.id).await?;
    require_group_role(
        &group,
        &["owner"],
        "Only the group owner can change member roles",
    )?;
    let target_role = groups::role_of(state.store().pool(), &id, &account_id)
        .await?
        .ok_or_else(|| ApiError::not_found("Record not found"))?;
    if target_role == "owner" || account_id == group.owner_id {
        return Err(ApiError::forbidden(
            "The group owner's role cannot be changed",
        ));
    }
    let role = form.role.trim().to_ascii_lowercase();
    if role == "owner" {
        return Err(ApiError::forbidden(
            "The group owner role cannot be granted",
        ));
    }
    if !matches!(role.as_str(), "member" | "admin") {
        return Err(ApiError::unprocessable(
            "Validation failed: role must be member or admin",
        ));
    }
    let member = groups::set_member_role(state.store().pool(), &id, &account_id, &role)
        .await?
        .ok_or_else(|| ApiError::not_found("Record not found"))?;
    let dto = member_dto(&state, member)
        .await?
        .ok_or_else(|| ApiError::not_found("Record not found"))?;
    Ok(Json(dto))
}

/// `DELETE /api/v1/groups/{id}/members/{account_id}`
pub async fn remove_member(
    State(state): State<AppState>,
    auth: Auth,
    Path((id, account_id)): Path<(String, String)>,
) -> ApiResult<StatusCode> {
    auth.require_scope("write:statuses")?;
    let group = visible_group(&state, &id, &auth.0.account.id).await?;
    let is_self = account_id == auth.0.account.id;
    if !is_self {
        require_group_role(
            &group,
            &["owner", "admin"],
            "Only the group owner or an admin can remove members",
        )?;
    }
    let target_role = groups::role_of(state.store().pool(), &id, &account_id)
        .await?
        .ok_or_else(|| ApiError::not_found("Record not found"))?;
    if target_role == "owner" || account_id == group.owner_id {
        return Err(ApiError::forbidden("The group owner cannot be removed"));
    }
    if !is_self && group.viewer_role.as_deref() == Some("admin") && target_role != "member" {
        return Err(ApiError::forbidden("Admins can only remove members"));
    }
    if !groups::remove_member(state.store().pool(), &id, &account_id).await? {
        return Err(ApiError::not_found("Record not found"));
    }
    Ok(StatusCode::NO_CONTENT)
}

/// `POST /api/v1/groups/{id}/statuses`
pub async fn create_status(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult<Response> {
    crate::statuses::create_in_group(&state, &auth, &headers, &body, &id).await
}

/// `GET /api/v1/groups/{id}/statuses`
pub async fn group_statuses(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
    Query(query): Query<PageQuery>,
) -> ApiResult<Response> {
    auth.require_scope("read:statuses")?;
    let _group = visible_group(&state, &id, &auth.0.account.id).await?;
    let params = query.params()?;
    let page = groups::statuses_page(state.store().pool(), &id, params).await?;
    let next = page.next_max_id;
    let viewer = Some(auth.0.account.id.as_str());
    let (items, _, _) =
        crate::pages::hydrate_statuses(&state, page.items, viewer, &[], None).await?;
    let mut response = Json(items).into_response();
    if let Some(next) = next {
        let size = PageSize::default_max(params.limit);
        if let Some(link) = params.next_link(
            &format!("/api/v1/groups/{id}/statuses"),
            next.parse().ok(),
            size,
        ) {
            if let Ok(value) = HeaderValue::from_str(&link) {
                response.headers_mut().insert(header::LINK, value);
            }
        }
    }
    Ok(response)
}

/// `GET /api/v1/groups/{id}/channels`
pub async fn list_channels(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
) -> ApiResult<Json<Vec<ChannelDto>>> {
    auth.require_scope("read:statuses")?;
    let _group = visible_group(&state, &id, &auth.0.account.id).await?;
    let rows = groups::channels(state.store().pool(), &id).await?;
    Ok(Json(rows.into_iter().map(ChannelDto::from).collect()))
}

/// `POST /api/v1/groups/{id}/channels`
pub async fn create_channel(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
    JsonOrForm(form): JsonOrForm<CreateChannelForm>,
) -> ApiResult<Json<ChannelDto>> {
    auth.require_scope("write:statuses")?;
    let group = visible_group(&state, &id, &auth.0.account.id).await?;
    require_group_role(
        &group,
        &["owner", "admin"],
        "Only the group owner or an admin can create channels",
    )?;
    let name = validate_channel_name(&form.name)?;
    let description = match form.description.as_deref() {
        Some(raw) => validate_channel_description(raw)?,
        None => "",
    };
    let row = groups::create_channel(state.store().pool(), &id, name, description).await?;
    Ok(Json(ChannelDto::from(row)))
}

/// `DELETE /api/v1/groups/{id}/channels/{channel_id}`
pub async fn delete_channel(
    State(state): State<AppState>,
    auth: Auth,
    Path((id, channel_id)): Path<(String, String)>,
) -> ApiResult<StatusCode> {
    auth.require_scope("write:statuses")?;
    let group = visible_group(&state, &id, &auth.0.account.id).await?;
    require_group_role(
        &group,
        &["owner", "admin"],
        "Only the group owner or an admin can delete channels",
    )?;
    if !groups::delete_channel(state.store().pool(), &id, &channel_id).await? {
        return Err(ApiError::not_found("Record not found"));
    }
    Ok(StatusCode::NO_CONTENT)
}

fn message_params(query: &MessagesQuery) -> ApiResult<(PageParams, bool)> {
    let parse = |raw: &Option<String>, field: &str| -> ApiResult<Option<Id>> {
        match raw {
            None => Ok(None),
            Some(value) => value
                .parse::<Id>()
                .map(Some)
                .map_err(|_| ApiError::unprocessable(format!("{field} must be a valid id"))),
        }
    };
    let params = PageParams::new()
        .with_max_id(parse(&query.max_id, "max_id")?)
        .with_since_id(parse(&query.since_id, "since_id")?)
        .with_min_id(parse(&query.min_id, "min_id")?)
        .with_limit(query.limit);
    let params = params
        .validate()
        .map_err(|error| ApiError::unprocessable(error.to_string()))?;
    let oldest = match query.order.as_deref() {
        Some(value) if value.eq_ignore_ascii_case("oldest") => true,
        Some(value) if value.eq_ignore_ascii_case("newest") => false,
        Some(_) => {
            return Err(ApiError::unprocessable(
                "Validation failed: order must be newest or oldest",
            ));
        }
        None => query.min_id.is_some(),
    };
    Ok((params, oldest))
}

/// `GET /api/v1/groups/{id}/channels/{channel_id}/messages`
pub async fn list_messages(
    State(state): State<AppState>,
    auth: Auth,
    Path((id, channel_id)): Path<(String, String)>,
    Query(query): Query<MessagesQuery>,
) -> ApiResult<Response> {
    auth.require_scope("read:statuses")?;
    let _group = member_group(&state, &id, &auth.0.account.id).await?;
    if groups::channel(state.store().pool(), &id, &channel_id)
        .await?
        .is_none()
    {
        return Err(ApiError::not_found("Record not found"));
    }
    let (params, oldest) = message_params(&query)?;
    let page = groups::messages_page(state.store().pool(), &channel_id, params, oldest).await?;
    let next_cursor = page.next_cursor;
    let mut account_ids: Vec<String> = page
        .items
        .iter()
        .map(|row| row.account_id.clone())
        .collect();
    account_ids.sort_unstable();
    account_ids.dedup();
    let outcome = if account_ids.is_empty() {
        None
    } else {
        Some(
            state
                .store()
                .batch()
                .accounts(&account_ids)
                .profile_pictures(&account_ids)
                .run()
                .await?,
        )
    };
    let mut items = Vec::with_capacity(page.items.len());
    for row in page.items {
        let Some(outcome) = &outcome else {
            continue;
        };
        let Some(account) = outcome.accounts.get(&row.account_id) else {
            continue;
        };
        items.push(MessageDto {
            id: row.id,
            channel_id: row.channel_id,
            account: AccountDto::from_row(account, state.instance())
                .with_pictures(outcome.profile_pictures.get(&row.account_id)),
            content: row.content,
            created_at: row.created_at,
        });
    }
    let mut response = Json(items).into_response();
    if let Some(cursor) = next_cursor {
        let size = PageSize::default_max(params.limit);
        let field = if oldest { "min_id" } else { "max_id" };
        let link = format!(
            "</api/v1/groups/{id}/channels/{channel_id}/messages?{field}={cursor}&limit={}>; rel=\"next\"",
            size.get()
        );
        if let Ok(value) = HeaderValue::from_str(&link) {
            response.headers_mut().insert(header::LINK, value);
        }
    }
    Ok(response)
}

/// `POST /api/v1/groups/{id}/channels/{channel_id}/messages`
pub async fn create_message(
    State(state): State<AppState>,
    auth: Auth,
    Path((id, channel_id)): Path<(String, String)>,
    JsonOrForm(form): JsonOrForm<CreateMessageForm>,
) -> ApiResult<Json<MessageDto>> {
    auth.require_scope("write:statuses")?;
    let _group = member_group(&state, &id, &auth.0.account.id).await?;
    if groups::channel(state.store().pool(), &id, &channel_id)
        .await?
        .is_none()
    {
        return Err(ApiError::not_found("Record not found"));
    }
    let content = validate_message_content(&form.content)?;
    let row = groups::create_message(
        state.store().pool(),
        &channel_id,
        &auth.0.account.id,
        content,
    )
    .await?;
    let dto = message_dto(&state, row)
        .await?
        .ok_or_else(|| ApiError::not_found("Record not found"))?;
    Ok(Json(dto))
}

/// The group router fragment, mounted by `crate::router`.
pub fn router() -> Router<AppState> {
    Router::new()
        .route("/api/v1/groups", get(list).post(create))
        .route(
            "/api/v1/groups/{id}",
            get(show).patch(update).delete(destroy),
        )
        .route(
            "/api/v1/groups/{id}/members",
            get(list_members).post(add_member),
        )
        .route(
            "/api/v1/groups/{id}/members/{account_id}",
            patch(update_member).delete(remove_member),
        )
        .route(
            "/api/v1/groups/{id}/statuses",
            get(group_statuses).post(create_status),
        )
        .route(
            "/api/v1/groups/{id}/channels",
            get(list_channels).post(create_channel),
        )
        .route(
            "/api/v1/groups/{id}/channels/{channel_id}",
            delete(delete_channel),
        )
        .route(
            "/api/v1/groups/{id}/channels/{channel_id}/messages",
            get(list_messages).post(create_message),
        )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn group_description_length_is_bounded_by_chars() {
        let ok = "é".repeat(MAX_GROUP_DESCRIPTION_CHARS);
        assert_eq!(validate_group_description(&ok).unwrap(), ok);
        let too_long = "é".repeat(MAX_GROUP_DESCRIPTION_CHARS + 1);
        assert_eq!(
            validate_group_description(&too_long).unwrap_err().status(),
            StatusCode::UNPROCESSABLE_ENTITY
        );
    }

    #[test]
    fn channel_name_and_description_lengths_are_bounded_by_chars() {
        assert_eq!(
            validate_channel_name("   ").unwrap_err().status(),
            StatusCode::UNPROCESSABLE_ENTITY
        );
        let ok_name = "é".repeat(MAX_CHANNEL_NAME_CHARS);
        assert_eq!(validate_channel_name(&ok_name).unwrap(), ok_name);
        let long_name = "é".repeat(MAX_CHANNEL_NAME_CHARS + 1);
        assert_eq!(
            validate_channel_name(&long_name).unwrap_err().status(),
            StatusCode::UNPROCESSABLE_ENTITY
        );

        let ok_desc = "é".repeat(MAX_CHANNEL_DESCRIPTION_CHARS);
        assert_eq!(validate_channel_description(&ok_desc).unwrap(), ok_desc);
        let long_desc = "é".repeat(MAX_CHANNEL_DESCRIPTION_CHARS + 1);
        assert_eq!(
            validate_channel_description(&long_desc)
                .unwrap_err()
                .status(),
            StatusCode::UNPROCESSABLE_ENTITY
        );
    }

    #[test]
    fn message_content_length_is_bounded_by_chars() {
        assert_eq!(
            validate_message_content("   ").unwrap_err().status(),
            StatusCode::UNPROCESSABLE_ENTITY
        );
        let ok = "é".repeat(MAX_MESSAGE_CONTENT_CHARS);
        assert_eq!(validate_message_content(&ok).unwrap(), ok);
        let too_long = "é".repeat(MAX_MESSAGE_CONTENT_CHARS + 1);
        assert_eq!(
            validate_message_content(&too_long).unwrap_err().status(),
            StatusCode::UNPROCESSABLE_ENTITY
        );
    }
}
