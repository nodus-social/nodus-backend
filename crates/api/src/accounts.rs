//! Account lookup, follow graph and relationship endpoints.

use axum::extract::{FromRequest, Multipart, Path, Query, RawQuery, Request, State};
use axum::http::header::CONTENT_TYPE;
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use chrono::{Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;

use nodus_server_core::{PageParams, PageSize};
use nodus_server_store::accounts::AccountRow;
use nodus_server_store::social::{FollowOutcome, Relationship};

use crate::auth::{Auth, MaybeAuth, RecoveryAuth};
use crate::body::OptionalJsonOrForm;
use crate::dto::{accounts_with_pictures, own_account_with_pictures, AccountDto};
use crate::error::{ApiError, ApiResult};
use crate::mastodon::PageQuery;
use crate::media::{ProfileSlot, UploadFile};
use crate::profile_fields::ProfileFieldInput;
use crate::state::{AppState, InstanceConfig};

/// The fields a client may send to `PATCH /api/v1/accounts/update_credentials`.
///
/// Everything is optional so a form that only changes the display name does not blank the
/// rest of the profile.
#[derive(Debug, Default, Deserialize)]
pub struct UpdateCredentials {
    #[serde(default)]
    pub display_name: Option<String>,
    #[serde(default)]
    pub note: Option<String>,
    #[serde(default)]
    pub locked: Option<bool>,
    #[serde(default)]
    pub bot: Option<bool>,
    #[serde(default)]
    pub discoverable: Option<bool>,
    #[serde(default)]
    pub indexable: Option<bool>,
    /// A media id the reader has already uploaded, not a URL.
    #[serde(default)]
    pub avatar: Option<String>,
    #[serde(default)]
    pub header: Option<String>,
    /// The name/value rows shown beside the bio. A save replaces the whole list, which is
    /// how the editor on the other side of the form works; omit the member to leave the
    /// rows alone. Only a JSON body can carry it: the form encoding this route also accepts
    /// has no nested keys, so a form post cannot set rows.
    #[serde(default)]
    pub fields: Option<Vec<ProfileFieldInput>>,
    /// Local profile tags, stored as `badge: true` entries in `account.roles`. A save
    /// replaces the whole list; omit the member to leave the tags alone, and send an empty
    /// list or empty value to clear them. JSON accepts an array or a comma-separated
    /// string; multipart and form bodies accept repeated `tags` fields, each a
    /// comma-separated list. Only local accounts may set them.
    #[serde(default, deserialize_with = "crate::account_tags::deserialize_tags")]
    pub tags: Option<Vec<String>>,
}

/// The largest urlencoded credentials form read, matching the optional-form extractor.
const CREDENTIALS_FORM_MAX_BYTES: usize = 256 * 1024;

/// One file part from a multipart credentials form.
///
/// The bytes are held until the whole body has been read; the profile itself is written
/// only after every part has been ingested, so a refused part leaves the profile unchanged.
struct ProfileUpload {
    bytes: Vec<u8>,
    content_type: String,
}

impl ProfileUpload {
    fn as_upload(&self) -> UploadFile<'_> {
        UploadFile {
            bytes: &self.bytes,
            content_type: &self.content_type,
            description: "",
            sensitive: false,
            lossless: false,
        }
    }
}

#[derive(Default)]
struct ProfileUploads {
    avatar: Option<ProfileUpload>,
    header: Option<ProfileUpload>,
}

/// The credentials body in any of the encodings a Mastodon client uses.
///
/// A form or JSON body carries attachment ids; a multipart body carries the picture
/// bytes themselves, which is the only shape that can change a profile picture in one
/// request.
pub struct CredentialsBody {
    values: UpdateCredentials,
    uploads: ProfileUploads,
}

impl FromRequest<AppState> for CredentialsBody {
    type Rejection = Response;

    async fn from_request(request: Request, state: &AppState) -> Result<Self, Self::Rejection> {
        let content_type = request
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .map(|value| value.trim_start().to_ascii_lowercase());
        if content_type
            .as_deref()
            .is_some_and(|value| value.starts_with("multipart/form-data"))
        {
            let multipart = <Multipart as FromRequest<AppState>>::from_request(request, state)
                .await
                .map_err(IntoResponse::into_response)?;
            return read_multipart(multipart)
                .await
                .map_err(IntoResponse::into_response);
        }
        if content_type
            .as_deref()
            .is_some_and(|value| value.starts_with("application/x-www-form-urlencoded"))
        {
            let bytes = axum::body::to_bytes(request.into_body(), CREDENTIALS_FORM_MAX_BYTES)
                .await
                .map_err(|_| {
                    ApiError::unprocessable("Could not read the credentials form").into_response()
                })?;
            return read_form(&bytes).map_err(IntoResponse::into_response);
        }
        let Json(values) = Json::<UpdateCredentials>::from_request(request, state)
            .await
            .map_err(IntoResponse::into_response)?;
        Ok(Self {
            values,
            uploads: ProfileUploads::default(),
        })
    }
}

/// Reads the urlencoded credentials form.
///
/// `tags` is read as a list so repeated `tags` fields and comma-separated values both
/// reach the validator; every scalar member matches the multipart form below.
fn read_form(bytes: &[u8]) -> ApiResult<CredentialsBody> {
    let pairs: Vec<(String, String)> = serde_urlencoded::from_bytes(bytes).map_err(|error| {
        ApiError::unprocessable(format!("that form body does not fit: {error}"))
    })?;
    let mut values = UpdateCredentials::default();
    for (name, text) in pairs {
        if is_fields_part(&name) {
            return Err(fields_refused());
        }
        apply_form_field(&mut values, &name, &text)?;
    }
    Ok(CredentialsBody {
        values,
        uploads: ProfileUploads::default(),
    })
}

fn fields_refused() -> ApiError {
    ApiError::unprocessable(
        "Profile fields cannot be sent in a form body: form parts have no nested keys, so the rows would be lost. Send the fields in a JSON body; the picture upload may stay multipart.",
    )
}

/// Applies one scalar credentials form field, shared by multipart and urlencoded bodies.
///
/// Unknown scalar parameters are ignored, the way Rails ignores the permit-list's
/// leftovers, so an older client stays usable.
fn apply_form_field(values: &mut UpdateCredentials, name: &str, text: &str) -> ApiResult<()> {
    match name {
        "display_name" => values.display_name = Some(text.to_owned()),
        "note" => values.note = Some(text.to_owned()),
        "locked" => values.locked = Some(parse_form_bool(name, text)?),
        "bot" => values.bot = Some(parse_form_bool(name, text)?),
        "discoverable" => values.discoverable = Some(parse_form_bool(name, text)?),
        "indexable" => values.indexable = Some(parse_form_bool(name, text)?),
        "avatar" => values.avatar = Some(text.to_owned()),
        "header" => values.header = Some(text.to_owned()),
        "tags" => values
            .tags
            .get_or_insert_with(Vec::new)
            .push(text.to_owned()),
        _ => {}
    }
    Ok(())
}

/// Reads a profile form, keeping file parts in memory until the handler has validated
/// everything.
///
/// The row list is the one parameter the form encoding cannot spell — `fields` is a nested
/// array and multipart has no nested keys — so it is refused with a sentence rather than
/// dropped, which would report a save that never happened.
async fn read_multipart(mut multipart: Multipart) -> ApiResult<CredentialsBody> {
    let mut values = UpdateCredentials::default();
    let mut uploads = ProfileUploads::default();
    while let Some(field) = multipart
        .next_field()
        .await
        .map_err(|_| ApiError::unprocessable("Malformed multipart body"))?
    {
        let name = field.name().unwrap_or_default().to_owned();
        if is_fields_part(&name) {
            return Err(fields_refused());
        }
        match name.as_str() {
            "avatar" | "header" => {
                if field.file_name().is_some() {
                    let content_type = field
                        .content_type()
                        .unwrap_or("application/octet-stream")
                        .to_owned();
                    let bytes = field
                        .bytes()
                        .await
                        .map_err(|_| ApiError::unprocessable("Could not read the upload"))?
                        .to_vec();
                    let upload = ProfileUpload {
                        bytes,
                        content_type,
                    };
                    if name == "avatar" {
                        uploads.avatar = Some(upload);
                    } else {
                        uploads.header = Some(upload);
                    }
                } else {
                    let id = field
                        .text()
                        .await
                        .map_err(|_| ApiError::unprocessable(format!("Could not read {name}")))?;
                    if name == "avatar" {
                        values.avatar = Some(id);
                    } else {
                        values.header = Some(id);
                    }
                }
            }
            _ => {
                if let Some(filename) = field.file_name() {
                    return Err(ApiError::unprocessable(format!(
                        "Multipart part \u{201c}{name}\u{201d} (file {filename}) is not a profile picture: only avatar and header may carry a file."
                    )));
                }
                let text = field
                    .text()
                    .await
                    .map_err(|_| ApiError::unprocessable(format!("Could not read {name}")))?;
                apply_form_field(&mut values, &name, &text)?;
            }
        }
    }
    Ok(CredentialsBody { values, uploads })
}

fn is_fields_part(name: &str) -> bool {
    name == "fields" || name.starts_with("fields[") || name.starts_with("fields_attributes")
}

fn parse_form_bool(name: &str, text: &str) -> ApiResult<bool> {
    text.trim()
        .parse()
        .map_err(|_| ApiError::unprocessable(format!("{name} must be true or false")))
}

/// `PATCH /api/v1/accounts/update_credentials`
pub async fn update_credentials(
    State(state): State<AppState>,
    auth: Auth,
    CredentialsBody {
        mut values,
        uploads,
    }: CredentialsBody,
) -> ApiResult<Json<AccountDto>> {
    auth.require_scope("write:accounts")?;
    if values.tags.is_some() && !auth.0.account.local {
        return Err(ApiError::forbidden(
            "Remote account roles cannot be edited here",
        ));
    }
    let tags = values
        .tags
        .as_deref()
        .map(crate::account_tags::to_stored)
        .transpose()?;
    if let Some(upload) = uploads.avatar.as_ref() {
        let media = crate::media::ingest_upload(&state, &auth, upload.as_upload()).await?;
        values.avatar = Some(media.id);
    }
    if let Some(upload) = uploads.header.as_ref() {
        let media = crate::media::ingest_upload(&state, &auth, upload.as_upload()).await?;
        values.header = Some(media.id);
    }
    let display_name = values.display_name.as_deref().map(str::trim);
    if let Some(value) = display_name {
        if value.chars().count() > 30 {
            return Err(ApiError::unprocessable(
                "display_name must be at most 30 characters",
            ));
        }
    }
    let note = values.note.as_deref();
    if let Some(value) = note {
        if value.chars().count() > 500 {
            return Err(ApiError::unprocessable(
                "note must be at most 500 characters",
            ));
        }
    }
    let avatar_ref =
        attachment_ref(&state, &auth, values.avatar.as_deref(), ProfileSlot::Avatar).await?;
    let header_ref =
        attachment_ref(&state, &auth, values.header.as_deref(), ProfileSlot::Header).await?;
    let fields = values
        .fields
        .as_deref()
        .map(|rows| crate::profile_fields::to_stored(rows, &auth.0.account.fields))
        .transpose()?;
    let update = nodus_server_store::accounts::ProfileUpdate {
        display_name,
        note,
        locked: values.locked,
        bot: values.bot,
        discoverable: values.discoverable,
        indexable: values.indexable,
        avatar_ref: avatar_ref.as_deref(),
        header_ref: header_ref.as_deref(),
        fields: fields.as_ref(),
    };
    let row = nodus_server_store::accounts::update_profile(
        state.store().pool(),
        &auth.0.account.id,
        &update,
    )
    .await?;
    let row = match tags.as_ref() {
        Some(tags) => {
            nodus_server_store::accounts::set_local_tags(state.store().pool(), &row.id, tags)
                .await?
                .ok_or_else(|| ApiError::not_found("Record not found"))?
        }
        None => row,
    };
    // Peers cache the actor document, so the change is only visible to them once it is
    // announced. Identity is established first because the queued activity is signed with
    // the account's key when the worker sends it.
    let row = crate::activitypub::ensure_identity(&state, row).await?;
    crate::outbox::deliver_actor_update(&state, &row.id).await;
    let pictures = state
        .store()
        .batch()
        .profile_pictures(std::slice::from_ref(&row.id))
        .run()
        .await?;
    // The caller's own document, so it carries the same `staff_role` verify_credentials does.
    Ok(Json(own_account_with_pictures(
        &row,
        &pictures,
        state.instance(),
    )))
}

/// Turns an uploaded picture into the reference a profile stores.
///
/// The reference names the layer sized for the profile, and choosing one is also the
/// moment that layer is rendered: the variants are queued behind this request rather
/// than generated for every upload that might never become a profile picture. Until they
/// land, the media service answers the reference with the preview, so a profile is never
/// broken by a picture that is still encoding. The media has to be the reader's own, or
/// one account could point its profile at another's upload.
async fn attachment_ref(
    state: &AppState,
    auth: &Auth,
    media_id: Option<&str>,
    slot: ProfileSlot,
) -> ApiResult<Option<String>> {
    let Some(media_id) = media_id.map(str::trim).filter(|id| !id.is_empty()) else {
        return Ok(None);
    };
    let Some(media) = nodus_server_store::media::by_id(state.store().pool(), media_id).await?
    else {
        return Err(ApiError::unprocessable("unknown media attachment"));
    };
    if media.account_id != auth.0.account.id {
        return Err(ApiError::unprocessable("media attachment is not available"));
    }
    if !media.content_type.starts_with("image/") {
        return Err(ApiError::unprocessable(
            "an avatar or header must be an image",
        ));
    }
    crate::media::spawn_profile_render(state, media_id, slot);
    Ok(Some(format!("{media_id}/{}", slot.reference())))
}

#[derive(Debug, Serialize)]
pub struct RelationshipDto {
    pub id: String,
    pub following: bool,
    pub showing_reblogs: bool,
    pub notifying: bool,
    pub requested: bool,
    /// Whether the target blocks the reader — spelled `blocking`, not `blocked`, because that
    /// is the key every client reads and a missing one defaults to `false` without complaint.
    pub blocking: bool,
    pub blocked_by: bool,
    pub followed_by: bool,
    pub muting: bool,
    pub muting_notifications: bool,
    pub domain_blocking: bool,
    pub endorsed: bool,
    pub languages: Vec<String>,
}

impl RelationshipDto {
    pub(crate) fn new(id: &str, relationship: &Relationship) -> Self {
        Self {
            id: id.to_owned(),
            following: relationship.following,
            showing_reblogs: relationship.showing_reblogs,
            notifying: relationship.notifying,
            requested: relationship.requested,
            blocking: relationship.blocked,
            blocked_by: relationship.blocked_by,
            followed_by: relationship.followed_by,
            muting: relationship.muting,
            muting_notifications: relationship.muting_notifications,
            domain_blocking: false,
            endorsed: false,
            languages: Vec::new(),
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct LookupQuery {
    pub acct: String,
}

pub async fn show(
    State(state): State<AppState>,
    MaybeAuth(auth): MaybeAuth,
    Path(id): Path<String>,
) -> ApiResult<Json<AccountDto>> {
    let account = state
        .store()
        .account(&id)
        .await?
        .ok_or_else(|| ApiError::not_found("Record not found"))?;
    if account.deleted_at.is_some() {
        return Err(ApiError::not_found("Record not found"));
    }
    let viewer = auth.as_ref().map(|auth| auth.0.account.id.as_str());
    if !crate::visibility::account_viewable(&state, &account, viewer).await? {
        return Err(ApiError::not_found("Record not found"));
    }
    // A remote account's profile is filled in from its own actor document before it is
    // answered, so the page never shows the local columns as if they were the account's
    // totals. A local account is returned untouched.
    let account = crate::backfill::refresh_metadata(&state, account).await?;
    let pictures = state
        .store()
        .batch()
        .profile_pictures(std::slice::from_ref(&account.id))
        .run()
        .await?;
    Ok(Json(
        AccountDto::from_row(&account, state.instance())
            .with_pictures(pictures.profile_pictures.get(&account.id)),
    ))
}

/// `DELETE /api/v1/accounts/{id}` — ask to leave.
///
/// This is a request, not a wipe. The tombstone appears and every credential stops working
/// now; the profile itself is erased by the prune worker once `purge_at` has passed, so a
/// mistaken deletion can still be undone inside the window. An administrator may delete
/// another local account, and that deletion is written to the audit log; another
/// administrator is demoted first, the same refusal the moderation console gives.
pub async fn delete(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
) -> ApiResult<(StatusCode, Json<serde_json::Value>)> {
    let own = id == auth.0.account.id;
    if own {
        auth.require_scope("write:accounts")?;
    } else {
        // Deleting somebody else is an administrator's act, not moderation work: a
        // moderator token carries `admin:write` too, and could otherwise take an
        // administrator's account — and every session on it — down with it.
        auth.require_administrator("admin:write")?;
    }
    let account = state
        .store()
        .account(&id)
        .await?
        .ok_or_else(|| ApiError::not_found("Record not found"))?;
    if !account.local {
        return Err(ApiError::not_found("Record not found"));
    }
    if !own && account.staff_role == "admin" {
        return Err(ApiError::unprocessable(
            "demote an administrator before deleting them",
        ));
    }
    if account.deleted_at.is_some() {
        return Ok((
            StatusCode::ACCEPTED,
            Json(json!({
                "deleted_at": account.deleted_at,
                "purge_at": account.purge_at,
            })),
        ));
    }
    let purge_at = Utc::now() + Duration::days(state.account_delete_grace_days());
    let row = nodus_server_store::accounts::request_deletion(state.store().pool(), &id, purge_at)
        .await?
        .ok_or_else(|| ApiError::not_found("Record not found"))?;
    crate::outbox::deliver_account_delete(&state, &row.id).await;
    if !own {
        nodus_server_store::moderation::audit(
            state.store().pool(),
            &auth.0.account.id,
            "delete_account",
            "account",
            Some(&id),
            &json!({ "deleted_at": row.deleted_at, "purge_at": row.purge_at }),
        )
        .await?;
    }
    Ok((
        StatusCode::ACCEPTED,
        Json(json!({
            "deleted_at": row.deleted_at,
            "purge_at": row.purge_at,
        })),
    ))
}

/// `POST /api/v1/accounts/{id}/undelete` — come back inside the grace window.
///
/// Only the tombstone is cleared. The deletion revoked the tokens and removed the
/// sessions, and they stay that way: proving the account again has to mint new ones.
pub async fn undelete(
    State(state): State<AppState>,
    RecoveryAuth(auth): RecoveryAuth,
    Path(id): Path<String>,
) -> ApiResult<Json<AccountDto>> {
    if id != auth.0.account.id {
        return Err(ApiError::forbidden(
            "You can only undelete your own account",
        ));
    }
    auth.require_scope("write:accounts")?;
    let row = nodus_server_store::accounts::undelete(state.store().pool(), &id)
        .await?
        .ok_or_else(|| ApiError::not_found("There is no deletion to undo"))?;
    let pictures = state
        .store()
        .batch()
        .profile_pictures(std::slice::from_ref(&row.id))
        .run()
        .await?;
    Ok(Json(own_account_with_pictures(
        &row,
        &pictures,
        state.instance(),
    )))
}

pub async fn lookup(
    State(state): State<AppState>,
    MaybeAuth(auth): MaybeAuth,
    Query(query): Query<LookupQuery>,
) -> ApiResult<Json<AccountDto>> {
    // Mastodon treats `user@this-instance` as the local account, because that is how a
    // handle is written when it is shared: pasted in full, with the domain it was read
    // from. The store keys local accounts by name alone, so the suffix is dropped here —
    // otherwise `/accounts/{host}/{name}` could not be resolved on the host it names.
    let instance = state.instance();
    let acct = query.acct.trim().trim_start_matches('@');
    let wanted = match acct.rsplit_once('@') {
        Some((name, host)) if host.eq_ignore_ascii_case(&instance.domain) => name,
        _ => acct,
    };
    let account = nodus_server_store::accounts::lookup(state.store().pool(), wanted)
        .await?
        .ok_or_else(|| ApiError::not_found("Record not found"))?;
    let viewer = auth.as_ref().map(|auth| auth.0.account.id.as_str());
    if !crate::visibility::account_viewable(&state, &account, viewer).await? {
        return Err(ApiError::not_found("Record not found"));
    }
    let account = crate::backfill::refresh_metadata(&state, account.clone())
        .await
        .unwrap_or(account);
    let pictures = state
        .store()
        .batch()
        .profile_pictures(std::slice::from_ref(&account.id))
        .run()
        .await?;
    let mut documents = accounts_with_pictures(std::slice::from_ref(&account), &pictures, instance);
    Ok(Json(documents.pop().expect("one account")))
}

#[derive(Debug, Deserialize)]
pub struct FollowListQuery {
    pub max_id: Option<String>,
    pub since_id: Option<String>,
    pub min_id: Option<String>,
    pub limit: Option<u32>,
    pub offset: Option<u32>,
    /// Optional case-insensitive filter on `acct` or `display_name`.
    pub q: Option<String>,
    /// Optional relationship/origin filter (`all`, `mutuals`, `follows_you`, `you_follow`, `local`, `remote`).
    pub filter: Option<String>,
    /// Optional sort order (`default`, `followers_desc`, `followers_asc`, `name`, `recent`).
    pub sort: Option<String>,
}

impl FollowListQuery {
    fn page_query(&self) -> PageQuery {
        PageQuery {
            max_id: self.max_id.clone(),
            since_id: self.since_id.clone(),
            min_id: self.min_id.clone(),
            limit: self.limit,
            local: None,
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn follow_list_next_link(
    id: &str,
    followers: bool,
    next_max_id: Option<&str>,
    next_offset: Option<u32>,
    size: PageSize,
    q: Option<&str>,
    filter: nodus_server_store::accounts::FollowListFilter,
    sort: nodus_server_store::accounts::FollowListSort,
) -> Option<String> {
    let mut parts = Vec::new();
    if let Some(max_id) = next_max_id {
        parts.push(format!("max_id={max_id}"));
    } else {
        let offset = next_offset?;
        parts.push(format!("offset={offset}"));
    }
    parts.push(format!("limit={}", size.get()));
    if let Some(q) = q {
        let encoded: String = url::form_urlencoded::byte_serialize(q.as_bytes()).collect();
        parts.push(format!("q={encoded}"));
    }
    if filter != nodus_server_store::accounts::FollowListFilter::All {
        parts.push(format!("filter={}", filter.as_str()));
    }
    if sort != nodus_server_store::accounts::FollowListSort::Default {
        parts.push(format!("sort={}", sort.as_str()));
    }
    let edge = if followers { "followers" } else { "following" };
    Some(format!(
        "</api/v1/accounts/{id}/{edge}?{}>; rel=\"next\"",
        parts.join("&")
    ))
}

pub async fn followers(
    State(state): State<AppState>,
    MaybeAuth(auth): MaybeAuth,
    Path(id): Path<String>,
    Query(query): Query<FollowListQuery>,
) -> ApiResult<Response> {
    let viewer = auth.as_ref().map(|auth| auth.0.account.id.as_str());
    follow_list(state, id, query, true, viewer).await
}

pub async fn following(
    State(state): State<AppState>,
    MaybeAuth(auth): MaybeAuth,
    Path(id): Path<String>,
    Query(query): Query<FollowListQuery>,
) -> ApiResult<Response> {
    let viewer = auth.as_ref().map(|auth| auth.0.account.id.as_str());
    follow_list(state, id, query, false, viewer).await
}

async fn follow_list(
    state: AppState,
    id: String,
    query: FollowListQuery,
    followers: bool,
    viewer: Option<&str>,
) -> ApiResult<Response> {
    let target = state
        .store()
        .account(&id)
        .await?
        .ok_or_else(|| ApiError::not_found("Record not found"))?;
    if !crate::visibility::account_viewable(&state, &target, viewer).await? {
        return Err(ApiError::not_found("Record not found"));
    }
    let params = query.page_query().params()?;
    let visibility = if followers {
        target.followers_visibility.as_str()
    } else {
        target.following_visibility.as_str()
    };
    let hidden = match visibility {
        "private" => viewer != Some(target.id.as_str()),
        "followers" => {
            if viewer == Some(target.id.as_str()) {
                false
            } else if let Some(viewer_id) = viewer {
                !nodus_server_store::social::relationship(
                    state.store().pool(),
                    viewer_id,
                    &target.id,
                )
                .await
                .is_ok_and(|rel| rel.following)
            } else {
                true
            }
        }
        _ => false,
    };
    if hidden {
        let mut response = Json(Vec::<AccountDto>::new()).into_response();
        response.headers_mut().insert(
            axum::http::header::HeaderName::from_static("x-nodus-collection-hidden"),
            HeaderValue::from_static("true"),
        );
        return Ok(response);
    }
    if target.domain.is_some() && params.max_id.is_none() && query.offset.unwrap_or(0) == 0 {
        crate::backfill::refresh_follow_list(&state, &target, followers).await;
    }
    let size = PageSize::clamp(params.limit, nodus_server_core::limits::PAGE_MAX_ACCOUNTS);
    let q = query.q.as_deref().map(str::trim).filter(|s| !s.is_empty());
    let filter = nodus_server_store::accounts::FollowListFilter::from_opt(query.filter.as_deref());
    let sort = nodus_server_store::accounts::FollowListSort::from_opt(query.sort.as_deref());
    let page = nodus_server_store::accounts::follow_page_filtered(
        state.store().pool(),
        &id,
        followers,
        params,
        q,
        filter,
        sort,
        query.offset,
        viewer,
    )
    .await?;
    let filtered_rows = page.items;
    let ids: Vec<String> = filtered_rows.iter().map(|row| row.id.clone()).collect();
    let pictures = state.store().batch().profile_pictures(&ids).run().await?;
    let items = accounts_with_pictures(&filtered_rows, &pictures, state.instance());
    let mut response = Json(items).into_response();
    if crate::backfill::is_follow_list_backfilling(&id, followers) {
        response.headers_mut().insert(
            axum::http::header::HeaderName::from_static("x-nodus-backfill"),
            HeaderValue::from_static("pending"),
        );
    }
    if let Some(link) = follow_list_next_link(
        &id,
        followers,
        page.next_max_id.as_deref(),
        page.next_offset,
        size,
        q,
        filter,
        sort,
    ) {
        if let Ok(value) = HeaderValue::from_str(&link) {
            response
                .headers_mut()
                .insert(axum::http::header::LINK, value);
        }
    }
    Ok(response)
}

pub async fn follow(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
) -> ApiResult<Json<RelationshipDto>> {
    auth.require_scope("write:follows")?;
    crate::auth::require_confirmed_email(&state, &auth.0.account.id).await?;
    let target = target(&state, &id).await?;
    let outcome = nodus_server_store::social::follow(
        state.store().pool(),
        &auth.0.account.id,
        &target.id,
        true,
        false,
    )
    .await?;
    crate::outbox::deliver_follow(
        &state,
        &auth.0.account.id,
        &target.id,
        outcome == FollowOutcome::Following,
    )
    .await;
    if outcome == FollowOutcome::Following {
        nodus_server_store::social::notify(
            state.store().pool(),
            &target.id,
            "follow",
            &auth.0.account.id,
            None,
        )
        .await?;
    }
    let relationship =
        nodus_server_store::social::relationship(state.store().pool(), &auth.0.account.id, &id)
            .await?;
    Ok(Json(RelationshipDto::new(&id, &relationship)))
}

pub async fn unfollow(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
) -> ApiResult<Json<RelationshipDto>> {
    auth.require_scope("write:follows")?;
    let purged =
        nodus_server_store::social::unfollow(state.store().pool(), &auth.0.account.id, &id).await?;
    crate::home::purge_unfollowed(&state, &auth.0.account.id, &purged).await;
    crate::outbox::deliver_follow(&state, &auth.0.account.id, &id, false).await;
    let relationship =
        nodus_server_store::social::relationship(state.store().pool(), &auth.0.account.id, &id)
            .await?;
    Ok(Json(RelationshipDto::new(&id, &relationship)))
}

/// The body `POST /api/v1/accounts/{id}/mute` accepts, in JSON or form encoding.
#[derive(Debug, Default, Deserialize)]
pub struct MuteRequest {
    /// Mute notifications as well as statuses. Mastodon defaults this to `true`; an
    /// absent member means the same thing here.
    #[serde(default)]
    pub notifications: Option<bool>,
    /// Seconds until the mute should expire. Accepted for wire compatibility and ignored:
    /// `account_relation` stores no expiry, so every mute is indefinite and `/api/v1/mutes`
    /// reports no `expires_at`.
    #[serde(default)]
    pub duration: Option<i64>,
}

/// `POST /api/v1/accounts/{id}/block` — refuse the target and remove the follow edges
/// in both directions.
///
/// Answers the same relationship object as `POST …/unfollow`. Blocking yourself is a
/// client mistake, so it is refused with a message rather than stored as a row that the
/// relationship query would never report.
pub async fn block(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
) -> ApiResult<Json<RelationshipDto>> {
    auth.require_scope("write:blocks")?;
    refuse_self(&auth, &id, "block")?;
    let target = target(&state, &id).await?;
    let purged =
        nodus_server_store::social::block(state.store().pool(), &auth.0.account.id, &target.id)
            .await?;
    crate::home::purge_blocked(&state, &auth.0.account.id, &purged).await;
    let relationship =
        nodus_server_store::social::relationship(state.store().pool(), &auth.0.account.id, &id)
            .await?;
    Ok(Json(RelationshipDto::new(&id, &relationship)))
}

/// `POST /api/v1/accounts/{id}/unblock` — idempotent: unblocking what was never blocked
/// answers 200 with `blocking: false`.
pub async fn unblock(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
) -> ApiResult<Json<RelationshipDto>> {
    auth.require_scope("write:blocks")?;
    let target = target(&state, &id).await?;
    nodus_server_store::social::unblock(state.store().pool(), &auth.0.account.id, &target.id)
        .await?;
    let relationship =
        nodus_server_store::social::relationship(state.store().pool(), &auth.0.account.id, &id)
            .await?;
    Ok(Json(RelationshipDto::new(&id, &relationship)))
}

/// `POST /api/v1/accounts/{id}/mute` — silence the target, optionally keeping their
/// notifications.
///
/// `duration` is accepted and ignored: there is no expiry column, so a mute lives until
/// `POST …/unmute`. Mastodon's `expires_at` is therefore always absent from `/api/v1/mutes`,
/// and a client that asked for a timed mute gets an indefinite one.
pub async fn mute(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
    OptionalJsonOrForm(request): OptionalJsonOrForm<MuteRequest>,
) -> ApiResult<Json<RelationshipDto>> {
    auth.require_scope("write:mutes")?;
    refuse_self(&auth, &id, "mute")?;
    let target = target(&state, &id).await?;
    let notifications = request.notifications.unwrap_or(true);
    nodus_server_store::social::mute(
        state.store().pool(),
        &auth.0.account.id,
        &target.id,
        notifications,
    )
    .await?;
    let relationship =
        nodus_server_store::social::relationship(state.store().pool(), &auth.0.account.id, &id)
            .await?;
    Ok(Json(RelationshipDto::new(&id, &relationship)))
}

/// `POST /api/v1/accounts/{id}/unmute` — idempotent: unmuting what was never muted
/// answers 200 with `muting: false`.
pub async fn unmute(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
) -> ApiResult<Json<RelationshipDto>> {
    auth.require_scope("write:mutes")?;
    let target = target(&state, &id).await?;
    nodus_server_store::social::unmute(state.store().pool(), &auth.0.account.id, &target.id)
        .await?;
    let relationship =
        nodus_server_store::social::relationship(state.store().pool(), &auth.0.account.id, &id)
            .await?;
    Ok(Json(RelationshipDto::new(&id, &relationship)))
}

pub async fn blocks(State(state): State<AppState>, auth: Auth) -> ApiResult<Json<Vec<AccountDto>>> {
    auth.require_scope("read:blocks")?;
    let rows =
        nodus_server_store::social::relations(state.store().pool(), &auth.0.account.id, "block")
            .await?;
    let ids: Vec<String> = rows.iter().map(|row| row.id.clone()).collect();
    let pictures = state.store().batch().profile_pictures(&ids).run().await?;
    Ok(Json(accounts_with_pictures(
        &rows,
        &pictures,
        state.instance(),
    )))
}

pub async fn mutes(State(state): State<AppState>, auth: Auth) -> ApiResult<Json<Vec<AccountDto>>> {
    auth.require_scope("read:mutes")?;
    let rows =
        nodus_server_store::social::relations(state.store().pool(), &auth.0.account.id, "mute")
            .await?;
    let ids: Vec<String> = rows.iter().map(|row| row.id.clone()).collect();
    let pictures = state.store().batch().profile_pictures(&ids).run().await?;
    Ok(Json(accounts_with_pictures(
        &rows,
        &pictures,
        state.instance(),
    )))
}

pub async fn relationships(
    State(state): State<AppState>,
    auth: Auth,
    RawQuery(query): RawQuery,
) -> ApiResult<Json<Vec<RelationshipDto>>> {
    auth.require_scope("read:follows")?;
    let ids = parse_id_list(query.as_deref().unwrap_or_default());
    let mut relationships = Vec::with_capacity(ids.len());
    for id in ids {
        let relationship =
            nodus_server_store::social::relationship(state.store().pool(), &auth.0.account.id, &id)
                .await?;
        relationships.push(RelationshipDto::new(&id, &relationship));
    }
    Ok(Json(relationships))
}

fn parse_id_list(raw: &str) -> Vec<String> {
    url::form_urlencoded::parse(raw.as_bytes())
        .filter(|(key, _)| key == "id[]" || key == "id")
        .map(|(_, value)| value.into_owned())
        .filter(|value| !value.is_empty())
        .collect()
}

/// Refuses a relationship verb whose target is the caller, naming the verb.
fn refuse_self(auth: &Auth, id: &str, verb: &str) -> ApiResult<()> {
    if auth.0.account.id == id {
        return Err(ApiError::unprocessable(format!(
            "You cannot {verb} yourself"
        )));
    }
    Ok(())
}

async fn target(state: &AppState, id: &str) -> ApiResult<AccountRow> {
    state
        .store()
        .account(id)
        .await?
        .ok_or_else(|| ApiError::not_found("Record not found"))
}

/// How far one non-status section of an export reads before it says it stopped.
///
/// The statuses section pages because it is the one that grows without bound; these are
/// capped instead, and each says so rather than silently truncating. 1000 is a ceiling a
/// person's notifications and audit history sit far below, and a bound a hostile account
/// cannot use to make one request read the whole table.
const EXPORT_SECTION_MAX: i64 = 1000;

#[derive(Debug, Deserialize)]
pub struct ExportQuery {
    /// Cursor into the statuses section.
    ///
    /// The export is one JSON document, but the largest section is paginated inside it:
    /// `?max_id=` names the last status the previous page carried, and the response's
    /// `paging.statuses.next_max_id` is that cursor (or null at the end). A 50 000-post
    /// account is therefore answered in 250 bounded pages rather than one assembled string.
    #[serde(default)]
    pub max_id: Option<String>,
    /// Statuses per page, clamped to `EXPORT_PAGE_MAX`.
    #[serde(default)]
    pub limit: Option<u32>,
}

/// A fully-qualified handle, which is what a portability export is read by.
fn export_handle(row: &AccountRow, instance: &InstanceConfig) -> String {
    match row.domain.as_deref() {
        Some(domain) => format!("{}@{domain}", row.username),
        None => format!("{}@{}", row.username, instance.domain),
    }
}

/// `GET /api/v1/accounts/{id}/export` — everything this instance holds about one account,
/// in one document a person can keep.
///
/// The projection below is the whole point of the endpoint, and it is assembled field by
/// field rather than by serializing `AccountRow`. That row carries `private_key_pem` and a
/// `client_metadata` blob, and the tables beside it hold `account_credential.email`, a
/// password hash, `auth_session.token_hash` and `oauth_token.token_hash`. None of that is
/// data *about* the person's activity, and an export is precisely where a credential leaks:
/// a file downloaded once outlives the session it was downloaded in, gets copied to a
/// backup, and is read by whoever finds it. So the omission is deliberate and permanent —
/// no email, no password hash, no session or OAuth token, no private key — and it is a
/// projection instead of "serialize then delete keys" so a column added to `account` later
/// is absent by default rather than published by accident.
#[expect(
    clippy::too_many_lines,
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    reason = "one projection builds the complete account export archive"
)]
pub async fn export(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
    Query(query): Query<ExportQuery>,
) -> ApiResult<Response> {
    let pool = state.store().pool();
    let instance = state.instance();
    // Only local accounts have data here: a remote account's posts live on the instance
    // that minted them, and exporting the cached copy as though it were theirs would be a
    // worse answer than saying it is not ours to export.
    let account = state
        .store()
        .account(&id)
        .await?
        .filter(|row| row.local)
        .ok_or_else(|| ApiError::not_found("Record not found"))?;

    if auth.0.account.id == account.id {
        auth.require_scope("read:accounts")?;
    } else {
        // Someone else's export is a staff read, not a public one: the role gate comes
        // first, then the scope, exactly as every other `admin:read` surface does.
        auth.require_admin("admin:read")?;
    }

    let page = nodus_server_store::statuses::export_page(
        pool,
        &account.id,
        query.max_id.as_deref(),
        query.limit.map_or(
            i64::from(nodus_server_store::statuses::EXPORT_PAGE_MAX),
            i64::from,
        ),
    )
    .await?;
    let status_ids: Vec<String> = page.items.iter().map(|row| row.id.clone()).collect();
    let attachments = if status_ids.is_empty() {
        Vec::new()
    } else {
        nodus_server_store::media::by_statuses(pool, &status_ids).await?
    };

    // Media is described, never carried: {url, digest} is what lets a person re-fetch or
    // verify a file, and the bytes are what would turn an export into a second archive of
    // everything they ever posted.
    let mut media_by_status: std::collections::HashMap<&str, Vec<serde_json::Value>> =
        std::collections::HashMap::new();
    for row in &attachments {
        if let Some(status_id) = row.status_id.as_deref() {
            media_by_status.entry(status_id).or_default().push(json!({
                "url": row
                    .remote_url
                    .clone()
                    .unwrap_or_else(|| instance.url(&format!("/media/{}", row.id))),
                "digest": row.digest,
                "content_type": row.content_type,
                "size": row.size,
                "width": row.width,
                "height": row.height,
                "description": row.description,
                "blurhash": row.blurhash,
                "sensitive": row.sensitive,
                "remote": row.remote,
            }));
        }
    }

    let statuses: Vec<serde_json::Value> = page
        .items
        .iter()
        .map(|row| {
            json!({
                "id": row.id,
                "url": instance.url(&format!("/@{}/{}", account.username, row.id)),
                "uri": row.uri,
                "created_at": row.created_at,
                "edited_at": row.edited_at,
                "visibility": row.visibility,
                "sensitive": row.sensitive,
                "spoiler_text": row.spoiler_text,
                "language": row.language,
                "content": row.content,
                "content_html": row.content_html,
                "in_reply_to_id": row.in_reply_to_id,
                "reblog_of_id": row.reblog_of_id,
                "favourites_count": row.favourites_count,
                "reblogs_count": row.reblogs_count,
                "replies_count": row.replies_count,
                "media": media_by_status.get(row.id.as_str()).cloned().unwrap_or_default(),
            })
        })
        .collect();

    let single_page = PageParams {
        limit: Some(nodus_server_core::limits::PAGE_MAX_ACCOUNTS),
        ..PageParams::default()
    };
    let following =
        nodus_server_store::accounts::follow_page(pool, &account.id, false, single_page, None)
            .await?;
    let followers =
        nodus_server_store::accounts::follow_page(pool, &account.id, true, single_page, None)
            .await?;
    let handles = |page: &nodus_server_store::accounts::FollowPage| {
        page.items
            .iter()
            .map(|row| export_handle(row, instance))
            .collect::<Vec<String>>()
    };

    let notifications = nodus_server_store::social::notifications(
        pool,
        &account.id,
        None,
        EXPORT_SECTION_MAX + 1,
        &[],
        None,
    )
    .await?;
    let notifications_truncated = notifications.len() as i64 > EXPORT_SECTION_MAX;
    let notifications: Vec<serde_json::Value> = notifications
        .into_iter()
        .take(EXPORT_SECTION_MAX as usize)
        .map(|row| {
            json!({
                "id": row.id,
                "kind": row.kind,
                "from_account_id": row.from_account_id,
                "status_id": row.status_id,
                "note": row.note,
                "moderation_action": row.moderation_action,
                "moderation_reason": row.moderation_reason,
                "moderation_rule": row.moderation_rule,
                "moderation_expires_at": row.moderation_expires_at,
                "created_at": row.created_at,
                "seen_at": row.seen_at,
            })
        })
        .collect();

    // A warning is a moderation notification whose decision was `warn`: the action changed
    // nothing about the account, so the sentence is the whole record. It is read out of the
    // notification list rather than queried again, so the two sections cannot disagree.
    let warnings: Vec<&serde_json::Value> = notifications
        .iter()
        .filter(|row| {
            row["kind"] == json!("moderation") && row["moderation_action"] == json!("warn")
        })
        .collect();

    let appeals = nodus_server_store::appeals::mine(pool, &account.id).await?;
    let appeals: Vec<serde_json::Value> = appeals
        .iter()
        .map(|row| {
            json!({
                "id": row.id,
                "action": row.action,
                "reason": row.reason,
                "status": row.status,
                "decision_note": row.decision_note,
                "decided_by": row.decided_by,
                "created_at": row.created_at,
                "decided_at": row.decided_at,
            })
        })
        .collect();

    let strikes = nodus_server_store::escalation::strikes(pool, &account.id).await?;
    let strikes: Vec<serde_json::Value> = strikes
        .iter()
        .map(|row| {
            json!({
                "id": row.id,
                "action": row.action,
                "rule": row.rule_name,
                "reason": row.reason,
                "created_at": row.created_at,
                "expires_at": row.expires_at,
            })
        })
        .collect();

    let mut actions = nodus_server_store::moderation::audit_for_account(
        pool,
        &account.id,
        EXPORT_SECTION_MAX + 1,
    )
    .await?;
    let actions_truncated = actions.len() as i64 > EXPORT_SECTION_MAX;
    actions.truncate(EXPORT_SECTION_MAX as usize);
    let actions: Vec<serde_json::Value> = actions
        .iter()
        .map(|row| {
            json!({
                "id": row.id,
                "action": row.action,
                "actor_id": row.actor_id,
                "detail": row.detail,
                "created_at": row.created_at,
            })
        })
        .collect();

    let document = json!({
        "contract": "nodus-1",
        "generated_at": chrono::Utc::now(),
        "account": {
            "id": account.id,
            "handle": export_handle(&account, instance),
            "username": account.username,
            "domain": account.domain,
            "display_name": account.display_name,
            "note": account.note,
            "uri": account.uri,
            "url": crate::dto::account_url(&account, instance),
            "avatar_url": account.avatar_url,
            "header_url": account.header_url,
            "fields": account.fields,
            "locked": account.locked,
            "bot": account.bot,
            "discoverable": account.discoverable,
            "indexable": account.indexable,
            "staff_role": account.staff_role,
            "approved": account.approved,
            "followers_count": account.followers_count,
            "following_count": account.following_count,
            "statuses_count": account.statuses_count,
            "suspended_at": account.suspended_at,
            "silenced_at": account.silenced_at,
            "created_at": account.created_at,
        },
        "paging": {
            "statuses": {
                "next_max_id": page.next_max_id,
                "limit": query.limit,
                "path": instance.url(&format!("/api/v1/accounts/{}/export", account.id)),
            },
            "notifications_truncated": notifications_truncated,
            "actions_truncated": actions_truncated,
            "relationships_truncated": following.next_max_id.is_some()
                || followers.next_max_id.is_some(),
        },
        "statuses": statuses,
        "relationships": {
            "following": handles(&following),
            "followers": handles(&followers),
        },
        "notifications": notifications,
        "appeals": appeals,
        "moderation": {
            "strikes": strikes,
            "actions": actions,
            "warnings": warnings,
        },
    });
    Ok(Json(document).into_response())
}

#[cfg(test)]
mod tests;
