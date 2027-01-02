//! Wire shapes.
//!
//! These mirror Mastodon's client API field by field, including optional fields
//! (`card`, `poll`, `moved`) that stay present as `null` when they are empty, because a
//! client that finds a key missing sometimes crashes and always fails differently than
//! one that finds `null`.

use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::types::Json;

use nodus_server_core::limits::{
    IMAGE_SIZE_LIMIT, MEDIA_MAX_ATTACHMENTS, STATUS_MAX_CHARS, URL_RESERVED_CHARS, VIDEO_SIZE_LIMIT,
};
use nodus_server_core::Id;
use nodus_server_store::accounts::AccountRow;
use nodus_server_store::hydrate::{BatchOutcome, PictureSize, ProfilePictures, RowMap};
use nodus_server_store::media::MediaRow;
use nodus_server_store::statuses::{ReactionCount, StatusPlace, StatusRow};

use crate::media::ProfileSlot;
use crate::state::InstanceConfig;

/// The page a reader should open for an account, in the place that actually holds it.
///
/// A remote account's page lives on the instance that minted it: printing our own address
/// with its name in it would point at a profile we do not have.
pub(crate) fn account_url(row: &AccountRow, instance: &InstanceConfig) -> String {
    account_url_parts(&row.username, row.domain.as_deref(), instance)
}

/// The same url for an account described only by its parts: a mention carries no row,
/// and building a second spelling of the url is how the two drift apart.
pub(crate) fn account_url_parts(
    username: &str,
    domain: Option<&str>,
    instance: &InstanceConfig,
) -> String {
    match domain {
        Some(domain) => format!("https://{domain}/@{username}"),
        None => instance.url(&format!("/@{username}")),
    }
}

/// A usable canonical URI: an absolute http(s) link a reader can open.
fn canonical_uri(uri: Option<&str>) -> Option<&str> {
    uri.filter(|uri| uri.starts_with("http://") || uri.starts_with("https://"))
}

/// The page a reader should open for a status, in the place that actually holds it.
///
/// A remote status keeps its own permalink: its id here is our numbering, so a link built
/// from it would name a post our instance never had. An old boost wrapper has no `uri` of
/// its own, so it points at the canonical URL of the status it wraps rather than inventing
/// a remote profile link from our local id.
pub(crate) fn status_url(
    row: &StatusRow,
    account: &AccountRow,
    instance: &InstanceConfig,
    original: Option<(&StatusRow, &AccountRow)>,
) -> String {
    if account.domain.is_some() {
        if let Some(uri) = canonical_uri(row.uri.as_deref()) {
            return uri.to_owned();
        }
        if let Some((original_row, original_account)) =
            original.filter(|_| row.reblog_of_id.is_some())
        {
            return status_url(original_row, original_account, instance, None);
        }
    }
    match account.domain.as_deref() {
        Some(domain) => format!("https://{domain}/@{}/{}", account.username, row.id),
        None => instance.url(&format!("/@{}/{}", account.username, row.id)),
    }
}

/// The account a moved profile points at.
///
/// Only the identity is known here: the target is a cached actor, and loading its full
/// profile would turn every status render into another query. A client needs the link and
/// the handle to say where the account went.
fn moved_account(uri: &str) -> serde_json::Value {
    let parsed = url::Url::parse(uri).ok();
    let host = parsed
        .as_ref()
        .and_then(url::Url::host_str)
        .unwrap_or_default();
    let username = parsed
        .as_ref()
        .and_then(url::Url::path_segments)
        .and_then(|segments| {
            segments
                .rev()
                .find(|segment| !segment.is_empty())
                .map(|segment| segment.trim_start_matches('@'))
        })
        .unwrap_or_default();
    serde_json::json!({
        "id": uri,
        "uri": uri,
        "url": uri,
        "username": username,
        "acct": format!("{username}@{host}"),
        "domain": host,
    })
}

/// The staff role Mastodon publishes on an account document.
///
/// Mastodon's `role` is public: every account document carries at least its name, so a
/// profile page can say "Moderator" without a token. The other half is nodus's own
/// spelling (`staff_role`), kept so a nodus client reads one string instead of a nested
/// object; the two are mapped from the stored role in one place below.
#[derive(Debug, Clone, Serialize)]
pub struct AccountRoleDto {
    /// `Admin` or `Moderator`, the names Mastodon's role entity renders.
    pub name: &'static str,
}

/// The shape of one profile picture, in the object Mastodon's media `meta` uses.
///
/// `size` is the `"WxH"` spelling clients compare as a string and `aspect` is width over
/// height, which is what a browser needs before the bytes arrive.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct PictureMeta {
    pub width: i32,
    pub height: i32,
    pub size: String,
    pub aspect: f64,
}

impl PictureMeta {
    fn from_size(size: PictureSize) -> Self {
        Self {
            width: size.width,
            height: size.height,
            size: format!("{}x{}", size.width, size.height),
            aspect: f64::from(size.width) / f64::from(size.height.max(1)),
        }
    }
}

/// An account picture's metadata.
///
/// Upstream nests `original` and `small` because it keeps the upload and a thumbnail.
/// This server renders one profile-sized layer per slot, so `original` describes the
/// picture the URL serves and `small` is `null` rather than a duplicate size pretending
/// to be a second rendition.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct AccountPictureMeta {
    pub original: PictureMeta,
    pub small: Option<PictureMeta>,
}

impl AccountPictureMeta {
    fn from_size(size: PictureSize) -> Self {
        Self {
            original: PictureMeta::from_size(size),
            small: None,
        }
    }
}

/// The two spellings of a stored staff role: Mastodon's display name and nodus's value.
///
/// `None` for `none`, which is how both a regular account and a read-only public document
/// say "holds no role". One match keeps `role` and `staff_role` from ever disagreeing.
fn staff_role_spellings(role: &str) -> Option<(&'static str, &'static str)> {
    match role {
        "admin" => Some(("Admin", "admin")),
        "moderator" => Some(("Moderator", "moderator")),
        _ => None,
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct AccountDto {
    pub id: String,
    pub username: String,
    pub acct: String,
    pub display_name: String,
    pub locked: bool,
    pub bot: bool,
    pub discoverable: bool,
    pub group: bool,
    pub created_at: DateTime<Utc>,
    pub note: String,
    pub url: String,
    pub avatar: String,
    pub avatar_static: String,
    pub header: String,
    pub header_static: String,
    /// Rendered avatar shape, `null` when the picture has no variant row yet (a remote
    /// account, the default asset, or a render still in flight).
    pub avatar_meta: Option<AccountPictureMeta>,
    /// Rendered header shape, absent on the same terms as `avatar_meta`.
    pub header_meta: Option<AccountPictureMeta>,
    /// The language tag a peer published (`ja-JP` from Misskey's `lang`), or `null`.
    ///
    /// Nodus extension: Mastodon publishes a default posting language only on the
    /// authenticated `source` document, not on the public account document.
    pub language: Option<String>,
    /// The location a peer published, or `null`. Nodus extension.
    pub location: Option<String>,
    /// The birthday a peer published (Misskey uses `YYYY-MM-DD`), or `null`. Nodus extension.
    pub birthday: Option<String>,
    /// Blurhash placeholder for the avatar, or `null` when the peer published none.
    ///
    /// Nodus extension: Misskey's `avatarBlurhash`, or an ActivityPub actor `icon`
    /// object's `blurhash` when present.
    pub avatar_blurhash: Option<String>,
    /// Blurhash placeholder for the header image, or `null` when the peer published none.
    ///
    /// Nodus extension: Misskey's `bannerBlurhash`, or an ActivityPub actor `image`
    /// object's `blurhash` when present.
    pub banner_blurhash: Option<String>,
    pub followers_count: i64,
    pub following_count: i64,
    pub statuses_count: i64,
    pub last_status_at: Option<String>,
    pub noindex: bool,
    pub emojis: Vec<serde_json::Value>,
    /// Roles/tags, each shaped `{name, color, icon_url, icon_blurhash, description, badge}`.
    ///
    /// A remote account carries what its Misskey profile publishes (`roles` and the
    /// `badgeRoles` subset); a local account carries the tags its owner set through
    /// `update_credentials`. `name` and `description` are plain text, not HTML: a renderer
    /// must HTML-escape them before inserting them into a document. This is profile
    /// decoration, distinct from the staff `role`/`staff_role` fields below.
    pub roles: Vec<serde_json::Value>,
    /// Avatar decorations (e.g. Misskey's `avatarDecorations`), each shaped
    /// `{id, url, angle, flip_h, offset_x, offset_y, show_below}`. Duplicates by `id` are
    /// preserved because Misskey allows stacking the same decoration multiple times.
    pub avatar_decorations: Vec<serde_json::Value>,
    /// Whether the account displays animated cat ears on its avatar (Misskey `isCat`).
    pub is_cat: bool,
    /// Online presence status (`online`, `active`, `offline`, `unknown`), when exposed.
    pub online_status: Option<String>,
    /// Visibility of the account's followers list (`public`, `followers`, `private`).
    pub followers_visibility: String,
    /// Visibility of the account's following list (`public`, `followers`, `private`).
    pub following_visibility: String,
    pub fields: Vec<serde_json::Value>,
    pub moved: Option<serde_json::Value>,
    /// The same redirect under the store's spelling.
    ///
    /// `moved` is Mastodon's name for the field, and the shape clients already read. The
    /// admin and export surfaces call the target `moved_to`, so the account document
    /// carries that spelling too; both are the same Mastodon-shaped object, and both stay
    /// `null` until the account actually moves.
    pub moved_to: Option<serde_json::Value>,
    pub suspended: bool,
    pub limited: bool,
    /// The account's staff role in Mastodon's shape, `null` for a regular account.
    ///
    /// Mastodon makes this public, so it rides on every read of the account, not only the
    /// account's own document; a client showing "Moderator" needs no privileged call.
    pub role: Option<AccountRoleDto>,
    /// The nodus spelling of the same role, `null` unless this is the account's own
    /// document.
    ///
    /// Published only to the subject because it is nodus vocabulary rather than a
    /// Mastodon field: a public read has no reason to teach other clients a second name
    /// for a fact `role` already carries. The export keeps the same spelling.
    pub staff_role: Option<&'static str>,
}

/// The asset every account without a picture points at.
const DEFAULT_AVATAR: &str = "default-avatar.png";

/// The URL a local profile picture is served at.
///
/// `reference` is what the account row stores: a bare media id, the `<id>/<layer>` pair
/// written since profile layers existed, or an asset name such as `default-avatar.png`.
/// Only a bare id gains the layer: naming it is what asks the media service for the size
/// the profile draws, and what gives [`still_url`] a suffix to find the still twin by. A
/// reference that already names its file is published as stored, so an old `{id}/preview`
/// keeps rendering and no reference is given a second layer.
pub(crate) fn profile_picture_url(
    reference: &str,
    slot: ProfileSlot,
    instance: &InstanceConfig,
) -> String {
    if reference.parse::<Id>().is_ok() {
        return instance.url(&format!("/media/{reference}/{}", slot.reference()));
    }
    instance.url(&format!("/media/{reference}"))
}

/// The number a profile page shows for one of the account's counters.
///
/// A remote account's stored column counts only what this instance happens to hold: the
/// posts delivered to us, the follows that pointed at us. A profile page means the
/// account's own totals, which a backfill reads off the peer into `remote_*`. `None` there
/// is "the peer never told us" — the stored column is then the best answer there is, and
/// a local account never reads the remote columns at all.
pub(crate) fn profile_count(remote: Option<i64>, stored: i64, is_remote: bool) -> i64 {
    if !is_remote {
        return stored;
    }
    remote.unwrap_or(stored)
}

/// What a client sees for one of a status's counters.
///
/// A local status keeps its derived column. A remote status prefers the origin's total,
/// and never shows less than the local derived count: a local interaction that just
/// recomputed the column (a favourite, a boost, a reply) stays visible until the origin's
/// next count read includes it.
pub(crate) fn status_count(remote: Option<i64>, stored: i64) -> i64 {
    remote.map_or(stored, |remote| remote.max(stored))
}

/// The still twin of an animated profile URL.
///
/// Mastodon's `*_static` fields exist for clients that cannot or must not animate, so
/// returning the animation there defeats them. A remote account's URL or an older
/// `{id}/preview` reference has no still twin: it is returned unchanged and the profile
/// gets one the next time the picture is set.
/// Computes the publicly visible online presence status for an account row.
///
/// Local accounts derive `online` (<5m), `active` (<30m), or `offline` from
/// `last_active_at` when `online_status_visibility` is `public`; otherwise `None`.
/// Remote accounts expose what their origin published (ignoring `unknown`).
fn public_online_status(row: &AccountRow) -> Option<String> {
    if row.local {
        if row.online_status_visibility != "public" {
            return None;
        }
        let last = row.last_active_at?;
        let elapsed = chrono::Utc::now().signed_duration_since(last);
        let status = if elapsed < chrono::Duration::minutes(5) {
            "online"
        } else if elapsed < chrono::Duration::minutes(30) {
            "active"
        } else {
            "offline"
        };
        return Some(status.to_owned());
    }
    match row.online_status.trim() {
        "" | "unknown" => None,
        other => Some(other.to_owned()),
    }
}

fn still_url(url: &str) -> String {
    if let Some(base) = url.strip_suffix("/avatar") {
        return format!("{base}/avatar_static");
    }
    if let Some(base) = url.strip_suffix("/header") {
        return format!("{base}/header_static");
    }
    url.to_owned()
}

impl AccountDto {
    #[must_use]
    pub fn from_row(row: &AccountRow, instance: &InstanceConfig) -> Self {
        let is_remote = row.domain.is_some();
        let count = |remote: Option<i64>, stored: i64| profile_count(remote, stored, is_remote);
        let acct = match &row.domain {
            Some(domain) => format!("{}@{domain}", row.username),
            None => row.username.clone(),
        };
        let avatar = match row.avatar_ref.as_deref() {
            Some(reference) => profile_picture_url(reference, ProfileSlot::Avatar, instance),
            None => row.avatar_url.clone().unwrap_or_else(|| {
                profile_picture_url(DEFAULT_AVATAR, ProfileSlot::Avatar, instance)
            }),
        };
        let header = match row.header_ref.as_deref() {
            Some(reference) => profile_picture_url(reference, ProfileSlot::Header, instance),
            None => row.header_url.clone().unwrap_or_default(),
        };
        Self {
            id: row.id.clone(),
            username: row.username.clone(),
            acct,
            display_name: row.display_name.clone(),
            locked: row.locked,
            bot: row.bot,
            discoverable: row.discoverable,
            group: false,
            created_at: row.created_at,
            note: row.note.clone(),
            url: account_url(row, instance),
            avatar: avatar.clone(),
            avatar_static: still_url(&avatar),
            header: header.clone(),
            header_static: still_url(&header),
            avatar_meta: None,
            header_meta: None,
            language: row.language.clone(),
            location: row.location.clone(),
            birthday: row.birthday.clone(),
            avatar_blurhash: row.avatar_blurhash.clone(),
            banner_blurhash: row.banner_blurhash.clone(),
            followers_count: count(row.remote_followers_count, row.followers_count),
            following_count: count(row.remote_following_count, row.following_count),
            statuses_count: count(row.remote_statuses_count, row.statuses_count),
            last_status_at: row
                .last_status_at
                .map(|at| at.format("%Y-%m-%d").to_string()),
            noindex: !row.indexable,
            emojis: crate::emoji::dto_list(
                &row.emojis,
                Some(row.domain.as_deref().unwrap_or(&instance.domain)),
                instance,
            ),
            roles: crate::roles::dto_list(&row.roles, instance),
            avatar_decorations: crate::roles::dto_decorations(&row.avatar_decorations, instance),
            is_cat: row.is_cat,
            online_status: public_online_status(row),
            followers_visibility: row.followers_visibility.clone(),
            following_visibility: row.following_visibility.clone(),
            fields: row.fields.as_array().cloned().unwrap_or_default(),
            moved: row.moved_to.as_deref().map(moved_account),
            moved_to: row.moved_to.as_deref().map(moved_account),
            suspended: row.suspended_at.is_some(),
            limited: false,
            role: staff_role_spellings(&row.staff_role).map(|(name, _)| AccountRoleDto { name }),
            staff_role: None,
        }
    }

    /// The same account document with the picture shapes the page's batch read.
    #[must_use]
    pub fn with_pictures(mut self, pictures: Option<&ProfilePictures>) -> Self {
        self.apply_pictures(pictures);
        self
    }

    /// Replaces both picture metas from one account's batch entry. A missing picture
    /// clears both fields, so one DTO shape cannot keep a stale shape from a previous
    /// caller.
    pub fn apply_pictures(&mut self, pictures: Option<&ProfilePictures>) {
        self.avatar_meta = pictures
            .and_then(|pictures| pictures.avatar)
            .map(AccountPictureMeta::from_size);
        self.header_meta = pictures
            .and_then(|pictures| pictures.header)
            .map(AccountPictureMeta::from_size);
    }

    /// The account's own document: the public shape plus its nodus `staff_role`.
    ///
    /// `verify_credentials` and the self-service writes answer with this. The role is a
    /// fact about the token's own subject, so learning it needs no admin scope — which is
    /// what lets the web client draw the Administration door without probing
    /// `/api/v2/admin/accounts`.
    #[must_use]
    pub fn from_own_row(row: &AccountRow, instance: &InstanceConfig) -> Self {
        let mut dto = Self::from_row(row, instance);
        dto.staff_role = staff_role_spellings(&row.staff_role).map(|(_, nodus)| nodus);
        dto
    }
}

/// Account documents for a list, each carrying the picture shapes its page's batch read.
///
/// An endpoint with an avatar on screen calls this rather than mapping
/// [`AccountDto::from_row`] itself: a forgotten `with_pictures` call publishes
/// `avatar_meta: null` for an account whose shape is known, which a client cannot tell
/// from a genuinely unknown picture. Rows keep their order, including any the batch did
/// not answer (whose metas stay `null`).
#[must_use]
pub fn accounts_with_pictures<'a, I>(
    rows: I,
    outcome: &BatchOutcome,
    instance: &InstanceConfig,
) -> Vec<AccountDto>
where
    I: IntoIterator<Item = &'a AccountRow>,
{
    rows.into_iter()
        .map(|row| {
            AccountDto::from_row(row, instance).with_pictures(outcome.profile_pictures.get(&row.id))
        })
        .collect()
}

/// The subject's own document (`staff_role` included) with the same picture shapes.
#[must_use]
pub fn own_account_with_pictures(
    row: &AccountRow,
    outcome: &BatchOutcome,
    instance: &InstanceConfig,
) -> AccountDto {
    AccountDto::from_own_row(row, instance).with_pictures(outcome.profile_pictures.get(&row.id))
}

#[derive(Debug, Clone, Serialize)]
pub struct StatusDto {
    pub id: String,
    pub created_at: DateTime<Utc>,
    pub in_reply_to_id: Option<String>,
    pub in_reply_to_account_id: Option<String>,
    pub sensitive: bool,
    pub spoiler_text: String,
    pub visibility: String,
    /// The feed group this status was posted into, or `null` for an ordinary post.
    pub group_id: Option<String>,
    pub language: Option<String>,
    pub uri: String,
    pub url: Option<String>,
    pub replies_count: i64,
    pub reblogs_count: i64,
    pub favourites_count: i64,
    pub edited_at: Option<DateTime<Utc>>,
    pub content: String,
    pub content_format: String,
    pub content_source: Option<String>,
    pub reblog: Option<Box<Self>>,
    /// The post this status quotes, when one is stored and visible. Always one level deep:
    /// the nested DTO never carries its own `quote`.
    pub quote: Option<Box<Self>>,
    pub account: AccountDto,
    pub media_attachments: Vec<MediaAttachmentDto>,
    pub mentions: Vec<serde_json::Value>,
    pub tags: Vec<serde_json::Value>,
    pub emojis: Vec<serde_json::Value>,
    pub card: Option<serde_json::Value>,
    pub poll: Option<serde_json::Value>,
    /// Place metadata attached to the status, or `null` when none was composed.
    pub place: Option<PlaceDto>,
    /// Event window and attendance for the status, or `null` when it is not an event.
    pub event: Option<EventDto>,
    pub application: Option<ApplicationDto>,
    pub favourited: bool,
    pub reblogged: bool,
    pub muted: bool,
    pub bookmarked: bool,
    /// Whether the author pinned this status to their profile.
    pub pinned: bool,
    /// Reaction chips, filled by the page endpoints from their one batched read. Empty
    /// on every other surface, and omitted rather than serialised as `[]` so those
    /// payloads stay exactly what they were before pages existed.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub reactions: Vec<ReactionCount>,
    /// The signed-in viewer's own reaction key, exactly as stored, omitted when the
    /// viewer is anonymous or has not reacted.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub viewer_reaction: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PlaceDto {
    pub name: String,
    pub latitude: Option<f64>,
    pub longitude: Option<f64>,
    pub url: Option<String>,
}

impl PlaceDto {
    #[must_use]
    pub fn from_place(place: &StatusPlace) -> Self {
        Self {
            name: place.name.clone(),
            latitude: place.latitude,
            longitude: place.longitude,
            url: place.url.clone(),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct EventDto {
    pub start_time: DateTime<Utc>,
    pub end_time: Option<DateTime<Utc>>,
    pub will_attend: i64,
    pub might_attend: i64,
    pub will_not_attend: i64,
    /// Present only for a signed-in viewer who answered, otherwise `null`.
    pub viewer_attendance: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct PollDto {
    pub id: String,
    pub expires_at: Option<DateTime<Utc>>,
    pub expired: bool,
    pub multiple: bool,
    /// Omitted while `hide_totals` keeps a non-voter from seeing the tally.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub votes_count: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub voters_count: Option<i64>,
    /// Present only for a signed-in reader: Mastodon omits both this and `own_votes`
    /// otherwise, and a client that sees `false` cannot tell "not voted" from "anonymous".
    #[serde(skip_serializing_if = "Option::is_none")]
    pub voted: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub own_votes: Option<Vec<usize>>,
    pub options: Vec<PollOptionDto>,
}

#[derive(Debug, Serialize)]
pub struct PollOptionDto {
    pub title: String,
    /// Omitted while `hide_totals` keeps a non-voter from seeing the tally.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub votes_count: Option<i64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct MediaAttachmentDto {
    pub id: String,
    #[serde(rename = "type")]
    pub kind: String,
    pub url: String,
    pub preview_url: String,
    pub remote_url: Option<String>,
    pub text_url: Option<String>,
    pub meta: serde_json::Value,
    pub description: Option<String>,
    pub blurhash: Option<String>,
    pub sensitive: bool,
    pub processing_state: String,
    pub processing_progress: i16,
    /// Mastodon's coarse three-value view of `processing_state`, for clients that poll a
    /// `202` upload: the catalogue records the steps, the client wants the verdict.
    pub processing: String,
}

/// The peer URL to publish for a remote attachment whose bytes are not stored here yet.
///
/// A remote row has only metadata and a link until the background worker federates it; a
/// local `/media/{id}/…` URL would answer 404. Only absolute http(s) URLs are accepted so
/// an empty or malformed stored value never becomes a client-facing link.
fn remote_media_url(row: &MediaRow) -> Option<&str> {
    if !row.remote {
        return None;
    }
    let raw = row.remote_url.as_deref()?.trim();
    let parsed = url::Url::parse(raw).ok()?;
    (matches!(parsed.scheme(), "http" | "https") && parsed.host_str().is_some()).then_some(raw)
}

impl MediaAttachmentDto {
    /// The `type` a client understands for a stored content type.
    #[must_use]
    pub fn kind_name(content_type: &str) -> &'static str {
        match content_type {
            "video/mp4" | "video/webm" | "video/quicktime" | "video/ogg" => "video",
            "audio/mpeg" | "audio/ogg" | "audio/wav" => "audio",
            content_type if content_type.starts_with("image/") => "image",
            _ => "unknown",
        }
    }

    /// The three-value progress a polling client sees. Anything the pipeline is still
    /// working on (`pending`, `processing`) reads as pending: from the outside the row is
    /// not ready either way.
    #[must_use]
    pub fn processing(state: &str) -> &'static str {
        match state {
            "ready" => "ready",
            "failed" => "failed",
            _ => "pending",
        }
    }

    #[must_use]
    pub fn from_row(row: &MediaRow, instance: &InstanceConfig) -> Self {
        let (url, preview_url) = match remote_media_url(row) {
            Some(remote) => (remote.to_owned(), remote.to_owned()),
            None => (
                instance.url(&format!("/media/{}/compressed", row.id)),
                instance.url(&format!("/media/{}/preview", row.id)),
            ),
        };
        let mut original = serde_json::Map::new();
        original.insert(
            "size".to_owned(),
            serde_json::json!(format!(
                "{}x{}",
                row.width.unwrap_or(0),
                row.height.unwrap_or(0)
            )),
        );
        original.insert("width".to_owned(), serde_json::json!(row.width));
        original.insert("height".to_owned(), serde_json::json!(row.height));
        original.insert(
            "aspect".to_owned(),
            serde_json::json!(match (row.width, row.height) {
                (Some(width), Some(height)) if height > 0 => f64::from(width) / f64::from(height),
                _ => 1.0,
            }),
        );
        original.insert("size_bytes".to_owned(), serde_json::json!(row.size));
        Self {
            id: row.id.clone(),
            kind: Self::kind_name(&row.content_type).to_owned(),
            url,
            preview_url,
            remote_url: row.remote_url.clone(),
            text_url: None,
            meta: serde_json::json!({ "original": original }),
            description: (!row.description.is_empty()).then(|| row.description.clone()),
            blurhash: row.blurhash.clone(),
            sensitive: row.sensitive,
            processing_state: row.processing_state.clone(),
            processing_progress: row.processing_progress,
            processing: Self::processing(&row.processing_state).to_owned(),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ApplicationDto {
    pub name: String,
    pub website: Option<String>,
}

/// Whether a status must be rendered as sensitive.
///
/// A moderator marking an account's media sensitive does not rewrite every post the
/// account already published: the flag lives on the account, so any status carrying
/// media is shown behind a warning while the account is sensitized. Text-only statuses
/// have nothing to hide and stay as composed.
#[must_use]
pub(crate) fn effective_sensitive(
    row_sensitive: bool,
    account: &AccountRow,
    has_media: bool,
) -> bool {
    row_sensitive || (has_media && account.sensitized_at.is_some())
}

impl StatusDto {
    /// `uri` falls back to our own URL for local statuses, which is what Mastodon does:
    /// clients use `uri` as the stable identity and `url` as the human page.
    #[must_use]
    pub fn from_row(row: &StatusRow, account: &AccountRow, instance: &InstanceConfig) -> Self {
        Self::from_row_with_media(row, account, instance, &[])
    }

    /// Applies the page's picture shapes to this status's author and its boost's author.
    ///
    /// The map is keyed by account id, so a reblog that names a different account gets
    /// that account's shape rather than its booster's.
    pub fn apply_account_pictures(&mut self, pictures: &RowMap<ProfilePictures>) {
        self.account.apply_pictures(pictures.get(&self.account.id));
        if let Some(reblog) = self.reblog.as_mut() {
            reblog.apply_account_pictures(pictures);
        }
        if let Some(quote) = self.quote.as_mut() {
            quote.apply_account_pictures(pictures);
        }
    }

    /// Builds a status with its already-loaded attachments.
    #[must_use]
    pub fn from_row_with_media(
        row: &StatusRow,
        account: &AccountRow,
        instance: &InstanceConfig,
        media: &[MediaRow],
    ) -> Self {
        Self::from_row_with_media_and_original(row, account, instance, media, None)
    }

    /// Builds a status with the wrapped status it boosts, when the caller already read it.
    ///
    /// Supplying the original lets a remote boost wrapper without its own `uri` carry the
    /// original's canonical URL instead of a fabricated URL under the remote host. Callers
    /// without a `reblog_of_id` pass `None`.
    #[must_use]
    pub(crate) fn from_row_with_media_and_original(
        row: &StatusRow,
        account: &AccountRow,
        instance: &InstanceConfig,
        media: &[MediaRow],
        original: Option<(&StatusRow, &AccountRow)>,
    ) -> Self {
        let url = status_url(row, account, instance, original);
        let uri = if account.domain.is_some() {
            canonical_uri(row.uri.as_deref()).map_or_else(|| url.clone(), str::to_owned)
        } else {
            row.uri.clone().unwrap_or_else(|| url.clone())
        };
        Self {
            id: row.id.clone(),
            created_at: row.created_at,
            in_reply_to_id: row.in_reply_to_id.clone(),
            in_reply_to_account_id: row.in_reply_to_account_id.clone(),
            sensitive: effective_sensitive(row.sensitive, account, !media.is_empty()),
            spoiler_text: row.spoiler_text.clone(),
            visibility: row.visibility.clone(),
            group_id: row.group_id.clone(),
            language: row.language.clone(),
            uri,
            url: Some(url),
            replies_count: status_count(row.remote_replies_count, row.replies_count),
            reblogs_count: status_count(row.remote_reblogs_count, row.reblogs_count),
            favourites_count: status_count(row.remote_favourites_count, row.favourites_count),
            edited_at: row.edited_at,
            content: row.content_html.clone(),
            content_format: row.content_format.clone(),
            content_source: row.content_source.clone(),
            reblog: None,
            quote: None,
            account: AccountDto::from_row(account, instance),
            media_attachments: media
                .iter()
                .map(|row| MediaAttachmentDto::from_row(row, instance))
                .collect(),
            mentions: Vec::new(),
            tags: Vec::new(),
            emojis: Vec::new(),
            card: None,
            poll: None,
            place: row
                .place
                .as_ref()
                .map(|Json(place)| PlaceDto::from_place(place)),
            event: row.event_start_time.map(|start_time| EventDto {
                start_time,
                end_time: row.event_end_time,
                will_attend: 0,
                might_attend: 0,
                will_not_attend: 0,
                viewer_attendance: None,
            }),
            application: Some(ApplicationDto {
                name: "Nodus".to_owned(),
                website: None,
            }),
            favourited: false,
            reblogged: false,
            muted: false,
            bookmarked: false,
            pinned: row.pinned_at.is_some(),
            reactions: Vec::new(),
            viewer_reaction: None,
        }
    }
}

/// `GET /api/v1/instance`.
#[derive(Debug, Serialize)]
pub struct InstanceV1Dto {
    pub uri: String,
    pub title: String,
    pub short_description: String,
    pub description: String,
    pub email: String,
    pub version: String,
    pub urls: serde_json::Value,
    pub stats: serde_json::Value,
    pub thumbnail: String,
    pub languages: Vec<String>,
    pub registrations: bool,
    pub approval_required: bool,
    pub invites_enabled: bool,
    pub configuration: ConfigurationDto,
    /// The instance's code of conduct, in ordinal order. Mastodon clients that show the
    /// rules before someone joins read this field on the instance document.
    pub rules: Vec<RuleDto>,
}

/// `GET /api/v2/instance`.
#[derive(Debug, Serialize)]
pub struct InstanceV2Dto {
    pub domain: String,
    pub title: String,
    pub version: String,
    pub source_url: String,
    pub description: String,
    pub usage: serde_json::Value,
    pub thumbnail: serde_json::Value,
    pub languages: Vec<String>,
    pub configuration: ConfigurationDto,
    pub registrations: RegistrationsDto,
    pub contact: serde_json::Value,
    pub rules: Vec<RuleDto>,
}

#[derive(Debug, Serialize)]
pub struct RegistrationsDto {
    pub enabled: bool,
    pub approval_required: bool,
    pub message: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct ConfigurationDto {
    pub urls: serde_json::Value,
    pub accounts: serde_json::Value,
    pub statuses: StatusesDto,
    pub media_attachments: MediaDto,
    pub polls: serde_json::Value,
    pub translation: serde_json::Value,
    /// The Web Push key, at `configuration.vapid.public_key` as in Mastodon. Absent when
    /// this instance has no VAPID pair, rather than present and null.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub vapid: Option<VapidDto>,
}

#[derive(Debug, Serialize)]
pub struct VapidDto {
    pub public_key: String,
}

#[derive(Debug, Serialize)]
pub struct StatusesDto {
    pub max_characters: u32,
    pub max_media_attachments: usize,
    pub characters_reserved_per_url: u32,
}

#[derive(Debug, Serialize)]
pub struct MediaDto {
    pub supported_mime_types: Vec<&'static str>,
    pub image_size_limit: u64,
    pub image_matrix_limit: u64,
    pub video_size_limit: u64,
    pub video_frame_rate_limit: u32,
    pub video_matrix_limit: u64,
}

impl ConfigurationDto {
    /// The one place where advertised limits come from the constants the server
    /// enforces, so a client cannot size a compose box for 5 000 characters.
    #[must_use]
    pub fn build(instance: &InstanceConfig, vapid_public_key: Option<&str>) -> Self {
        Self {
            urls: serde_json::json!({ "streaming": instance.url("/api/v1/streaming") }),
            accounts: serde_json::json!({ "max_featured_tags": 10 }),
            statuses: StatusesDto {
                max_characters: STATUS_MAX_CHARS,
                max_media_attachments: MEDIA_MAX_ATTACHMENTS,
                characters_reserved_per_url: URL_RESERVED_CHARS,
            },
            media_attachments: MediaDto {
                supported_mime_types: vec![
                    "image/jpeg",
                    "image/png",
                    "image/gif",
                    "image/webp",
                    "video/mp4",
                ],
                image_size_limit: IMAGE_SIZE_LIMIT,
                image_matrix_limit: 16_777_216,
                video_size_limit: VIDEO_SIZE_LIMIT,
                video_frame_rate_limit: 60,
                video_matrix_limit: 2_304_000,
            },
            polls: serde_json::json!({
                "max_options": 4, "max_characters_per_option": 50,
                "min_expiration": 300, "max_expiration": 2_629_746
            }),
            translation: serde_json::json!({ "enabled": false }),
            vapid: vapid_public_key.map(|public_key| VapidDto {
                public_key: public_key.to_owned(),
            }),
        }
    }
}

/// One instance rule.
#[derive(Debug, Clone, Serialize)]
pub struct RuleDto {
    pub id: String,
    pub text: String,
    /// Zero-based position in the list; the number a reporter cites.
    pub ordinal: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
}

impl RuleDto {
    #[must_use]
    pub fn from_row(row: nodus_server_store::rules::RuleRow) -> Self {
        Self {
            id: row.id,
            text: row.text,
            ordinal: row.ordinal,
            hint: row.hint,
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::Utc;
    use nodus_server_core::instance::InstanceConfig;
    use nodus_server_store::media::MediaRow;

    use super::{profile_count, status_count, still_url, MediaAttachmentDto};

    fn test_instance() -> InstanceConfig {
        InstanceConfig {
            domain: "nodus.example".to_owned(),
            base_url: "https://nodus.example".to_owned(),
            title: "Test".to_owned(),
            description: String::new(),
            contact_email: None,
            api_version: "4.3.0".to_owned(),
            version: "0.1.0".to_owned(),
            registrations_open: false,
        }
    }

    fn media_row() -> MediaRow {
        MediaRow {
            id: "01J00000000000000000000000".to_owned(),
            account_id: "01J00000000000000000000001".to_owned(),
            status_id: Some("01J00000000000000000000002".to_owned()),
            digest: "remote:01J00000000000000000000002:0".to_owned(),
            content_type: "image/webp".to_owned(),
            size: 0,
            width: Some(640),
            height: Some(480),
            blurhash: Some("LEHV6nWB2yk8pyo0adR*.7kCMdnj".to_owned()),
            description: String::new(),
            sensitive: false,
            lossless: false,
            processing_state: "ready".to_owned(),
            processing_progress: 100,
            processing_error: None,
            original_pruned: false,
            remote: true,
            remote_url: Some("https://cdn.misskey.test/files/abc.webp".to_owned()),
            content_hash: None,
            perceptual_hash: None,
            quarantine_state: "none".to_owned(),
            quarantine_set: None,
            created_at: Utc::now(),
        }
    }

    #[test]
    fn a_remote_attachment_publishes_its_peer_url_until_promoted() {
        let instance = test_instance();
        let remote = media_row();
        let dto = MediaAttachmentDto::from_row(&remote, &instance);
        assert_eq!(dto.url, "https://cdn.misskey.test/files/abc.webp");
        assert_eq!(dto.preview_url, "https://cdn.misskey.test/files/abc.webp");
        assert_eq!(
            dto.remote_url.as_deref(),
            Some("https://cdn.misskey.test/files/abc.webp")
        );

        let mut promoted = media_row();
        promoted.remote = false;
        let id = promoted.id.clone();
        let dto = MediaAttachmentDto::from_row(&promoted, &instance);
        assert_eq!(
            dto.url,
            format!("https://nodus.example/media/{id}/compressed")
        );
        assert_eq!(
            dto.preview_url,
            format!("https://nodus.example/media/{id}/preview")
        );
        assert_eq!(
            dto.remote_url.as_deref(),
            Some("https://cdn.misskey.test/files/abc.webp")
        );
    }

    #[test]
    fn a_blank_or_unsafe_remote_url_never_becomes_the_attachment_url() {
        let instance = test_instance();
        let id = media_row().id;
        for bad in [
            None,
            Some(String::new()),
            Some("   ".to_owned()),
            Some("javascript:alert(1)".to_owned()),
            Some("//cdn.example/a.png".to_owned()),
            Some("ftp://cdn.example/a.png".to_owned()),
            Some("not a url".to_owned()),
        ] {
            let mut row = media_row();
            row.id = id.clone();
            row.remote_url = bad.clone();
            let dto = MediaAttachmentDto::from_row(&row, &instance);
            assert_eq!(
                dto.url,
                format!("https://nodus.example/media/{id}/compressed"),
                "remote_url = {bad:?}"
            );
            assert_eq!(
                dto.preview_url,
                format!("https://nodus.example/media/{id}/preview"),
                "remote_url = {bad:?}"
            );
        }
    }

    #[test]
    fn gifs_and_animated_webp_publish_as_images_while_video_stays_video() {
        assert_eq!(MediaAttachmentDto::kind_name("image/gif"), "image");
        assert_eq!(MediaAttachmentDto::kind_name("image/webp"), "image");
        assert_eq!(MediaAttachmentDto::kind_name("image/png"), "image");
        assert_eq!(MediaAttachmentDto::kind_name("video/mp4"), "video");
        assert_eq!(MediaAttachmentDto::kind_name("video/webm"), "video");
        assert_eq!(MediaAttachmentDto::kind_name("audio/mpeg"), "audio");
        assert_eq!(MediaAttachmentDto::kind_name("application/pdf"), "unknown");
    }

    #[test]
    fn a_remote_profile_shows_the_counts_its_peer_published() {
        assert_eq!(profile_count(Some(1_006), 0, true), 1_006);
        assert_eq!(
            profile_count(Some(1_006), 2, true),
            1_006,
            "the peer's total supersedes what this instance happens to hold"
        );
        assert_eq!(
            profile_count(None, 3, true),
            3,
            "a peer that never answered falls back to the stored column"
        );
        assert_eq!(
            profile_count(Some(1_006), 4, false),
            4,
            "a local account's own count is never overridden"
        );
        assert_eq!(profile_count(None, 4, false), 4);
        assert_eq!(
            profile_count(Some(0), 3, true),
            0,
            "a peer that answered 0 is an answer, not a missing count"
        );
    }

    #[test]
    fn a_remote_status_shows_its_origin_counts_and_never_hides_a_local_interaction() {
        assert_eq!(status_count(Some(28), 0), 28);
        assert_eq!(
            status_count(Some(28), 2),
            28,
            "the origin's total supersedes the local derived column"
        );
        assert_eq!(
            status_count(Some(0), 1),
            1,
            "a local favourite/boost/reply stays visible after recomputing the column"
        );
        assert_eq!(status_count(Some(0), 0), 0);
        assert_eq!(
            status_count(None, 3),
            3,
            "a peer that never answered keeps the local count"
        );
    }

    #[test]
    fn a_profile_url_gets_a_still_twin() {
        assert_eq!(
            still_url("https://social.test/media/abc/avatar"),
            "https://social.test/media/abc/avatar_static"
        );
        assert_eq!(
            still_url("https://social.test/media/abc/header"),
            "https://social.test/media/abc/header_static"
        );
    }

    #[test]
    fn a_reference_without_a_still_twin_is_unchanged() {
        assert_eq!(
            still_url("https://remote.test/a.png"),
            "https://remote.test/a.png"
        );
        assert_eq!(still_url(""), "");
        // Legacy rows point at the preview; they get a still on the next profile save.
        assert_eq!(still_url("abc/preview"), "abc/preview");
    }
}
