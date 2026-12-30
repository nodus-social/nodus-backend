//! Reading a remote actor document for the parts a profile page shows.
//!
//! The document itself is fetched by [`super::get_json`]; everything here turns one
//! document (plus, on Misskey, one `users/show` answer) into the columns a profile has.
//! The parsers are plain functions over `Value` so each rule — a field is plain text, a
//! count is non-negative, a collection lives on the actor's own origin — is testable
//! without a peer.

use serde_json::{Map, Value};

use nodus_server_store::accounts::{self, AccountRow, RemoteBackfill};
use nodus_server_store::statuses;

use super::{misskey, Budget};
use crate::emoji::{self, CustomEmoji};
use crate::error::ApiResult;
use crate::profile_fields::{PROFILE_FIELDS_MAX, PROFILE_FIELD_MAX_CHARS};
use crate::remote::Signer;
use crate::roles::{self, AccountRole, AvatarDecoration};
use crate::state::AppState;

/// One profile property row, reduced to the plain text a profile field holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ProfileRow {
    pub(super) name: String,
    pub(super) value: String,
}

/// The optional profile details a peer publishes beside its name and bio.
///
/// Every member is optional: one the peer did not publish stays `None`, which the store's
/// `COALESCE` reads as `keep what was stored`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ActorProfileDetails {
    pub(crate) language: Option<String>,
    pub(crate) location: Option<String>,
    pub(crate) birthday: Option<String>,
    pub(crate) avatar_blurhash: Option<String>,
    pub(crate) banner_blurhash: Option<String>,
}

impl ActorProfileDetails {
    fn as_fields(&self) -> [(&str, Option<&str>); 5] {
        [
            ("language", self.language.as_deref()),
            ("location", self.location.as_deref()),
            ("birthday", self.birthday.as_deref()),
            ("avatar_blurhash", self.avatar_blurhash.as_deref()),
            ("banner_blurhash", self.banner_blurhash.as_deref()),
        ]
    }
}

/// What a peer's actor document says about the account.
#[derive(Debug, Clone)]
pub(super) struct ActorFacts {
    pub(super) display_name: String,
    pub(super) note: String,
    pub(super) avatar_url: Option<String>,
    pub(super) header_url: Option<String>,
    pub(super) details: ActorProfileDetails,
    pub(super) locked: bool,
    pub(super) bot: bool,
    pub(super) fields: Vec<ProfileRow>,
    pub(super) emojis: Vec<CustomEmoji>,
    /// Roles a top-level actor extension published, when one carries them.
    pub(super) roles: Option<Vec<AccountRole>>,
    /// Avatar decorations a top-level actor extension published, when one carries them.
    pub(super) avatar_decorations: Option<Vec<AvatarDecoration>>,
    pub(super) followers: Option<String>,
    pub(super) following: Option<String>,
    pub(super) outbox: Option<String>,
    /// The collection URL the actor's pinned posts are published under, when it named one.
    pub(super) featured: Option<String>,
    pub(super) misskey: bool,
}

/// Reads `account`'s actor document (and what it points at) and stores what it found.
///
/// `Ok(None)` means nothing was written: the account has no usable actor URL, or the peer
/// did not answer. The timestamp is left alone in that case, so the next profile load
/// tries again.
#[allow(clippy::too_many_lines)]
pub(super) async fn fetch_and_store(
    state: &AppState,
    account: &AccountRow,
    signer: Option<&Signer>,
    budget: &Budget,
) -> ApiResult<Option<AccountRow>> {
    let Some(uri) = account.uri.as_deref() else {
        return Ok(None);
    };
    let Some(actor) = super::same_origin_url(uri, uri) else {
        return Ok(None);
    };
    let Some(host) = actor_host(&actor, account.domain.as_deref()) else {
        return Ok(None);
    };
    let Some(document) = super::get_json(state, &actor, &host, signer, budget).await else {
        return Ok(None);
    };
    let facts = actor_facts(&document, &host);
    let shown = if facts.misskey {
        let origin = actor.origin().ascii_serialization();
        misskey::show_user(state, &origin, &host, &account.username, signer, budget).await
    } else {
        None
    };
    let (followers, following, statuses) =
        counts(state, &facts, shown.as_ref(), uri, &host, signer, budget).await;
    let field_rows = shown
        .as_ref()
        .filter(|shown| !shown.fields.is_empty())
        .map_or(&facts.fields[..], |shown| &shown.fields[..]);
    let fields = fields_json(field_rows);
    let account_emojis = shown.as_ref().map_or_else(
        || facts.emojis.clone(),
        |shown| emoji::merge(&facts.emojis, &shown.emojis),
    );
    let stored_emojis = emoji::stored(&account_emojis);
    let mut account_roles = if facts.misskey {
        shown
            .as_ref()
            .and_then(|shown| shown.roles.clone())
            .or(facts.roles)
    } else {
        // A Mastodon actor has no roles/tags; an explicit empty list clears any stale
        // roles if the account previously resolved as a Misskey profile.
        Some(facts.roles.unwrap_or_default())
    };
    if let Some(roles_vec) = account_roles.as_mut() {
        roles::populate_icon_blurhashes(state, roles_vec, budget).await;
    }
    let stored_roles = account_roles.as_ref().map(|roles| roles::stored(roles));
    let account_decorations = if facts.misskey {
        shown
            .as_ref()
            .and_then(|shown| shown.avatar_decorations.clone())
            .or(facts.avatar_decorations)
    } else {
        Some(facts.avatar_decorations.unwrap_or_default())
    };
    let stored_decorations = account_decorations
        .as_ref()
        .map(|decorations| roles::stored_decorations(decorations));
    let featured = facts.featured.clone();
    let found = RemoteBackfill {
        followers_count: followers,
        following_count: following,
        statuses_count: statuses,
        fields: fields.as_ref(),
        emojis: Some(&stored_emojis),
        roles: stored_roles.as_ref(),
        avatar_decorations: stored_decorations.as_ref(),
        display_name: non_empty(&facts.display_name),
        // A peer that publishes no summary but describes itself through its API still has
        // a bio; the answer's description is already escaped.
        note: non_empty(&facts.note)
            .or_else(|| shown.as_ref().and_then(|shown| shown.note.as_deref())),
        avatar_url: shown
            .as_ref()
            .and_then(|shown| shown.avatar_url.as_deref())
            .or(facts.avatar_url.as_deref()),
        header_url: shown
            .as_ref()
            .and_then(|shown| shown.header_url.as_deref())
            .or(facts.header_url.as_deref()),
        language: shown
            .as_ref()
            .and_then(|shown| shown.language.as_deref())
            .or(facts.details.language.as_deref()),
        location: shown
            .as_ref()
            .and_then(|shown| shown.location.as_deref())
            .or(facts.details.location.as_deref()),
        birthday: shown
            .as_ref()
            .and_then(|shown| shown.birthday.as_deref())
            .or(facts.details.birthday.as_deref()),
        avatar_blurhash: shown
            .as_ref()
            .and_then(|shown| shown.avatar_blurhash.as_deref())
            .or(facts.details.avatar_blurhash.as_deref()),
        banner_blurhash: shown
            .as_ref()
            .and_then(|shown| shown.banner_blurhash.as_deref())
            .or(facts.details.banner_blurhash.as_deref()),
        locked: shown
            .as_ref()
            .and_then(|shown| shown.locked)
            .or(Some(facts.locked)),
        bot: shown
            .as_ref()
            .and_then(|shown| shown.bot)
            .or(Some(facts.bot)),
        created_at: shown.as_ref().and_then(|shown| shown.created_at),
        is_cat: shown.as_ref().and_then(|shown| shown.is_cat),
        online_status: shown
            .as_ref()
            .and_then(|shown| shown.online_status.as_deref()),
        followers_visibility: shown
            .as_ref()
            .and_then(|shown| shown.followers_visibility.as_deref()),
        following_visibility: shown
            .as_ref()
            .and_then(|shown| shown.following_visibility.as_deref()),
    };
    let saved = accounts::save_remote_backfill(state.store().pool(), &account.id, &found).await?;
    if let Some(row) = saved.as_ref() {
        sync_remote_pins(
            state,
            row,
            featured.as_deref(),
            shown.as_ref(),
            &actor,
            signer,
            budget,
        )
        .await;
        let state_bg = state.clone();
        let row_bg = row.clone();
        tokio::spawn(async move {
            let mut emojis = row_bg.emojis.clone();
            let mut roles = row_bg.roles.clone();
            let mut decorations = row_bg.avatar_decorations.clone();
            let assets = crate::federated_media::federate_account_assets(
                &state_bg,
                &row_bg.id,
                row_bg.avatar_url.as_deref(),
                row_bg.header_url.as_deref(),
                &mut emojis,
                &mut roles,
                &mut decorations,
            )
            .await;
            let pool = state_bg.store().pool();
            if assets.avatar_ref.is_some()
                || assets.header_ref.is_some()
                || assets.avatar_blurhash.is_some()
                || assets.banner_blurhash.is_some()
            {
                let _ = accounts::set_profile_refs(
                    pool,
                    &row_bg.id,
                    assets.avatar_ref.as_deref(),
                    assets.header_ref.as_deref(),
                    assets.avatar_blurhash.as_deref(),
                    assets.banner_blurhash.as_deref(),
                )
                .await;
            }
            if assets.changed_json {
                if let Some(uri) = row_bg.uri.as_deref() {
                    let _ = accounts::set_emojis(pool, uri, &emojis).await;
                    let _ = accounts::set_roles(pool, uri, &roles).await;
                    let _ = accounts::set_avatar_decorations(pool, uri, &decorations).await;
                }
            }
        });
    }
    Ok(saved)
}

/// The host an actor URL must belong to, or `None` when it belongs to somebody else.
///
/// The stored `uri` is what a peer gave us once; a URL that now names another host is not
/// this account's, which is the check a fresh lookup makes too.
fn actor_host(url: &url::Url, domain: Option<&str>) -> Option<String> {
    let host = url.host_str()?.to_ascii_lowercase();
    (Some(host.as_str()) == domain).then_some(host)
}

/// The three totals: what the Misskey API said, else what the actor's collections say.
///
/// A number the peer did not publish stays `None`, which keeps whatever the profile had
/// instead of claiming `0`.
async fn counts(
    state: &AppState,
    facts: &ActorFacts,
    shown: Option<&misskey::ShownUser>,
    actor_uri: &str,
    host: &str,
    signer: Option<&Signer>,
    budget: &Budget,
) -> (Option<i64>, Option<i64>, Option<i64>) {
    let followers = shown.and_then(|shown| shown.followers_count);
    let following = shown.and_then(|shown| shown.following_count);
    let statuses = shown.and_then(|shown| shown.statuses_count);
    let (followers, following, statuses) = tokio::join!(
        async {
            match followers {
                Some(n) => Some(n),
                None => {
                    collection_total(
                        state,
                        facts.followers.as_deref(),
                        actor_uri,
                        host,
                        signer,
                        budget,
                    )
                    .await
                }
            }
        },
        async {
            match following {
                Some(n) => Some(n),
                None => {
                    collection_total(
                        state,
                        facts.following.as_deref(),
                        actor_uri,
                        host,
                        signer,
                        budget,
                    )
                    .await
                }
            }
        },
        async {
            match statuses {
                Some(n) => Some(n),
                None => {
                    collection_total(
                        state,
                        facts.outbox.as_deref(),
                        actor_uri,
                        host,
                        signer,
                        budget,
                    )
                    .await
                }
            }
        },
    );
    (followers, following, statuses)
}

/// Drops an empty string so a peer that sent `""` does not overwrite a stored value.
fn non_empty(value: &str) -> Option<&str> {
    (!value.is_empty()).then_some(value)
}

/// The profile a peer's actor document publishes.
pub(super) fn actor_facts(document: &Value, host: &str) -> ActorFacts {
    let text = |key: &str| {
        document
            .get(key)
            .and_then(Value::as_str)
            .unwrap_or_default()
    };
    ActorFacts {
        display_name: crate::html::escape_text(text("name")),
        note: crate::html::sanitize_html(text("summary")),
        avatar_url: picture(document, "icon", host),
        header_url: picture(document, "image", host),
        details: actor_profile_details(document),
        locked: document
            .get("manuallyApprovesFollowers")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        bot: matches!(
            document.get("type").and_then(Value::as_str),
            Some("Application" | "Service")
        ),
        fields: profile_rows(document.get("attachment")),
        emojis: emoji::from_tags(document.get("tag")),
        roles: document.as_object().and_then(roles::from_actor_extra),
        avatar_decorations: document
            .as_object()
            .and_then(roles::from_actor_extra_decorations),
        followers: collection_url(document.get("followers")),
        following: collection_url(document.get("following")),
        outbox: collection_url(document.get("outbox")),
        featured: featured_url(document),
        misskey: misskey::actor_is_misskey(document),
    }
}

/// The collection URL an actor document publishes its pinned posts under.
///
/// Mastodon names the collection `featured`; some peers use `featuredTags` or `pinned`.
/// The URL is parsed but not origin-checked here: [`super::same_origin_url`] is the one
/// place that rule is applied, when the collection is fetched.
fn featured_url(document: &Value) -> Option<String> {
    ["featured", "featuredTags", "pinned"]
        .into_iter()
        .find_map(|key| collection_url(document.get(key)))
}

/// The optional profile details a raw actor document carries.
///
/// Language, location and birthday are custom keys some peers publish (Misskey's namespace
/// or schema/vcard spellings); the blurhashes sit on the actor's `icon` and `image`
/// objects. A member the document omits stays `None`.
pub(crate) fn actor_profile_details(document: &Value) -> ActorProfileDetails {
    match document.as_object() {
        Some(map) => actor_extra_details(map),
        None => ActorProfileDetails::default(),
    }
}

/// The same details from the unmodelled keys the SDK keeps on an `Actor`.
pub(crate) fn actor_extra_details(extra: &Map<String, Value>) -> ActorProfileDetails {
    ActorProfileDetails {
        language: detail_key(extra, "language").or_else(|| detail_key(extra, "lang")),
        location: detail_key(extra, "location"),
        birthday: detail_key(extra, "birthday").or_else(|| detail_key(extra, "vcard:bday")),
        avatar_blurhash: image_blurhash(extra.get("icon")),
        banner_blurhash: image_blurhash(extra.get("image")),
    }
}

/// The fields of `details` that differ from what the account stores, for change reports.
pub(crate) fn changed_profile_details(
    existing: &AccountRow,
    details: &ActorProfileDetails,
) -> Vec<String> {
    let stored = [
        ("language", existing.language.as_deref()),
        ("location", existing.location.as_deref()),
        ("birthday", existing.birthday.as_deref()),
        ("avatar_blurhash", existing.avatar_blurhash.as_deref()),
        ("banner_blurhash", existing.banner_blurhash.as_deref()),
    ];
    details
        .as_fields()
        .into_iter()
        .zip(stored)
        .filter_map(|((field, fresh), (_, before))| {
            let fresh = fresh?;
            (before != Some(fresh)).then(|| field.to_owned())
        })
        .collect()
}

/// The longest text stored in one profile detail column.
const PROFILE_DETAIL_MAX_CHARS: usize = 255;
/// Blurhash placeholders are short base83 strings; anything longer is cut.
const BLURHASH_MAX_CHARS: usize = 128;

fn detail_key(map: &Map<String, Value>, key: &str) -> Option<String> {
    map.get(key).and_then(Value::as_str).and_then(detail_text)
}

/// Plain text for one stored profile detail, trimmed, markup stripped and capped.
pub(super) fn detail_text(raw: &str) -> Option<String> {
    bounded_detail(raw, PROFILE_DETAIL_MAX_CHARS)
}

/// A blurhash placeholder, trimmed and capped; an empty string is not stored.
pub(super) fn blurhash_text(raw: &str) -> Option<String> {
    bounded_detail(raw, BLURHASH_MAX_CHARS)
}

fn bounded_detail(raw: &str, max_chars: usize) -> Option<String> {
    let text = crate::roles::plain_text(raw);
    let bounded: String = text.chars().take(max_chars).collect();
    let trimmed = bounded.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

/// A blurhash from an `icon`/`image` value, which may be one image object or a list.
fn image_blurhash(image: Option<&Value>) -> Option<String> {
    let images = match image? {
        Value::Array(items) => items.as_slice(),
        single => std::slice::from_ref(single),
    };
    images.iter().find_map(|entry| {
        let raw = entry.get("blurhash").and_then(Value::as_str)?;
        blurhash_text(raw)
    })
}

/// An avatar or header URL from the document, when a client could open it.
///
/// A picture on a CDN host is normal, so the origin is not checked here; what is checked
/// is that the transport is one this instance speaks to that host and that the URL
/// carries no credentials. The backfill never fetches these itself.
fn picture(document: &Value, field: &str, host: &str) -> Option<String> {
    let raw = match document.get(field)? {
        Value::String(url) => url.clone(),
        image => image
            .get("url")
            .and_then(Value::as_str)
            .map(str::to_owned)?,
    };
    let absolute = if raw.starts_with('/') {
        format!("{}{raw}", document_origin(document, host)?)
    } else {
        raw
    };
    super::link_allowed(&absolute).then_some(absolute)
}

/// The origin a relative link in `document` refers to, when the document names one on
/// `host`.
fn document_origin(document: &Value, host: &str) -> Option<String> {
    let url = url::Url::parse(document.get("id").and_then(Value::as_str)?).ok()?;
    (url.host_str()? == host).then(|| url.origin().ascii_serialization())
}

/// A collection URL the actor published, kept only when it can be parsed as a URL.
///
/// Whether it lives on the actor's own origin is decided where it is fetched
/// ([`super::same_origin_url`]), which is the one place that rule is applied.
fn collection_url(value: Option<&Value>) -> Option<String> {
    let raw = match value? {
        Value::String(url) => url.as_str(),
        object => object.get("id").and_then(Value::as_str)?,
    };
    super::fetchable_url(raw).map(|url| url.to_string())
}

/// The `PropertyValue` rows of an actor document's `attachment`, as plain text.
///
/// Mastodon and Misskey both publish profile links this way. The list is capped at the
/// same number a profile here may hold and every row is reduced to text, because these
/// rows land in `account.fields`, which a profile renders: a peer must not be able to put
/// markup or a thousand rows there.
pub(super) fn profile_rows(attachment: Option<&Value>) -> Vec<ProfileRow> {
    let Some(rows) = attachment.and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for row in rows {
        if row.get("type").and_then(Value::as_str) != Some("PropertyValue") {
            continue;
        }
        let name =
            crate::html::plain_text(row.get("name").and_then(Value::as_str).unwrap_or_default());
        let value =
            crate::html::plain_text(row.get("value").and_then(Value::as_str).unwrap_or_default());
        if let Some(row) = plain_row(&name, &value) {
            out.push(row);
        }
        if out.len() == PROFILE_FIELDS_MAX {
            break;
        }
    }
    out
}

/// One row capped to what a profile field may hold, or `None` when either half is empty.
///
/// The Misskey mapping goes through here too: both sources are stored in the same column,
/// so the cap and the empty check are one rule.
pub(super) fn plain_row(name: &str, value: &str) -> Option<ProfileRow> {
    let name: String = name.trim().chars().take(PROFILE_FIELD_MAX_CHARS).collect();
    let value: String = value.trim().chars().take(PROFILE_FIELD_MAX_CHARS).collect();
    (!name.is_empty() && !value.is_empty()).then_some(ProfileRow { name, value })
}

/// The rows in the shape `account.fields` stores, or `None` when there are none to store.
///
/// `None` keeps what was stored before: a peer that answered without an attachment has not
/// said its profile has no links, and a second load must not wipe the first one's.
pub(super) fn fields_json(rows: &[ProfileRow]) -> Option<Value> {
    (!rows.is_empty()).then(|| {
        Value::Array(
            rows.iter()
                .map(|row| {
                    serde_json::json!({
                        "name": row.name,
                        "value": row.value,
                        "verified_at": Value::Null,
                    })
                })
                .collect(),
        )
    })
}

/// The member count a collection or one page of it publishes.
///
/// Mastodon puts `totalItems` on the collection and on every page; a server that only puts
/// it on the inline `first` object is read too. A negative or non-integer value is ignored
/// rather than clamped: a count nobody can trust is not a count.
pub(crate) fn total_items(document: &Value) -> Option<i64> {
    document.get("totalItems").and_then(count).or_else(|| {
        document
            .get("first")
            .and_then(|first| first.get("totalItems"))
            .and_then(count)
    })
}

fn count(value: &Value) -> Option<i64> {
    value.as_i64().filter(|count| *count >= 0)
}

/// Whether a document carries its members inline, which makes it a page and not a header.
pub(super) fn has_members(document: &Value) -> bool {
    matches!(
        document
            .get("orderedItems")
            .or_else(|| document.get("items")),
        Some(Value::Array(_) | Value::Object(_))
    )
}

/// The URL of a collection's first page, when `first` names a page instead of carrying it.
pub(super) fn first_page_url(document: &Value) -> Option<String> {
    let first = document.get("first")?;
    let raw = match first {
        Value::String(url) => url.as_str(),
        object if !has_members(object) => object.get("id").and_then(Value::as_str)?,
        _ => return None,
    };
    super::fetchable_url(raw).map(|url| url.to_string())
}

/// The member count of one of the actor's collections.
///
/// A collection that answers `403` or `404` is `None`, not `0`: a peer that keeps its
/// follower list private still has a profile, and the count stays unknown.
pub(crate) async fn collection_total(
    state: &AppState,
    url: Option<&str>,
    actor_uri: &str,
    host: &str,
    signer: Option<&Signer>,
    budget: &Budget,
) -> Option<i64> {
    let url = super::same_origin_url(url?, actor_uri)?;
    let document = super::get_json(state, &url, host, signer, budget).await?;
    if let Some(total) = total_items(&document) {
        return Some(total);
    }
    // Mastodon puts the count on the collection; a server that only puts it on the first
    // page costs one more read.
    let first = first_page_url(&document)?;
    let page = super::same_origin_url(&first, actor_uri)?;
    let page = super::get_json(state, &page, host, signer, budget).await?;
    total_items(&page)
}

/// How many pages of a featured collection one profile refresh may read.
const FEATURED_PAGES_MAX: usize = 3;

/// Applies the pinned posts a profile refresh learned from the peer.
///
/// Every failure is logged and swallowed: a peer's pin list is optional profile detail
/// and must never fail the profile read it arrived with.
async fn sync_remote_pins(
    state: &AppState,
    account: &AccountRow,
    featured: Option<&str>,
    shown: Option<&misskey::ShownUser>,
    actor: &url::Url,
    signer: Option<&Signer>,
    budget: &Budget,
) {
    let Some(host) = actor.host_str().map(str::to_ascii_lowercase) else {
        return;
    };
    let origin = actor.origin().ascii_serialization();
    let actor_uri = actor.as_str();
    let result = match shown.and_then(|shown| shown.pinned.as_ref()) {
        Some(pins) => {
            sync_misskey_pins(state, account, pins, &origin, actor_uri, signer, budget).await
        }
        None => match featured {
            Some(url) => {
                sync_featured_pins(state, account, url, actor_uri, &host, signer, budget).await
            }
            None => Ok(()),
        },
    };
    if let Err(error) = result {
        tracing::warn!(
            account = %account.id,
            message = error.message(),
            "could not refresh remote pinned posts"
        );
    }
}

/// Whether a stored pinned Misskey note needs repair via `refresh_note`.
async fn pin_needs_repair(
    pool: &sqlx::PgPool,
    row: &statuses::StatusRow,
    pin: &misskey::PinnedNote,
) -> bool {
    let pin_has_sensitive_file = pin.note.as_ref().is_some_and(|note| {
        note.get("files")
            .and_then(Value::as_array)
            .is_some_and(|files| files.iter().any(super::thread::misskey_file_is_sensitive))
    });
    let missing_emojis = if row.content.contains(':') {
        let stored_codes: std::collections::HashSet<String> = statuses::emojis_of(pool, &row.id)
            .await
            .unwrap_or_default()
            .into_iter()
            .map(|e| e.shortcode)
            .collect();
        let dummy = serde_json::json!({
            "content": row.content_html,
            "summary": row.spoiler_text,
            "emojis": stored_codes
                .into_iter()
                .map(|c| (c, Value::String(String::new())))
                .collect::<serde_json::Map<String, Value>>(),
        });
        !super::thread::missing_emoji_shortcodes(&dummy).is_empty()
    } else {
        false
    };
    (!row.sensitive && pin_has_sensitive_file) || !row.content_html.contains('<') || missing_emojis
}

/// Stores the pinned posts a Misskey `users/show` answer named.
async fn sync_misskey_pins(
    state: &AppState,
    account: &AccountRow,
    pins: &[misskey::PinnedNote],
    origin: &str,
    actor_uri: &str,
    signer: Option<&Signer>,
    budget: &Budget,
) -> ApiResult<()> {
    let pool = state.store().pool();
    let host = url::Url::parse(origin)
        .ok()
        .and_then(|url| url.host_str().map(str::to_ascii_lowercase))
        .unwrap_or_default();
    let mut pinned = Vec::new();
    for pin in pins.iter().take(super::PINNED_NOTES_MAX) {
        let Some(uri) = misskey::pinned_uri(pin, origin) else {
            continue;
        };
        let Some(url) = super::same_origin_url(&uri, actor_uri) else {
            continue;
        };
        let existing = statuses::by_uri(pool, &uri).await?;
        let needs_repair = match existing.as_ref() {
            None => false,
            Some(row) => pin_needs_repair(pool, row, pin).await,
        };

        if existing.is_none() || needs_repair {
            let ap_doc = if host.is_empty() {
                None
            } else {
                super::get_json(state, &url, &host, signer, budget).await
            };
            let document = match ap_doc {
                Some(doc) => Some(doc),
                None => {
                    if let Some(note) = pin.note.as_ref() {
                        let parent = super::thread::misskey_reply_parent_uri(note, origin);
                        let mut doc =
                            super::thread::misskey_note_document(note, origin, parent.as_deref());
                        if let Some(ref mut doc) = doc {
                            if !host.is_empty() {
                                super::thread::resolve_missing_local_emojis(
                                    state, origin, &host, doc, signer, budget,
                                )
                                .await;
                            }
                        }
                        doc
                    } else {
                        None
                    }
                }
            };
            if let Some(document) = document {
                let quote_fetch = crate::quote::QuoteFetch::Follow { signer, budget };
                if existing.is_some() {
                    let refresh = crate::activitypub::refresh_note_in_mode(
                        state,
                        account,
                        &document,
                        quote_fetch,
                        crate::activitypub::IngestMode::Backfill,
                    );
                    if let Err(error) = Box::pin(refresh).await {
                        tracing::debug!(
                            note = %uri,
                            message = error.message(),
                            "skipped repairing a pinned Misskey note"
                        );
                    }
                } else {
                    let id = super::published_id(
                        &uri,
                        document.get("published").and_then(Value::as_str),
                    );
                    let ingest = crate::activitypub::ingest_note_backfill(
                        state,
                        account,
                        &document,
                        Some(&id),
                        quote_fetch,
                    );
                    if let Err(error) = Box::pin(ingest).await {
                        tracing::debug!(
                            note = %uri,
                            message = error.message(),
                            "skipped a pinned Misskey note"
                        );
                    }
                }
            }
        }
        match statuses::by_uri(pool, &uri).await? {
            Some(row) if row.account_id == account.id => pinned.push(uri),
            _ => {}
        }
    }
    statuses::replace_remote_pins(pool, &account.id, &pinned).await?;
    Ok(())
}

/// Stores the pinned posts an `ActivityPub` featured collection publishes.
///
/// Missing notes are fetched from the actor's own origin inside the shared budget; a
/// collection that answered its first page leaves the stored pins alone when reading it
/// failed part-way, so a transient peer error cannot wipe a previously learned list.
async fn sync_featured_pins(
    state: &AppState,
    account: &AccountRow,
    featured_url: &str,
    actor_uri: &str,
    host: &str,
    signer: Option<&Signer>,
    budget: &Budget,
) -> ApiResult<()> {
    let Some(uris) = featured_pin_uris(state, featured_url, actor_uri, host, signer, budget).await
    else {
        return Ok(());
    };
    let pool = state.store().pool();
    let mut pinned = Vec::new();
    for uri in uris.into_iter().take(super::PINNED_NOTES_MAX) {
        match statuses::by_uri(pool, &uri).await? {
            Some(row) if row.account_id == account.id => pinned.push(uri),
            Some(_) => {}
            None => {
                let Some(url) = super::same_origin_url(&uri, actor_uri) else {
                    continue;
                };
                let Some(document) = super::get_json(state, &url, host, signer, budget).await
                else {
                    continue;
                };
                let id =
                    super::published_id(&uri, document.get("published").and_then(Value::as_str));
                let quote_fetch = crate::quote::QuoteFetch::Follow { signer, budget };
                let ingest = crate::activitypub::ingest_note_backfill(
                    state,
                    account,
                    &document,
                    Some(&id),
                    quote_fetch,
                );
                if let Err(error) = Box::pin(ingest).await {
                    tracing::debug!(
                        note = %uri,
                        message = error.message(),
                        "skipped a featured pinned note"
                    );
                    continue;
                }
                match statuses::by_uri(pool, &uri).await? {
                    Some(row) if row.account_id == account.id => pinned.push(uri),
                    _ => {}
                }
            }
        }
    }
    statuses::replace_remote_pins(pool, &account.id, &pinned).await?;
    Ok(())
}

/// The pinned note URIs a featured collection publishes, or `None` when the collection
/// itself could not be read.
///
/// Every page and item URL is held to the account's own origin; at most
/// [`super::PINNED_NOTES_MAX`] URIs and [`FEATURED_PAGES_MAX`] pages are read.
async fn featured_pin_uris(
    state: &AppState,
    featured_url: &str,
    actor_uri: &str,
    host: &str,
    signer: Option<&Signer>,
    budget: &Budget,
) -> Option<Vec<String>> {
    let start = super::same_origin_url(featured_url, actor_uri)?;
    let mut seen = std::collections::HashSet::new();
    let mut uris = Vec::new();
    let mut cursor = Some(start);
    let mut pages = 0usize;
    while let Some(url) = cursor.take() {
        if pages >= FEATURED_PAGES_MAX || uris.len() >= super::PINNED_NOTES_MAX {
            break;
        }
        if !seen.insert(url.to_string()) {
            break;
        }
        let document = super::get_json(state, &url, host, signer, budget).await?;
        pages += 1;
        for uri in featured_items(&document) {
            if uris.len() >= super::PINNED_NOTES_MAX {
                break;
            }
            if super::same_origin_url(&uri, actor_uri).is_none() {
                continue;
            }
            if !uris.contains(&uri) {
                uris.push(uri);
            }
        }
        cursor = featured_next(&document, actor_uri).or_else(|| {
            first_page_url(&document)
                .and_then(|raw| super::same_origin_url(&raw, actor_uri))
                .filter(|first| first.as_str() != url.as_str())
        });
    }
    Some(uris)
}

/// The pinned note URIs a featured collection or one of its pages publishes.
///
/// A member may be a bare URI or an object naming one through `id`, `url` or `href`; a
/// `Hashtag` entry belongs to `featuredTags`, not to pinned posts. At most
/// [`super::PINNED_NOTES_MAX`] URIs are returned, in the order published.
pub(super) fn featured_items(document: &Value) -> Vec<String> {
    let Some(members) = featured_members(document) else {
        return Vec::new();
    };
    let items: Vec<&Value> = match members {
        Value::Array(items) => items.iter().collect(),
        single => vec![single],
    };
    items
        .iter()
        .filter_map(|item| featured_item_uri(item))
        .take(super::PINNED_NOTES_MAX)
        .collect()
}

/// The `orderedItems`/`items` list of a collection or page, including one carried inline
/// under `first`.
fn featured_members(document: &Value) -> Option<&Value> {
    if has_members(document) {
        return document
            .get("orderedItems")
            .or_else(|| document.get("items"));
    }
    match document.get("first") {
        Some(first @ Value::Object(_)) if has_members(first) => {
            first.get("orderedItems").or_else(|| first.get("items"))
        }
        _ => None,
    }
}

fn featured_item_uri(item: &Value) -> Option<String> {
    if let Some(raw) = item.as_str() {
        return super::fetchable_url(raw).map(|url| url.to_string());
    }
    if !item.is_object() {
        return None;
    }
    if item.get("type").and_then(Value::as_str) == Some("Hashtag") {
        return None;
    }
    let raw = item
        .get("id")
        .and_then(link_value)
        .or_else(|| item.get("url").and_then(link_value))
        .or_else(|| item.get("href").and_then(link_value))?;
    super::fetchable_url(raw).map(|url| url.to_string())
}

/// The string a JSON-LD link value names: a bare string, an object's `href`/`id`, or the
/// first link in an array.
fn link_value(value: &Value) -> Option<&str> {
    match value {
        Value::String(raw) => Some(raw),
        Value::Object(map) => map
            .get("href")
            .or_else(|| map.get("id"))
            .and_then(Value::as_str),
        Value::Array(items) => items.iter().find_map(link_value),
        _ => None,
    }
}

/// The next page of a featured collection, when it stays on the account's own origin.
pub(super) fn featured_next(document: &Value, actor_uri: &str) -> Option<url::Url> {
    let source = if has_members(document) {
        document
    } else if let Some(first @ Value::Object(_)) = document.get("first") {
        first
    } else {
        document
    };
    let next = document.get("next").or_else(|| source.get("next"))?;
    let raw = link_value(next)?;
    super::same_origin_url(raw, actor_uri)
}
