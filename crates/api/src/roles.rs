//! Account roles, tags and avatar decorations a Misskey profile publishes.
//!
//! Misskey's `users/show` answer carries `roles` and the `badgeRoles` subset shown as tags
//! beside the name, plus `avatarDecorations` layered over (or below) the avatar. Names and
//! descriptions are stored and emitted as plain text, not escaped HTML: a renderer must
//! escape them when inserting into HTML. Colours must be CSS hex colours and icons/assets
//! `http`/`https` URLs without credentials. Role entries merge by id (or name), mark badge
//! membership, sort by `displayOrder` descending and are capped. Avatar decorations
//! preserve duplicate `id`s because Misskey allows stacking the same decoration.

use std::collections::{HashMap, HashSet};
use std::sync::{LazyLock, Mutex};
use std::time::Duration;

use serde_json::{json, Map, Value};

use crate::backfill::Budget;
use crate::state::{AppState, InstanceConfig};

/// The most roles one account may carry.
pub(crate) const ACCOUNT_ROLES_MAX_COUNT: usize = 64;

/// Characters a role's name may hold after trimming.
pub(crate) const ACCOUNT_ROLE_NAME_MAX_CHARS: usize = 64;

/// Characters a role's description may hold after trimming.
pub(crate) const ACCOUNT_ROLE_DESCRIPTION_MAX_CHARS: usize = 500;
/// The most entries read from each source list; bounds work while letting a high
/// `displayOrder` role late in a list sort into the kept prefix.
const ACCOUNT_ROLES_SCAN_MAX: usize = ACCOUNT_ROLES_MAX_COUNT * 8;

/// The most avatar decorations one account may carry.
pub(crate) const AVATAR_DECORATIONS_MAX_COUNT: usize = 16;
/// Characters a decoration's id may hold after trimming.
const AVATAR_DECORATION_ID_MAX_CHARS: usize = 128;

/// Bounded in-memory cache of role icon URL -> encoded blurhash (or `None` on permanent failure).
const ICON_BLURHASH_CACHE_CAP: usize = 1024;
/// Maximum uncached role icons fetched during one `populate_icon_blurhashes` call.
const ICON_FETCH_MAX_PER_CALL: usize = 8;
/// Maximum timeout per icon fetch.
const ICON_FETCH_TIMEOUT: Duration = Duration::from_millis(1500);
/// Maximum icon body size accepted for blurhash encoding (256 KB).
const ICON_MAX_BYTES: usize = 256 * 1024;

static ICON_BLURHASH_CACHE: LazyLock<Mutex<HashMap<String, Option<String>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// One sanitised account role, stored in `account.roles` and rendered in an `AccountDto`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AccountRole {
    pub name: String,
    pub color: Option<String>,
    pub icon_url: Option<String>,
    pub icon_blurhash: Option<String>,
    pub description: String,
    pub badge: bool,
}

/// One sanitised avatar decoration, stored in `account.avatar_decorations`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct AvatarDecoration {
    pub id: Option<String>,
    pub url: String,
    pub angle: f64,
    pub flip_h: bool,
    pub offset_x: f64,
    pub offset_y: f64,
    pub show_below: bool,
}

/// Roles a Misskey `users/show` answer carries; `None` keeps stored roles, `[]` clears.
pub(crate) fn from_misskey_show(answer: &Value) -> Option<Vec<AccountRole>> {
    answer.as_object().and_then(from_role_lists)
}

/// The roles an `ActivityPub` actor extension carries, when one has `roles`/`badgeRoles`.
pub(crate) fn from_actor_extra(extra: &Map<String, Value>) -> Option<Vec<AccountRole>> {
    from_role_lists(extra)
}

/// Avatar decorations a Misskey `users/show` answer carries; `None` keeps stored ones.
pub(crate) fn from_misskey_show_decorations(answer: &Value) -> Option<Vec<AvatarDecoration>> {
    answer.as_object().and_then(from_actor_extra_decorations)
}

/// Avatar decorations an `ActivityPub` actor extension carries under `avatarDecorations`.
pub(crate) fn from_actor_extra_decorations(
    extra: &Map<String, Value>,
) -> Option<Vec<AvatarDecoration>> {
    let items = extra.get("avatarDecorations")?.as_array()?;
    Some(
        items
            .iter()
            .filter_map(sanitize_decoration)
            .take(AVATAR_DECORATIONS_MAX_COUNT)
            .collect(),
    )
}

fn sanitize_decoration(item: &Value) -> Option<AvatarDecoration> {
    let object = item.as_object()?;
    let url = object
        .get("url")
        .and_then(Value::as_str)
        .and_then(crate::emoji::sanitize_url)?;
    let id = object
        .get("id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .map(|id| id.chars().take(AVATAR_DECORATION_ID_MAX_CHARS).collect());
    let angle = finite_or_zero(object.get("angle").and_then(Value::as_f64));
    let offset_x = finite_or_zero(
        object
            .get("offsetX")
            .or_else(|| object.get("offset_x"))
            .and_then(Value::as_f64),
    )
    .clamp(-1.0, 1.0);
    let offset_y = finite_or_zero(
        object
            .get("offsetY")
            .or_else(|| object.get("offset_y"))
            .and_then(Value::as_f64),
    )
    .clamp(-1.0, 1.0);
    let flip_h = object
        .get("flipH")
        .or_else(|| object.get("flip_h"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let show_below = object
        .get("showBelow")
        .or_else(|| object.get("show_below"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    Some(AvatarDecoration {
        id,
        url,
        angle,
        flip_h,
        offset_x,
        offset_y,
        show_below,
    })
}

fn finite_or_zero(value: Option<f64>) -> f64 {
    match value {
        Some(v) if v.is_finite() => v,
        _ => 0.0,
    }
}

/// The JSONB shape stored in `account.avatar_decorations`.
pub(crate) fn stored_decorations(decorations: &[AvatarDecoration]) -> Value {
    Value::Array(
        decorations
            .iter()
            .take(AVATAR_DECORATIONS_MAX_COUNT)
            .map(|deco| {
                json!({
                    "id": deco.id,
                    "url": deco.url,
                    "angle": finite_or_zero(Some(deco.angle)),
                    "flip_h": deco.flip_h,
                    "offset_x": finite_or_zero(Some(deco.offset_x)).clamp(-1.0, 1.0),
                    "offset_y": finite_or_zero(Some(deco.offset_y)).clamp(-1.0, 1.0),
                    "show_below": deco.show_below,
                })
            })
            .collect(),
    )
}

/// The stored avatar decorations rendered in the account DTO shape.
/// Un-federated external URLs are dropped so clients never contact remote origin servers.
pub(crate) fn dto_decorations(stored: &Value, instance: &InstanceConfig) -> Vec<Value> {
    stored.as_array().map_or_else(Vec::new, |items| {
        items
            .iter()
            .filter_map(sanitize_decoration)
            .filter(|deco| crate::federated_media::is_local_url(&deco.url, instance))
            .take(AVATAR_DECORATIONS_MAX_COUNT)
            .map(|deco| {
                json!({
                    "id": deco.id,
                    "url": deco.url,
                    "angle": deco.angle,
                    "flip_h": deco.flip_h,
                    "offset_x": deco.offset_x,
                    "offset_y": deco.offset_y,
                    "show_below": deco.show_below,
                })
            })
            .collect()
    })
}

fn from_role_lists(map: &Map<String, Value>) -> Option<Vec<AccountRole>> {
    let roles = map.get("roles").and_then(Value::as_array);
    let badges = map.get("badgeRoles").and_then(Value::as_array);
    if roles.is_none() && badges.is_none() {
        return None;
    }
    Some(merge(
        roles.map_or(&[][..], Vec::as_slice),
        badges.map_or(&[][..], Vec::as_slice),
    ))
}

struct Candidate {
    raw_id: Option<String>,
    order: Option<i64>,
    source: usize,
    role: AccountRole,
}

fn merge(roles: &[Value], badges: &[Value]) -> Vec<AccountRole> {
    let mut badge_ids = HashSet::new();
    let mut badge_names = HashSet::new();
    for item in badges.iter().take(ACCOUNT_ROLES_SCAN_MAX) {
        if let Some(id) = raw_id(item) {
            badge_ids.insert(id);
        }
        if let Some(role) = sanitize_role(item) {
            badge_names.insert(role.name);
        }
    }

    let mut candidates = Vec::new();
    let mut source = 0usize;
    for (items, from_badges) in [(roles, false), (badges, true)] {
        for item in items.iter().take(ACCOUNT_ROLES_SCAN_MAX) {
            let Some(mut role) = sanitize_role(item) else {
                continue;
            };
            let raw_id = raw_id(item);
            role.badge = from_badges
                || raw_id.as_ref().is_some_and(|id| badge_ids.contains(id))
                || badge_names.contains(&role.name);
            candidates.push(Candidate {
                raw_id,
                order: display_order(item),
                source,
                role,
            });
            source += 1;
        }
    }
    dedupe_and_sort(candidates)
}

fn dedupe_and_sort(candidates: Vec<Candidate>) -> Vec<AccountRole> {
    let mut out: Vec<Candidate> = Vec::new();
    let mut by_id: HashMap<String, usize> = HashMap::new();
    let mut by_name: HashMap<String, usize> = HashMap::new();
    for candidate in candidates {
        let id_index = candidate
            .raw_id
            .as_ref()
            .and_then(|id| by_id.get(id).copied());
        let name_index = by_name.get(&candidate.role.name).copied();
        if let Some(index) = id_index.or(name_index) {
            let existing = &mut out[index];
            existing.role.badge |= candidate.role.badge;
            if existing.order.is_none() {
                existing.order = candidate.order;
            }
            if existing.role.color.is_none() {
                existing.role.color = candidate.role.color;
            }
            if existing.role.icon_url.is_none() {
                existing.role.icon_url = candidate.role.icon_url;
            }
            if existing.role.icon_blurhash.is_none() {
                existing.role.icon_blurhash = candidate.role.icon_blurhash;
            }
            if existing.role.description.is_empty() {
                existing.role.description = candidate.role.description;
            }
            if let Some(id) = &candidate.raw_id {
                by_id.entry(id.clone()).or_insert(index);
            }
            by_name.entry(candidate.role.name.clone()).or_insert(index);
        } else {
            let index = out.len();
            if let Some(id) = &candidate.raw_id {
                by_id.insert(id.clone(), index);
            }
            by_name.insert(candidate.role.name.clone(), index);
            out.push(candidate);
        }
    }
    out.sort_by_key(|candidate| {
        (
            candidate.order.is_none(),
            std::cmp::Reverse(candidate.order.unwrap_or(i64::MIN)),
            candidate.source,
        )
    });
    out.truncate(ACCOUNT_ROLES_MAX_COUNT);
    out.into_iter().map(|candidate| candidate.role).collect()
}

fn sanitize_role(item: &Value) -> Option<AccountRole> {
    let object = item.as_object()?;
    let name = bounded_text(object.get("name")?.as_str()?, ACCOUNT_ROLE_NAME_MAX_CHARS);
    if name.is_empty() {
        return None;
    }
    let color = sanitize_color(object.get("color"));
    let icon_url = object
        .get("iconUrl")
        .and_then(Value::as_str)
        .and_then(crate::emoji::sanitize_url);
    let icon_blurhash = non_empty_trimmed(
        object
            .get("iconBlurhash")
            .or_else(|| object.get("icon_blurhash"))
            .and_then(Value::as_str),
    );
    let description = object
        .get("description")
        .and_then(Value::as_str)
        .map_or_else(String::new, |raw| {
            bounded_text(raw, ACCOUNT_ROLE_DESCRIPTION_MAX_CHARS)
        });
    Some(AccountRole {
        name,
        color,
        icon_url,
        icon_blurhash,
        description,
        badge: false,
    })
}

fn non_empty_trimmed(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
}

fn cached_icon_blurhash(icon_url: &str) -> Option<String> {
    let guard = ICON_BLURHASH_CACHE.lock().ok()?;
    guard.get(icon_url).cloned().flatten()
}

enum IconBlurhashFetch {
    Hit(String),
    Miss,
    Transient,
}

fn cache_lookup_icon_blurhash(icon_url: &str) -> IconBlurhashFetch {
    let Ok(guard) = ICON_BLURHASH_CACHE.lock() else {
        return IconBlurhashFetch::Transient;
    };
    match guard.get(icon_url) {
        Some(Some(hash)) => IconBlurhashFetch::Hit(hash.clone()),
        Some(None) => IconBlurhashFetch::Miss,
        None => IconBlurhashFetch::Transient,
    }
}

fn store_icon_blurhash(icon_url: &str, blurhash: Option<String>) {
    if let Ok(mut guard) = ICON_BLURHASH_CACHE.lock() {
        if guard.len() >= ICON_BLURHASH_CACHE_CAP && !guard.contains_key(icon_url) {
            if let Some(evict) = guard.keys().next().cloned() {
                guard.remove(&evict);
            }
        }
        guard.insert(icon_url.to_owned(), blurhash);
    }
}

/// Applies already-cached icon blurhashes synchronously (for background/bulk ingest paths).
pub(crate) fn apply_cached_icon_blurhashes(roles: &mut [AccountRole]) {
    for role in roles {
        if role.icon_blurhash.is_none() {
            if let Some(url) = role.icon_url.as_deref() {
                role.icon_blurhash = cached_icon_blurhash(url);
            }
        }
    }
}

/// Whether any stored role carries an `icon_url` without an `icon_blurhash`.
pub(crate) fn roles_need_upgrade(stored: &Value) -> bool {
    let Some(items) = stored.as_array() else {
        return false;
    };
    items.iter().any(|item| {
        let has_icon = item
            .get("icon_url")
            .and_then(Value::as_str)
            .and_then(crate::emoji::sanitize_url)
            .is_some();
        let has_hash =
            non_empty_trimmed(item.get("icon_blurhash").and_then(Value::as_str)).is_some();
        has_icon && !has_hash
    })
}

/// Populates `icon_blurhash` for each role in `roles` using the in-memory cache and up to
/// [`ICON_FETCH_MAX_PER_CALL`] bounded icon fetches inside `budget`.
pub(crate) async fn populate_icon_blurhashes(
    state: &AppState,
    roles: &mut [AccountRole],
    budget: &Budget,
) {
    let mut unique_urls = Vec::new();
    let mut seen = HashSet::new();
    for role in roles.iter() {
        if role.icon_blurhash.is_some() {
            continue;
        }
        if let Some(url) = role.icon_url.as_deref() {
            if seen.insert(url.to_owned()) {
                unique_urls.push(url.to_owned());
            }
        }
    }
    if unique_urls.is_empty() {
        return;
    }

    let mut resolved: HashMap<String, Option<String>> = HashMap::new();
    let mut fetched = 0usize;
    for icon_url in unique_urls {
        match cache_lookup_icon_blurhash(&icon_url) {
            IconBlurhashFetch::Hit(hash) => {
                resolved.insert(icon_url, Some(hash));
                continue;
            }
            IconBlurhashFetch::Miss => {
                resolved.insert(icon_url, None);
                continue;
            }
            IconBlurhashFetch::Transient => {}
        }
        if fetched >= ICON_FETCH_MAX_PER_CALL {
            continue;
        }
        let Some(left) = budget.left() else {
            break;
        };
        fetched += 1;
        let timeout = left.min(ICON_FETCH_TIMEOUT);
        match fetch_icon_blurhash(state, &icon_url, timeout).await {
            IconBlurhashFetch::Hit(hash) => {
                store_icon_blurhash(&icon_url, Some(hash.clone()));
                resolved.insert(icon_url, Some(hash));
            }
            IconBlurhashFetch::Miss => {
                store_icon_blurhash(&icon_url, None);
                resolved.insert(icon_url, None);
            }
            IconBlurhashFetch::Transient => {}
        }
    }

    for role in roles {
        if role.icon_blurhash.is_none() {
            if let Some(url) = role.icon_url.as_deref() {
                if let Some(Some(hash)) = resolved.get(url) {
                    role.icon_blurhash = Some(hash.clone());
                }
            }
        }
    }
}

async fn fetch_icon_blurhash(
    state: &AppState,
    icon_url: &str,
    timeout: Duration,
) -> IconBlurhashFetch {
    let Ok(url) = url::Url::parse(icon_url) else {
        return IconBlurhashFetch::Miss;
    };
    let Some(host) = url.host_str().map(str::to_ascii_lowercase) else {
        return IconBlurhashFetch::Miss;
    };
    let Some(_permit) = state.remote_budget().acquire(&host).await else {
        return IconBlurhashFetch::Transient;
    };
    let client = match tokio::time::timeout(timeout, crate::remote::client_for(&url)).await {
        Ok(Ok(client)) => client,
        Ok(Err(_)) => return IconBlurhashFetch::Miss,
        Err(_) => return IconBlurhashFetch::Transient,
    };
    let Ok(Ok(mut response)) = tokio::time::timeout(timeout, client.get(url.as_str()).send()).await
    else {
        return IconBlurhashFetch::Transient;
    };
    if !response.status().is_success() {
        return IconBlurhashFetch::Miss;
    }
    if response
        .content_length()
        .is_some_and(|len| len > ICON_MAX_BYTES as u64)
    {
        return IconBlurhashFetch::Miss;
    }
    let mut bytes = Vec::new();
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let Some(left) = deadline.checked_duration_since(tokio::time::Instant::now()) else {
            return IconBlurhashFetch::Transient;
        };
        let chunk = match tokio::time::timeout(left, response.chunk()).await {
            Ok(Ok(Some(chunk))) => chunk,
            Ok(Ok(None)) => break,
            Ok(Err(_)) | Err(_) => return IconBlurhashFetch::Transient,
        };
        if bytes.len().saturating_add(chunk.len()) > ICON_MAX_BYTES {
            return IconBlurhashFetch::Miss;
        }
        bytes.extend_from_slice(&chunk);
    }
    let Ok(hash) = tokio::task::spawn_blocking(move || {
        nodus_server_media::blurhash(&bytes)
            .ok()
            .map(|preview| preview.blurhash)
    })
    .await
    else {
        return IconBlurhashFetch::Transient;
    };
    hash.map_or(IconBlurhashFetch::Miss, IconBlurhashFetch::Hit)
}

/// Plain text for a role field: markup stripped, entities unescaped, control characters
/// removed and surrounding whitespace trimmed. It is stored and emitted unescaped.
pub(crate) fn plain_text(raw: &str) -> String {
    crate::html::plain_text(raw)
        .chars()
        .filter(|ch| !ch.is_control())
        .collect::<String>()
        .trim()
        .to_owned()
}

/// Plain text capped at `max_chars` and trimmed after the cut.
fn bounded_text(raw: &str, max_chars: usize) -> String {
    let text = plain_text(raw);
    let bounded: String = text.chars().take(max_chars).collect();
    bounded.trim().to_owned()
}

fn raw_id(item: &Value) -> Option<String> {
    item.get("id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .map(str::to_owned)
}

fn display_order(item: &Value) -> Option<i64> {
    item.get("displayOrder").and_then(Value::as_i64)
}

/// A CSS hex colour (`#rgb`, `#rgba`, `#rrggbb` or `#rrggbbaa`), else `None`.
fn sanitize_color(value: Option<&Value>) -> Option<String> {
    let raw = value?.as_str()?.trim();
    let digits = raw.strip_prefix('#')?;
    if !matches!(digits.len(), 3 | 4 | 6 | 8)
        || !digits.bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        return None;
    }
    Some(raw.to_owned())
}

/// The JSONB shape stored in `account.roles`.
pub(crate) fn stored(roles: &[AccountRole]) -> Value {
    Value::Array(
        roles
            .iter()
            .map(|role| {
                json!({
                    "name": role.name,
                    "color": role.color,
                    "icon_url": role.icon_url,
                    "icon_blurhash": role.icon_blurhash,
                    "description": role.description,
                    "badge": role.badge,
                })
            })
            .collect(),
    )
}

/// The stored roles rendered in the account DTO shape.
pub(crate) fn dto_list(stored: &Value, instance: &InstanceConfig) -> Vec<Value> {
    stored.as_array().map_or_else(Vec::new, |items| {
        items
            .iter()
            .filter_map(|item| dto_entry(item, instance))
            .collect()
    })
}

fn dto_entry(item: &Value, instance: &InstanceConfig) -> Option<Value> {
    let name = item.get("name")?.as_str()?;
    if name.is_empty() {
        return None;
    }
    let raw_icon_url = item
        .get("icon_url")
        .and_then(Value::as_str)
        .and_then(crate::emoji::sanitize_url);
    let icon_blurhash = non_empty_trimmed(item.get("icon_blurhash").and_then(Value::as_str))
        .or_else(|| raw_icon_url.as_deref().and_then(cached_icon_blurhash));
    let icon_url = crate::federated_media::local_url_opt(raw_icon_url.as_deref(), instance);
    Some(json!({
        "name": name,
        "color": sanitize_color(item.get("color")),
        "icon_url": icon_url,
        "icon_blurhash": icon_blurhash,
        "description": item
            .get("description")
            .and_then(Value::as_str)
            .unwrap_or_default(),
        "badge": item.get("badge").and_then(Value::as_bool).unwrap_or(false),
    }))
}

#[cfg(test)]
mod tests;
