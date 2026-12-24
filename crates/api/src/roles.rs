//! Account roles and tags a Misskey profile publishes.
//!
//! Misskey's `users/show` answer carries `roles` and the `badgeRoles` subset shown as tags
//! beside the name. Names and descriptions are stored and emitted as plain text, not
//! escaped HTML: a renderer must escape them when inserting into HTML. Colours must be
//! CSS hex colours and icons `http`/`https` URLs without credentials. Entries merge by id
//! (or name), mark badge membership, sort by `displayOrder` and are capped.

use std::collections::{HashMap, HashSet};

use serde_json::{json, Map, Value};

/// The most roles one account may carry.
pub(crate) const ACCOUNT_ROLES_MAX_COUNT: usize = 64;

/// Characters a role's name may hold after trimming.
pub(crate) const ACCOUNT_ROLE_NAME_MAX_CHARS: usize = 64;

/// Characters a role's description may hold after trimming.
pub(crate) const ACCOUNT_ROLE_DESCRIPTION_MAX_CHARS: usize = 500;
/// The most entries read from each source list; bounds work while letting a low
/// `displayOrder` role late in a list sort into the kept prefix.
const ACCOUNT_ROLES_SCAN_MAX: usize = ACCOUNT_ROLES_MAX_COUNT * 8;

/// One sanitised account role, stored in `account.roles` and rendered in an `AccountDto`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AccountRole {
    pub name: String,
    pub color: Option<String>,
    pub icon_url: Option<String>,
    pub description: String,
    pub badge: bool,
}

/// Roles a Misskey `users/show` answer carries; `None` keeps stored roles, `[]` clears.
pub(crate) fn from_misskey_show(answer: &Value) -> Option<Vec<AccountRole>> {
    answer.as_object().and_then(from_role_lists)
}

/// The roles an `ActivityPub` actor extension carries, when one has `roles`/`badgeRoles`.
pub(crate) fn from_actor_extra(extra: &Map<String, Value>) -> Option<Vec<AccountRole>> {
    from_role_lists(extra)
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
            candidate.order.unwrap_or(i64::MAX),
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
        description,
        badge: false,
    })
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
                    "description": role.description,
                    "badge": role.badge,
                })
            })
            .collect(),
    )
}

/// The stored roles rendered in the account DTO shape.
pub(crate) fn dto_list(stored: &Value) -> Vec<Value> {
    stored.as_array().map_or_else(Vec::new, |items| {
        items.iter().filter_map(dto_entry).collect()
    })
}

fn dto_entry(item: &Value) -> Option<Value> {
    let name = item.get("name")?.as_str()?;
    if name.is_empty() {
        return None;
    }
    Some(json!({
        "name": name,
        "color": sanitize_color(item.get("color")),
        "icon_url": item
            .get("icon_url")
            .and_then(Value::as_str)
            .and_then(crate::emoji::sanitize_url),
        "description": item
            .get("description")
            .and_then(Value::as_str)
            .unwrap_or_default(),
        "badge": item.get("badge").and_then(Value::as_bool).unwrap_or(false),
    }))
}

#[cfg(test)]
mod tests;
