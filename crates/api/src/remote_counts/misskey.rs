//! Misskey's `notes/show` call, for the counts an `ActivityPub` note does not carry.
//!
//! A Misskey note's canonical URI has the shape `https://{host}/notes/{id}`, and its
//! instance answers `POST /api/notes/show` with `repliesCount`, `renoteCount` and a
//! reaction total. Those are the numbers a reader sees on Misskey itself, so a note
//! recognised by that URL shape is asked for through the instance's own JSON API first;
//! a host that does not answer that API falls back to the `ActivityPub` document.

use std::collections::BTreeMap;
use std::time::Duration as StdDuration;

use serde_json::Value;

use nodus_server_sdk::misskey::Reaction;
use nodus_server_store::remote_counts::RemoteStatusCounts;
use nodus_server_store::statuses::{self, StatusRow};

use crate::backfill::Budget;
use crate::remote::{self, Signer};
use crate::state::AppState;

/// The path Misskey answers a single-note lookup on.
const SHOW_NOTE_PATH: &str = "/api/notes/show";
/// The most reaction entries one answer may contribute; a peer cannot turn one note
/// into an unbounded JSON map in our row.
const MAX_REACTION_ENTRIES: usize = 128;
/// The highest count one reaction may contribute, capped before storage.
const MAX_REACTION_COUNT: i64 = 1_000_000_000;

/// The three parts of a Misskey note URI this module needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NoteTarget {
    pub origin: String,
    pub host: String,
    pub note_id: String,
}

/// A Misskey note URI, when the stored URI has the `/notes/{id}` shape.
pub(crate) fn note_target(uri: &str) -> Option<NoteTarget> {
    let parsed = url::Url::parse(uri).ok()?;
    let host = parsed.host_str()?.to_ascii_lowercase();
    let segments: Vec<&str> = parsed
        .path_segments()?
        .filter(|segment| !segment.is_empty())
        .collect();
    if segments.len() != 2 || segments[0] != "notes" || segments[1].is_empty() {
        return None;
    }
    Some(NoteTarget {
        origin: parsed.origin().ascii_serialization(),
        host,
        note_id: segments[1].to_owned(),
    })
}

/// Asks the target's instance for one note's counters.
///
/// Every failure is `None`: the caller falls back to the note's `ActivityPub` document,
/// which is still a source of some counts. An answer without any counter is treated the
/// same way, so an error-shaped JSON body does not mask the document.
pub(super) async fn show_note(
    state: &AppState,
    row: &StatusRow,
    target: &NoteTarget,
    signer: Option<&Signer>,
    budget: &Budget,
) -> Option<RemoteStatusCounts> {
    let url = url::Url::parse(&format!("{}{}", target.origin, SHOW_NOTE_PATH)).ok()?;
    let Some(permit) = state.remote_budget().acquire(&target.host).await else {
        budget.refuse();
        return None;
    };
    let client = remote::client_for(&url).await.ok()?;
    let body = serde_json::json!({ "noteId": target.note_id }).to_string();
    let mut request = client
        .post(url.as_str())
        .header(reqwest::header::ACCEPT, "application/json")
        .header(reqwest::header::CONTENT_TYPE, "application/json");
    if let Some(signer) = signer {
        if let Some(headers) = remote::sign_request(
            signer,
            "POST",
            SHOW_NOTE_PATH,
            &target.host,
            body.as_bytes(),
        ) {
            for (name, value) in headers.pairs() {
                request = request.header(name, value);
            }
        }
    }
    let response = tokio::time::timeout(budget.left()?, request.body(body).send())
        .await
        .ok()?
        .ok()?;
    if !response.status().is_success() {
        return None;
    }
    let answer: Value = tokio::time::timeout(budget.left()?, response.json())
        .await
        .ok()?
        .ok()?;
    drop(permit);
    if !answer.is_object() {
        return None;
    }
    if row.content.contains(':') || row.spoiler_text.contains(':') {
        repair_note_emojis(state, row, target, &answer, signer, budget).await;
    }
    let mut counts = shown_note(&answer);
    if let Some(emojis) = counts.reaction_emojis.take() {
        counts.reaction_emojis = Some(normalize_reaction_emojis(emojis, Some(&target.host)));
    }
    if let Some(reactions) = counts.reactions.take() {
        let translated: BTreeMap<String, i64> = reactions
            .into_iter()
            .map(|(key, count)| (translate_reaction_key(&key, Some(&target.host)), count))
            .collect();
        fill_missing_local_reaction_emojis(state, target, &translated, &mut counts, signer, budget)
            .await;
        counts.reactions = Some(translated);
    }
    (!counts.is_empty()).then_some(counts)
}

/// Adds any missing local custom emoji the `notes/show` note carries to the stored status.
///
/// The Misskey API note does not include local emoji in an `emojis` map, but its text still
/// names the shortcodes. Resolution runs inside a small share of the read budget and only
/// merges missing rows, so existing emoji are never duplicated or overwritten.
async fn repair_note_emojis(
    state: &AppState,
    row: &StatusRow,
    target: &NoteTarget,
    answer: &Value,
    signer: Option<&Signer>,
    budget: &Budget,
) {
    let content = answer
        .get("content")
        .or_else(|| answer.get("text"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    let summary = answer
        .get("cw")
        .or_else(|| answer.get("summary"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    let emojis = answer
        .get("emojis")
        .filter(|value| value.is_object())
        .cloned()
        .unwrap_or_else(|| Value::Object(serde_json::Map::new()));
    let mut document = serde_json::json!({
        "content": content,
        "summary": summary,
        "emojis": emojis,
    });
    let existing = statuses::emojis_of(state.store().pool(), &row.id)
        .await
        .unwrap_or_default();
    if !existing.is_empty() {
        if let Some(map) = document.as_object_mut() {
            let emojis = map
                .entry("emojis".to_owned())
                .or_insert_with(|| Value::Object(serde_json::Map::new()));
            if let Some(emojis) = emojis.as_object_mut() {
                for emoji in &existing {
                    emojis
                        .entry(emoji.shortcode.clone())
                        .or_insert_with(|| Value::String(emoji.url.clone()));
                }
            }
        }
    }
    let emoji_budget = budget.optional(
        StdDuration::from_millis(2_800),
        StdDuration::from_millis(200),
    );
    if emoji_budget.left().is_none() {
        return;
    }
    crate::backfill::fill_missing_local_emojis(
        state,
        &target.origin,
        &target.host,
        row.uri.as_deref(),
        &mut document,
        signer,
        &emoji_budget,
    )
    .await;
    let emojis = crate::activitypub::status_emojis_from_document(&document);
    crate::backfill::merge_status_emojis(state, &row.id, &row.account_id, &emojis).await;
}

/// Maximum uncached local reaction emoji lookups per `notes/show` call.
const MAX_LOCAL_REACTION_EMOJI_LOOKUPS: usize = 24;

/// Resolves missing local reaction emojis (`:name@origin_host:`) via the cached Misskey
/// `/api/emoji` lookup so chips render real emoji images instead of guessing `.webp` URLs.
async fn fill_missing_local_reaction_emojis(
    state: &AppState,
    target: &NoteTarget,
    reactions: &BTreeMap<String, i64>,
    counts: &mut RemoteStatusCounts,
    signer: Option<&Signer>,
    budget: &Budget,
) {
    let mut missing = Vec::new();
    for key in reactions.keys() {
        let Some(inner) = key
            .strip_prefix(':')
            .and_then(|rest| rest.strip_suffix(':'))
        else {
            continue;
        };
        let Some((name, host)) = inner.split_once('@') else {
            continue;
        };
        if name.is_empty() || !host.eq_ignore_ascii_case(&target.host) {
            continue;
        }
        let already_known = counts
            .reaction_emojis
            .as_ref()
            .is_some_and(|map| map.contains_key(inner) || map.contains_key(name));
        if !already_known {
            missing.push((inner.to_owned(), name.to_owned()));
        }
    }
    if missing.is_empty() {
        return;
    }
    for (looked_up, (full_key, name)) in missing.into_iter().enumerate() {
        if looked_up >= MAX_LOCAL_REACTION_EMOJI_LOOKUPS || budget.left().is_none() {
            break;
        }
        if let Some(url) = crate::backfill::resolve_local_emoji_url(
            state,
            &target.origin,
            &target.host,
            &name,
            signer,
            budget,
        )
        .await
        {
            counts
                .reaction_emojis
                .get_or_insert_with(BTreeMap::new)
                .entry(full_key)
                .or_insert(url);
        }
    }
}

/// One `notes/show` answer's counters.
///
/// `reactionCount` is the total reactions the instance reports; older or partial answers
/// carry only the `reactions` map, whose values are summed instead. A member the answer
/// does not carry stays `None`, so the caller keeps what it already had rather than `0`.
pub(super) fn shown_note(answer: &Value) -> RemoteStatusCounts {
    let reactions = parse_reactions(answer.get("reactions"));
    RemoteStatusCounts {
        favourites_count: reaction_total(answer),
        reblogs_count: count(answer, "renoteCount"),
        replies_count: count(answer, "repliesCount"),
        reactions,
        reaction_emojis: parse_reaction_emojis(answer.get("reactionEmojis")),
    }
}

/// Parses Misskey's `reactionEmojis`: custom emoji token (`name@host`) to picture URL.
///
/// The keys are the reaction key without its surrounding colons. Anything that is not a
/// plain token or a plain `http(s)` URL is dropped rather than stored.
fn parse_reaction_emojis(value: Option<&Value>) -> Option<BTreeMap<String, String>> {
    let map = value?.as_object()?;
    let entries: BTreeMap<String, String> = map
        .iter()
        .filter_map(|(name, url)| {
            let name = name.trim();
            let url = url.as_str()?.trim();
            let safe_name = !name.is_empty()
                && name.len() <= 128
                && name
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '+' | '.' | '@'));
            let safe_url = (url.starts_with("https://") || url.starts_with("http://"))
                && url.len() <= 1024
                && !url.chars().any(|c| c.is_control() || c.is_whitespace());
            (safe_name && safe_url).then(|| (name.to_owned(), url.to_owned()))
        })
        .collect();
    Some(entries)
}

/// Rewrites a `reactionEmojis` map's legacy `name@.` keys (and bare local names) to the
/// note origin's canonical `name@host` token, keeping explicit remote hosts untouched.
///
/// Mirrors [`translate_reaction_key`] so a reaction key translated to `:name@host:` finds
/// the same token in the emoji map and no redundant `/api/emoji` lookup is made.
pub(super) fn normalize_reaction_emojis(
    emojis: BTreeMap<String, String>,
    origin_host: Option<&str>,
) -> BTreeMap<String, String> {
    let Some(host) = origin_host.map(str::trim).filter(|host| !host.is_empty()) else {
        return emojis;
    };
    let mut normalized = BTreeMap::new();
    for (key, url) in emojis {
        let token = match key.split_once('@') {
            Some((name, ".")) if !name.is_empty() => format!("{name}@{host}"),
            Some(_) => key,
            None => {
                if key.is_empty() || key.contains(':') {
                    key
                } else {
                    format!("{key}@{host}")
                }
            }
        };
        normalized.entry(token).or_insert(url);
    }
    normalized
}

fn reaction_total(answer: &Value) -> Option<i64> {
    count(answer, "reactionCount").or_else(|| {
        parse_reactions(answer.get("reactions"))
            .as_ref()
            .and_then(reactions_sum)
    })
}

/// Parses a Misskey `reactions` object: safe emoji or shortcode keys and positive counts.
///
/// Invalid keys and non-positive/non-integer values are dropped rather than rejecting the
/// whole answer. Keys follow [`Reaction::parse`], plus Misskey's local custom emoji form
/// `:name@.:`, whose bare `.` host the SDK parser rejects.
fn parse_reactions(value: Option<&Value>) -> Option<BTreeMap<String, i64>> {
    let map = value?.as_object()?;
    let mut entries: Vec<(String, i64)> = map
        .iter()
        .filter_map(|(reaction, count)| {
            let count = count.as_i64()?;
            if count <= 0 {
                return None;
            }
            let count = count.min(MAX_REACTION_COUNT);
            reaction_key_safe(reaction).then(|| (reaction.clone(), count))
        })
        .collect();
    if map.is_empty() {
        return Some(BTreeMap::new());
    }
    if entries.is_empty() {
        return None;
    }
    entries.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    entries.truncate(MAX_REACTION_ENTRIES);
    Some(entries.into_iter().collect())
}

/// The sum of parsed reactions counts, or `None` when the map carried none.
fn reactions_sum(reactions: &BTreeMap<String, i64>) -> Option<i64> {
    (!reactions.is_empty()).then(|| reactions.values().copied().fold(0_i64, i64::saturating_add))
}

fn reaction_key_safe(reaction: &str) -> bool {
    if Reaction::parse(reaction).is_ok() {
        return true;
    }
    let Some(shortcode) = reaction
        .strip_prefix(':')
        .and_then(|rest| rest.strip_suffix(':'))
    else {
        return false;
    };
    let Some(name) = shortcode.strip_suffix("@.") else {
        return false;
    };
    !name.is_empty()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'+'))
}

fn count(answer: &Value, key: &str) -> Option<i64> {
    non_negative(answer.get(key)?)
}

fn non_negative(value: &Value) -> Option<i64> {
    value.as_i64().filter(|count| *count >= 0)
}

/// Rewrites Misskey's local custom-emoji key `:name@.:` into this instance's representation
/// `:name@host:`, where the host is the note's own instance. Unicode and explicit-host keys
/// stay as they are.
pub(crate) fn translate_reaction_key(reaction: &str, origin_host: Option<&str>) -> String {
    let Some(host) = origin_host.map(str::trim).filter(|host| !host.is_empty()) else {
        return reaction.to_owned();
    };
    let Some(inner) = reaction
        .strip_prefix(':')
        .and_then(|rest| rest.strip_suffix(':'))
    else {
        return reaction.to_owned();
    };
    match inner.split_once('@') {
        Some((name, ".")) if !name.is_empty() => format!(":{name}@{host}:"),
        _ => reaction.to_owned(),
    }
}
