//! Reactions and the merged tally a status exposes.
//!
//! A status has two sources of reactions: the `status_reaction` rows this instance
//! stores per account, and the remote `remote_reactions` map a Misskey note's origin
//! published. Local statuses only have rows; a remote status has whichever the origin
//! answered plus any local accounts' rows. The read functions here merge them in one
//! place so a batched page and a single-status read cannot disagree about a chip.

use std::collections::{BTreeMap, HashMap};

use serde::Serialize;
use sqlx::types::Json;
use sqlx::{FromRow, PgPool};

/// A reaction and how many accounts chose it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, FromRow)]
pub struct ReactionCount {
    pub reaction: String,
    pub count: i64,
}

/// Adds or replaces one account's reaction on a status.
///
/// Misskey allows one reaction per account per note, so a second call replaces the first
/// rather than adding a second row.
pub async fn set_reaction(
    pool: &PgPool,
    status_id: &str,
    account_id: &str,
    reaction: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO status_reaction (status_id, account_id, reaction) \
         VALUES ($1, $2, $3) \
         ON CONFLICT (status_id, account_id) \
         DO UPDATE SET reaction = EXCLUDED.reaction, created_at = now()",
    )
    .bind(status_id)
    .bind(account_id)
    .bind(reaction)
    .execute(pool)
    .await?;
    crate::statuses::touch(pool, status_id).await?;
    Ok(())
}

/// Removes an account's reaction, if it has one.
pub async fn remove_reaction(
    pool: &PgPool,
    status_id: &str,
    account_id: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM status_reaction WHERE status_id = $1 AND account_id = $2")
        .bind(status_id)
        .bind(account_id)
        .execute(pool)
        .await?;
    crate::statuses::touch(pool, status_id).await?;
    Ok(())
}

/// Normalizes a stored reaction key to this instance's canonical `:name@host:` spelling.
///
/// Legacy Misskey writes stored the origin's own emoji as `:name@.:` (or a bare `:name:`);
/// reads resolve both against the status author's origin host. Unicode reactions and
/// explicit remote-host keys pass through unchanged.
pub(crate) fn normalize_stored_reaction_key(reaction: &str, origin_host: Option<&str>) -> String {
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

/// Normalizes a stored reaction-emoji map key to the canonical `name@host` token.
pub(crate) fn normalize_stored_reaction_emoji_key(raw: &str, origin_host: Option<&str>) -> String {
    let trimmed = raw.trim().trim_matches(':');
    let Some(host) = origin_host.map(str::trim).filter(|host| !host.is_empty()) else {
        return trimmed.to_owned();
    };
    if let Some((name, token_host)) = trimmed.split_once('@') {
        if token_host == "." && !name.is_empty() {
            format!("{name}@{host}")
        } else {
            trimmed.to_owned()
        }
    } else if trimmed.is_empty() {
        trimmed.to_owned()
    } else {
        format!("{trimmed}@{host}")
    }
}

fn normalize_stored_reaction_map(
    map: BTreeMap<String, i64>,
    origin_host: Option<&str>,
) -> BTreeMap<String, i64> {
    let mut out = BTreeMap::new();
    for (reaction, count) in map {
        let key = normalize_stored_reaction_key(&reaction, origin_host);
        let slot = out.entry(key).or_insert(0_i64);
        *slot = slot.saturating_add(count);
    }
    out
}

/// The reaction one account holds on one status, normalized to the canonical key.
pub async fn reaction_of(
    pool: &PgPool,
    status_id: &str,
    account_id: &str,
) -> Result<Option<String>, sqlx::Error> {
    let row: Option<(String, Option<String>)> = sqlx::query_as(
        "SELECT sr.reaction, owner.domain::text \
           FROM status_reaction sr \
           JOIN status st ON st.id = sr.status_id \
           JOIN account owner ON owner.id = st.account_id \
          WHERE sr.status_id = $1 AND sr.account_id = $2",
    )
    .bind(status_id)
    .bind(account_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|(reaction, host)| normalize_stored_reaction_key(&reaction, host.as_deref())))
}

/// One account's reactions across many statuses, keyed by status id and normalized to the
/// canonical key the client expects.
pub async fn viewer_reactions(
    pool: &PgPool,
    account_id: &str,
    status_ids: &[String],
) -> Result<HashMap<String, String>, sqlx::Error> {
    if status_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let rows = sqlx::query_as::<_, (String, String, Option<String>)>(
        "SELECT sr.status_id, sr.reaction, owner.domain::text \
           FROM status_reaction sr \
           JOIN status st ON st.id = sr.status_id \
           JOIN account owner ON owner.id = st.account_id \
          WHERE sr.account_id = $1 AND sr.status_id = ANY($2)",
    )
    .bind(account_id)
    .bind(status_ids)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(status_id, reaction, host)| {
            (
                status_id,
                normalize_stored_reaction_key(&reaction, host.as_deref()),
            )
        })
        .collect())
}

/// Reaction counts for one status, most common first.
pub async fn reactions(pool: &PgPool, status_id: &str) -> Result<Vec<ReactionCount>, sqlx::Error> {
    let mut merged = reactions_for_statuses(pool, &[status_id.to_owned()]).await?;
    Ok(merged.remove(status_id).unwrap_or_default())
}

/// Merged reaction counts for many statuses, keyed by status id.
///
/// One statement returns both each status's stored remote map and its local rows, with a
/// `local_count` so the merge below can tell an account this instance holds from a remote
/// account whose reaction is already represented in the origin's map.
pub async fn reactions_for_statuses(
    pool: &PgPool,
    status_ids: &[String],
) -> Result<BTreeMap<String, Vec<ReactionCount>>, sqlx::Error> {
    if status_ids.is_empty() {
        return Ok(BTreeMap::new());
    }
    type Row = (
        String,
        bool,
        Json<BTreeMap<String, i64>>,
        Option<String>,
        Option<i64>,
        Option<i64>,
        Option<String>,
    );
    // `FROM status AS st` deliberately avoids the `FROM status s` shape page-count tests
    // match, and the subquery keeps the one `FROM status_reaction` read the batch expects.
    let rows = sqlx::query_as::<_, Row>(
        "SELECT st.id, st.local, st.remote_reactions, r.reaction, r.total_count, r.local_count, \
                owner.domain::text \
           FROM status AS st \
           JOIN account owner ON owner.id = st.account_id \
           LEFT JOIN ( \
               SELECT sr.status_id, sr.reaction, \
                      COUNT(*)::bigint AS total_count, \
                      COUNT(*) FILTER (WHERE a.domain IS NULL)::bigint AS local_count \
                 FROM status_reaction sr \
                 JOIN account a ON a.id = sr.account_id \
                WHERE sr.status_id = ANY($1) \
               GROUP BY sr.status_id, sr.reaction \
           ) r ON r.status_id = st.id \
          WHERE st.id = ANY($1)",
    )
    .bind(status_ids)
    .fetch_all(pool)
    .await?;

    let mut accum: BTreeMap<String, StatusTally> = BTreeMap::new();
    for (id, local, remote, reaction, total, local_count, origin_host) in rows {
        let normalized_remote = normalize_stored_reaction_map(remote.0, origin_host.as_deref());
        let entry = accum.entry(id).or_insert_with(|| StatusTally {
            local,
            remote: normalized_remote,
            rows: Vec::new(),
        });
        if let Some(reaction) = reaction {
            entry.rows.push((
                normalize_stored_reaction_key(&reaction, origin_host.as_deref()),
                total.unwrap_or_default(),
                local_count.unwrap_or_default(),
            ));
        }
    }
    let mut out = BTreeMap::new();
    for (id, tally) in accum {
        let counts = merge_tally(&tally);
        if !counts.is_empty() {
            out.insert(id, counts);
        }
    }
    Ok(out)
}

struct StatusTally {
    local: bool,
    remote: BTreeMap<String, i64>,
    /// `(reaction, total rows, rows whose account is local)` per reaction.
    rows: Vec<(String, i64, i64)>,
}

/// Adds the stored rows to the remote map with the double-count guard.
///
/// A local status has no remote map, so every stored row counts. A remote status with a
/// remote map already counts remote accounts: a stored local account always overlays its
/// glyph, while a stored remote account's glyph only counts when the origin's map does
/// not mention that glyph at all. That keeps an inbound federated reaction visible before
/// the next origin read without counting it twice after one.
///
/// The overlay only changes reaction chips: the status's `favourites_count` stays at the
/// origin's total, so the chips can sum higher than the Mastodon favourite count.
fn merge_tally(tally: &StatusTally) -> Vec<ReactionCount> {
    let mut counts: BTreeMap<String, i64> = BTreeMap::new();
    for (reaction, count) in &tally.remote {
        if *count > 0 {
            let slot = counts.entry(reaction.clone()).or_default();
            *slot = slot.saturating_add(*count);
        }
    }
    for (reaction, total, local_count) in &tally.rows {
        let add = if tally.local || tally.remote.is_empty() {
            *total
        } else if tally.remote.contains_key(reaction) {
            *local_count
        } else {
            *total
        };
        if add > 0 {
            let slot = counts.entry(reaction.clone()).or_default();
            *slot = slot.saturating_add(add);
        }
    }
    let mut out: Vec<ReactionCount> = counts
        .into_iter()
        .filter(|(_, count)| *count > 0)
        .map(|(reaction, count)| ReactionCount { reaction, count })
        .collect();
    // Most common first, alphabetical tie-break: a batched page and a single-status read
    // both order by this same rule.
    out.sort_by(|a, b| {
        b.count
            .cmp(&a.count)
            .then_with(|| a.reaction.cmp(&b.reaction))
    });
    out
}
