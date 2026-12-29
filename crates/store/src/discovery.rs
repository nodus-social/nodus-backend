//! Search and trends.
//!
//! Search here is deliberately local: it reads the instance's own rows, with `ILIKE`
//! rather than a text index, because the corpus a single instance accumulates is small
//! enough that a sequential scan is the cheap answer. Federation lookups are the
//! caller's job — a `resolve=true` search that finds nothing local must not pretend it
//! found something.

use sqlx::{FromRow, PgPool};

use crate::accounts::AccountRow;
use crate::statuses::{StatusRow, STATUS_COLUMNS};

/// Parses an account search term into `(name, optional_host)`.
///
/// Handles `@user@host`, `user@host`, `acct:user@host` (case-insensitive `acct:`),
/// profile links (`https://{host}/@{user}` or `http://{host}/@{user}` with an optional
/// trailing `/`), and plain terms.
pub fn parse_account_search_term(term: &str) -> (String, Option<String>) {
    let trimmed = term.trim();
    let without_acct = if trimmed
        .get(..5)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("acct:"))
    {
        &trimmed[5..]
    } else {
        trimmed
    };
    let without_leading_at = without_acct.trim_start_matches('@');
    if is_http_url(without_leading_at) {
        return match parse_profile_url_term(without_leading_at) {
            Some((user, host)) => (user.to_owned(), Some(host.to_ascii_lowercase())),
            None => (without_leading_at.to_owned(), None),
        };
    }
    match without_leading_at.rsplit_once('@') {
        Some((name, host)) if !name.is_empty() && !host.is_empty() => {
            (name.to_owned(), Some(host.to_ascii_lowercase()))
        }
        _ => (without_leading_at.to_owned(), None),
    }
}

fn is_http_url(term: &str) -> bool {
    term.get(..8)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("https://"))
        || term
            .get(..7)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("http://"))
}

fn parse_profile_url_term(term: &str) -> Option<(&str, &str)> {
    let rest = if term
        .get(..8)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("https://"))
    {
        &term[8..]
    } else if term
        .get(..7)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("http://"))
    {
        &term[7..]
    } else {
        return None;
    };
    let (host, path) = rest.split_once('/')?;
    if host.is_empty() || host.contains('?') || host.contains('#') || host.contains('@') {
        return None;
    }
    let path = path.strip_suffix('/').unwrap_or(path);
    let user = path.strip_prefix('@')?;
    if user.is_empty() || user.contains('/') || user.contains('?') || user.contains('#') {
        return None;
    }
    Some((user, host))
}

/// An account matching a search term, with the fields the payload needs.
pub async fn search_accounts(
    pool: &PgPool,
    term: &str,
    local_domain: &str,
    viewer: Option<&str>,
    limit: i64,
) -> Result<Vec<AccountRow>, sqlx::Error> {
    // `@user@host`, `user@host`, `acct:user@host`, profile URLs and plain `user` all mean
    // the same thing to someone typing into a search box. A handle narrows the answer to
    // that one instance — without the narrowing, `@alice@elsewhere.test` would match
    // every local account, because "user@anything" contains the pattern rather than
    // equalling it.
    let (name, host) = parse_account_search_term(term);
    let pattern = format!("%{name}%");
    // Relevance, not reach. Someone typing `ada` means the account called that, not the
    // best-followed account whose name merely contains it, so an exact username wins over
    // a prefix match, which wins over a substring match; follower count only breaks ties
    // inside a tier. `search_local` orders the same way; this one also has to compare
    // against a remote username, so the comparison is on `username::text`.
    let sql = format!(
        "SELECT {} FROM account a \
          WHERE a.suspended_at IS NULL AND a.silenced_at IS NULL AND a.deleted_at IS NULL \
            AND NOT EXISTS (SELECT 1 FROM instance_block b WHERE b.domain = a.domain \
                            AND b.severity IN ('suspend', 'silence')) \
            AND NOT EXISTS (SELECT 1 FROM domain_pause p WHERE p.domain = a.domain \
                            AND (p.expires_at IS NULL OR p.expires_at > now())) \
            AND NOT EXISTS (SELECT 1 FROM remote_moderation m WHERE m.actor_uri = a.uri \
                            AND m.action IN ('silence', 'suspend') \
                            AND (m.expires_at IS NULL OR m.expires_at > now())) \
            AND ($7::text IS NULL OR NOT EXISTS (SELECT 1 FROM account_domain_block d \
                            WHERE d.account_id = $7 AND d.host = a.domain)) \
            AND (a.username::text ILIKE $1 OR a.display_name ILIKE $1) \
            AND ($2::text IS NULL OR LOWER(COALESCE(a.domain::text, $3)) = $2) \
          ORDER BY (LOWER(a.username::text) = LOWER($5)) DESC, \
                   (a.username::text ILIKE $6) DESC, \
                   a.followers_count DESC, a.username ASC LIMIT $4",
        crate::accounts::ACCOUNT_COLUMNS_ALIASED
    );
    sqlx::query_as::<_, AccountRow>(&sql)
        .bind(pattern)
        .bind(host)
        .bind(local_domain.to_ascii_lowercase())
        .bind(limit)
        .bind(name.to_ascii_lowercase())
        .bind(format!("{name}%"))
        .bind(viewer)
        .fetch_all(pool)
        .await
}

/// Statuses whose text matches, restricted to what the searcher may read.
///
/// A term matches either the post's own text or one of its hashtags (`#nodus` and `nodus`
/// both find a post tagged that way), because a reader searching a tag is asking for the
/// posts rather than for the tag's own page. `viewer` narrows to their own non-public
/// posts as well; `None` means only public.
///
/// A boost is a pointer with an empty body, so a text query never wants the reblog row:
/// `reblog_of_id IS NULL` keeps the original's one result slot.
///
/// Order is relevance first — an exact hashtag, then a post that opens with the term,
/// then where in the body the term first appears, then the author's reach — with `s.id`
/// only as the final stable tiebreak. Newest-first alone let a stranger's passing mention
/// outrank the post named by the term.
///
/// Moderation is not re-derived here: the rows go through
/// [`crate::statuses::public_hidden_status_ids`], the public-listing gate that adds
/// silenced accounts and domains to the strict gate, so this cannot drift from
/// `public_page`. That is a second statement for the same reason it is one there — the
/// predicate is written once, not copied.
pub async fn search_statuses(
    pool: &PgPool,
    term: &str,
    viewer: Option<&str>,
    limit: i64,
) -> Result<Vec<StatusRow>, sqlx::Error> {
    let trimmed = term.trim();
    let pattern = format!("%{trimmed}%");
    // A hashtag cannot contain whitespace, so a multi-word term only searches text.
    let bare = trimmed.trim_start_matches('#');
    let tag_pattern =
        (!bare.is_empty() && !bare.contains(char::is_whitespace)).then(|| format!("%{bare}%"));
    let group_visible = crate::groups::status_group_visible_clause("s", "$2::text");
    let sql = format!(
        "SELECT {STATUS_COLUMNS} FROM status s \
           JOIN account a ON a.id = s.account_id \
          WHERE s.deleted_at IS NULL AND s.reblog_of_id IS NULL \
            AND (s.content ILIKE $1 OR ($4::text IS NOT NULL AND EXISTS ( \
                  SELECT 1 FROM status_tag t \
                   WHERE t.status_id = s.id AND t.tag::text ILIKE $4))) \
            AND {group_visible} \
            AND (s.visibility IN ('public', 'unlisted') OR s.account_id = $2) \
          ORDER BY ($4::text IS NOT NULL AND EXISTS ( \
                      SELECT 1 FROM status_tag t \
                       WHERE t.status_id = s.id AND LOWER(t.tag::text) = LOWER($5))) DESC, \
                   (s.content ILIKE $6) DESC, \
                   COALESCE(NULLIF(POSITION(LOWER($7) IN LOWER(s.content)), 0), 2147483647) ASC, \
                   a.followers_count DESC, \
                   s.id DESC LIMIT $3"
    );
    let mut rows = sqlx::query_as::<_, StatusRow>(&sql)
        .bind(pattern)
        .bind(viewer)
        .bind(limit)
        .bind(tag_pattern)
        .bind(bare.to_ascii_lowercase())
        .bind(format!("{trimmed}%"))
        .bind(trimmed.to_ascii_lowercase())
        .fetch_all(pool)
        .await?;
    let ids: Vec<String> = rows.iter().map(|row| row.id.clone()).collect();
    let hidden = crate::statuses::public_hidden_status_ids(pool, &ids, viewer).await?;
    rows.retain(|row| !hidden.contains(&row.id));
    Ok(rows)
}

/// A hashtag and how often it was used.
#[derive(Debug, Clone, FromRow)]
pub struct TagCount {
    pub name: String,
    pub uses: i64,
    /// How many distinct accounts used it, which Mastodon calls `accounts`.
    pub accounts: i64,
}

/// Tags matching a search term, most used first.
pub async fn search_tags(
    pool: &PgPool,
    term: &str,
    limit: i64,
) -> Result<Vec<TagCount>, sqlx::Error> {
    let pattern = format!("%{}%", term.trim_start_matches('#'));
    let group_visible = crate::groups::status_group_visible_clause("s", "NULL::text");
    let sql = format!(
        "SELECT t.tag::text AS name, COUNT(*)::bigint AS uses, \
                COUNT(DISTINCT s.account_id)::bigint AS accounts \
           FROM status_tag t JOIN status s ON s.id = t.status_id \
          WHERE s.deleted_at IS NULL AND t.tag::text ILIKE $1 \
            AND {group_visible} \
          GROUP BY t.tag ORDER BY uses DESC, name ASC LIMIT $2"
    );
    sqlx::query_as::<_, TagCount>(&sql)
        .bind(pattern)
        .bind(limit)
        .fetch_all(pool)
        .await
}

/// The tags trending right now, by distinct authors rather than raw uses.
///
/// Distinct authors is the difference between "trending" and "one person posting the
/// same tag forty times", so it is also the sort key.
pub async fn trending_tags(pool: &PgPool, limit: i64) -> Result<Vec<TagCount>, sqlx::Error> {
    let group_visible = crate::groups::status_group_visible_clause("s", "NULL::text");
    let sql = format!(
        "SELECT t.tag::text AS name, COUNT(*)::bigint AS uses, \
                COUNT(DISTINCT s.account_id)::bigint AS accounts \
           FROM status_tag t JOIN status s ON s.id = t.status_id \
          WHERE s.deleted_at IS NULL AND s.visibility = 'public' \
            AND {group_visible} \
            AND s.created_at > now() - interval '7 days' \
          GROUP BY t.tag \
         HAVING COUNT(DISTINCT s.account_id) > 1 \
          ORDER BY accounts DESC, uses DESC, name ASC LIMIT $1"
    );
    sqlx::query_as::<_, TagCount>(&sql)
        .bind(limit)
        .fetch_all(pool)
        .await
}

/// The statuses trending right now, by engagement in the last week.
pub async fn trending_statuses(pool: &PgPool, limit: i64) -> Result<Vec<StatusRow>, sqlx::Error> {
    let group_visible = crate::groups::status_group_visible_clause("s", "NULL::text");
    let sql = format!(
        "SELECT {STATUS_COLUMNS} FROM status s \
          WHERE s.deleted_at IS NULL AND s.reblog_of_id IS NULL \
            AND s.visibility = 'public' \
            AND {group_visible} \
            AND s.created_at > now() - interval '7 days' \
          ORDER BY (s.favourites_count * 2 + s.reblogs_count * 3 + s.replies_count) DESC, s.id DESC \
          LIMIT $1"
    );
    sqlx::query_as::<_, StatusRow>(&sql)
        .bind(limit)
        .fetch_all(pool)
        .await
}

#[cfg(test)]
mod tests {
    use super::parse_account_search_term;

    #[test]
    fn parses_handles_acct_uris_profile_urls_and_plain_terms() {
        assert_eq!(
            parse_account_search_term("@123456seven89x@misskey.io"),
            ("123456seven89x".to_owned(), Some("misskey.io".to_owned()))
        );
        assert_eq!(
            parse_account_search_term("123456seven89x@misskey.io"),
            ("123456seven89x".to_owned(), Some("misskey.io".to_owned()))
        );
        assert_eq!(
            parse_account_search_term("acct:123456seven89x@misskey.io"),
            ("123456seven89x".to_owned(), Some("misskey.io".to_owned()))
        );
        assert_eq!(
            parse_account_search_term("  ACCT:@123456seven89x@Misskey.IO  "),
            ("123456seven89x".to_owned(), Some("misskey.io".to_owned()))
        );
        assert_eq!(
            parse_account_search_term("https://misskey.io/@123456seven89x"),
            ("123456seven89x".to_owned(), Some("misskey.io".to_owned()))
        );
        assert_eq!(
            parse_account_search_term("https://Misskey.IO/@123456seven89x/"),
            ("123456seven89x".to_owned(), Some("misskey.io".to_owned()))
        );
        assert_eq!(
            parse_account_search_term("http://misskey.io/@123456seven89x"),
            ("123456seven89x".to_owned(), Some("misskey.io".to_owned()))
        );
        assert_eq!(
            parse_account_search_term("https://misskey.io/@123456seven89x/followers"),
            (
                "https://misskey.io/@123456seven89x/followers".to_owned(),
                None
            )
        );
        assert_eq!(
            parse_account_search_term("https://misskey.io/@123456seven89x?tab=notes"),
            (
                "https://misskey.io/@123456seven89x?tab=notes".to_owned(),
                None
            )
        );
        assert_eq!(parse_account_search_term("ada"), ("ada".to_owned(), None));
    }
}
