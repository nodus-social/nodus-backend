//! Page payloads: one request assembles what a screen paints.
//!
//! These are not new domain reads. They compose the store's snapshot seam
//! ([`nodus_server_store::Store::batch`]) with the visibility predicates the neighbouring
//! endpoints already apply, so a profile or a thread cannot leak a post that the public
//! timeline or the account outbox would hide.

use std::collections::{BTreeMap, HashMap};

use axum::extract::{Path, Query, State};
use axum::Json;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use nodus_server_core::{PageParams, PageSize};
use nodus_server_store::accounts::AccountRow;
use nodus_server_store::hydrate::{BatchOutcome, ProfilePictures, RowMap};
use nodus_server_store::social::ViewerFlags;
use nodus_server_store::statuses::{
    ProfileFilters, ProfileSort, ReactionCount, StatusPage, StatusRow,
};

use crate::accounts::RelationshipDto;
use crate::auth::MaybeAuth;
use crate::dto::{AccountDto, StatusDto};
use crate::error::{ApiError, ApiResult};
use crate::mastodon::PageQuery;
use crate::state::{AppState, InstanceConfig};

/// The thread's reply chain is bounded: twelve parents is more than a reader scrolls and
/// enough to show the shape of the conversation.
const ANCESTOR_LIMIT: i64 = 12;

/// A cursor pair. `next` moves to older posts; `prev` is present only when the request
/// itself was paging older, because the first page has nothing newer behind it.
#[derive(Debug, Serialize)]
pub struct PageCursors {
    pub next: Option<String>,
    pub prev: Option<String>,
}

/// `GET /api/v1/pages/profile/{acct}`
///
/// `{acct}` is either an account id or a handle. The handle form is `name@host` with a
/// literal `@` — the form the web client's URL builder sends, since it pushes path
/// segments and `@` is not in a path segment's percent-encode set; `%40` is accepted
/// too. A handle whose host is this instance's domain resolves to the local account, so
/// the SSR route can forward an `@name@host` the reader typed. Ids are ULIDs and never
/// contain `@`, which is what tells the two forms apart.
#[derive(Debug, Serialize)]
pub struct ProfilePageDto {
    pub account: AccountDto,
    pub statuses: Vec<StatusDto>,
    pub relationship: Option<RelationshipDto>,
    pub page: PageCursors,
    /// True while a due remote profile/outbox step is still pending; the page carries the
    /// stored rows now and later explicit pages continue from the saved cursor.
    pub backfill_pending: bool,
}

/// `GET /api/v1/pages/status/{id}`
#[derive(Debug, Serialize)]
pub struct StatusPageDto {
    pub status: StatusDto,
    pub ancestors: Vec<StatusDto>,
    pub descendants: Vec<StatusDto>,
    pub context: ContextCursors,
    /// True while a remote thread crawl is still pending for this focal status.
    pub backfill_pending: bool,
}

/// The descendants cursor: the oldest id on this page when more replies remain below it.
/// The key is present even when `null` because clients switch on the page shape, not on
/// whether a thread happened to fill.
#[derive(Debug, Serialize)]
pub struct ContextCursors {
    pub next: Option<String>,
}

/// The account-status knobs, plus the flags the profile page honours.
#[derive(Debug, Deserialize)]
pub struct ProfileQuery {
    pub max_id: Option<String>,
    pub since_id: Option<String>,
    pub min_id: Option<String>,
    pub limit: Option<u32>,
    #[serde(default)]
    pub exclude_replies: bool,
    #[serde(default)]
    pub exclude_reblogs: bool,
    #[serde(default)]
    pub only_media: bool,
    /// Restricts the page to statuses the profile's author pinned.
    #[serde(default)]
    pub pinned: bool,
    /// Requested order: `newest` (default), `oldest`, `liked`, `boosted`.
    pub sort: Option<String>,
}

impl ProfileQuery {
    fn params(&self) -> ApiResult<PageParams> {
        PageQuery {
            max_id: self.max_id.clone(),
            since_id: self.since_id.clone(),
            min_id: self.min_id.clone(),
            limit: self.limit,
            local: None,
        }
        .params()
    }
}

/// Whether a path segment names an account by id or by handle.
///
/// An id is a ULID, so `@` is the discriminator; there is no guessing a bare name
/// against an id. A leading `@` is accepted because that is how a handle is typed, and
/// a host equal to the instance's own domain means the local account.
enum ProfileTarget<'a> {
    Id(&'a str),
    Handle {
        username: &'a str,
        domain: Option<&'a str>,
    },
}

fn profile_target<'a>(segment: &'a str, local_domain: &str) -> ProfileTarget<'a> {
    let bare = segment.strip_prefix('@').unwrap_or(segment);
    let Some((username, host)) = bare.split_once('@') else {
        return ProfileTarget::Id(segment);
    };
    let domain = if host.eq_ignore_ascii_case(local_domain) {
        None
    } else {
        Some(host)
    };
    ProfileTarget::Handle { username, domain }
}

#[allow(clippy::too_many_lines)]
pub async fn profile(
    State(state): State<AppState>,
    MaybeAuth(auth): MaybeAuth,
    Path(segment): Path<String>,
    Query(query): Query<ProfileQuery>,
) -> ApiResult<Json<ProfilePageDto>> {
    let params = query.params()?;
    let sort = ProfileSort::from_opt(query.sort.as_deref());
    let viewer = auth.as_ref().map(|auth| auth.0.account.id.as_str());
    let filters = ProfileFilters {
        exclude_replies: query.exclude_replies,
        exclude_reblogs: query.exclude_reblogs,
        only_media: query.only_media,
        only_replies: false,
        pinned: query.pinned,
    };
    let (account, mut page, fill) = match profile_target(&segment, &state.instance().domain) {
        ProfileTarget::Id(id) => {
            let account = state
                .store()
                .account(id)
                .await?
                .ok_or_else(|| ApiError::not_found("Record not found"))?;
            if account.deleted_at.is_some() {
                return Err(ApiError::not_found("Record not found"));
            }
            if !crate::visibility::account_viewable(&state, &account, viewer).await? {
                return Err(ApiError::not_found("Record not found"));
            }
            // The remote account is filled in before its rows are read, so the page and the
            // counters beside it are the same account at the same moment.
            let account = crate::backfill::prepare_profile(&state, account, params, sort).await?;
            let page = nodus_server_store::statuses::profile_page(
                state.store().pool(),
                id,
                params,
                filters,
                sort,
                viewer,
            )
            .await?;
            let (account, page, fill) =
                continue_older_profile_page(&state, account, page, params, filters, sort, viewer)
                    .await?;
            finish_profile_page(&state, account, page, params, filters.pinned, fill).await?
        }
        ProfileTarget::Handle { username, domain } => {
            // A remote handle refreshes before the snapshot so stored rows land in the page;
            // an unknown handle is reported by the read below with its usual message.
            let mut checked = false;
            if domain.is_some() {
                if let Some(account) =
                    nodus_server_store::accounts::by_handle(state.store().pool(), username, domain)
                        .await?
                {
                    if !crate::visibility::account_viewable(&state, &account, viewer).await? {
                        return Err(ApiError::not_found(format!(
                            "the handle @{} is not known here",
                            segment.trim_start_matches('@')
                        )));
                    }
                    checked = true;
                    let _ = crate::backfill::prepare_profile(&state, account, params, sort).await?;
                }
            }
            let (account, page) = nodus_server_store::statuses::profile_page_by_handle(
                state.store().pool(),
                username,
                domain,
                params,
                filters,
                sort,
                viewer,
            )
            .await?
            .ok_or_else(|| {
                ApiError::not_found(format!(
                    "the handle @{} is not known here",
                    segment.trim_start_matches('@')
                ))
            })?;
            if !checked && !crate::visibility::account_viewable(&state, &account, viewer).await? {
                return Err(ApiError::not_found(format!(
                    "the handle @{} is not known here",
                    segment.trim_start_matches('@')
                )));
            }
            let (account, page, fill) =
                continue_older_profile_page(&state, account, page, params, filters, sort, viewer)
                    .await?;
            finish_profile_page(&state, account, page, params, filters.pinned, fill).await?
        }
    };
    let mut pending = crate::backfill::order_backfill_pending(&state, &account, sort).await;
    crate::backfill::record_order_state(&state, &account, sort, pending).await;
    if params.max_id.is_some() && page.items.is_empty() && fill.unresolved {
        pending = true;
    }
    if !filters.pinned && matches!(sort, ProfileSort::Liked | ProfileSort::Boosted) {
        if page.items.is_empty() && page.next_max_id.is_none() {
            page.next_max_id = crate::backfill::resumable_cursor(&account, params);
        } else if pending && page.next_max_id.is_none() {
            if let Some(last) = page.items.last() {
                if let Ok(Some(score)) =
                    nodus_server_store::statuses::rank_score(state.store().pool(), &last.id, sort)
                        .await
                {
                    page.next_max_id = Some(nodus_server_store::statuses::encode_rank_cursor(
                        score, &last.id,
                    ));
                }
            }
        }
    }
    profile_response(
        &state,
        account,
        page,
        query.max_id.is_some(),
        viewer,
        pending,
    )
    .await
}

/// Hydrates and wraps one profile page answer, sharing the cursor and pending metadata.
async fn profile_response(
    state: &AppState,
    account: AccountRow,
    page: StatusPage,
    paged_older: bool,
    viewer: Option<&str>,
    backfill_pending: bool,
) -> ApiResult<Json<ProfilePageDto>> {
    let id = account.id.clone();
    let next = page.next_max_id.clone();
    let prev = if paged_older {
        page.items.first().map(|row| row.id.clone())
    } else {
        None
    };
    let targets: Vec<String> = viewer.map(|_| id.clone()).into_iter().collect();
    crate::media_preview::enqueue_statuses_on_demand(state, &page.items);
    let (statuses, relationships, pictures) =
        hydrate_statuses(state, page.items, viewer, &targets, Some(&id)).await?;
    let relationship = viewer.and_then(|_| {
        relationships
            .get(&id)
            .map(|relationship| RelationshipDto::new(&id, relationship))
    });
    Ok(Json(ProfilePageDto {
        account: AccountDto::from_row(&account, state.instance()).with_pictures(pictures.get(&id)),
        statuses,
        relationship,
        page: PageCursors { next, prev },
        backfill_pending,
    }))
}

/// Continues the saved remote outbox cursor when an explicit older-page read finds the
/// stored rows exhausted.
///
/// This is pagination, not background draining: one bounded outbox page is fetched only
/// when the request itself named `max_id` and the local page came back empty.
async fn continue_older_profile_page(
    state: &AppState,
    account: AccountRow,
    page: StatusPage,
    params: PageParams,
    filters: ProfileFilters,
    sort: ProfileSort,
    viewer: Option<&str>,
) -> ApiResult<(AccountRow, StatusPage, crate::backfill::OlderPageFill)> {
    let explicit_cursor =
        params.max_id.is_some() || params.min_id.is_some() || params.since_id.is_some();
    if !explicit_cursor {
        return Ok((account, page, crate::backfill::OlderPageFill::default()));
    }
    let want = PageSize::default_max(params.limit).get();
    let want_usize = usize::try_from(want).unwrap_or(usize::MAX);
    if page.items.len() >= want_usize && page.next_max_id.is_some() {
        return Ok((account, page, crate::backfill::OlderPageFill::default()));
    }
    let (account, fill) =
        crate::backfill::fill_older_profile_page(state, account, params, want).await?;
    if !fill.ran {
        return Ok((account, page, fill));
    }
    if matches!(sort, ProfileSort::Liked | ProfileSort::Boosted) {
        crate::remote_counts::refresh_account_scores(state, &account.id, sort, 8).await;
    }
    let page = nodus_server_store::statuses::profile_page(
        state.store().pool(),
        &account.id,
        params,
        filters,
        sort,
        viewer,
    )
    .await?;
    Ok((account, page, fill))
}

/// Finishes a profile page read: adds the remote's own cursor when the page has none.
///
/// The background outbox step runs elsewhere (`prepare_profile`); this read serves what
/// is stored now and the next cursor keeps working as later pages arrive.
async fn finish_profile_page(
    state: &AppState,
    account: AccountRow,
    page: StatusPage,
    params: PageParams,
    pinned: bool,
    fill: crate::backfill::OlderPageFill,
) -> ApiResult<(AccountRow, StatusPage, crate::backfill::OlderPageFill)> {
    // Pinning is local state, not part of the remote outbox walk: an empty pinned page
    // must stay empty instead of being replaced by the profile's history cursor.
    if pinned {
        return Ok((account, page, fill));
    }
    let page = crate::backfill::finish_page(state, &account, params, page, fill).await?;
    Ok((account, page, fill))
}

pub async fn status(
    State(state): State<AppState>,
    MaybeAuth(auth): MaybeAuth,
    Path(id): Path<String>,
    Query(query): Query<PageQuery>,
) -> ApiResult<Json<StatusPageDto>> {
    let params = query.params()?;
    let viewer = auth.as_ref().map(|auth| auth.0.account.id.as_str());
    let mut focused =
        crate::statuses::visible_status_resurrecting(&state, auth.as_ref(), &id).await?;
    crate::remote_counts::refresh_show(&state, &mut focused).await;
    // A remote thread crawl is scheduled in the background when due; the page answers
    // from stored rows now and a later read serves what the crawl stored. Refreshing the
    // focal counters first lets a reply that arrived after the last crawl trigger it.
    let backfill_pending = match crate::backfill::prepare_thread(&state, &focused).await {
        Ok(pending) => pending,
        Err(error) => {
            tracing::warn!(status = %focused.id, message = error.message(), "remote thread backfill failed");
            false
        }
    };
    let ancestors =
        nodus_server_store::statuses::ancestor_chain(state.store().pool(), &id, ANCESTOR_LIMIT)
            .await?;
    let descendants =
        nodus_server_store::statuses::descendants_page(state.store().pool(), &id, params).await?;
    let next = descendants.next_max_id;
    let descendants = descendants.items;

    let ancestor_ids: Vec<String> = ancestors.iter().map(|row| row.id.clone()).collect();
    let descendant_ids: Vec<String> = descendants.iter().map(|row| row.id.clone()).collect();
    let mut rows = Vec::with_capacity(1 + ancestors.len() + descendants.len());
    rows.push(focused.clone());
    rows.extend(ancestors);
    rows.extend(descendants);
    crate::remote_counts::refresh_thread(&state, &mut rows).await;
    crate::media_preview::enqueue_statuses_on_demand(&state, &rows);
    let (statuses, _, _) = hydrate_statuses(&state, rows, viewer, &[], None).await?;
    let mut by_id: HashMap<String, StatusDto> = statuses
        .into_iter()
        .map(|dto| (dto.id.clone(), dto))
        .collect();
    let status = by_id
        .remove(&focused.id)
        .ok_or_else(|| ApiError::not_found("Record not found"))?;
    let ancestors = ancestor_ids
        .into_iter()
        .filter_map(|id| by_id.remove(&id))
        .collect();
    let descendants = descendant_ids
        .into_iter()
        .filter_map(|id| by_id.remove(&id))
        .collect();
    Ok(Json(StatusPageDto {
        status,
        ancestors,
        descendants,
        context: ContextCursors { next },
        backfill_pending,
    }))
}

/// Which moderation gate a page hydration applies to its rows and boost originals.
#[derive(Debug, Clone, Copy)]
enum HydrationGate {
    /// Profiles, threads, DMs, libraries and shelves: direct references, where silence is
    /// not a reason to hide an actor's posts.
    Direct,
    /// Search and trends: public listings, where silenced accounts and domains stay out.
    PublicListing,
}

/// Builds the DTOs for a direct page in one pass: one moderation read, then one snapshot
/// for authors, attachments, decoration, polls and reactions, then one viewer-flag read.
///
/// `rows` is filtered here rather than by the caller so the two page handlers cannot
/// disagree about which row is safe to paint. The order of the input is preserved. This
/// uses the strict moderation gate; public discovery surfaces call
/// [`hydrate_public_statuses`] instead so silence is applied there too.
pub(crate) async fn hydrate_statuses(
    state: &AppState,
    rows: Vec<StatusRow>,
    viewer: Option<&str>,
    relationship_targets: &[String],
    profile_account: Option<&str>,
) -> ApiResult<(
    Vec<StatusDto>,
    RowMap<nodus_server_store::social::Relationship>,
    RowMap<ProfilePictures>,
)> {
    hydrate_statuses_with(
        state,
        rows,
        viewer,
        relationship_targets,
        profile_account,
        HydrationGate::Direct,
    )
    .await
}

/// Builds a public listing's statuses (search, trends) with the public-listing gate.
///
/// Same one-pass hydration as [`hydrate_statuses`], but silenced accounts and domains
/// are hidden along with everything the strict gate removes.
pub(crate) async fn hydrate_public_statuses(
    state: &AppState,
    rows: Vec<StatusRow>,
    viewer: Option<&str>,
    relationship_targets: &[String],
    profile_account: Option<&str>,
) -> ApiResult<(
    Vec<StatusDto>,
    RowMap<nodus_server_store::social::Relationship>,
    RowMap<ProfilePictures>,
)> {
    hydrate_statuses_with(
        state,
        rows,
        viewer,
        relationship_targets,
        profile_account,
        HydrationGate::PublicListing,
    )
    .await
}

async fn hidden_status_ids_for_gate(
    state: &AppState,
    gate: HydrationGate,
    status_ids: &[String],
    viewer: Option<&str>,
) -> Result<std::collections::HashSet<String>, sqlx::Error> {
    match gate {
        HydrationGate::Direct => {
            nodus_server_store::statuses::hidden_status_ids(
                state.store().pool(),
                status_ids,
                viewer,
            )
            .await
        }
        HydrationGate::PublicListing => {
            nodus_server_store::statuses::public_hidden_status_ids(
                state.store().pool(),
                status_ids,
                viewer,
            )
            .await
        }
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "batch-hydrates statuses, quotes, relationships, and previews in one pass"
)]
async fn hydrate_statuses_with(
    state: &AppState,
    rows: Vec<StatusRow>,
    viewer: Option<&str>,
    relationship_targets: &[String],
    profile_account: Option<&str>,
    gate: HydrationGate,
) -> ApiResult<(
    Vec<StatusDto>,
    RowMap<nodus_server_store::social::Relationship>,
    RowMap<ProfilePictures>,
)> {
    let mut all_ids: Vec<String> = rows.iter().map(|row| row.id.clone()).collect();
    let mut reblog_ids: Vec<String> = rows
        .iter()
        .filter_map(|row| row.reblog_of_id.clone())
        .collect();
    reblog_ids.sort_unstable();
    reblog_ids.dedup();
    all_ids.extend(reblog_ids.iter().cloned());
    all_ids.sort_unstable();
    all_ids.dedup();

    let hidden = hidden_status_ids_for_gate(state, gate, &all_ids, viewer).await?;
    let rows: Vec<StatusRow> = rows
        .into_iter()
        .filter(|row| !hidden.contains(&row.id))
        .collect();

    // A reblog row paints its original, so the original needs the same moderation and
    // audience gate as a top-level row. It is fetched in one statement, not per boost.
    let mut originals =
        nodus_server_store::statuses::by_ids(state.store().pool(), &reblog_ids).await?;
    originals.retain(|row| !hidden.contains(&row.id));
    let mut visible_originals = visible_rows(state, originals, viewer).await?;
    let mut visible_rows = visible_rows(state, rows, viewer).await?;

    let mut quote_source_ids: Vec<String> = visible_rows
        .iter()
        .filter(|row| row.reblog_of_id.is_none())
        .map(|row| row.id.clone())
        .collect();
    quote_source_ids.extend(
        visible_originals
            .iter()
            .filter(|row| row.reblog_of_id.is_none())
            .map(|row| row.id.clone()),
    );
    quote_source_ids.sort_unstable();
    quote_source_ids.dedup();
    let mut quotes = crate::quote::batch(
        state,
        &quote_source_ids,
        viewer,
        matches!(gate, HydrationGate::PublicListing),
    )
    .await?;

    // Misskey's reaction map and its custom emoji URLs live behind `notes/show`, so a
    // page read asks the due origins here before the DTOs are built. Refreshing the quote
    // targets too makes a quoted card in a feed or thread carry the same reaction chips
    // as the post it quotes, without opening that post.
    let mut refresh_rows: Vec<StatusRow> = visible_rows
        .iter()
        .chain(visible_originals.iter())
        .chain(quotes.rows.iter())
        .cloned()
        .collect();
    refresh_rows.sort_unstable_by(|left, right| left.id.cmp(&right.id));
    refresh_rows.dedup_by(|left, right| left.id == right.id);
    crate::remote_counts::refresh_page(state, &mut refresh_rows).await;
    let refreshed: HashMap<String, StatusRow> = refresh_rows
        .into_iter()
        .map(|row| (row.id.clone(), row))
        .collect();
    for row in visible_rows
        .iter_mut()
        .chain(visible_originals.iter_mut())
        .chain(quotes.rows.iter_mut())
    {
        if let Some(fresh) = refreshed.get(&row.id) {
            *row = fresh.clone();
        }
    }

    let mut status_ids: Vec<String> = visible_rows.iter().map(|row| row.id.clone()).collect();
    status_ids.extend(visible_originals.iter().map(|row| row.id.clone()));
    status_ids.extend(quotes.rows.iter().map(|row| row.id.clone()));
    status_ids.sort_unstable();
    status_ids.dedup();
    let mut author_ids: Vec<String> = visible_rows
        .iter()
        .chain(visible_originals.iter())
        .chain(quotes.rows.iter())
        .map(|row| row.account_id.clone())
        .collect();
    author_ids.sort_unstable();
    author_ids.dedup();
    // The profile's own account may have no status on this page, but its pictures come
    // from the page's batch all the same: a profile with an empty outbox still has a face.
    let mut picture_ids = author_ids.clone();
    picture_ids.extend(profile_account.map(str::to_owned));
    picture_ids.sort_unstable();
    picture_ids.dedup();

    let outcome = if relationship_targets.is_empty() {
        state
            .store()
            .batch()
            .accounts(&author_ids)
            .profile_pictures(&picture_ids)
            .media_by_status(&status_ids)
            .decorations(&status_ids, viewer)
            .polls(&status_ids, viewer)
            .reactions(&status_ids)
            .run()
            .await?
    } else {
        state
            .store()
            .batch()
            .accounts(&author_ids)
            .profile_pictures(&picture_ids)
            .media_by_status(&status_ids)
            .decorations(&status_ids, viewer)
            .polls(&status_ids, viewer)
            .reactions(&status_ids)
            .relationships(viewer.unwrap_or_default(), relationship_targets)
            .run()
            .await?
    };
    let reactions: RowMap<Vec<ReactionCount>> = match &outcome.reactions {
        Ok(reactions) => reactions.clone(),
        Err(_) => RowMap::new(),
    };
    let flags = match viewer {
        Some(viewer) => {
            nodus_server_store::social::viewer_flags(state.store().pool(), viewer, &status_ids)
                .await?
        }
        None => HashMap::new(),
    };
    let viewer_reactions = match viewer {
        Some(viewer) => {
            nodus_server_store::statuses::viewer_reactions(
                state.store().pool(),
                viewer,
                &status_ids,
            )
            .await?
        }
        None => HashMap::new(),
    };
    let now = Utc::now();
    let originals: HashMap<&str, &StatusRow> = visible_originals
        .iter()
        .map(|row| (row.id.as_str(), row))
        .collect();

    let mut built_quotes = HashMap::new();
    for row in &quotes.rows {
        if let Some(mut dto) = build_dto(
            row,
            &outcome,
            &flags,
            &reactions,
            now,
            state.instance(),
            &originals,
        ) {
            dto.viewer_reaction = viewer_reactions.get(&row.id).cloned();
            crate::quote::strip_if_linked(&mut dto, &row.id, &quotes.links);
            built_quotes.insert(row.id.clone(), dto);
        }
    }
    let mut built_originals = BTreeMap::new();
    for row in &visible_originals {
        if let Some(mut dto) = build_dto(
            row,
            &outcome,
            &flags,
            &reactions,
            now,
            state.instance(),
            &originals,
        ) {
            dto.viewer_reaction = viewer_reactions.get(&row.id).cloned();
            crate::quote::attach_built(&mut dto, &row.id, &quotes.links, &built_quotes);
            built_originals.insert(row.id.clone(), dto);
        }
    }
    let mut statuses = Vec::with_capacity(visible_rows.len());
    for row in &visible_rows {
        let Some(mut dto) = build_dto(
            row,
            &outcome,
            &flags,
            &reactions,
            now,
            state.instance(),
            &originals,
        ) else {
            continue;
        };
        dto.viewer_reaction = viewer_reactions.get(&row.id).cloned();
        if let Some(original_id) = &row.reblog_of_id {
            let Some(original) = built_originals.get(original_id).cloned() else {
                // The original was deleted, quarantined or otherwise hidden: a boost has
                // nothing to paint, so skip the wrapper instead of emitting `reblog: null`.
                continue;
            };
            dto.reblog = Some(Box::new(original));
        } else {
            crate::quote::attach_built(&mut dto, &row.id, &quotes.links, &built_quotes);
        }
        statuses.push(dto);
    }
    let preview_rows: Vec<StatusRow> = visible_rows
        .iter()
        .chain(visible_originals.iter())
        .chain(quotes.rows.iter())
        .cloned()
        .collect();
    let cards = crate::link_preview::stored_cards_for_rows(state, &preview_rows).await;
    crate::link_preview::attach_cards(&mut statuses, &cards);
    Ok((statuses, outcome.relationships, outcome.profile_pictures))
}

/// Keeps the rows a reader may see, in the order they arrived.
async fn visible_rows(
    state: &AppState,
    rows: Vec<StatusRow>,
    viewer: Option<&str>,
) -> ApiResult<Vec<StatusRow>> {
    let mut visible = Vec::with_capacity(rows.len());
    for row in rows {
        if row_visible(state, viewer, &row).await? {
            visible.push(row);
        }
    }
    Ok(visible)
}

/// The public rows are safe once moderation has spoken; only private and direct rows
/// need the audience check, and paying its two reads for a public thread would make the
/// page's cost grow with its length.
async fn row_visible(state: &AppState, viewer: Option<&str>, row: &StatusRow) -> ApiResult<bool> {
    if row.group_id.is_some() {
        return crate::statuses::can_view_for_viewer(state, viewer, row).await;
    }
    if row.visibility == "public" || row.visibility == "unlisted" {
        return Ok(true);
    }
    crate::statuses::can_view_for_viewer(state, viewer, row).await
}

fn build_dto(
    row: &StatusRow,
    outcome: &BatchOutcome,
    flags: &HashMap<String, ViewerFlags>,
    reactions: &RowMap<Vec<ReactionCount>>,
    now: DateTime<Utc>,
    instance: &InstanceConfig,
    originals: &HashMap<&str, &StatusRow>,
) -> Option<StatusDto> {
    let account = outcome.accounts.get(&row.account_id)?;
    let attachments = outcome
        .media_by_status
        .get(&row.id)
        .map_or(&[][..], Vec::as_slice);
    let original = row
        .reblog_of_id
        .as_deref()
        .and_then(|original_id| originals.get(original_id).copied())
        .and_then(|original| {
            outcome
                .accounts
                .get(&original.account_id)
                .map(|original_account| (original, original_account))
        });
    let mut dto =
        StatusDto::from_row_with_media_and_original(row, account, instance, attachments, original);
    dto.apply_account_pictures(&outcome.profile_pictures);
    if let Some(decorations) = outcome.decorations.get(&row.id) {
        crate::statuses::apply_decorations(
            &mut dto,
            decorations,
            instance,
            account.domain.as_deref(),
        );
    }
    if let Some(poll) = outcome.polls.get(&row.id) {
        let document = crate::polls::page_document(poll, now);
        dto.poll = serde_json::to_value(document).ok();
    }
    dto.reactions = reactions.get(&row.id).cloned().unwrap_or_default();
    if let Some(flag) = flags.get(&row.id) {
        crate::statuses::apply_flags(&mut dto, *flag);
    }
    Some(dto)
}
