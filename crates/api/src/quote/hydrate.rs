//! Loading quote relations for single statuses and pages.

use std::collections::HashMap;

use nodus_server_store::quotes::{self, QuoteLink};
use nodus_server_store::statuses::{self, StatusRow};

use crate::dto::StatusDto;
use crate::error::ApiResult;
use crate::state::AppState;

/// The source ids whose quote relations should be hydrated in one batch.
pub(crate) struct BatchQuotes {
    pub links: HashMap<String, QuoteLink>,
    pub rows: Vec<StatusRow>,
}

/// One status's quote relation and its resolved target row, when visible.
pub(crate) struct SingleQuote {
    pub linked: bool,
    pub target: Option<StatusRow>,
}

/// Loads one status's quote relation and visible target row.
///
/// Missing, tombstoned, hidden or unviewable targets are omitted, while `linked` stays
/// true so the caller still strips the old inline `RE:` markup from the body.
pub(crate) async fn single(
    state: &AppState,
    source_id: &str,
    viewer: Option<&str>,
) -> ApiResult<SingleQuote> {
    let pool = state.store().pool();
    let Some(link) = quotes::link(pool, source_id).await? else {
        return Ok(SingleQuote {
            linked: false,
            target: None,
        });
    };
    let Some(target_id) = link.target_id.filter(|target| target != source_id) else {
        return Ok(SingleQuote {
            linked: true,
            target: None,
        });
    };
    let hidden =
        statuses::hidden_status_ids(pool, std::slice::from_ref(&target_id), viewer).await?;
    if hidden.contains(&target_id) {
        return Ok(SingleQuote {
            linked: true,
            target: None,
        });
    }
    let Some(row) = statuses::by_id(pool, &target_id).await? else {
        return Ok(SingleQuote {
            linked: true,
            target: None,
        });
    };
    let visible = if row.visibility == "public" || row.visibility == "unlisted" {
        true
    } else {
        crate::statuses::can_view_for_viewer(state, viewer, &row).await?
    };
    Ok(SingleQuote {
        linked: true,
        target: visible.then_some(row),
    })
}

/// Loads the quote relations and visible target rows for a page of statuses in one batch.
///
/// `include_silenced` mirrors the page's moderation gate: public listings hide silenced
/// actors, direct surfaces keep them reachable.
pub(crate) async fn batch(
    state: &AppState,
    source_ids: &[String],
    viewer: Option<&str>,
    include_silenced: bool,
) -> ApiResult<BatchQuotes> {
    let pool = state.store().pool();
    let links = quotes::links_for(pool, source_ids).await?;
    let mut target_ids: Vec<String> = links
        .iter()
        .filter_map(|(source_id, link)| {
            link.target_id
                .as_ref()
                .filter(|target_id| *target_id != source_id)
                .cloned()
        })
        .collect();
    target_ids.sort_unstable();
    target_ids.dedup();
    if target_ids.is_empty() {
        return Ok(BatchQuotes {
            links,
            rows: Vec::new(),
        });
    }
    let hidden = if include_silenced {
        statuses::public_hidden_status_ids(pool, &target_ids, viewer).await?
    } else {
        statuses::hidden_status_ids(pool, &target_ids, viewer).await?
    };
    let rows = statuses::by_ids(pool, &target_ids).await?;
    let mut visible = Vec::with_capacity(rows.len());
    for row in rows {
        if hidden.contains(&row.id) {
            continue;
        }
        let allowed = if row.visibility == "public" || row.visibility == "unlisted" {
            true
        } else {
            crate::statuses::can_view_for_viewer(state, viewer, &row).await?
        };
        if allowed {
            visible.push(row);
        }
    }
    Ok(BatchQuotes {
        links,
        rows: visible,
    })
}

/// Applies a built quote DTO to a status, stripping the inline `RE:` link whenever a
/// relation exists even if the target is gone.
pub(crate) fn attach_built(
    dto: &mut StatusDto,
    source_id: &str,
    links: &HashMap<String, QuoteLink>,
    built: &HashMap<String, StatusDto>,
) {
    let Some(link) = links.get(source_id) else {
        return;
    };
    dto.content = crate::quote::strip_quote_inline(&dto.content);
    let Some(target_id) = link.target_id.as_deref() else {
        return;
    };
    if target_id == source_id {
        return;
    }
    if let Some(target) = built.get(target_id) {
        dto.quote = Some(Box::new(target.clone()));
    }
}

/// Strips the inline quote markup for a relation whose target is not being attached.
pub(crate) fn strip_if_linked(
    dto: &mut StatusDto,
    source_id: &str,
    links: &HashMap<String, QuoteLink>,
) {
    if links.contains_key(source_id) {
        dto.content = crate::quote::strip_quote_inline(&dto.content);
    }
}
