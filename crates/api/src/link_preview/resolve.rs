//! Turning a classified link into a card: account, stored status or web page.
//!
//! Account and status links are best effort. An account not yet stored is resolved through
//! the same guarded remote lookup and upsert path account search uses; a status already
//! stored is painted from its row, while a missing or non-public target falls back to the
//! generic web preview. A network failure returns no card so the caller can keep the last
//! good card and retry later.

use nodus_server_store::accounts::{self, AccountRow, RemoteAccount};
use nodus_server_store::media;
use nodus_server_store::statuses::{self, StatusRow};

use super::cards::{self, PreviewCard};
use super::extract::{AccountTarget, ClassifiedLink, LinkTarget, StatusTarget};
use super::fetch::{fetch_url, Fetched};
use crate::backfill::Budget;
use crate::dto::MediaAttachmentDto;
use crate::state::AppState;

/// The most attachments one status preview carries.
const PREVIEW_MEDIA_MAX: usize = 10;

pub(super) struct ResolvedCard {
    pub card: Option<PreviewCard>,
    pub failed: bool,
}

enum AccountLookup {
    Found(Box<AccountRow>),
    Hidden,
    Missing,
}

enum StatusLookup {
    Public(Box<StatusRow>, Box<AccountRow>),
    Hidden,
    Missing,
}

pub(super) async fn resolve_link(
    state: &AppState,
    owner_account_id: &str,
    link: &ClassifiedLink,
    budget: &Budget,
) -> ResolvedCard {
    match &link.target {
        LinkTarget::Account(target) => {
            let local = target.host.eq_ignore_ascii_case(&state.instance().domain);
            resolve_account_card(state, owner_account_id, target, link, local, budget).await
        }
        LinkTarget::Status(target) => {
            let local = link.host.eq_ignore_ascii_case(&state.instance().domain);
            resolve_status_card(state, owner_account_id, target, link, local, budget).await
        }
        LinkTarget::Web => generic_card(state, owner_account_id, &link.url, budget).await,
    }
}

async fn resolve_account_card(
    state: &AppState,
    owner_account_id: &str,
    target: &AccountTarget,
    link: &ClassifiedLink,
    local: bool,
    budget: &Budget,
) -> ResolvedCard {
    match resolve_account(state, target, local, budget).await {
        AccountLookup::Found(account) => ResolvedCard {
            card: Some(cards::account_card(&account, state.instance())),
            failed: false,
        },
        AccountLookup::Hidden => ResolvedCard {
            card: Some(cards::fallback_card(&link.url)),
            failed: false,
        },
        AccountLookup::Missing if local => ResolvedCard {
            card: Some(cards::fallback_card(&link.url)),
            failed: false,
        },
        AccountLookup::Missing => generic_card(state, owner_account_id, &link.url, budget).await,
    }
}

async fn resolve_status_card(
    state: &AppState,
    owner_account_id: &str,
    target: &StatusTarget,
    link: &ClassifiedLink,
    local: bool,
    budget: &Budget,
) -> ResolvedCard {
    match resolve_status(state, target).await {
        StatusLookup::Public(row, account) => {
            let media = preview_media(state, &row).await;
            let image = media
                .first()
                .map(|first| first.preview_url.clone())
                .filter(|url| !url.is_empty());
            let emojis = preview_emojis(state, &row).await;
            ResolvedCard {
                card: Some(cards::status_card(
                    &row,
                    &account,
                    state.instance(),
                    image,
                    media,
                    emojis,
                )),
                failed: false,
            }
        }
        StatusLookup::Hidden => ResolvedCard {
            card: Some(cards::fallback_card(&link.url)),
            failed: false,
        },
        StatusLookup::Missing if local => ResolvedCard {
            card: Some(cards::fallback_card(&link.url)),
            failed: false,
        },
        StatusLookup::Missing => generic_card(state, owner_account_id, &link.url, budget).await,
    }
}

async fn generic_card(
    state: &AppState,
    owner_account_id: &str,
    url: &str,
    budget: &Budget,
) -> ResolvedCard {
    match fetch_url(url, budget).await {
        Fetched::Page(metadata) => {
            let mut card = cards::page_card(url, &metadata);
            let mut card_json = card.to_json();
            let _ = crate::federated_media::federate_preview_image_fields(
                state,
                owner_account_id,
                url,
                &mut card_json,
            )
            .await;
            card.image = card_json
                .get("image")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned);
            card.favicon = card_json
                .get("favicon")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned);
            ResolvedCard {
                card: Some(card),
                failed: false,
            }
        }
        Fetched::Image => {
            let mut card = cards::image_card(url);
            let mut card_json = card.to_json();
            let _ = crate::federated_media::federate_preview_image_fields(
                state,
                owner_account_id,
                url,
                &mut card_json,
            )
            .await;
            card.image = card_json
                .get("image")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned);
            ResolvedCard {
                card: Some(card),
                failed: false,
            }
        }
        Fetched::Other => ResolvedCard {
            card: Some(cards::fallback_card(url)),
            failed: false,
        },
        Fetched::Failed => ResolvedCard {
            card: None,
            failed: true,
        },
    }
}

async fn resolve_account(
    state: &AppState,
    target: &AccountTarget,
    local: bool,
    budget: &Budget,
) -> AccountLookup {
    let pool = state.store().pool();
    if let Some(lookup) = lookup_stored_account(pool, target, &state.instance().domain).await {
        return lookup;
    }
    if local || budget.left().is_none() {
        return AccountLookup::Missing;
    }
    let Some(left) = budget.left() else {
        return AccountLookup::Missing;
    };
    let signer = crate::backfill::signer(state).await;
    let term = match (&target.username, target.via_handle) {
        (Some(username), true) => format!("@{username}@{}", target.host),
        _ => target.url.clone(),
    };
    let actor = match tokio::time::timeout(
        left,
        crate::remote::resolve(state, &term, signer.as_ref()),
    )
    .await
    {
        Ok(Ok(actor)) => actor,
        Ok(Err(error)) => {
            tracing::debug!(%term, status = %error.status(), "could not resolve a link preview account");
            return AccountLookup::Missing;
        }
        Err(_) => return AccountLookup::Missing,
    };
    let remote = RemoteAccount {
        uri: &actor.uri,
        username: &actor.username,
        domain: &actor.domain,
        display_name: &actor.display_name,
        note: &actor.note,
        avatar_url: actor.avatar_url.as_deref(),
        header_url: actor.header_url.as_deref(),
        inbox_url: actor.inbox_url.as_deref(),
        shared_inbox_url: actor.shared_inbox_url.as_deref(),
        public_key_pem: actor.public_key_pem.as_deref(),
        locked: actor.locked,
        bot: actor.bot,
    };
    match accounts::upsert_remote(pool, &remote).await {
        Ok(row) => AccountLookup::Found(Box::new(row)),
        Err(error) => {
            tracing::warn!(%term, %error, "could not store a link preview account");
            AccountLookup::Missing
        }
    }
}

async fn lookup_stored_account(
    pool: &sqlx::PgPool,
    target: &AccountTarget,
    local_domain: &str,
) -> Option<AccountLookup> {
    let mut rows: Vec<AccountRow> = Vec::new();
    if let Ok(Some(row)) = accounts::by_uri(pool, &target.url).await {
        rows.push(row);
    }
    if let Some(username) = target.username.as_deref() {
        let domain = if target.host.eq_ignore_ascii_case(local_domain) {
            None
        } else {
            Some(target.host.as_str())
        };
        if let Ok(Some(row)) = accounts::by_handle(pool, username, domain).await {
            if !rows.iter().any(|seen| seen.id == row.id) {
                rows.push(row);
            }
        }
    }
    let row = rows.into_iter().next()?;
    Some(if row.deleted_at.is_some() || row.suspended_at.is_some() {
        AccountLookup::Hidden
    } else {
        AccountLookup::Found(Box::new(row))
    })
}

async fn resolve_status(state: &AppState, target: &StatusTarget) -> StatusLookup {
    let pool = state.store().pool();
    let mut row = match statuses::by_uri(pool, &target.url).await {
        Ok(row) => row,
        Err(error) => {
            tracing::warn!(url = %target.url, %error, "could not look up a status preview target");
            None
        }
    };
    if row.is_none() {
        let parsed = url::Url::parse(&target.url).ok();
        let local = target.host.eq_ignore_ascii_case(&state.instance().domain);
        if local {
            if let Some(id) = parsed.as_ref().and_then(last_status_id) {
                if let Ok(found) = statuses::by_id(pool, &id).await {
                    row = found;
                }
            }
        }
        if row.is_none() {
            if let Some(alternate) = parsed.as_ref().and_then(alternate_status_uri) {
                if let Ok(found) = statuses::by_uri(pool, &alternate).await {
                    row = found;
                }
            }
        }
    }
    let Some(row) = row else {
        return StatusLookup::Missing;
    };
    if !matches!(row.visibility.as_str(), "public" | "unlisted") || row.quarantined_at.is_some() {
        return StatusLookup::Hidden;
    }
    match statuses::public_hidden_status_ids(pool, std::slice::from_ref(&row.id), None).await {
        Ok(hidden) if hidden.contains(&row.id) => return StatusLookup::Hidden,
        Ok(_) => {}
        Err(error) => {
            tracing::warn!(status = %row.id, %error, "could not check a status preview target");
            return StatusLookup::Hidden;
        }
    }
    let account = match state.store().account(&row.account_id).await {
        Ok(Some(account)) if account.deleted_at.is_none() && account.suspended_at.is_none() => {
            account
        }
        Ok(_) => return StatusLookup::Hidden,
        Err(error) => {
            tracing::warn!(status = %row.id, %error, "could not read a status preview author");
            return StatusLookup::Missing;
        }
    };
    StatusLookup::Public(Box::new(row), Box::new(account))
}

fn last_status_id(parsed: &url::Url) -> Option<String> {
    parsed
        .path_segments()
        .and_then(|mut segments| segments.next_back())
        .map(str::trim)
        .filter(|segment| !segment.is_empty() && segment.len() <= 64)
        .map(str::to_owned)
}

/// The canonical ActivityPub URI behind a Mastodon public status URL, when it is one.
fn alternate_status_uri(parsed: &url::Url) -> Option<String> {
    let host = parsed.host_str()?.to_ascii_lowercase();
    let segments: Vec<&str> = parsed
        .path_segments()
        .into_iter()
        .flatten()
        .filter(|segment| !segment.is_empty())
        .collect();
    if segments.len() == 2 {
        if let Some(user) = segments[0].strip_prefix('@') {
            if !user.contains('@') {
                return Some(format!(
                    "https://{host}/users/{user}/statuses/{}",
                    segments[1]
                ));
            }
        }
    }
    None
}

/// The attachments a status preview carries, and the one used for the card's own image.
///
/// A sensitive target's body stays behind its warning, so its attachments are left out of
/// the preview the same way its content is; the web paint draws the warning instead.
async fn preview_media(state: &AppState, row: &StatusRow) -> Vec<cards::PreviewMedia> {
    if row.sensitive {
        return Vec::new();
    }
    let Ok(rows) = media::by_status(state.store().pool(), &row.id).await else {
        return Vec::new();
    };
    rows.into_iter()
        .take(PREVIEW_MEDIA_MAX)
        .map(|media| {
            let url = state
                .instance()
                .url(&format!("/media/{}/compressed", media.id));
            let preview_url = state
                .instance()
                .url(&format!("/media/{}/preview", media.id));
            cards::PreviewMedia {
                kind: MediaAttachmentDto::kind_name(&media.content_type).to_owned(),
                url,
                preview_url,
                description: (!media.description.is_empty()).then_some(media.description),
                blurhash: media.blurhash,
                sensitive: media.sensitive,
            }
        })
        .collect()
}

/// The custom emoji the previewed status declares, in the DTO's emoji shape.
async fn preview_emojis(state: &AppState, row: &StatusRow) -> Vec<serde_json::Value> {
    let mut emojis: Vec<nodus_server_store::statuses::StatusEmoji> =
        nodus_server_store::statuses::emojis_of(state.store().pool(), &row.id)
            .await
            .unwrap_or_default();
    if let Ok(extra) =
        nodus_server_store::statuses::reaction_emojis_of(state.store().pool(), &row.id).await
    {
        for emoji in extra {
            if !emojis.iter().any(|held| held.shortcode == emoji.shortcode) {
                emojis.push(emoji);
            }
        }
    }
    emojis
        .into_iter()
        .map(|emoji| crate::emoji::dto_entry_raw(&emoji.shortcode, &emoji.url))
        .collect()
}
