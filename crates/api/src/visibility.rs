//! Read-path moderation checks shared by account, profile and direct status handlers.
//!
//! The SQL predicates already live in the store's page queries; these helpers cover the
//! single-row paths that previously returned a cached remote account or status after a
//! suspend, an instance block or a viewer's personal domain block. Domain pauses and
//! silence keep their documented "direct link still resolves" behaviour.

use nodus_server_store::accounts::{self, AccountRow};
use nodus_server_store::statuses::StatusRow;

use crate::error::ApiResult;
use crate::state::AppState;

/// Whether an account row is hidden from a public/profile read for `viewer`.
///
/// A local account is hidden when deleted or suspended; a remote account also checks the
/// active remote-moderation suspend, an instance block of suspend severity, and the
/// viewer's own domain block. Silence, a domain pause and an authenticated viewer's own
/// relationship are intentionally not hidden here.
pub(crate) async fn account_viewable(
    state: &AppState,
    account: &AccountRow,
    viewer: Option<&str>,
) -> ApiResult<bool> {
    if account.deleted_at.is_some() || account.suspended_at.is_some() {
        return Ok(false);
    }
    if account.domain.is_none() {
        return Ok(true);
    }
    Ok(!accounts::remote_account_blocked(state.store().pool(), &account.id, viewer).await?)
}

/// Whether an account row may appear in a public listing such as search.
///
/// The listing gate is wider than [`account_viewable`]: silence, a paused domain and a
/// local silence also keep the account out. A resolved search result is still a search
/// result, so it passes through the same gate as the stored rows beside it.
pub(crate) async fn account_listable(
    state: &AppState,
    account: &AccountRow,
    viewer: Option<&str>,
) -> ApiResult<bool> {
    Ok(!accounts::public_listing_blocked(state.store().pool(), &account.id, viewer).await?)
}

/// Whether a stored status row's remote domain is suspended or blocked for `viewer`.
///
/// Local rows skip the extra lookup; their author's local suspension/deletion is already
/// checked by [`crate::statuses::can_view_for_viewer`]. Domain pauses and silence remain
/// readable by direct status URL, as documented for those moderation tools.
pub(crate) async fn status_domain_blocked(
    state: &AppState,
    row: &StatusRow,
    viewer: Option<&str>,
) -> ApiResult<bool> {
    if row.local {
        return Ok(false);
    }
    Ok(accounts::remote_account_blocked(state.store().pool(), &row.account_id, viewer).await?)
}
