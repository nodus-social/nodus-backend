//! The guarded outbound read for a generic preview card.
//!
//! Every request goes through [`crate::remote::outbound_client`], which resolves the host
//! once, refuses a private address and pins the connection to the address it checked.
//! Redirects are disabled by that client: a redirect target was never checked. The body
//! is capped at 512 KiB and the whole read runs inside the caller's shared budget.

use std::time::Duration as StdDuration;

use super::html_meta::{self, PageMetadata};
use crate::backfill::Budget;

/// The most HTML bytes read for metadata. The head lives well inside this.
const MAX_BODY_BYTES: usize = 512 * 1024;
/// The most time one metadata request may spend on a single response.
const FETCH_TIMEOUT: StdDuration = StdDuration::from_secs(4);
const ACCEPT: &str = "text/html, application/xhtml+xml, image/*;q=0.8, */*;q=0.1";

/// What a fetch returned, or that it could not complete.
pub(super) enum Fetched {
    Page(Box<PageMetadata>),
    Image,
    Other,
    Failed,
}

/// Fetches one URL and parses its HTML metadata when it is HTML.
pub(super) async fn fetch_url(url: &str, budget: &Budget) -> Fetched {
    if crate::activitypub::validate_remote_url(url).is_err() {
        return Fetched::Failed;
    }
    let Some(left) = budget.left() else {
        return Fetched::Failed;
    };
    let timeout = left.min(FETCH_TIMEOUT);
    let Ok(Ok(client)) =
        tokio::time::timeout(left, crate::remote::outbound_client(url, timeout)).await
    else {
        return Fetched::Failed;
    };
    let request = client.get(url).header(reqwest::header::ACCEPT, ACCEPT);
    let Some(left) = budget.left() else {
        return Fetched::Failed;
    };
    let Ok(Ok(response)) = tokio::time::timeout(left.min(timeout), request.send()).await else {
        return Fetched::Failed;
    };
    if !response.status().is_success() {
        return Fetched::Failed;
    }
    let content_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    if content_type.starts_with("image/") {
        return Fetched::Image;
    }
    if !content_type.is_empty()
        && content_type != "text/html"
        && content_type != "application/xhtml+xml"
    {
        return Fetched::Other;
    }
    let Some(bytes) = read_body_capped(response, budget).await else {
        return Fetched::Failed;
    };
    let text = String::from_utf8_lossy(&bytes);
    Fetched::Page(Box::new(html_meta::parse_metadata(&text, url)))
}

async fn read_body_capped(mut response: reqwest::Response, budget: &Budget) -> Option<Vec<u8>> {
    let mut bytes = Vec::new();
    loop {
        if bytes.len() >= MAX_BODY_BYTES {
            break;
        }
        let left = budget.left()?;
        match tokio::time::timeout(left, response.chunk()).await {
            Ok(Ok(Some(chunk))) => {
                let room = MAX_BODY_BYTES - bytes.len();
                if chunk.len() > room {
                    bytes.extend_from_slice(&chunk[..room]);
                    break;
                }
                bytes.extend_from_slice(&chunk);
            }
            Ok(Ok(None)) => break,
            _ => return None,
        }
    }
    Some(bytes)
}
