//! Quote-post parsing, target resolution and stored relation wiring.
//!
//! Peers express a quote in several fields (`quoteUrl`, `_misskey_quote`, `quoteUri` and
//! `quote`) and Misskey also repeats the quoted note as a `RE:` link inside the body. The
//! parsed URI is validated before anything is fetched, stored in `status_quote`, and the
//! duplicate inline link is removed from the rendered body so the client can draw a quote
//! card from the nested status instead.

mod content;
mod hydrate;
mod ingest;
mod parse;

#[cfg(test)]
mod tests;

pub(crate) use content::strip_quote_inline;
pub(crate) use hydrate::{attach_built, batch, single, strip_if_linked};
pub(crate) use ingest::{apply, QuoteFetch, INBOUND_QUOTE_BUDGET};
pub(crate) use parse::quote_uri;
