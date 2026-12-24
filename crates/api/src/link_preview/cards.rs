//! Building the wire shapes for link preview cards.
//!
//! The generic and account/status forms share Mastodon's `PreviewCard` fields so an
//! ordinary client can ignore the extension keys and still paint a title, description
//! and image. `kind` says which richer shape is present: `"link"` for a web page,
//! `"account"` with a nested public `AccountDto`, or `"status"` with a compact public
//! status preview.

use serde::Serialize;

use nodus_server_store::accounts::AccountRow;
use nodus_server_store::statuses::StatusRow;

use crate::dto::AccountDto;
use crate::state::InstanceConfig;

use super::html_meta::{PageMetadata, DESCRIPTION_MAX_CHARS, TITLE_MAX_CHARS};

const STATUS_CARD_CONTENT_MAX_CHARS: usize = 1200;
const STATUS_CARD_TEXT_MAX_CHARS: usize = 300;

/// The card every DTO surface emits when a status has a preview.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct PreviewCard {
    pub url: String,
    pub title: String,
    pub description: String,
    #[serde(rename = "type")]
    pub card_type: String,
    pub author_name: String,
    pub author_url: String,
    pub provider_name: String,
    pub provider_url: String,
    pub html: String,
    pub width: i64,
    pub height: i64,
    pub image: Option<String>,
    pub image_description: Option<String>,
    pub embed_url: String,
    pub blurhash: Option<String>,
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub account: Option<AccountDto>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<StatusPreviewStatus>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub favicon: Option<String>,
}

/// The compact public status carried inside a `"status"` card.
///
/// A sensitive target omits `content` and `content_text` so a client cannot paint the
/// body outside the content warning; the top-level description carries the spoiler text
/// instead.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct StatusPreviewStatus {
    pub id: String,
    pub uri: String,
    pub url: String,
    pub created_at: chrono::DateTime<chrono::Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content_text: Option<String>,
    pub spoiler_text: String,
    pub sensitive: bool,
    pub visibility: String,
    pub account: AccountDto,
    /// The post's own attachments, so a status preview can show what the post carries.
    /// Absent on a sensitive target and when the post has no media.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub media_attachments: Vec<PreviewMedia>,
    /// Custom emoji the status and its author declare, so a preview card draws the same
    /// pictures in the snippet as the full post does.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub emojis: Vec<serde_json::Value>,
}

/// One attachment carried by a `"status"` preview card.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct PreviewMedia {
    #[serde(rename = "type")]
    pub kind: String,
    pub url: String,
    pub preview_url: String,
    pub description: Option<String>,
    pub blurhash: Option<String>,
    pub sensitive: bool,
}

impl PreviewCard {
    /// Serialises the card, falling back to the minimal shape on the impossible error.
    pub(super) fn to_json(&self) -> serde_json::Value {
        match serde_json::to_value(self) {
            Ok(value) => value,
            Err(error) => {
                tracing::warn!(%error, "could not serialise a link preview card");
                minimal_json(&self.url)
            }
        }
    }
}

fn minimal_json(url: &str) -> serde_json::Value {
    let (host, origin) = host_and_origin(url);
    serde_json::json!({
        "url": url,
        "title": host,
        "description": "",
        "type": "link",
        "author_name": "",
        "author_url": "",
        "provider_name": host,
        "provider_url": origin,
        "html": "",
        "width": 0,
        "height": 0,
        "image": null,
        "image_description": null,
        "embed_url": "",
        "blurhash": null,
        "kind": "link",
    })
}

fn host_and_origin(url: &str) -> (String, String) {
    let Ok(parsed) = url::Url::parse(url) else {
        return (String::new(), String::new());
    };
    let host = parsed.host_str().unwrap_or_default().to_ascii_lowercase();
    let origin = origin_of(&parsed);
    (host, origin)
}

fn origin_of(parsed: &url::Url) -> String {
    let mut origin = parsed.clone();
    origin.set_path("");
    origin.set_query(None);
    origin.set_fragment(None);
    origin.as_str().trim_end_matches('/').to_owned()
}

/// A card that shows only the URL's host, used on failed or metadata-free responses.
pub(super) fn fallback_card(url: &str) -> PreviewCard {
    let (host, origin) = host_and_origin(url);
    let title = if host.is_empty() {
        url.to_owned()
    } else {
        host.clone()
    };
    PreviewCard {
        url: url.to_owned(),
        title,
        description: String::new(),
        card_type: "link".to_owned(),
        author_name: String::new(),
        author_url: String::new(),
        provider_name: host,
        provider_url: origin,
        html: String::new(),
        width: 0,
        height: 0,
        image: None,
        image_description: None,
        embed_url: String::new(),
        blurhash: None,
        kind: "link".to_owned(),
        account: None,
        status: None,
        favicon: None,
    }
}

/// A card for a URL whose response itself was an image.
pub(super) fn image_card(url: &str) -> PreviewCard {
    let mut card = fallback_card(url);
    card.card_type = String::from("photo");
    card.image = Some(url.to_owned());
    card
}

/// A generic web preview built from parsed HTML metadata.
pub(super) fn page_card(fetched_url: &str, metadata: &PageMetadata) -> PreviewCard {
    let card_url = metadata.preferred_url(fetched_url);
    let (host, origin) = host_and_origin(&card_url);
    let (_, fetched_origin) = host_and_origin(fetched_url);
    let provider_url = if origin.is_empty() {
        fetched_origin
    } else {
        origin
    };
    let title = metadata.title.clone().unwrap_or_else(|| {
        if host.is_empty() {
            card_url.clone()
        } else {
            host.clone()
        }
    });
    let provider_name = metadata.site_name.clone().unwrap_or_else(|| {
        if host.is_empty() {
            card_url.clone()
        } else {
            host.clone()
        }
    });
    let (width, height) = (
        metadata.image_width.unwrap_or(0),
        metadata.image_height.unwrap_or(0),
    );
    PreviewCard {
        url: card_url,
        title,
        description: metadata.description.clone().unwrap_or_default(),
        card_type: page_card_type(metadata).to_owned(),
        author_name: metadata.author.clone().unwrap_or_default(),
        author_url: metadata.author_url.clone().unwrap_or_default(),
        provider_name,
        provider_url,
        html: String::new(),
        width,
        height,
        image: metadata.image.clone(),
        image_description: metadata.image_description.clone(),
        embed_url: String::new(),
        blurhash: None,
        kind: "link".to_owned(),
        account: None,
        status: None,
        favicon: metadata.favicon.clone(),
    }
}

fn page_card_type(metadata: &PageMetadata) -> &'static str {
    let og_type = metadata
        .og_type
        .as_deref()
        .unwrap_or_default()
        .to_ascii_lowercase();
    let player = metadata
        .twitter_card
        .as_deref()
        .is_some_and(|kind| kind.eq_ignore_ascii_case("player"));
    if og_type.starts_with("video") || player {
        "video"
    } else if og_type.starts_with("image") {
        "photo"
    } else {
        "link"
    }
}

/// A profile card built from a stored account. The nested account is the public DTO,
/// never the stored row with its keys and inbox.
pub(super) fn account_card(account: &AccountRow, instance: &InstanceConfig) -> PreviewCard {
    let dto = AccountDto::from_row(account, instance);
    let host = account
        .domain
        .clone()
        .unwrap_or_else(|| instance.domain.clone());
    let provider_url = match &account.domain {
        Some(_) => format!("https://{host}"),
        None => instance.base_url.clone(),
    };
    let title = if account.display_name.trim().is_empty() {
        format!("@{}", dto.acct)
    } else {
        truncate_chars(account.display_name.trim(), TITLE_MAX_CHARS)
    };
    let description = truncate_chars(
        &crate::html::plain_text(&account.note),
        DESCRIPTION_MAX_CHARS,
    );
    let image = (!dto.avatar.is_empty()).then(|| dto.avatar.clone());
    PreviewCard {
        url: dto.url.clone(),
        title: title.clone(),
        description,
        card_type: "link".to_owned(),
        author_name: title,
        author_url: dto.url.clone(),
        provider_name: host,
        provider_url,
        html: String::new(),
        width: 0,
        height: 0,
        image,
        image_description: None,
        embed_url: String::new(),
        blurhash: None,
        kind: "account".to_owned(),
        account: Some(dto),
        status: None,
        favicon: None,
    }
}

/// A status card built from a public stored post and its author.
pub(super) fn status_card(
    row: &StatusRow,
    account: &AccountRow,
    instance: &InstanceConfig,
    image: Option<String>,
    media_attachments: Vec<PreviewMedia>,
    emojis: Vec<serde_json::Value>,
) -> PreviewCard {
    let account_dto = AccountDto::from_row(account, instance);
    let url = crate::dto::status_url(row, account, instance, None);
    let uri = row.uri.clone().unwrap_or_else(|| url.clone());
    let title = if account.display_name.trim().is_empty() {
        format!("@{}", account_dto.acct)
    } else {
        truncate_chars(account.display_name.trim(), TITLE_MAX_CHARS)
    };
    let spoiler_text = truncate_chars(row.spoiler_text.trim(), TITLE_MAX_CHARS);
    let (content, content_text, description) = if row.sensitive {
        let description = truncate_chars(&spoiler_text, DESCRIPTION_MAX_CHARS);
        (None, None, description)
    } else {
        let content_text = truncate_chars(
            &crate::html::plain_text(&row.content_html),
            STATUS_CARD_TEXT_MAX_CHARS,
        );
        let content = crate::html::sanitize_html(&truncate_chars(
            &row.content_html,
            STATUS_CARD_CONTENT_MAX_CHARS,
        ));
        let description = truncate_chars(&content_text, DESCRIPTION_MAX_CHARS);
        (Some(content), Some(content_text), description)
    };
    let host = account
        .domain
        .clone()
        .unwrap_or_else(|| instance.domain.clone());
    let provider_url = match &account.domain {
        Some(_) => format!("https://{host}"),
        None => instance.base_url.clone(),
    };
    let preview = StatusPreviewStatus {
        id: row.id.clone(),
        uri,
        url: url.clone(),
        created_at: row.created_at,
        content,
        content_text,
        spoiler_text,
        sensitive: row.sensitive,
        visibility: row.visibility.clone(),
        account: account_dto.clone(),
        media_attachments,
        emojis,
    };
    PreviewCard {
        url: url.clone(),
        title: title.clone(),
        description,
        card_type: "link".to_owned(),
        author_name: title,
        author_url: account_dto.url.clone(),
        provider_name: host,
        provider_url,
        html: String::new(),
        width: 0,
        height: 0,
        image,
        image_description: None,
        embed_url: String::new(),
        blurhash: None,
        kind: "status".to_owned(),
        account: None,
        status: Some(preview),
        favicon: None,
    }
}

fn truncate_chars(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_owned();
    }
    let keep = max_chars.saturating_sub(3);
    let mut out: String = text.chars().take(keep).collect();
    out.push_str("...");
    out
}
