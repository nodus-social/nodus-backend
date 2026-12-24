//! Pure tests for link extraction, classification, metadata parsing and card shapes.

use std::time::Duration as StdDuration;

use serde_json::Value;

use crate::backfill::Budget;

use super::cards;
use super::extract::{self, AccountTarget, LinkTarget, StatusTarget};
use super::fetch::{self, Fetched};
use super::html_meta::{self, PageMetadata};

#[test]
fn extraction_prefers_the_first_meaningful_external_link() {
    let html = concat!(
        r#"<p><span class="h-card"><a class="u-url mention" href="https://remote.test/@alice">@alice</a></span>"#,
        r#"<a class="mention hashtag" href="https://social.test/tags/rust">#rust</a>"#,
        r#"<a href="/relative/path">relative</a>"#,
        r#"<a href="https://social.test/about">internal</a>"#,
        r#"<a href="https://cdn.test/media.png">media</a>"#,
        r#"see <a href="https://example.test/article?x=1&amp;y=2#section">the article</a> and"#,
        r#" <a href="https://example.test/article?x=1&amp;y=2">again</a></p>"#,
    );
    let excluded = ["https://cdn.test/media.png".to_owned()];
    let link = extract::extract_candidate(html, "", "social.test", &excluded).expect("candidate");
    assert_eq!(link.url, "https://example.test/article?x=1&y=2");
    assert_eq!(link.host, "example.test");
    assert!(matches!(link.target, LinkTarget::Web));
}

#[test]
fn bare_urls_are_trimmed_and_skipped_when_only_hashtags_or_media_remain() {
    let link = extract::extract_candidate(
        "<p>read https://example.test/path).</p>",
        "",
        "social.test",
        &[],
    )
    .expect("candidate");
    assert_eq!(link.url, "https://example.test/path");

    let only_hashtag = extract::extract_candidate(
        "<p>#rust https://example.test/tags/rust</p>",
        "",
        "social.test",
        &[],
    );
    assert!(
        only_hashtag.is_none(),
        "a hashtag path is not a preview target"
    );

    assert!(extract::extract_candidate(
        "<p><a href=\"https://example.test/tags/rust\">#rust</a></p>",
        "",
        "social.test",
        &[]
    )
    .is_none());

    let media = extract::extract_candidate(
        "<p><a href=\"https://cdn.test/a.png\">image</a></p>",
        "",
        "social.test",
        &["https://cdn.test/a.png".to_owned()],
    );
    assert!(media.is_none());
}

#[test]
fn local_profile_and_status_links_are_kept_while_other_internal_links_are_skipped() {
    let account =
        extract::extract_candidate("<p>https://social.test/@alice</p>", "", "social.test", &[])
            .expect("local account");
    assert!(matches!(account.target, LinkTarget::Account(_)));

    let status = extract::extract_candidate(
        "<p>https://social.test/@alice/01ABC</p>",
        "",
        "social.test",
        &[],
    )
    .expect("local status");
    assert!(matches!(status.target, LinkTarget::Status(_)));

    assert!(
        extract::extract_candidate("<p>https://social.test/about</p>", "", "social.test", &[])
            .is_none()
    );
}

#[test]
fn classification_covers_mastodon_misskey_and_nodus_shapes() {
    assert_eq!(
        extract::classify("https://mastodon.test/@alice"),
        Some(LinkTarget::Account(AccountTarget {
            url: "https://mastodon.test/@alice".to_owned(),
            username: Some("alice".to_owned()),
            host: "mastodon.test".to_owned(),
            via_handle: true,
        }))
    );
    assert_eq!(
        extract::classify("https://misskey.test/@alice@other.test"),
        Some(LinkTarget::Account(AccountTarget {
            url: "https://misskey.test/@alice@other.test".to_owned(),
            username: Some("alice".to_owned()),
            host: "other.test".to_owned(),
            via_handle: true,
        }))
    );
    assert_eq!(
        extract::classify("https://mastodon.test/users/alice"),
        Some(LinkTarget::Account(AccountTarget {
            url: "https://mastodon.test/users/alice".to_owned(),
            username: Some("alice".to_owned()),
            host: "mastodon.test".to_owned(),
            via_handle: false,
        }))
    );
    for url in [
        "https://mastodon.test/@alice/12345",
        "https://mastodon.test/users/alice/statuses/12345",
        "https://misskey.test/notes/abc123",
        "https://social.test/@alice@remote.test/01ABC",
    ] {
        let host = url::Url::parse(url)
            .expect("url")
            .host_str()
            .expect("host")
            .to_owned();
        assert_eq!(
            extract::classify(url),
            Some(LinkTarget::Status(StatusTarget {
                url: url.to_owned(),
                host,
            })),
            "{url}"
        );
    }
    assert_eq!(
        extract::classify("https://example.test/page"),
        Some(LinkTarget::Web)
    );
    assert_eq!(extract::classify("ftp://example.test/file"), None);
}

#[test]
fn metadata_prefers_open_graph_then_twitter_then_html_fallbacks() {
    let html = concat!(
        "<html><head>",
        r#"<title>Fallback &amp; Title</title>"#,
        r#"<meta property="og:title" content="OG &quot;Title&quot;">"#,
        r#"<meta name="description" content="Meta description">"#,
        r#"<meta property="og:description" content="OG desc &#x1F600;">"#,
        r#"<meta property="og:site_name" content="Example Site">"#,
        r#"<meta property="og:image" content="/img/card.png">"#,
        r#"<meta property="og:image:width" content="1200">"#,
        r#"<meta property="og:image:height" content="630">"#,
        r#"<meta property="og:image:alt" content="Card &amp; image">"#,
        r#"<meta property="og:type" content="article">"#,
        r#"<meta name="author" content="Alice">"#,
        r#"<link rel="canonical" href="./canonical">"#,
        r#"<link rel="icon" href="favicon.ico">"#,
        "</head><body></body></html>",
    );
    let meta = html_meta::parse_metadata(html, "https://example.test/posts/1");
    assert_eq!(meta.title.as_deref(), Some("OG \"Title\""));
    assert_eq!(meta.description.as_deref(), Some("OG desc 😀"));
    assert_eq!(meta.site_name.as_deref(), Some("Example Site"));
    assert_eq!(
        meta.image.as_deref(),
        Some("https://example.test/img/card.png")
    );
    assert_eq!(meta.image_width, Some(1200));
    assert_eq!(meta.image_height, Some(630));
    assert_eq!(meta.image_description.as_deref(), Some("Card & image"));
    assert_eq!(meta.author.as_deref(), Some("Alice"));
    assert_eq!(
        meta.favicon.as_deref(),
        Some("https://example.test/posts/favicon.ico")
    );
    assert_eq!(
        meta.canonical_url.as_deref(),
        Some("https://example.test/posts/canonical")
    );
    assert_eq!(
        meta.preferred_url("https://example.test/posts/1"),
        "https://example.test/posts/canonical"
    );
    assert_eq!(meta.og_type.as_deref(), Some("article"));
}

#[test]
fn twitter_metadata_is_the_fallback_and_relative_images_resolve() {
    let html = concat!(
        r#"<title>Plain</title>"#,
        r#"<meta name="description" content="D &amp; D">"#,
        r#"<meta property="twitter:title" content="Tw Title">"#,
        r#"<meta name="twitter:image" content="//cdn.test/x.jpg">"#,
        r#"<meta name="twitter:card" content="player">"#,
    );
    let meta = html_meta::parse_metadata(html, "https://example.test/page");
    assert_eq!(meta.title.as_deref(), Some("Tw Title"));
    assert_eq!(meta.description.as_deref(), Some("D & D"));
    assert_eq!(meta.image.as_deref(), Some("https://cdn.test/x.jpg"));
    assert_eq!(meta.twitter_card.as_deref(), Some("player"));
    assert_eq!(meta.canonical_url, None);
}

#[test]
fn malformed_html_and_entities_do_not_panic_or_leak_script_metadata() {
    let html = concat!(
        r#"<script>var x = "<meta property='og:title' content='Evil'>";</script>"#,
        r#"<!-- <meta property="og:title" content="Comment"> -->"#,
        r#"<meta property=og:title content="Safe &amp; Sound">"#,
        r#"<meta name=description content='single quoted &amp; fine'>"#,
        r#"<div class="unclosed"#,
    );
    let meta = html_meta::parse_metadata(html, "https://example.test/page");
    assert_eq!(meta.title.as_deref(), Some("Safe & Sound"));
    assert_eq!(meta.description.as_deref(), Some("single quoted & fine"));
    assert_eq!(meta.image, None);

    assert_eq!(
        html_meta::decode_entities("A &amp; B &#39;C&#x27; &lt;tag&gt; &unknown; &amp;lt;"),
        "A & B 'C' <tag> &unknown; &lt;"
    );
}

#[test]
fn unsafe_or_private_metadata_urls_are_dropped() {
    let html = concat!(
        r#"<meta property="og:image" content="http://127.0.0.1/x.png">"#,
        r#"<meta property="og:image" content="javascript:alert(1)">"#,
        r#"<meta property="og:url" content="https://10.0.0.1/page">"#,
        r#"<link rel="canonical" href="https://example.test/final">"#,
        r#"<link rel="canonical" href="https://example.test/other">"#,
    );
    let meta = html_meta::parse_metadata(html, "https://example.test/page");
    assert_eq!(meta.image, None);
    assert_eq!(meta.og_url, None);
    assert_eq!(
        meta.canonical_url.as_deref(),
        Some("https://example.test/final")
    );
}

#[test]
fn generic_cards_have_mastodon_fields_and_the_kind_discriminator() {
    let metadata = PageMetadata {
        title: Some("A page".to_owned()),
        description: Some("Description".to_owned()),
        site_name: Some("Example".to_owned()),
        canonical_url: Some("https://example.test/canonical".to_owned()),
        og_url: None,
        image: Some("https://example.test/card.png".to_owned()),
        image_width: Some(640),
        image_height: Some(480),
        image_description: Some("Card image".to_owned()),
        og_type: Some("video.movie".to_owned()),
        author: Some("Alice".to_owned()),
        author_url: Some("https://example.test/alice".to_owned()),
        favicon: Some("https://example.test/favicon.ico".to_owned()),
        twitter_card: None,
    };
    let card = cards::page_card("https://example.test/article", &metadata);
    let value = card.to_json();
    assert_eq!(value["url"], "https://example.test/canonical");
    assert_eq!(value["title"], "A page");
    assert_eq!(value["description"], "Description");
    assert_eq!(value["type"], "video");
    assert_eq!(value["kind"], "link");
    assert_eq!(value["provider_name"], "Example");
    assert_eq!(value["provider_url"], "https://example.test");
    assert_eq!(value["image"], "https://example.test/card.png");
    assert_eq!(value["image_description"], "Card image");
    assert_eq!(value["width"], 640);
    assert_eq!(value["height"], 480);
    assert_eq!(value["author_name"], "Alice");
    assert_eq!(value["author_url"], "https://example.test/alice");
    assert_eq!(value["favicon"], "https://example.test/favicon.ico");
    assert_eq!(value["html"], "");
    assert_eq!(value["embed_url"], "");
    assert!(value["blurhash"].is_null());
    assert!(value["account"].is_null());
    assert!(value["status"].is_null());

    let photo = cards::image_card("https://cdn.test/photo.jpg").to_json();
    assert_eq!(photo["type"], "photo");
    assert_eq!(photo["image"], "https://cdn.test/photo.jpg");

    let fallback = cards::fallback_card("https://example.test/path").to_json();
    assert_eq!(fallback["title"], "example.test");
    assert_eq!(fallback["provider_url"], "https://example.test");
    assert_eq!(fallback["kind"], "link");
    for key in [
        "url",
        "title",
        "description",
        "type",
        "author_name",
        "author_url",
        "provider_name",
        "provider_url",
        "html",
        "width",
        "height",
        "image",
        "image_description",
        "embed_url",
        "blurhash",
        "kind",
    ] {
        assert!(
            fallback.get(key).is_some(),
            "missing card key {key}: {fallback}"
        );
    }
}

#[tokio::test]
async fn the_metadata_fetch_refuses_loopback_and_private_targets_without_connecting() {
    let budget = Budget::start(StdDuration::from_secs(2));
    for url in [
        "https://127.0.0.1/page",
        "https://[::1]/page",
        "https://localhost/page",
        "https://10.0.0.5/page",
        "http://example.test/page",
    ] {
        let fetched = fetch::fetch_url(url, &budget).await;
        assert!(
            matches!(fetched, Fetched::Failed),
            "{url} must not be fetched"
        );
    }
}

#[test]
fn card_json_shape_is_serialisable() {
    let value: Value = cards::fallback_card("https://example.test/").to_json();
    assert!(value.is_object());
}

#[test]
fn host_gate_evicts_idle_gates_and_preserves_in_flight_saturation() {
    {
        let mut gates = super::HOST_GATES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        gates.clear();
    }
    let saturated = super::host_gate("saturated.test").expect("saturated host gate");
    let _permit_one = saturated
        .clone()
        .try_acquire_owned()
        .expect("first in-flight permit");
    let _permit_two = saturated
        .clone()
        .try_acquire_owned()
        .expect("second in-flight permit");
    assert_eq!(saturated.available_permits(), 0);

    for index in 0..super::MAX_TRACKED_HOSTS - 1 {
        assert!(
            super::host_gate(&format!("idle-{index}.test")).is_some(),
            "idle host {index} fits under the cap"
        );
    }
    assert_eq!(
        super::HOST_GATES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len(),
        super::MAX_TRACKED_HOSTS
    );

    let fresh = super::host_gate("fresh.test").expect("new host after idle eviction");
    assert_eq!(fresh.available_permits(), super::PER_HOST_PERMITS);
    let again = super::host_gate("saturated.test").expect("saturated host stays tracked");
    assert!(
        std::sync::Arc::ptr_eq(&saturated, &again),
        "an in-flight gate must not be replaced by a fresh semaphore"
    );
    assert_eq!(
        again.available_permits(),
        0,
        "the saturated host keeps both in-flight permits"
    );

    {
        let mut gates = super::HOST_GATES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        gates.clear();
    }
}
