//! OpenAPI 3.1 specification and interactive Swagger UI for `nodus-backend`.
//!
//! Endpoints are grouped into clear architectural layers:
//! - **Nodus API**: Nodus's own open API endpoints
//! - **Compatibility — Mastodon**: Mastodon-compatible client API
//! - **Compatibility — Misskey**: Misskey-compatible client API
//! - **ActivityPub & Federation**: Open Fediverse server-to-server & discovery endpoints

use axum::extract::State;
use axum::response::Html;
use axum::routing::get;
use axum::{Json, Router};
use serde_json::{Value, json};

use crate::state::AppState;

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/api/openapi.json", get(spec))
        .route("/api/docs", get(swagger_ui))
}

/// `GET /api/openapi.json`
async fn spec(State(state): State<AppState>) -> Json<Value> {
    let base_url = format!("https://{}", state.instance().domain);
    let mut paths = serde_json::Map::new();
    let mut add = |path: &str, method: &str, tag: &str, summary: &str| {
        let entry = paths
            .entry(path.to_owned())
            .or_insert_with(|| Value::Object(serde_json::Map::new()));
        if let Value::Object(map) = entry {
            map.insert(
                method.to_owned(),
                json!({
                    "tags": [tag],
                    "summary": summary,
                    "responses": { "200": { "description": "OK" } }
                }),
            );
        }
    };

    // Nodus API
    add("/api/v1/meta", "get", "Nodus API", "Server capabilities and contract version");
    add("/api/v1/statuses/{id}/reaction", "put", "Nodus API", "Set emoji reaction (federated via ActivityPub EmojiReact)");
    add("/api/v1/statuses/{id}/reaction", "delete", "Nodus API", "Remove emoji reaction (federated via Undo EmojiReact)");
    add("/api/v1/statuses/{id}/reactions", "get", "Nodus API", "List emoji reaction counts on a status");
    add("/api/v1/libraries", "get", "Nodus API", "List user libraries");
    add("/api/v1/admin/accounts", "get", "Nodus API", "Moderation/Admin account listing");
    add("/api/v1/admin/reports", "get", "Nodus API", "Moderation reports queue");

    // Compatibility — Mastodon
    add("/api/v2/instance", "get", "Compatibility — Mastodon", "Instance metadata and configuration");
    add("/api/v1/accounts/verify_credentials", "get", "Compatibility — Mastodon", "Verify authenticated account");
    add("/api/v1/accounts/{id}", "get", "Compatibility — Mastodon", "Fetch account profile (triggers remote backfill if stale)");
    add("/api/v1/accounts/{id}/statuses", "get", "Compatibility — Mastodon", "Account statuses (triggers remote outbox backfill)");
    add("/api/v1/accounts/{id}/followers", "get", "Compatibility — Mastodon", "Account followers (with bounded remote AP backfill)");
    add("/api/v1/accounts/{id}/following", "get", "Compatibility — Mastodon", "Accounts followed (with bounded remote AP backfill)");
    add("/api/v1/timelines/home", "get", "Compatibility — Mastodon", "Home timeline");
    add("/api/v1/timelines/public", "get", "Compatibility — Mastodon", "Local or federated public timeline");
    add("/api/v1/statuses", "post", "Compatibility — Mastodon", "Publish a new status");
    add("/api/v1/statuses/{id}/context", "get", "Compatibility — Mastodon", "Thread ancestors and descendants (triggers remote thread crawl)");
    add("/api/v2/search", "get", "Compatibility — Mastodon", "Search accounts, statuses, and hashtags (supports resolve=true)");
    add("/api/v1/streaming", "get", "Compatibility — Mastodon", "Live user event stream (SSE)");
    add("/api/v1/push/subscription", "get", "Compatibility — Mastodon", "Current Web Push subscription");
    add("/api/v1/push/subscription", "post", "Compatibility — Mastodon", "Create Web Push subscription");
    add("/api/v1/push/subscription", "delete", "Compatibility — Mastodon", "Remove Web Push subscription");

    // Compatibility — Misskey
    add("/api/notes/timeline", "post", "Compatibility — Misskey", "Misskey home timeline");
    add("/api/notes/create", "post", "Compatibility — Misskey", "Publish a Misskey note");
    add("/api/notes/reactions/create", "post", "Compatibility — Misskey", "React to a note");
    add("/api/following/create", "post", "Compatibility — Misskey", "Follow a user");

    // ActivityPub & Federation
    add("/.well-known/webfinger", "get", "ActivityPub & Federation", "WebFinger acct: resource discovery");
    add("/.well-known/nodeinfo", "get", "ActivityPub & Federation", "NodeInfo discovery");
    add("/users/{username}", "get", "ActivityPub & Federation", "ActivityPub Person actor document");
    add("/users/{username}/inbox", "post", "ActivityPub & Federation", "Per-actor ActivityPub inbox");
    add("/users/{username}/outbox", "get", "ActivityPub & Federation", "Per-actor ActivityPub outbox collection");
    add("/users/{username}/followers", "get", "ActivityPub & Federation", "Actor followers collection");
    add("/users/{username}/following", "get", "ActivityPub & Federation", "Actor following collection");
    add("/inbox", "post", "ActivityPub & Federation", "Shared ActivityPub inbox");

    Json(json!({
        "openapi": "3.1.0",
        "info": {
            "title": "Nodus Open API",
            "version": env!("CARGO_PKG_VERSION"),
            "description": "Open decentralized Fediverse server API, separated into Nodus's own open API, Mastodon/Misskey compatibility layers, and ActivityPub federation."
        },
        "servers": [{ "url": base_url }],
        "tags": [
            { "name": "Nodus API", "description": "Nodus's own open API endpoints (capabilities, reactions, libraries, moderation, administration)." },
            { "name": "Compatibility — Mastodon", "description": "Mastodon-compatible client REST & streaming endpoints." },
            { "name": "Compatibility — Misskey", "description": "Misskey-compatible client RPC endpoints." },
            { "name": "ActivityPub & Federation", "description": "WebFinger, NodeInfo, Actor, Inbox/Outbox, and social graph collections." }
        ],
        "paths": Value::Object(paths)
    }))
}

/// `GET /api/docs` — interactive Swagger UI.
async fn swagger_ui() -> Html<&'static str> {
    Html(
        r#"<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Nodus Open API Docs</title>
  <link rel="stylesheet" href="https://unpkg.com/swagger-ui-dist@5/swagger-ui.css" />
</head>
<body>
  <div id="swagger-ui"></div>
  <script src="https://unpkg.com/swagger-ui-dist@5/swagger-ui-bundle.js"></script>
  <script>
    window.onload = () => {
      SwaggerUIBundle({ url: '/api/openapi.json', dom_id: '#swagger-ui', docExpansion: 'list' });
    };
  </script>
</body>
</html>"#,
    )
}
