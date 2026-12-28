//! OpenAPI 3.1 specification and interactive Swagger UI for `nodus-backend`.
//!
//! Documents **all** REST and streamable endpoints across the server, grouped into
//! clear architectural layers:
//! - **Nodus API**: Nodus's own open API endpoints
//! - **Streaming & Realtime**: SSE and WebSocket streaming endpoints
//! - **Compatibility — Mastodon**: Mastodon-compatible client REST API
//! - **Compatibility — Misskey**: Misskey-compatible client RPC & MiAuth API
//! - **ActivityPub & Federation**: Open Fediverse server-to-server & discovery endpoints
//! - **Auth & OAuth**: Authentication, sessions, 2FA, and OAuth2 endpoints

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

struct EndpointSpec {
    path: &'static str,
    method: &'static str,
    tag: &'static str,
    summary: &'static str,
    streaming: bool,
}

const ENDPOINTS: &[EndpointSpec] = &[
    EndpointSpec { path: "/api/docs", method: "get", tag: "Nodus API", summary: "GET /api/docs", streaming: false },
    EndpointSpec { path: "/api/openapi.json", method: "get", tag: "Nodus API", summary: "GET /api/openapi.json", streaming: false },
    EndpointSpec { path: "/api/v1/accounts/{id}/featured_tags", method: "get", tag: "Nodus API", summary: "GET /api/v1/accounts/{id}/featured_tags", streaming: false },
    EndpointSpec { path: "/api/v1/accounts/{id}/libraries", method: "get", tag: "Nodus API", summary: "GET /api/v1/accounts/{id}/libraries", streaming: false },
    EndpointSpec { path: "/api/v1/accounts/{id}/libraries/{slug}", method: "get", tag: "Nodus API", summary: "GET /api/v1/accounts/{id}/libraries/{slug}", streaming: false },
    EndpointSpec { path: "/api/v1/accounts/{id}/libraries/{slug}/items", method: "get", tag: "Nodus API", summary: "GET /api/v1/accounts/{id}/libraries/{slug}/items", streaming: false },
    EndpointSpec { path: "/api/v1/accounts/{id}/style_public", method: "get", tag: "Nodus API", summary: "GET /api/v1/accounts/{id}/style_public", streaming: false },
    EndpointSpec { path: "/api/v1/admin/accounts", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/accounts", streaming: false },
    EndpointSpec { path: "/api/v1/admin/accounts/bulk", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/accounts/bulk", streaming: false },
    EndpointSpec { path: "/api/v1/admin/accounts/export.csv", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/accounts/export.csv", streaming: false },
    EndpointSpec { path: "/api/v1/admin/accounts/{id}", method: "delete", tag: "Nodus API", summary: "DELETE /api/v1/admin/accounts/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/admin/accounts/{id}", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/accounts/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/admin/accounts/{id}/action", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/accounts/{id}/action", streaming: false },
    EndpointSpec { path: "/api/v1/admin/accounts/{id}/approve", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/accounts/{id}/approve", streaming: false },
    EndpointSpec { path: "/api/v1/admin/accounts/{id}/lossless", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/accounts/{id}/lossless", streaming: false },
    EndpointSpec { path: "/api/v1/admin/accounts/{id}/notes", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/accounts/{id}/notes", streaming: false },
    EndpointSpec { path: "/api/v1/admin/accounts/{id}/notes/{note_id}", method: "delete", tag: "Nodus API", summary: "DELETE /api/v1/admin/accounts/{id}/notes/{note_id}", streaming: false },
    EndpointSpec { path: "/api/v1/admin/accounts/{id}/reject", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/accounts/{id}/reject", streaming: false },
    EndpointSpec { path: "/api/v1/admin/accounts/{id}/role", method: "put", tag: "Nodus API", summary: "PUT /api/v1/admin/accounts/{id}/role", streaming: false },
    EndpointSpec { path: "/api/v1/admin/accounts/{id}/staff", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/accounts/{id}/staff", streaming: false },
    EndpointSpec { path: "/api/v1/admin/accounts/{id}/strikes", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/accounts/{id}/strikes", streaming: false },
    EndpointSpec { path: "/api/v1/admin/accounts/{id}/warn", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/accounts/{id}/warn", streaming: false },
    EndpointSpec { path: "/api/v1/admin/alerts", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/alerts", streaming: false },
    EndpointSpec { path: "/api/v1/admin/alerts/{id}/ack", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/alerts/{id}/ack", streaming: false },
    EndpointSpec { path: "/api/v1/admin/announcements", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/announcements", streaming: false },
    EndpointSpec { path: "/api/v1/admin/announcements", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/announcements", streaming: false },
    EndpointSpec { path: "/api/v1/admin/announcements/{id}", method: "delete", tag: "Nodus API", summary: "DELETE /api/v1/admin/announcements/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/admin/announcements/{id}", method: "put", tag: "Nodus API", summary: "PUT /api/v1/admin/announcements/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/admin/appeals", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/appeals", streaming: false },
    EndpointSpec { path: "/api/v1/admin/appeals/{id}/decide", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/appeals/{id}/decide", streaming: false },
    EndpointSpec { path: "/api/v1/admin/audit", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/audit", streaming: false },
    EndpointSpec { path: "/api/v1/admin/audit.csv", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/audit.csv", streaming: false },
    EndpointSpec { path: "/api/v1/admin/domain-blocks/export", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/domain-blocks/export", streaming: false },
    EndpointSpec { path: "/api/v1/admin/domain-blocks/import", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/domain-blocks/import", streaming: false },
    EndpointSpec { path: "/api/v1/admin/domain-blocks/subscriptions", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/domain-blocks/subscriptions", streaming: false },
    EndpointSpec { path: "/api/v1/admin/domain-blocks/subscriptions", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/domain-blocks/subscriptions", streaming: false },
    EndpointSpec { path: "/api/v1/admin/domain-blocks/subscriptions/{id}", method: "delete", tag: "Nodus API", summary: "DELETE /api/v1/admin/domain-blocks/subscriptions/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/admin/domain-blocks/subscriptions/{id}/sync", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/domain-blocks/subscriptions/{id}/sync", streaming: false },
    EndpointSpec { path: "/api/v1/admin/domain_allows", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/domain_allows", streaming: false },
    EndpointSpec { path: "/api/v1/admin/domain_allows", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/domain_allows", streaming: false },
    EndpointSpec { path: "/api/v1/admin/domain_allows/{id}", method: "delete", tag: "Nodus API", summary: "DELETE /api/v1/admin/domain_allows/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/admin/domain_blocks", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/domain_blocks", streaming: false },
    EndpointSpec { path: "/api/v1/admin/domain_blocks", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/domain_blocks", streaming: false },
    EndpointSpec { path: "/api/v1/admin/domain_blocks/import", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/domain_blocks/import", streaming: false },
    EndpointSpec { path: "/api/v1/admin/domain_blocks/{id}", method: "delete", tag: "Nodus API", summary: "DELETE /api/v1/admin/domain_blocks/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/admin/domain_blocks/{id}", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/domain_blocks/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/admin/domain_blocks/{id}", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/domain_blocks/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/admin/domain_blocks/{id}", method: "put", tag: "Nodus API", summary: "PUT /api/v1/admin/domain_blocks/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/admin/email_domain_blocks", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/email_domain_blocks", streaming: false },
    EndpointSpec { path: "/api/v1/admin/email_domain_blocks", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/email_domain_blocks", streaming: false },
    EndpointSpec { path: "/api/v1/admin/email_domain_blocks/{id}", method: "delete", tag: "Nodus API", summary: "DELETE /api/v1/admin/email_domain_blocks/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/admin/escalation", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/escalation", streaming: false },
    EndpointSpec { path: "/api/v1/admin/escalation", method: "put", tag: "Nodus API", summary: "PUT /api/v1/admin/escalation", streaming: false },
    EndpointSpec { path: "/api/v1/admin/federation/actors/{actor_uri}", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/federation/actors/{actor_uri}", streaming: false },
    EndpointSpec { path: "/api/v1/admin/federation/deliveries", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/federation/deliveries", streaming: false },
    EndpointSpec { path: "/api/v1/admin/federation/deliveries/retry-failed", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/federation/deliveries/retry-failed", streaming: false },
    EndpointSpec { path: "/api/v1/admin/federation/deliveries/{id}/retry", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/federation/deliveries/{id}/retry", streaming: false },
    EndpointSpec { path: "/api/v1/admin/federation/domain-pauses", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/federation/domain-pauses", streaming: false },
    EndpointSpec { path: "/api/v1/admin/federation/domain-pauses", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/federation/domain-pauses", streaming: false },
    EndpointSpec { path: "/api/v1/admin/federation/domain-pauses/{domain}", method: "delete", tag: "Nodus API", summary: "DELETE /api/v1/admin/federation/domain-pauses/{domain}", streaming: false },
    EndpointSpec { path: "/api/v1/admin/federation/domain-pauses/{domain}", method: "put", tag: "Nodus API", summary: "PUT /api/v1/admin/federation/domain-pauses/{domain}", streaming: false },
    EndpointSpec { path: "/api/v1/admin/federation/forwarded", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/federation/forwarded", streaming: false },
    EndpointSpec { path: "/api/v1/admin/federation/remote-accounts", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/federation/remote-accounts", streaming: false },
    EndpointSpec { path: "/api/v1/admin/federation/remote-accounts/{actor_uri}", method: "delete", tag: "Nodus API", summary: "DELETE /api/v1/admin/federation/remote-accounts/{actor_uri}", streaming: false },
    EndpointSpec { path: "/api/v1/admin/federation/remote-accounts/{actor_uri}", method: "put", tag: "Nodus API", summary: "PUT /api/v1/admin/federation/remote-accounts/{actor_uri}", streaming: false },
    EndpointSpec { path: "/api/v1/admin/federation/remote-blocks", method: "delete", tag: "Nodus API", summary: "DELETE /api/v1/admin/federation/remote-blocks", streaming: false },
    EndpointSpec { path: "/api/v1/admin/federation/remote-blocks", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/federation/remote-blocks", streaming: false },
    EndpointSpec { path: "/api/v1/admin/flags", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/flags", streaming: false },
    EndpointSpec { path: "/api/v1/admin/flags/{id}/resolve", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/flags/{id}/resolve", streaming: false },
    EndpointSpec { path: "/api/v1/admin/ip_blocks", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/ip_blocks", streaming: false },
    EndpointSpec { path: "/api/v1/admin/ip_blocks", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/ip_blocks", streaming: false },
    EndpointSpec { path: "/api/v1/admin/ip_blocks/{id}", method: "delete", tag: "Nodus API", summary: "DELETE /api/v1/admin/ip_blocks/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/admin/ip_blocks/{id}", method: "put", tag: "Nodus API", summary: "PUT /api/v1/admin/ip_blocks/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/admin/measures", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/measures", streaming: false },
    EndpointSpec { path: "/api/v1/admin/media/quarantined", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/media/quarantined", streaming: false },
    EndpointSpec { path: "/api/v1/admin/media/{id}/quarantine", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/media/{id}/quarantine", streaming: false },
    EndpointSpec { path: "/api/v1/admin/meta", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/meta", streaming: false },
    EndpointSpec { path: "/api/v1/admin/moderation-rules", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/moderation-rules", streaming: false },
    EndpointSpec { path: "/api/v1/admin/moderation-rules", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/moderation-rules", streaming: false },
    EndpointSpec { path: "/api/v1/admin/moderation-rules/{id}", method: "delete", tag: "Nodus API", summary: "DELETE /api/v1/admin/moderation-rules/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/admin/moderation-rules/{id}", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/moderation-rules/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/admin/moderation-rules/{id}", method: "put", tag: "Nodus API", summary: "PUT /api/v1/admin/moderation-rules/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/admin/moderation-rules/{id}/dry-run", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/moderation-rules/{id}/dry-run", streaming: false },
    EndpointSpec { path: "/api/v1/admin/overview", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/overview", streaming: false },
    EndpointSpec { path: "/api/v1/admin/relays", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/relays", streaming: false },
    EndpointSpec { path: "/api/v1/admin/relays", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/relays", streaming: false },
    EndpointSpec { path: "/api/v1/admin/relays/{id}", method: "delete", tag: "Nodus API", summary: "DELETE /api/v1/admin/relays/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/admin/reports", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/reports", streaming: false },
    EndpointSpec { path: "/api/v1/admin/reports/bulk", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/reports/bulk", streaming: false },
    EndpointSpec { path: "/api/v1/admin/reports/export.csv", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/reports/export.csv", streaming: false },
    EndpointSpec { path: "/api/v1/admin/reports/{id}", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/reports/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/admin/reports/{id}/assign", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/reports/{id}/assign", streaming: false },
    EndpointSpec { path: "/api/v1/admin/reports/{id}/forward", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/reports/{id}/forward", streaming: false },
    EndpointSpec { path: "/api/v1/admin/reports/{id}/forward", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/reports/{id}/forward", streaming: false },
    EndpointSpec { path: "/api/v1/admin/reports/{id}/reopen", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/reports/{id}/reopen", streaming: false },
    EndpointSpec { path: "/api/v1/admin/reports/{id}/resolve", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/reports/{id}/resolve", streaming: false },
    EndpointSpec { path: "/api/v1/admin/rules", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/rules", streaming: false },
    EndpointSpec { path: "/api/v1/admin/rules", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/rules", streaming: false },
    EndpointSpec { path: "/api/v1/admin/rules/{id}", method: "delete", tag: "Nodus API", summary: "DELETE /api/v1/admin/rules/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/admin/rules/{id}", method: "put", tag: "Nodus API", summary: "PUT /api/v1/admin/rules/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/admin/scanner_assets", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/scanner_assets", streaming: false },
    EndpointSpec { path: "/api/v1/admin/scanner_assets", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/scanner_assets", streaming: false },
    EndpointSpec { path: "/api/v1/admin/scanner_assets/{id}", method: "delete", tag: "Nodus API", summary: "DELETE /api/v1/admin/scanner_assets/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/admin/scanner_assets/{id}/download", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/scanner_assets/{id}/download", streaming: false },
    EndpointSpec { path: "/api/v1/admin/scanner_rules/{id}", method: "delete", tag: "Nodus API", summary: "DELETE /api/v1/admin/scanner_rules/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/admin/scanners", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/scanners", streaming: false },
    EndpointSpec { path: "/api/v1/admin/scanners", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/scanners", streaming: false },
    EndpointSpec { path: "/api/v1/admin/scanners/{id}", method: "delete", tag: "Nodus API", summary: "DELETE /api/v1/admin/scanners/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/admin/scanners/{id}", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/scanners/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/admin/scanners/{id}", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/scanners/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/admin/scanners/{id}", method: "put", tag: "Nodus API", summary: "PUT /api/v1/admin/scanners/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/admin/scanners/{id}/refresh", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/scanners/{id}/refresh", streaming: false },
    EndpointSpec { path: "/api/v1/admin/scanners/{id}/rules", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/scanners/{id}/rules", streaming: false },
    EndpointSpec { path: "/api/v1/admin/scanners/{id}/rules", method: "put", tag: "Nodus API", summary: "PUT /api/v1/admin/scanners/{id}/rules", streaming: false },
    EndpointSpec { path: "/api/v1/admin/scans", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/scans", streaming: false },
    EndpointSpec { path: "/api/v1/admin/scans", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/scans", streaming: false },
    EndpointSpec { path: "/api/v1/admin/settings/export", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/settings/export", streaming: false },
    EndpointSpec { path: "/api/v1/admin/settings/import", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/settings/import", streaming: false },
    EndpointSpec { path: "/api/v1/admin/stats", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/stats", streaming: false },
    EndpointSpec { path: "/api/v1/admin/warning_presets", method: "get", tag: "Nodus API", summary: "GET /api/v1/admin/warning_presets", streaming: false },
    EndpointSpec { path: "/api/v1/admin/warning_presets", method: "post", tag: "Nodus API", summary: "POST /api/v1/admin/warning_presets", streaming: false },
    EndpointSpec { path: "/api/v1/admin/warning_presets/{id}", method: "delete", tag: "Nodus API", summary: "DELETE /api/v1/admin/warning_presets/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/admin/warning_presets/{id}", method: "put", tag: "Nodus API", summary: "PUT /api/v1/admin/warning_presets/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/appeals", method: "get", tag: "Nodus API", summary: "GET /api/v1/appeals", streaming: false },
    EndpointSpec { path: "/api/v1/appeals", method: "post", tag: "Nodus API", summary: "POST /api/v1/appeals", streaming: false },
    EndpointSpec { path: "/api/v1/auth/sessions", method: "delete", tag: "Nodus API", summary: "DELETE /api/v1/auth/sessions", streaming: false },
    EndpointSpec { path: "/api/v1/auth/sessions", method: "get", tag: "Nodus API", summary: "GET /api/v1/auth/sessions", streaming: false },
    EndpointSpec { path: "/api/v1/auth/sessions/{id}", method: "delete", tag: "Nodus API", summary: "DELETE /api/v1/auth/sessions/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/directory", method: "get", tag: "Nodus API", summary: "GET /api/v1/directory", streaming: false },
    EndpointSpec { path: "/api/v1/featured_tags", method: "get", tag: "Nodus API", summary: "GET /api/v1/featured_tags", streaming: false },
    EndpointSpec { path: "/api/v1/featured_tags", method: "post", tag: "Nodus API", summary: "POST /api/v1/featured_tags", streaming: false },
    EndpointSpec { path: "/api/v1/featured_tags/suggestions", method: "get", tag: "Nodus API", summary: "GET /api/v1/featured_tags/suggestions", streaming: false },
    EndpointSpec { path: "/api/v1/featured_tags/{id}", method: "delete", tag: "Nodus API", summary: "DELETE /api/v1/featured_tags/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/instance/languages", method: "get", tag: "Nodus API", summary: "GET /api/v1/instance/languages", streaming: false },
    EndpointSpec { path: "/api/v1/instance/rules", method: "get", tag: "Nodus API", summary: "GET /api/v1/instance/rules", streaming: false },
    EndpointSpec { path: "/api/v1/libraries", method: "get", tag: "Nodus API", summary: "GET /api/v1/libraries", streaming: false },
    EndpointSpec { path: "/api/v1/libraries", method: "post", tag: "Nodus API", summary: "POST /api/v1/libraries", streaming: false },
    EndpointSpec { path: "/api/v1/libraries/{id}", method: "delete", tag: "Nodus API", summary: "DELETE /api/v1/libraries/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/libraries/{id}", method: "get", tag: "Nodus API", summary: "GET /api/v1/libraries/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/libraries/{id}", method: "patch", tag: "Nodus API", summary: "PATCH /api/v1/libraries/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/libraries/{id}/items", method: "get", tag: "Nodus API", summary: "GET /api/v1/libraries/{id}/items", streaming: false },
    EndpointSpec { path: "/api/v1/libraries/{id}/items", method: "post", tag: "Nodus API", summary: "POST /api/v1/libraries/{id}/items", streaming: false },
    EndpointSpec { path: "/api/v1/libraries/{id}/items", method: "put", tag: "Nodus API", summary: "PUT /api/v1/libraries/{id}/items", streaming: false },
    EndpointSpec { path: "/api/v1/libraries/{id}/items/{position}", method: "delete", tag: "Nodus API", summary: "DELETE /api/v1/libraries/{id}/items/{position}", streaming: false },
    EndpointSpec { path: "/api/v1/libraries/{id}/progress", method: "get", tag: "Nodus API", summary: "GET /api/v1/libraries/{id}/progress", streaming: false },
    EndpointSpec { path: "/api/v1/libraries/{id}/progress", method: "put", tag: "Nodus API", summary: "PUT /api/v1/libraries/{id}/progress", streaming: false },
    EndpointSpec { path: "/api/v1/meta", method: "get", tag: "Nodus API", summary: "GET /api/v1/meta", streaming: false },
    EndpointSpec { path: "/api/v1/nodus/account/metadata", method: "delete", tag: "Nodus API", summary: "DELETE /api/v1/nodus/account/metadata", streaming: false },
    EndpointSpec { path: "/api/v1/nodus/account/metadata", method: "get", tag: "Nodus API", summary: "GET /api/v1/nodus/account/metadata", streaming: false },
    EndpointSpec { path: "/api/v1/nodus/account/metadata", method: "patch", tag: "Nodus API", summary: "PATCH /api/v1/nodus/account/metadata", streaming: false },
    EndpointSpec { path: "/api/v1/nodus/account/metadata", method: "put", tag: "Nodus API", summary: "PUT /api/v1/nodus/account/metadata", streaming: false },
    EndpointSpec { path: "/api/v1/nodus/account/metadata/{key}", method: "delete", tag: "Nodus API", summary: "DELETE /api/v1/nodus/account/metadata/{key}", streaming: false },
    EndpointSpec { path: "/api/v1/nodus/account/metadata/{key}", method: "get", tag: "Nodus API", summary: "GET /api/v1/nodus/account/metadata/{key}", streaming: false },
    EndpointSpec { path: "/api/v1/nodus/account/metadata/{key}", method: "put", tag: "Nodus API", summary: "PUT /api/v1/nodus/account/metadata/{key}", streaming: false },
    EndpointSpec { path: "/api/v1/nodus/account/role", method: "get", tag: "Nodus API", summary: "GET /api/v1/nodus/account/role", streaming: false },
    EndpointSpec { path: "/api/v1/nodus/batch", method: "post", tag: "Nodus API", summary: "POST /api/v1/nodus/batch", streaming: false },
    EndpointSpec { path: "/api/v1/nodus/capabilities", method: "get", tag: "Nodus API", summary: "GET /api/v1/nodus/capabilities", streaming: false },
    EndpointSpec { path: "/api/v1/nodus/sync/diff", method: "post", tag: "Nodus API", summary: "POST /api/v1/nodus/sync/diff", streaming: false },
    EndpointSpec { path: "/api/v1/nodus/sync/root", method: "get", tag: "Nodus API", summary: "GET /api/v1/nodus/sync/root", streaming: false },
    EndpointSpec { path: "/api/v1/oauth/authorizations", method: "get", tag: "Nodus API", summary: "GET /api/v1/oauth/authorizations", streaming: false },
    EndpointSpec { path: "/api/v1/oauth/authorizations/{id}", method: "delete", tag: "Nodus API", summary: "DELETE /api/v1/oauth/authorizations/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/reports", method: "post", tag: "Nodus API", summary: "POST /api/v1/reports", streaming: false },
    EndpointSpec { path: "/api/v1/scan/nodes/{id}/asset", method: "get", tag: "Nodus API", summary: "GET /api/v1/scan/nodes/{id}/asset", streaming: false },
    EndpointSpec { path: "/api/v1/scan/nodes/{id}/config", method: "get", tag: "Nodus API", summary: "GET /api/v1/scan/nodes/{id}/config", streaming: false },
    EndpointSpec { path: "/api/v1/style/public", method: "put", tag: "Nodus API", summary: "PUT /api/v1/style/public", streaming: false },
    EndpointSpec { path: "/api/v2/admin/accounts", method: "get", tag: "Nodus API", summary: "GET /api/v2/admin/accounts", streaming: false },
    EndpointSpec { path: "/favicon.ico", method: "get", tag: "Nodus API", summary: "GET /favicon.ico", streaming: false },
    EndpointSpec { path: "/healthz", method: "get", tag: "Nodus API", summary: "GET /healthz", streaming: false },
    EndpointSpec { path: "/icon.png", method: "get", tag: "Nodus API", summary: "GET /icon.png", streaming: false },
    EndpointSpec { path: "/icon.svg", method: "get", tag: "Nodus API", summary: "GET /icon.svg", streaming: false },
    EndpointSpec { path: "/media/thumbnail.png", method: "get", tag: "Nodus API", summary: "GET /media/thumbnail.png", streaming: false },
    EndpointSpec { path: "/readyz", method: "get", tag: "Nodus API", summary: "GET /readyz", streaming: false },
    EndpointSpec { path: "/api/v1/nodus/events", method: "get", tag: "Streaming & Realtime", summary: "Nodus realtime event stream", streaming: true },
    EndpointSpec { path: "/api/v1/streaming", method: "get", tag: "Streaming & Realtime", summary: "Mastodon-compatible realtime event stream (SSE / WebSocket)", streaming: true },
    EndpointSpec { path: "/streaming", method: "get", tag: "Streaming & Realtime", summary: "Misskey WebSocket event stream (Upgrade: websocket)", streaming: true },
    EndpointSpec { path: "/api/v1/accounts/aliases", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/accounts/aliases", streaming: false },
    EndpointSpec { path: "/api/v1/accounts/aliases", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/accounts/aliases", streaming: false },
    EndpointSpec { path: "/api/v1/accounts/aliases/{id}", method: "delete", tag: "Compatibility — Mastodon", summary: "DELETE /api/v1/accounts/aliases/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/accounts/lookup", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/accounts/lookup", streaming: false },
    EndpointSpec { path: "/api/v1/accounts/move", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/accounts/move", streaming: false },
    EndpointSpec { path: "/api/v1/accounts/relationships", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/accounts/relationships", streaming: false },
    EndpointSpec { path: "/api/v1/accounts/update_credentials", method: "patch", tag: "Compatibility — Mastodon", summary: "PATCH /api/v1/accounts/update_credentials", streaming: false },
    EndpointSpec { path: "/api/v1/accounts/update_credentials", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/accounts/update_credentials", streaming: false },
    EndpointSpec { path: "/api/v1/accounts/verify_credentials", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/accounts/verify_credentials", streaming: false },
    EndpointSpec { path: "/api/v1/accounts/{id}", method: "delete", tag: "Compatibility — Mastodon", summary: "DELETE /api/v1/accounts/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/accounts/{id}", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/accounts/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/accounts/{id}/block", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/accounts/{id}/block", streaming: false },
    EndpointSpec { path: "/api/v1/accounts/{id}/export", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/accounts/{id}/export", streaming: false },
    EndpointSpec { path: "/api/v1/accounts/{id}/follow", method: "delete", tag: "Compatibility — Mastodon", summary: "DELETE /api/v1/accounts/{id}/follow", streaming: false },
    EndpointSpec { path: "/api/v1/accounts/{id}/follow", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/accounts/{id}/follow", streaming: false },
    EndpointSpec { path: "/api/v1/accounts/{id}/followers", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/accounts/{id}/followers", streaming: false },
    EndpointSpec { path: "/api/v1/accounts/{id}/following", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/accounts/{id}/following", streaming: false },
    EndpointSpec { path: "/api/v1/accounts/{id}/mute", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/accounts/{id}/mute", streaming: false },
    EndpointSpec { path: "/api/v1/accounts/{id}/statuses", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/accounts/{id}/statuses", streaming: false },
    EndpointSpec { path: "/api/v1/accounts/{id}/unblock", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/accounts/{id}/unblock", streaming: false },
    EndpointSpec { path: "/api/v1/accounts/{id}/undelete", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/accounts/{id}/undelete", streaming: false },
    EndpointSpec { path: "/api/v1/accounts/{id}/unfollow", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/accounts/{id}/unfollow", streaming: false },
    EndpointSpec { path: "/api/v1/accounts/{id}/unmute", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/accounts/{id}/unmute", streaming: false },
    EndpointSpec { path: "/api/v1/announcements", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/announcements", streaming: false },
    EndpointSpec { path: "/api/v1/announcements/{id}/dismiss", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/announcements/{id}/dismiss", streaming: false },
    EndpointSpec { path: "/api/v1/apps", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/apps", streaming: false },
    EndpointSpec { path: "/api/v1/blocks", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/blocks", streaming: false },
    EndpointSpec { path: "/api/v1/bookmarks", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/bookmarks", streaming: false },
    EndpointSpec { path: "/api/v1/conversations", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/conversations", streaming: false },
    EndpointSpec { path: "/api/v1/conversations/{id}/mute", method: "delete", tag: "Compatibility — Mastodon", summary: "DELETE /api/v1/conversations/{id}/mute", streaming: false },
    EndpointSpec { path: "/api/v1/conversations/{id}/mute", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/conversations/{id}/mute", streaming: false },
    EndpointSpec { path: "/api/v1/conversations/{id}/read", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/conversations/{id}/read", streaming: false },
    EndpointSpec { path: "/api/v1/custom_emojis", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/custom_emojis", streaming: false },
    EndpointSpec { path: "/api/v1/domain_blocks", method: "delete", tag: "Compatibility — Mastodon", summary: "DELETE /api/v1/domain_blocks", streaming: false },
    EndpointSpec { path: "/api/v1/domain_blocks", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/domain_blocks", streaming: false },
    EndpointSpec { path: "/api/v1/domain_blocks", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/domain_blocks", streaming: false },
    EndpointSpec { path: "/api/v1/favourites", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/favourites", streaming: false },
    EndpointSpec { path: "/api/v1/filters", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/filters", streaming: false },
    EndpointSpec { path: "/api/v1/filters", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/filters", streaming: false },
    EndpointSpec { path: "/api/v1/filters/{id}", method: "delete", tag: "Compatibility — Mastodon", summary: "DELETE /api/v1/filters/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/filters/{id}", method: "put", tag: "Compatibility — Mastodon", summary: "PUT /api/v1/filters/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/follow_requests", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/follow_requests", streaming: false },
    EndpointSpec { path: "/api/v1/follow_requests/{id}/authorize", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/follow_requests/{id}/authorize", streaming: false },
    EndpointSpec { path: "/api/v1/follow_requests/{id}/reject", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/follow_requests/{id}/reject", streaming: false },
    EndpointSpec { path: "/api/v1/instance", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/instance", streaming: false },
    EndpointSpec { path: "/api/v1/lists", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/lists", streaming: false },
    EndpointSpec { path: "/api/v1/lists", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/lists", streaming: false },
    EndpointSpec { path: "/api/v1/lists/{id}", method: "delete", tag: "Compatibility — Mastodon", summary: "DELETE /api/v1/lists/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/lists/{id}", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/lists/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/lists/{id}", method: "put", tag: "Compatibility — Mastodon", summary: "PUT /api/v1/lists/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/lists/{id}/accounts", method: "delete", tag: "Compatibility — Mastodon", summary: "DELETE /api/v1/lists/{id}/accounts", streaming: false },
    EndpointSpec { path: "/api/v1/lists/{id}/accounts", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/lists/{id}/accounts", streaming: false },
    EndpointSpec { path: "/api/v1/lists/{id}/accounts", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/lists/{id}/accounts", streaming: false },
    EndpointSpec { path: "/api/v1/markers", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/markers", streaming: false },
    EndpointSpec { path: "/api/v1/markers", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/markers", streaming: false },
    EndpointSpec { path: "/api/v1/media", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/media", streaming: false },
    EndpointSpec { path: "/api/v1/media/library", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/media/library", streaming: false },
    EndpointSpec { path: "/api/v1/media/library/{id}", method: "delete", tag: "Compatibility — Mastodon", summary: "DELETE /api/v1/media/library/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/media/{id}", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/media/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/media/{id}", method: "put", tag: "Compatibility — Mastodon", summary: "PUT /api/v1/media/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/mutes", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/mutes", streaming: false },
    EndpointSpec { path: "/api/v1/notifications", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/notifications", streaming: false },
    EndpointSpec { path: "/api/v1/notifications/clear", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/notifications/clear", streaming: false },
    EndpointSpec { path: "/api/v1/notifications/{id}", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/notifications/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/notifications/{id}", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/notifications/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/notifications/{id}/dismiss", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/notifications/{id}/dismiss", streaming: false },
    EndpointSpec { path: "/api/v1/pages/profile/{id}", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/pages/profile/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/pages/status/{id}", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/pages/status/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/polls/{id}", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/polls/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/polls/{id}/votes", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/polls/{id}/votes", streaming: false },
    EndpointSpec { path: "/api/v1/preferences", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/preferences", streaming: false },
    EndpointSpec { path: "/api/v1/preferences", method: "put", tag: "Compatibility — Mastodon", summary: "PUT /api/v1/preferences", streaming: false },
    EndpointSpec { path: "/api/v1/push/subscription", method: "delete", tag: "Compatibility — Mastodon", summary: "DELETE /api/v1/push/subscription", streaming: false },
    EndpointSpec { path: "/api/v1/push/subscription", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/push/subscription", streaming: false },
    EndpointSpec { path: "/api/v1/push/subscription", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/push/subscription", streaming: false },
    EndpointSpec { path: "/api/v1/push/subscription", method: "put", tag: "Compatibility — Mastodon", summary: "PUT /api/v1/push/subscription", streaming: false },
    EndpointSpec { path: "/api/v1/scheduled_statuses", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/scheduled_statuses", streaming: false },
    EndpointSpec { path: "/api/v1/scheduled_statuses/{id}", method: "delete", tag: "Compatibility — Mastodon", summary: "DELETE /api/v1/scheduled_statuses/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/search", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/search", streaming: false },
    EndpointSpec { path: "/api/v1/statuses", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/statuses", streaming: false },
    EndpointSpec { path: "/api/v1/statuses/{id}", method: "delete", tag: "Compatibility — Mastodon", summary: "DELETE /api/v1/statuses/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/statuses/{id}", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/statuses/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/statuses/{id}/bookmark", method: "delete", tag: "Compatibility — Mastodon", summary: "DELETE /api/v1/statuses/{id}/bookmark", streaming: false },
    EndpointSpec { path: "/api/v1/statuses/{id}/bookmark", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/statuses/{id}/bookmark", streaming: false },
    EndpointSpec { path: "/api/v1/statuses/{id}/context", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/statuses/{id}/context", streaming: false },
    EndpointSpec { path: "/api/v1/statuses/{id}/favourite", method: "delete", tag: "Compatibility — Mastodon", summary: "DELETE /api/v1/statuses/{id}/favourite", streaming: false },
    EndpointSpec { path: "/api/v1/statuses/{id}/favourite", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/statuses/{id}/favourite", streaming: false },
    EndpointSpec { path: "/api/v1/statuses/{id}/favourited_by", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/statuses/{id}/favourited_by", streaming: false },
    EndpointSpec { path: "/api/v1/statuses/{id}/history", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/statuses/{id}/history", streaming: false },
    EndpointSpec { path: "/api/v1/statuses/{id}/reaction", method: "delete", tag: "Compatibility — Mastodon", summary: "DELETE /api/v1/statuses/{id}/reaction", streaming: false },
    EndpointSpec { path: "/api/v1/statuses/{id}/reaction", method: "put", tag: "Compatibility — Mastodon", summary: "PUT /api/v1/statuses/{id}/reaction", streaming: false },
    EndpointSpec { path: "/api/v1/statuses/{id}/reactions", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/statuses/{id}/reactions", streaming: false },
    EndpointSpec { path: "/api/v1/statuses/{id}/reblog", method: "delete", tag: "Compatibility — Mastodon", summary: "DELETE /api/v1/statuses/{id}/reblog", streaming: false },
    EndpointSpec { path: "/api/v1/statuses/{id}/reblog", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/statuses/{id}/reblog", streaming: false },
    EndpointSpec { path: "/api/v1/statuses/{id}/reblogged_by", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/statuses/{id}/reblogged_by", streaming: false },
    EndpointSpec { path: "/api/v1/statuses/{id}/unbookmark", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/statuses/{id}/unbookmark", streaming: false },
    EndpointSpec { path: "/api/v1/statuses/{id}/unfavourite", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/statuses/{id}/unfavourite", streaming: false },
    EndpointSpec { path: "/api/v1/statuses/{id}/unreblog", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/statuses/{id}/unreblog", streaming: false },
    EndpointSpec { path: "/api/v1/tags/{name}", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/tags/{name}", streaming: false },
    EndpointSpec { path: "/api/v1/tags/{name}/follow", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/tags/{name}/follow", streaming: false },
    EndpointSpec { path: "/api/v1/tags/{name}/unfollow", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v1/tags/{name}/unfollow", streaming: false },
    EndpointSpec { path: "/api/v1/timelines/home", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/timelines/home", streaming: false },
    EndpointSpec { path: "/api/v1/timelines/list/{id}", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/timelines/list/{id}", streaming: false },
    EndpointSpec { path: "/api/v1/timelines/public", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/timelines/public", streaming: false },
    EndpointSpec { path: "/api/v1/timelines/tag/{tag}", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/timelines/tag/{tag}", streaming: false },
    EndpointSpec { path: "/api/v1/trends/links", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/trends/links", streaming: false },
    EndpointSpec { path: "/api/v1/trends/statuses", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/trends/statuses", streaming: false },
    EndpointSpec { path: "/api/v1/trends/tags", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v1/trends/tags", streaming: false },
    EndpointSpec { path: "/api/v2/domain_blocks", method: "delete", tag: "Compatibility — Mastodon", summary: "DELETE /api/v2/domain_blocks", streaming: false },
    EndpointSpec { path: "/api/v2/domain_blocks", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v2/domain_blocks", streaming: false },
    EndpointSpec { path: "/api/v2/domain_blocks", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v2/domain_blocks", streaming: false },
    EndpointSpec { path: "/api/v2/filters", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v2/filters", streaming: false },
    EndpointSpec { path: "/api/v2/filters", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v2/filters", streaming: false },
    EndpointSpec { path: "/api/v2/filters/{id}", method: "delete", tag: "Compatibility — Mastodon", summary: "DELETE /api/v2/filters/{id}", streaming: false },
    EndpointSpec { path: "/api/v2/filters/{id}", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v2/filters/{id}", streaming: false },
    EndpointSpec { path: "/api/v2/filters/{id}", method: "put", tag: "Compatibility — Mastodon", summary: "PUT /api/v2/filters/{id}", streaming: false },
    EndpointSpec { path: "/api/v2/filters/{id}/keywords", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v2/filters/{id}/keywords", streaming: false },
    EndpointSpec { path: "/api/v2/filters/{id}/keywords/{keyword_id}", method: "delete", tag: "Compatibility — Mastodon", summary: "DELETE /api/v2/filters/{id}/keywords/{keyword_id}", streaming: false },
    EndpointSpec { path: "/api/v2/instance", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v2/instance", streaming: false },
    EndpointSpec { path: "/api/v2/media", method: "post", tag: "Compatibility — Mastodon", summary: "POST /api/v2/media", streaming: false },
    EndpointSpec { path: "/api/v2/notifications/policy", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v2/notifications/policy", streaming: false },
    EndpointSpec { path: "/api/v2/notifications/policy", method: "put", tag: "Compatibility — Mastodon", summary: "PUT /api/v2/notifications/policy", streaming: false },
    EndpointSpec { path: "/api/v2/search", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v2/search", streaming: false },
    EndpointSpec { path: "/api/v2/suggestions", method: "get", tag: "Compatibility — Mastodon", summary: "GET /api/v2/suggestions", streaming: false },
    EndpointSpec { path: "/api/following/create", method: "post", tag: "Compatibility — Misskey", summary: "POST /api/following/create", streaming: false },
    EndpointSpec { path: "/api/following/delete", method: "post", tag: "Compatibility — Misskey", summary: "POST /api/following/delete", streaming: false },
    EndpointSpec { path: "/api/i", method: "post", tag: "Compatibility — Misskey", summary: "POST /api/i", streaming: false },
    EndpointSpec { path: "/api/i/notifications", method: "post", tag: "Compatibility — Misskey", summary: "POST /api/i/notifications", streaming: false },
    EndpointSpec { path: "/api/meta", method: "post", tag: "Compatibility — Misskey", summary: "POST /api/meta", streaming: false },
    EndpointSpec { path: "/api/miauth/{session}/check", method: "post", tag: "Compatibility — Misskey", summary: "POST /api/miauth/{session}/check", streaming: false },
    EndpointSpec { path: "/api/notes/create", method: "post", tag: "Compatibility — Misskey", summary: "POST /api/notes/create", streaming: false },
    EndpointSpec { path: "/api/notes/delete", method: "post", tag: "Compatibility — Misskey", summary: "POST /api/notes/delete", streaming: false },
    EndpointSpec { path: "/api/notes/favorites/create", method: "post", tag: "Compatibility — Misskey", summary: "POST /api/notes/favorites/create", streaming: false },
    EndpointSpec { path: "/api/notes/favorites/delete", method: "post", tag: "Compatibility — Misskey", summary: "POST /api/notes/favorites/delete", streaming: false },
    EndpointSpec { path: "/api/notes/global-timeline", method: "post", tag: "Compatibility — Misskey", summary: "POST /api/notes/global-timeline", streaming: false },
    EndpointSpec { path: "/api/notes/local-timeline", method: "post", tag: "Compatibility — Misskey", summary: "POST /api/notes/local-timeline", streaming: false },
    EndpointSpec { path: "/api/notes/reactions/create", method: "post", tag: "Compatibility — Misskey", summary: "POST /api/notes/reactions/create", streaming: false },
    EndpointSpec { path: "/api/notes/reactions/delete", method: "post", tag: "Compatibility — Misskey", summary: "POST /api/notes/reactions/delete", streaming: false },
    EndpointSpec { path: "/api/notes/show", method: "post", tag: "Compatibility — Misskey", summary: "POST /api/notes/show", streaming: false },
    EndpointSpec { path: "/api/notes/timeline", method: "post", tag: "Compatibility — Misskey", summary: "POST /api/notes/timeline", streaming: false },
    EndpointSpec { path: "/api/users/notes", method: "post", tag: "Compatibility — Misskey", summary: "POST /api/users/notes", streaming: false },
    EndpointSpec { path: "/api/users/show", method: "post", tag: "Compatibility — Misskey", summary: "POST /api/users/show", streaming: false },
    EndpointSpec { path: "/miauth/{session}", method: "get", tag: "Compatibility — Misskey", summary: "GET /miauth/{session}", streaming: false },
    EndpointSpec { path: "/miauth/{session}", method: "post", tag: "Compatibility — Misskey", summary: "POST /miauth/{session}", streaming: false },
    EndpointSpec { path: "/.well-known/nodeinfo", method: "get", tag: "ActivityPub & Federation", summary: "GET /.well-known/nodeinfo", streaming: false },
    EndpointSpec { path: "/.well-known/webfinger", method: "get", tag: "ActivityPub & Federation", summary: "GET /.well-known/webfinger", streaming: false },
    EndpointSpec { path: "/actor", method: "get", tag: "ActivityPub & Federation", summary: "GET /actor", streaming: false },
    EndpointSpec { path: "/inbox", method: "post", tag: "ActivityPub & Federation", summary: "POST /inbox", streaming: false },
    EndpointSpec { path: "/statuses/{id}", method: "get", tag: "ActivityPub & Federation", summary: "GET /statuses/{id}", streaming: false },
    EndpointSpec { path: "/users/{username}", method: "get", tag: "ActivityPub & Federation", summary: "GET /users/{username}", streaming: false },
    EndpointSpec { path: "/users/{username}/followers", method: "get", tag: "ActivityPub & Federation", summary: "GET /users/{username}/followers", streaming: false },
    EndpointSpec { path: "/users/{username}/following", method: "get", tag: "ActivityPub & Federation", summary: "GET /users/{username}/following", streaming: false },
    EndpointSpec { path: "/users/{username}/inbox", method: "post", tag: "ActivityPub & Federation", summary: "POST /users/{username}/inbox", streaming: false },
    EndpointSpec { path: "/users/{username}/libraries/{slug}", method: "get", tag: "ActivityPub & Federation", summary: "GET /users/{username}/libraries/{slug}", streaming: false },
    EndpointSpec { path: "/users/{username}/outbox", method: "get", tag: "ActivityPub & Federation", summary: "GET /users/{username}/outbox", streaming: false },
    EndpointSpec { path: "/", method: "get", tag: "Auth & OAuth", summary: "GET /", streaming: false },
    EndpointSpec { path: "/.well-known/oauth-authorization-server", method: "get", tag: "Auth & OAuth", summary: "GET /.well-known/oauth-authorization-server", streaming: false },
    EndpointSpec { path: "/auth/2fa", method: "get", tag: "Auth & OAuth", summary: "GET /auth/2fa", streaming: false },
    EndpointSpec { path: "/auth/2fa", method: "post", tag: "Auth & OAuth", summary: "POST /auth/2fa", streaming: false },
    EndpointSpec { path: "/auth/2fa/disable", method: "post", tag: "Auth & OAuth", summary: "POST /auth/2fa/disable", streaming: false },
    EndpointSpec { path: "/auth/2fa/enable", method: "post", tag: "Auth & OAuth", summary: "POST /auth/2fa/enable", streaming: false },
    EndpointSpec { path: "/auth/2fa/enroll", method: "get", tag: "Auth & OAuth", summary: "GET /auth/2fa/enroll", streaming: false },
    EndpointSpec { path: "/auth/2fa/enroll", method: "post", tag: "Auth & OAuth", summary: "POST /auth/2fa/enroll", streaming: false },
    EndpointSpec { path: "/auth/2fa/recovery", method: "post", tag: "Auth & OAuth", summary: "POST /auth/2fa/recovery", streaming: false },
    EndpointSpec { path: "/auth/confirm/{token}", method: "get", tag: "Auth & OAuth", summary: "GET /auth/confirm/{token}", streaming: false },
    EndpointSpec { path: "/auth/login", method: "get", tag: "Auth & OAuth", summary: "GET /auth/login", streaming: false },
    EndpointSpec { path: "/auth/login", method: "post", tag: "Auth & OAuth", summary: "POST /auth/login", streaming: false },
    EndpointSpec { path: "/auth/logout", method: "post", tag: "Auth & OAuth", summary: "POST /auth/logout", streaming: false },
    EndpointSpec { path: "/auth/password/reset", method: "get", tag: "Auth & OAuth", summary: "GET /auth/password/reset", streaming: false },
    EndpointSpec { path: "/auth/password/reset", method: "post", tag: "Auth & OAuth", summary: "POST /auth/password/reset", streaming: false },
    EndpointSpec { path: "/auth/password/reset/{token}", method: "get", tag: "Auth & OAuth", summary: "GET /auth/password/reset/{token}", streaming: false },
    EndpointSpec { path: "/auth/password/reset/{token}", method: "post", tag: "Auth & OAuth", summary: "POST /auth/password/reset/{token}", streaming: false },
    EndpointSpec { path: "/auth/register", method: "get", tag: "Auth & OAuth", summary: "GET /auth/register", streaming: false },
    EndpointSpec { path: "/auth/register", method: "post", tag: "Auth & OAuth", summary: "POST /auth/register", streaming: false },
    EndpointSpec { path: "/auth/session", method: "get", tag: "Auth & OAuth", summary: "GET /auth/session", streaming: false },
    EndpointSpec { path: "/oauth/authorize", method: "get", tag: "Auth & OAuth", summary: "GET /oauth/authorize", streaming: false },
    EndpointSpec { path: "/oauth/authorize", method: "post", tag: "Auth & OAuth", summary: "POST /oauth/authorize", streaming: false },
    EndpointSpec { path: "/oauth/revoke", method: "post", tag: "Auth & OAuth", summary: "POST /oauth/revoke", streaming: false },
    EndpointSpec { path: "/oauth/token", method: "post", tag: "Auth & OAuth", summary: "POST /oauth/token", streaming: false },

];

fn path_parameters(path: &str) -> Vec<Value> {
    let mut params = Vec::new();
    let mut rest = path;
    while let Some(start) = rest.find('{') {
        rest = &rest[start + 1..];
        if let Some(end) = rest.find('}') {
            let name = &rest[..end];
            params.push(json!({
                "name": name,
                "in": "path",
                "required": true,
                "schema": { "type": "string" }
            }));
            rest = &rest[end + 1..];
        } else {
            break;
        }
    }
    params
}

/// `GET /api/openapi.json`
async fn spec(State(state): State<AppState>) -> Json<Value> {
    let base_url = format!("https://{}", state.instance().domain);
    let mut paths = serde_json::Map::new();

    for ep in ENDPOINTS {
        let entry = paths
            .entry(ep.path.to_owned())
            .or_insert_with(|| Value::Object(serde_json::Map::new()));
        if let Value::Object(map) = entry {
            let mut op = serde_json::Map::new();
            op.insert("tags".to_owned(), json!([ep.tag]));
            op.insert("summary".to_owned(), json!(ep.summary));
            let params = path_parameters(ep.path);
            if !params.is_empty() {
                op.insert("parameters".to_owned(), Value::Array(params));
            }
            if ep.streaming {
                op.insert("x-streaming".to_owned(), json!(true));
                op.insert(
                    "responses".to_owned(),
                    json!({
                        "101": { "description": "Switching Protocols (WebSocket)" },
                        "200": {
                            "description": "Event stream",
                            "content": { "text/event-stream": { "schema": { "type": "string" } } }
                        }
                    }),
                );
            } else {
                op.insert(
                    "responses".to_owned(),
                    json!({ "200": { "description": "OK" } }),
                );
            }
            map.insert(ep.method.to_owned(), Value::Object(op));
        }
    }

    Json(json!({
        "openapi": "3.1.0",
        "info": {
            "title": "Nodus Open API",
            "version": env!("CARGO_PKG_VERSION"),
            "description": "Complete REST and streamable API for Nodus, separated into Nodus's own open API, realtime streaming, Mastodon/Misskey compatibility layers, ActivityPub federation, and Auth/OAuth."
        },
        "servers": [{ "url": base_url }],
        "components": {
            "securitySchemes": {
                "bearerAuth": {
                    "type": "http",
                    "scheme": "bearer"
                }
            }
        },
        "security": [{ "bearerAuth": [] }],
        "tags": [
            { "name": "Nodus API", "description": "Nodus's own open API endpoints (capabilities, reactions, libraries, highlights, moderation, administration)." },
            { "name": "Streaming & Realtime", "description": "SSE and WebSocket realtime event streams." },
            { "name": "Compatibility — Mastodon", "description": "Mastodon-compatible client REST endpoints." },
            { "name": "Compatibility — Misskey", "description": "Misskey-compatible client RPC and MiAuth endpoints." },
            { "name": "ActivityPub & Federation", "description": "WebFinger, NodeInfo, Actor, Inbox/Outbox, and social graph collections." },
            { "name": "Auth & OAuth", "description": "Authentication, 2FA, sessions, and OAuth2 authorization endpoints." }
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
      SwaggerUIBundle({
        url: '/api/openapi.json',
        dom_id: '#swagger-ui',
        docExpansion: 'list',
        filter: true
      });
    };
  </script>
</body>
</html>"#,
    )
}
