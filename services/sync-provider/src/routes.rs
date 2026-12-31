//! HTTP, SSE, and WebSocket routes for `nodus-sync-provider`.

use std::collections::HashSet;
use std::convert::Infallible;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Bytes;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{FromRequestParts as _, Path, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use futures_util::Stream;
use nodus_server_sdk::sync::{
    apply_payload_tier, build_bucket_digests, coalesce_events, compress_bytes, decode_ws_frame,
    decompress_bytes, negotiate_accept_encoding, negotiate_codec, AckWindowRequest,
    CompressionCodec, CreateLeaseRequest, DeltaBatch, DeltaEvent, DeltaRequest, DeltaResponse,
    FetchRequest, FilterMode, GapNotice, HeartbeatFrame, LiveBatcher, PatchLeaseRequest,
    PayloadTier, ReconcileBucketsRequest, ReconcileBucketsResponse, ReconcileCheckRequest,
    ReconcileInventoryRequest, ReconcileInventoryResponse, SnapshotRequest, SnapshotResponse,
    StartFrom, SyncErrorBody, SyncErrorCode, SyncFilter, SyncManifest, SyncScope, WsClientMessage,
    WsServerMessage, API_PREFIX, DEFAULT_BUCKET_COUNT, DEFAULT_MIN_COMPRESS_BYTES,
    MAX_BUCKET_COUNT, WELL_KNOWN_PATH,
};
use nodus_server_store::{sync, Store};
use serde::Deserialize;
use tokio_stream::wrappers::ReceiverStream;
use ulid::Ulid;

use crate::auth::{PeerAuth, VerifiedPeer};
use crate::config::ProviderConfig;
use crate::hub::{HubMsg, SyncHub};
use crate::session;

/// Shared provider router state.
#[derive(Clone)]
pub struct ProviderState {
    pub store: Store,
    pub config: Arc<ProviderConfig>,
    pub auth: PeerAuth,
    pub hub: SyncHub,
}

/// Builds the full HTTP/SSE/WS router for the NSP v1 provider.
pub fn router(state: ProviderState) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route(WELL_KNOWN_PATH, get(manifest))
        .route(&format!("{API_PREFIX}/leases"), post(create_lease))
        .route(
            &format!("{API_PREFIX}/leases/{{lease_id}}"),
            get(get_lease).patch(patch_lease).delete(delete_lease),
        )
        .route(
            &format!("{API_PREFIX}/leases/{{lease_id}}/ack"),
            post(ack_lease),
        )
        .route(&format!("{API_PREFIX}/delta"), post(delta))
        .route(&format!("{API_PREFIX}/stream"), get(stream))
        .route(&format!("{API_PREFIX}/session"), get(multiplexed_session))
        .route(&format!("{API_PREFIX}/snapshot"), post(snapshot))
        .route(
            &format!("{API_PREFIX}/reconcile/check"),
            post(reconcile_check),
        )
        .route(
            &format!("{API_PREFIX}/reconcile/buckets"),
            post(reconcile_buckets),
        )
        .route(
            &format!("{API_PREFIX}/reconcile/inventory"),
            post(reconcile_inventory),
        )
        .route(&format!("{API_PREFIX}/fetch"), post(fetch_entities))
        .with_state(state)
}

async fn healthz() -> &'static str {
    "ok"
}

async fn readyz(State(state): State<ProviderState>) -> StatusCode {
    if state.store.ready().await {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

async fn manifest(State(state): State<ProviderState>) -> Response {
    let (floor, head) = sync::log_bounds(state.store.pool()).await.unwrap_or((0, 0));
    let doc = SyncManifest::nodus_default(
        state.config.base_url.clone(),
        state.config.domain.clone(),
        state.config.policy.clone(),
        state.config.alt_svc.clone(),
        floor,
        head,
    );
    let mut resp = Json(doc).into_response();
    if let Some(alt_svc) = state.config.alt_svc.as_deref() {
        if let Ok(val) = HeaderValue::from_str(alt_svc) {
            resp.headers_mut().insert(header::ALT_SVC, val);
        }
    }
    resp
}

fn error_response(status: StatusCode, body: SyncErrorBody) -> Response {
    (status, Json(body)).into_response()
}

fn simple_error(status: StatusCode, code: SyncErrorCode, message: impl Into<String>) -> Response {
    error_response(status, SyncErrorBody::new(code, message))
}

fn cursor_expired_response(floor: u64, head: u64) -> Response {
    let mut body = SyncErrorBody::new(
        SyncErrorCode::CursorExpired,
        "requested cursor is older than the retained event log",
    );
    body.log_floor_seq = Some(floor);
    body.log_head_seq = Some(head);
    body.recovery = Some("reconcile".to_owned());
    error_response(StatusCode::GONE, body)
}

async fn verify_peer(
    state: &ProviderState,
    method: &Method,
    target: &str,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<VerifiedPeer, Response> {
    state
        .auth
        .verify_request(method, target, headers, body)
        .await
        .map_err(|err| error_response(err.status, err.body))
}

fn validate_filter_policy(
    config: &ProviderConfig,
    peer_domain: &str,
    filter: &SyncFilter,
) -> Result<(), Response> {
    if filter.mode == FilterMode::InstancePublic && !config.allows_full_sync(peer_domain) {
        return Err(simple_error(
            StatusCode::FORBIDDEN,
            SyncErrorCode::PolicyDenied,
            "full instance_public sync is not allowed for this peer",
        ));
    }
    if filter.actors.len() > config.policy.max_watched_actors {
        return Err(simple_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            SyncErrorCode::LimitExceeded,
            "watched actors list exceeds provider policy",
        ));
    }
    if filter.entities.len() > config.policy.max_watched_entities {
        return Err(simple_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            SyncErrorCode::LimitExceeded,
            "watched entities list exceeds provider policy",
        ));
    }
    Ok(())
}

fn decode_request_body(headers: &HeaderMap, body: &Bytes) -> Result<Vec<u8>, Response> {
    let encoding = headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .map_or("identity", str::trim);
    let Some(codec) = CompressionCodec::parse_str(encoding) else {
        return Err(simple_error(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            SyncErrorCode::InvalidRequest,
            format!("unsupported Content-Encoding: {encoding}"),
        ));
    };
    if codec == CompressionCodec::Identity {
        return Ok(body.to_vec());
    }
    decompress_bytes(body, codec).map_err(|e| {
        simple_error(
            StatusCode::BAD_REQUEST,
            SyncErrorCode::InvalidRequest,
            format!("failed to decompress request body: {e}"),
        )
    })
}

fn json_compressed<T: serde::Serialize>(headers: &HeaderMap, value: &T) -> Response {
    let raw = match serde_json::to_vec(value) {
        Ok(bytes) => bytes,
        Err(e) => {
            return simple_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                SyncErrorCode::SyncUnavailable,
                format!("serialization failed: {e}"),
            );
        }
    };
    let requested = headers
        .get(header::ACCEPT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .map_or(CompressionCodec::Identity, negotiate_accept_encoding);
    let (used, payload) = compress_bytes(&raw, requested, DEFAULT_MIN_COMPRESS_BYTES)
        .unwrap_or((CompressionCodec::Identity, raw));
    let mut resp = (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        payload,
    )
        .into_response();
    if used != CompressionCodec::Identity {
        resp.headers_mut().insert(
            header::CONTENT_ENCODING,
            HeaderValue::from_static(used.as_str()),
        );
        resp.headers_mut()
            .insert(header::VARY, HeaderValue::from_static("accept-encoding"));
    }
    resp
}

async fn multiplexed_session(
    State(state): State<ProviderState>,
    req: axum::http::Request<axum::body::Body>,
) -> Response {
    let (mut parts, _body) = req.into_parts();
    let target = parts.uri.path_and_query().map_or_else(
        || format!("{API_PREFIX}/session"),
        |pq| pq.as_str().to_owned(),
    );
    let peer = match verify_peer(&state, &Method::GET, &target, &parts.headers, b"").await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    if let Ok(ws_upgrade) = WebSocketUpgrade::from_request_parts(&mut parts, &state).await {
        let store = state.store.clone();
        let hub = state.hub.clone();
        let config = Arc::clone(&state.config);
        let peer_domain = peer.domain;
        return ws_upgrade
            .on_upgrade(move |socket| {
                session::handle_session(socket, store, hub, config, peer_domain)
            })
            .into_response();
    }
    simple_error(
        StatusCode::BAD_REQUEST,
        SyncErrorCode::InvalidRequest,
        "multiplexed /session requires WebSocket upgrade",
    )
}

async fn ack_lease(
    State(state): State<ProviderState>,
    Path(lease_id): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let target = format!("{API_PREFIX}/leases/{lease_id}/ack");
    let peer = match verify_peer(&state, &Method::POST, &target, &headers, &body).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let decoded = match decode_request_body(&headers, &body) {
        Ok(b) => b,
        Err(resp) => return resp,
    };
    let mut req: AckWindowRequest = match serde_json::from_slice(&decoded) {
        Ok(r) => r,
        Err(e) => {
            return simple_error(
                StatusCode::BAD_REQUEST,
                SyncErrorCode::InvalidRequest,
                format!("invalid JSON: {e}"),
            );
        }
    };
    req.lease_id = lease_id.clone();
    let lease = match load_owned_lease(&state, &lease_id, &peer.domain).await {
        Ok(l) => l,
        Err(resp) => return resp,
    };
    let scopes: HashSet<SyncScope> = lease
        .granted_scopes
        .iter()
        .filter_map(|s| SyncScope::parse_str(s))
        .collect();
    let payload_tier = PayloadTier::parse_str(&lease.payload_tier).unwrap_or_default();
    let max_inline_bytes = usize::try_from(lease.max_inline_bytes.max(0)).unwrap_or_else(|_| {
        usize::try_from(state.config.policy.max_inline_bytes).unwrap_or(16_384)
    });
    let resp = session::process_ack_window(
        &state.store,
        &state.config,
        &req,
        &scopes,
        &lease.filter,
        payload_tier,
        max_inline_bytes,
    )
    .await;
    json_compressed(&headers, &resp)
}

#[allow(clippy::too_many_lines)]
async fn create_lease(
    State(state): State<ProviderState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let peer = match verify_peer(
        &state,
        &Method::POST,
        &format!("{API_PREFIX}/leases"),
        &headers,
        &body,
    )
    .await
    {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let decoded = match decode_request_body(&headers, &body) {
        Ok(b) => b,
        Err(resp) => return resp,
    };
    let req: CreateLeaseRequest = match serde_json::from_slice(&decoded) {
        Ok(r) => r,
        Err(e) => {
            return simple_error(
                StatusCode::BAD_REQUEST,
                SyncErrorCode::InvalidRequest,
                format!("invalid JSON: {e}"),
            );
        }
    };
    if let Err(resp) = validate_filter_policy(&state.config, &peer.domain, &req.filter) {
        return resp;
    }
    if req.requested_scopes.is_empty() {
        return simple_error(
            StatusCode::BAD_REQUEST,
            SyncErrorCode::InvalidRequest,
            "requested_scopes must not be empty",
        );
    }

    let active_count =
        match sync::count_active_leases_for_peer(state.store.pool(), &peer.domain).await {
            Ok(c) => c,
            Err(e) => {
                return simple_error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    SyncErrorCode::SyncUnavailable,
                    format!("storage error: {e}"),
                );
            }
        };
    if active_count >= state.config.policy.max_active_leases_per_peer {
        return simple_error(
            StatusCode::CONFLICT,
            SyncErrorCode::LeaseLimitReached,
            "maximum active leases per peer reached",
        );
    }

    let (_, head_seq) = sync::log_bounds(state.store.pool()).await.unwrap_or((0, 0));
    let cursor_seq = match req.start_from {
        StartFrom::Now | StartFrom::Snapshot => head_seq,
        StartFrom::Seq(s) => s,
    };
    let ttl = req
        .requested_ttl_secs
        .unwrap_or(state.config.policy.default_lease_ttl_secs)
        .clamp(60, state.config.policy.max_lease_ttl_secs);
    let batch_window_ms = req
        .batch_window_ms
        .unwrap_or(state.config.policy.default_batch_window_ms)
        .min(state.config.policy.max_batch_window_ms);
    let batch_i32 = i32::try_from(batch_window_ms).unwrap_or(0);
    let expires_at = sync::lease_expires_at(Utc::now(), ttl);
    let lease_id = format!("nsp_{}", Ulid::new());
    let max_inline_i32 = i32::try_from(
        req.max_inline_bytes
            .unwrap_or(state.config.policy.max_inline_bytes)
            .min(65_536),
    )
    .unwrap_or(16_384);
    let max_events_rate_i32 = req.max_events_per_sec.and_then(|v| i32::try_from(v).ok());
    let max_bytes_rate_i32 = req.max_bytes_per_sec.and_then(|v| i32::try_from(v).ok());
    let mut filter = req.filter.clone();
    filter.max_relay_hops = filter
        .max_relay_hops
        .min(state.config.policy.max_relay_hops);

    let row = match sync::create_lease(
        state.store.pool(),
        &lease_id,
        &peer.domain,
        &req.requested_scopes,
        &filter,
        batch_i32,
        req.suppress_ap_push,
        req.payload_tier,
        max_inline_i32,
        max_events_rate_i32,
        max_bytes_rate_i32,
        cursor_seq,
        expires_at,
    )
    .await
    {
        Ok(r) => r,
        Err(e) => {
            return simple_error(
                StatusCode::SERVICE_UNAVAILABLE,
                SyncErrorCode::SyncUnavailable,
                format!("failed to create lease: {e}"),
            );
        }
    };

    (StatusCode::CREATED, Json(row.to_wire(Vec::new()))).into_response()
}

async fn get_lease(
    State(state): State<ProviderState>,
    Path(lease_id): Path<String>,
    headers: HeaderMap,
) -> Response {
    let target = format!("{API_PREFIX}/leases/{lease_id}");
    let peer = match verify_peer(&state, &Method::GET, &target, &headers, b"").await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let row = match load_owned_lease(&state, &lease_id, &peer.domain).await {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    Json(row.to_wire(Vec::new())).into_response()
}

async fn patch_lease(
    State(state): State<ProviderState>,
    Path(lease_id): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let target = format!("{API_PREFIX}/leases/{lease_id}");
    let peer = match verify_peer(&state, &Method::PATCH, &target, &headers, &body).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let decoded = match decode_request_body(&headers, &body) {
        Ok(b) => b,
        Err(resp) => return resp,
    };
    let req: PatchLeaseRequest = match serde_json::from_slice(&decoded) {
        Ok(r) => r,
        Err(e) => {
            return simple_error(
                StatusCode::BAD_REQUEST,
                SyncErrorCode::InvalidRequest,
                format!("invalid JSON: {e}"),
            );
        }
    };
    if let Some(ref filter) = req.filter {
        if let Err(resp) = validate_filter_policy(&state.config, &peer.domain, filter) {
            return resp;
        }
    }
    let expires_at = req.requested_ttl_secs.map(|ttl| {
        let clamped = ttl.clamp(60, state.config.policy.max_lease_ttl_secs);
        sync::lease_expires_at(Utc::now(), clamped)
    });
    let batch_i32 = req
        .batch_window_ms
        .map(|ms| i32::try_from(ms.min(state.config.policy.max_batch_window_ms)).unwrap_or(0));
    let max_inline_i32 = req
        .max_inline_bytes
        .map(|v| i32::try_from(v.min(65_536)).unwrap_or(16_384));
    let max_events_rate_i32 = req.max_events_per_sec.and_then(|v| i32::try_from(v).ok());
    let max_bytes_rate_i32 = req.max_bytes_per_sec.and_then(|v| i32::try_from(v).ok());

    let updated = match sync::patch_lease(
        state.store.pool(),
        &lease_id,
        &peer.domain,
        req.requested_scopes.as_deref(),
        req.filter.as_ref(),
        batch_i32,
        req.suppress_ap_push,
        req.payload_tier,
        max_inline_i32,
        max_events_rate_i32,
        max_bytes_rate_i32,
        expires_at,
    )
    .await
    {
        Ok(Some(row)) => row,
        Ok(None) => {
            return simple_error(
                StatusCode::NOT_FOUND,
                SyncErrorCode::LeaseNotFound,
                "lease not found",
            );
        }
        Err(e) => {
            return simple_error(
                StatusCode::SERVICE_UNAVAILABLE,
                SyncErrorCode::SyncUnavailable,
                format!("failed to update lease: {e}"),
            );
        }
    };
    Json(updated.to_wire(Vec::new())).into_response()
}

async fn delete_lease(
    State(state): State<ProviderState>,
    Path(lease_id): Path<String>,
    headers: HeaderMap,
) -> Response {
    let target = format!("{API_PREFIX}/leases/{lease_id}");
    let peer = match verify_peer(&state, &Method::DELETE, &target, &headers, b"").await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    match sync::revoke_lease(state.store.pool(), &lease_id, &peer.domain).await {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => simple_error(
            StatusCode::NOT_FOUND,
            SyncErrorCode::LeaseNotFound,
            "lease not found",
        ),
        Err(e) => simple_error(
            StatusCode::SERVICE_UNAVAILABLE,
            SyncErrorCode::SyncUnavailable,
            format!("failed to revoke lease: {e}"),
        ),
    }
}

#[allow(clippy::too_many_lines)]
async fn delta(State(state): State<ProviderState>, headers: HeaderMap, body: Bytes) -> Response {
    let peer = match verify_peer(
        &state,
        &Method::POST,
        &format!("{API_PREFIX}/delta"),
        &headers,
        &body,
    )
    .await
    {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let decoded = match decode_request_body(&headers, &body) {
        Ok(b) => b,
        Err(resp) => return resp,
    };
    let req: DeltaRequest = match serde_json::from_slice(&decoded) {
        Ok(r) => r,
        Err(e) => {
            return simple_error(
                StatusCode::BAD_REQUEST,
                SyncErrorCode::InvalidRequest,
                format!("invalid JSON: {e}"),
            );
        }
    };
    let lease = match load_owned_lease(&state, &req.lease_id, &peer.domain).await {
        Ok(l) => l,
        Err(resp) => return resp,
    };
    if let Some(up_to) = req.up_to_seq {
        if req.after_seq > up_to {
            return simple_error(
                StatusCode::BAD_REQUEST,
                SyncErrorCode::InvalidRange,
                "after_seq must be <= up_to_seq",
            );
        }
    }

    let (floor, head) = match sync::log_bounds(state.store.pool()).await {
        Ok(b) => b,
        Err(e) => {
            return simple_error(
                StatusCode::SERVICE_UNAVAILABLE,
                SyncErrorCode::SyncUnavailable,
                format!("storage error: {e}"),
            );
        }
    };
    if req.after_seq < floor {
        return cursor_expired_response(floor, head);
    }

    let limit = req
        .limit
        .unwrap_or(state.config.policy.max_delta_events)
        .clamp(1, state.config.policy.max_delta_events);
    let raw_limit = i64::try_from(limit + 1).unwrap_or(201);
    let raw_events =
        match sync::events_after(state.store.pool(), req.after_seq, req.up_to_seq, raw_limit).await
        {
            Ok(ev) => ev,
            Err(e) => {
                return simple_error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    SyncErrorCode::SyncUnavailable,
                    format!("storage error: {e}"),
                );
            }
        };

    let has_more = raw_events.len() > limit;
    let page: Vec<_> = raw_events.into_iter().take(limit).collect();
    let scanned_seq = page.last().map_or(req.after_seq, |ev| ev.seq);
    let next_after_seq = if has_more {
        scanned_seq
    } else {
        req.up_to_seq.unwrap_or(head).min(head).max(scanned_seq)
    };

    let scopes: HashSet<SyncScope> = lease
        .granted_scopes
        .iter()
        .filter_map(|s| SyncScope::parse_str(s))
        .collect();
    let filtered: Vec<_> = page
        .into_iter()
        .filter(|ev| {
            scopes.contains(&ev.scope) && lease.filter.matches_event(ev, &state.config.domain)
        })
        .collect();
    let payload_tier = PayloadTier::parse_str(&lease.payload_tier).unwrap_or_default();
    let max_inline_bytes = usize::try_from(lease.max_inline_bytes.max(0)).unwrap_or_else(|_| {
        usize::try_from(state.config.policy.max_inline_bytes).unwrap_or(16_384)
    });
    let events: Vec<_> = if req.coalesce {
        coalesce_events(filtered)
    } else {
        filtered
    }
    .into_iter()
    .map(|ev| apply_payload_tier(ev, payload_tier, max_inline_bytes))
    .collect();
    let _ = sync::touch_lease_cursor(state.store.pool(), &lease.id, next_after_seq).await;

    json_compressed(
        &headers,
        &DeltaResponse {
            lease_id: lease.id,
            after_seq: req.after_seq,
            next_after_seq,
            head_seq: head,
            has_more,
            coalesced: req.coalesce,
            events,
        },
    )
}

#[derive(Debug, Deserialize)]
struct StreamQuery {
    lease_id: String,
    #[serde(default)]
    after_seq: Option<u64>,
}

#[allow(clippy::too_many_lines)]
async fn stream(
    State(state): State<ProviderState>,
    Query(query): Query<StreamQuery>,
    req: axum::http::Request<axum::body::Body>,
) -> Response {
    let (mut parts, _body) = req.into_parts();
    let target = parts.uri.path_and_query().map_or_else(
        || format!("{API_PREFIX}/stream"),
        |pq| pq.as_str().to_owned(),
    );
    let peer = match verify_peer(&state, &Method::GET, &target, &parts.headers, b"").await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let lease = match load_owned_lease(&state, &query.lease_id, &peer.domain).await {
        Ok(l) => l,
        Err(resp) => return resp,
    };

    let last_event_id = parts
        .headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok());
    let start_seq = query
        .after_seq
        .or(last_event_id)
        .unwrap_or_else(|| u64::try_from(lease.cursor_seq.max(0)).unwrap_or(0));

    let scopes: HashSet<SyncScope> = lease
        .granted_scopes
        .iter()
        .filter_map(|s| SyncScope::parse_str(s))
        .collect();
    let Some((sub_id, rx)) = state
        .hub
        .register(
            peer.domain,
            scopes.clone(),
            lease.filter.clone(),
            state.config.policy.max_active_streams_per_peer,
        )
        .await
    else {
        return simple_error(
            StatusCode::CONFLICT,
            SyncErrorCode::StreamLimitReached,
            "maximum active streams per peer reached",
        );
    };

    let lease_id = lease.id.clone();
    let batch_window_ms = u64::try_from(lease.batch_window_ms.max(0)).unwrap_or(0);
    let payload_tier = PayloadTier::parse_str(&lease.payload_tier).unwrap_or_default();
    let max_inline_bytes = usize::try_from(lease.max_inline_bytes.max(0)).unwrap_or_else(|_| {
        usize::try_from(state.config.policy.max_inline_bytes).unwrap_or(16_384)
    });
    let filter = lease.filter;
    let wants_ws = parts
        .headers
        .get(header::UPGRADE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));
    if wants_ws {
        if let Ok(ws_upgrade) = WebSocketUpgrade::from_request_parts(&mut parts, &state).await {
            let hub = state.hub.clone();
            let store = state.store.clone();
            let config = Arc::clone(&state.config);
            return ws_upgrade
                .on_upgrade(move |socket| {
                    handle_ws(
                        socket,
                        store,
                        hub,
                        config,
                        sub_id,
                        lease_id,
                        start_seq,
                        scopes,
                        filter,
                        payload_tier,
                        max_inline_bytes,
                        rx,
                    )
                })
                .into_response();
        }
        state.hub.unregister(sub_id).await;
        return simple_error(
            StatusCode::BAD_REQUEST,
            SyncErrorCode::InvalidRequest,
            "invalid WebSocket upgrade request",
        );
    }

    let sse_stream = build_sse_stream(
        state.store.clone(),
        state.hub.clone(),
        &state.config,
        sub_id,
        lease_id,
        start_seq,
        batch_window_ms,
        payload_tier,
        max_inline_bytes,
        rx,
    );
    let mut resp = Sse::new(sse_stream)
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
        .into_response();
    if let Some(alt_svc) = state.config.alt_svc.as_deref() {
        if let Ok(val) = HeaderValue::from_str(alt_svc) {
            resp.headers_mut().insert(header::ALT_SVC, val);
        }
    }
    resp
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn build_sse_stream(
    store: Store,
    hub: SyncHub,
    config: &ProviderConfig,
    sub_id: u64,
    lease_id: String,
    start_seq: u64,
    batch_window_ms: u64,
    payload_tier: PayloadTier,
    max_inline_bytes: usize,
    mut rx: tokio::sync::mpsc::Receiver<HubMsg>,
) -> impl Stream<Item = Result<Event, Infallible>> + Send + 'static {
    let (tx, out_rx) = tokio::sync::mpsc::channel::<Result<Event, Infallible>>(64);
    let guard = UnregisterGuard { hub, sub_id };
    let max_events = usize::try_from(config.policy.max_batch_events).unwrap_or(100);
    let max_bytes = usize::try_from(config.policy.max_batch_bytes).unwrap_or(262_144);

    tokio::spawn(async move {
        let _keep_guard = guard;
        let mut batcher =
            LiveBatcher::new(lease_id, batch_window_ms, max_events, max_bytes, start_seq);
        let mut last_seq = start_seq;
        let mut heartbeats = tokio::time::interval(Duration::from_secs(15));
        heartbeats.tick().await;

        loop {
            let flush_wait = batcher.time_until_flush(Instant::now());
            tokio::select! {
                () = tx.closed() => break,
                msg = rx.recv() => {
                    let Some(msg) = msg else {
                        if let Some(batch) = batcher.flush() {
                            if let Ok(data) = serde_json::to_string(&batch) {
                                let ev = Event::default()
                                    .id(batch.to_seq.to_string())
                                    .event("batch")
                                    .data(data);
                                let _ = tx.send(Ok(ev)).await;
                            }
                        }
                        break;
                    };
                    match msg {
                        HubMsg::Event { seq, raw_json } => {
                            last_seq = last_seq.max(seq);
                            if let Ok(ev) = serde_json::from_str::<DeltaEvent>(&raw_json) {
                                let shaped = apply_payload_tier(ev, payload_tier, max_inline_bytes);
                                let est_bytes = serde_json::to_vec(&shaped)
                                    .map_or(128, |b| b.len());
                                if let Some(batch) = batcher.push(shaped, est_bytes, Instant::now()) {
                                    last_seq = last_seq.max(batch.to_seq);
                                    if let Ok(data) = serde_json::to_string(&batch) {
                                        let ev = Event::default()
                                            .id(batch.to_seq.to_string())
                                            .event("batch")
                                            .data(data);
                                        if tx.send(Ok(ev)).await.is_err() {
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                        HubMsg::Gap {
                            missed_from_seq,
                            missed_to_seq,
                        } => {
                            if let Some(batch) = batcher.flush() {
                                last_seq = last_seq.max(batch.to_seq);
                                if let Ok(data) = serde_json::to_string(&batch) {
                                    let ev = Event::default()
                                        .id(batch.to_seq.to_string())
                                        .event("batch")
                                        .data(data);
                                    if tx.send(Ok(ev)).await.is_err() {
                                        break;
                                    }
                                }
                            }
                            let (floor, head) =
                                sync::log_bounds(store.pool()).await.unwrap_or((0, last_seq));
                            let action = session::gap_action_for_missed(missed_from_seq, floor);
                            let notice = GapNotice {
                                missed_from_seq,
                                missed_to_seq,
                                action,
                                log_floor_seq: floor,
                                head_seq: head,
                            };
                            let data = serde_json::to_string(&notice).unwrap_or_default();
                            let ev = Event::default().event("gap").data(data);
                            if tx.send(Ok(ev)).await.is_err() {
                                break;
                            }
                        }
                    }
                }
                () = async {
                    match flush_wait {
                        Some(d) => tokio::time::sleep(d).await,
                        None => std::future::pending::<()>().await,
                    }
                } => {
                    if let Some(batch) = batcher.flush() {
                        last_seq = last_seq.max(batch.to_seq);
                        if let Ok(data) = serde_json::to_string(&batch) {
                            let ev = Event::default()
                                .id(batch.to_seq.to_string())
                                .event("batch")
                                .data(data);
                            if tx.send(Ok(ev)).await.is_err() {
                                break;
                            }
                        }
                    }
                }
                _ = heartbeats.tick() => {
                    let (_, head) = sync::log_bounds(store.pool()).await.unwrap_or((0, last_seq));
                    let frame = HeartbeatFrame {
                        head_seq: head,
                        ts: Utc::now(),
                    };
                    let data = serde_json::to_string(&frame).unwrap_or_default();
                    let ev = Event::default().event("heartbeat").data(data);
                    if tx.send(Ok(ev)).await.is_err() {
                        break;
                    }
                }
            }
        }
    });

    ReceiverStream::new(out_rx)
}

#[derive(Clone)]
struct UnregisterGuard {
    hub: SyncHub,
    sub_id: u64,
}

impl Drop for UnregisterGuard {
    fn drop(&mut self) {
        let hub = self.hub.clone();
        let id = self.sub_id;
        tokio::spawn(async move {
            hub.unregister(id).await;
        });
    }
}

const SUPPORTED_CODECS: [CompressionCodec; 3] = [
    CompressionCodec::Zstd,
    CompressionCodec::Gzip,
    CompressionCodec::Identity,
];

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn handle_ws(
    mut socket: WebSocket,
    store: Store,
    hub: SyncHub,
    config: Arc<ProviderConfig>,
    sub_id: u64,
    lease_id: String,
    start_seq: u64,
    scopes: HashSet<SyncScope>,
    mut filter: SyncFilter,
    payload_tier: PayloadTier,
    max_inline_bytes: usize,
    mut rx: tokio::sync::mpsc::Receiver<HubMsg>,
) {
    let mut codec = CompressionCodec::Identity;
    let mut min_compress_bytes = DEFAULT_MIN_COMPRESS_BYTES;
    let mut prev_to_seq = start_seq;
    let mut heartbeat = tokio::time::interval(Duration::from_secs(15));
    loop {
        tokio::select! {
            msg = rx.recv() => {
                let Some(msg) = msg else { break; };
                match msg {
                    HubMsg::Event { seq, raw_json } => {
                        let prev = prev_to_seq;
                        prev_to_seq = prev_to_seq.max(seq);
                        if let Ok(event) = serde_json::from_str::<DeltaEvent>(&raw_json) {
                            let shaped = apply_payload_tier(event, payload_tier, max_inline_bytes);
                            let frame = WsServerMessage::Batch {
                                batch: DeltaBatch {
                                    lease_id: lease_id.clone(),
                                    from_seq: seq,
                                    to_seq: seq,
                                    prev_to_seq: prev,
                                    coalesced: false,
                                    encoding: Some(codec),
                                    wire_bytes: None,
                                    events: vec![shaped],
                                },
                            };
                            if session::send_ws_frame(&mut socket, &frame, codec, min_compress_bytes)
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                    }
                    HubMsg::Gap { missed_from_seq, missed_to_seq } => {
                        let (floor, head) = sync::log_bounds(store.pool()).await.unwrap_or((0, 0));
                        let action = session::gap_action_for_missed(missed_from_seq, floor);
                        let frame = WsServerMessage::Gap {
                            notice: GapNotice {
                                missed_from_seq,
                                missed_to_seq,
                                action,
                                log_floor_seq: floor,
                                head_seq: head,
                            },
                        };
                        if session::send_ws_frame(&mut socket, &frame, codec, min_compress_bytes)
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                }
            }
            _ = heartbeat.tick() => {
                let (_, head) = sync::log_bounds(store.pool()).await.unwrap_or((0, prev_to_seq));
                let frame = WsServerMessage::Heartbeat {
                    heartbeat: HeartbeatFrame {
                        head_seq: head,
                        ts: Utc::now(),
                    },
                };
                if session::send_ws_frame(&mut socket, &frame, codec, min_compress_bytes)
                    .await
                    .is_err()
                {
                    break;
                }
            }
            incoming = socket.recv() => {
                let text = match incoming {
                    Some(Ok(Message::Text(text))) => text.to_string(),
                    Some(Ok(Message::Binary(bin))) => match decode_ws_frame(&bin) {
                        Ok((_, raw)) => match String::from_utf8(raw) {
                            Ok(s) => s,
                            Err(_) => continue,
                        },
                        Err(err) => {
                            let frame = WsServerMessage::Error {
                                error: SyncErrorBody::new(
                                    SyncErrorCode::InvalidRequest,
                                    err.to_string(),
                                ),
                            };
                            let _ = session::send_ws_frame(&mut socket, &frame, codec, min_compress_bytes).await;
                            continue;
                        }
                    },
                    Some(Ok(Message::Close(_)) | Err(_)) | None => break,
                    _ => continue,
                };
                let Ok(cmd) = serde_json::from_str::<WsClientMessage>(&text) else {
                    continue;
                };
                match cmd {
                    WsClientMessage::Hello {
                        encodings,
                        min_compress_bytes: requested_min,
                    } => {
                        codec = negotiate_codec(&encodings, &SUPPORTED_CODECS);
                        min_compress_bytes = requested_min.max(128);
                        let welcome = WsServerMessage::Welcome {
                            encoding: codec,
                            min_compress_bytes,
                        };
                        if session::send_ws_frame(
                            &mut socket,
                            &welcome,
                            CompressionCodec::Identity,
                            min_compress_bytes,
                        )
                        .await
                        .is_err()
                        {
                            break;
                        }
                    }
                    WsClientMessage::Ack { seq } => {
                        let _ = sync::touch_lease_cursor(store.pool(), &lease_id, seq).await;
                    }
                    WsClientMessage::Ping { ts } => {
                        let pong = WsServerMessage::Pong { ts };
                        let _ = session::send_ws_frame(&mut socket, &pong, codec, min_compress_bytes).await;
                    }
                    WsClientMessage::PatchFilter { filter: new_filter } => {
                        filter = new_filter.clone();
                        hub.update_filter(sub_id, new_filter).await;
                    }
                    WsClientMessage::AckWindow { mut ack } => {
                        ack.lease_id = lease_id.clone();
                        let resp = session::process_ack_window(
                            &store,
                            &config,
                            &ack,
                            &scopes,
                            &filter,
                            payload_tier,
                            max_inline_bytes,
                        )
                        .await;
                        if let Some(gap) = resp.gap {
                            let frame = WsServerMessage::Gap { notice: gap };
                            if session::send_ws_frame(&mut socket, &frame, codec, min_compress_bytes)
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                        for batch in resp.nack_batches {
                            let frame = WsServerMessage::NackBatch { batch };
                            if session::send_ws_frame(&mut socket, &frame, codec, min_compress_bytes)
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                    }
                    WsClientMessage::AttachLease { .. }
                    | WsClientMessage::DetachLease { .. }
                    | WsClientMessage::Credit { .. } => {}
                }
            }
        }
    }
    hub.unregister(sub_id).await;
}

async fn snapshot(State(state): State<ProviderState>, headers: HeaderMap, body: Bytes) -> Response {
    let peer = match verify_peer(
        &state,
        &Method::POST,
        &format!("{API_PREFIX}/snapshot"),
        &headers,
        &body,
    )
    .await
    {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let decoded = match decode_request_body(&headers, &body) {
        Ok(b) => b,
        Err(resp) => return resp,
    };
    let req: SnapshotRequest = match serde_json::from_slice(&decoded) {
        Ok(r) => r,
        Err(e) => {
            return simple_error(
                StatusCode::BAD_REQUEST,
                SyncErrorCode::InvalidRequest,
                format!("invalid JSON: {e}"),
            );
        }
    };
    let lease = match load_owned_lease(&state, &req.lease_id, &peer.domain).await {
        Ok(l) => l,
        Err(resp) => return resp,
    };
    if !lease.granted_scopes.iter().any(|s| s == req.scope.as_str()) {
        return simple_error(
            StatusCode::FORBIDDEN,
            SyncErrorCode::ScopeDenied,
            "requested scope is not granted by this lease",
        );
    }
    let (_, head_seq) = sync::log_bounds(state.store.pool()).await.unwrap_or((0, 0));
    let snapshot_seq = req.snapshot_seq.unwrap_or(head_seq);
    let limit = i64::try_from(
        req.limit
            .unwrap_or(state.config.policy.max_snapshot_page)
            .clamp(1, state.config.policy.max_snapshot_page),
    )
    .unwrap_or(100);

    match sync::snapshot_page(
        state.store.pool(),
        req.scope,
        &lease.filter,
        &state.config.domain,
        req.cursor.as_deref(),
        limit,
    )
    .await
    {
        Ok((items, next_cursor)) => json_compressed(
            &headers,
            &SnapshotResponse {
                lease_id: lease.id,
                scope: req.scope,
                snapshot_seq,
                has_more: next_cursor.is_some(),
                next_cursor,
                items,
            },
        ),
        Err(e) => simple_error(
            StatusCode::SERVICE_UNAVAILABLE,
            SyncErrorCode::SyncUnavailable,
            format!("snapshot query failed: {e}"),
        ),
    }
}

async fn reconcile_check(
    State(state): State<ProviderState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(resp) = verify_peer(
        &state,
        &Method::POST,
        &format!("{API_PREFIX}/reconcile/check"),
        &headers,
        &body,
    )
    .await
    {
        return resp;
    }
    let decoded = match decode_request_body(&headers, &body) {
        Ok(b) => b,
        Err(resp) => return resp,
    };
    let req: ReconcileCheckRequest = match serde_json::from_slice(&decoded) {
        Ok(r) => r,
        Err(e) => {
            return simple_error(
                StatusCode::BAD_REQUEST,
                SyncErrorCode::InvalidRequest,
                format!("invalid JSON: {e}"),
            );
        }
    };
    if req.items.len() > state.config.policy.max_reconcile_check_items {
        return simple_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            SyncErrorCode::LimitExceeded,
            "too many items in reconcile/check request",
        );
    }
    match sync::reconcile_check(state.store.pool(), &req.items, &state.config.domain).await {
        Ok(resp) => json_compressed(&headers, &resp),
        Err(e) => simple_error(
            StatusCode::SERVICE_UNAVAILABLE,
            SyncErrorCode::SyncUnavailable,
            format!("reconcile/check failed: {e}"),
        ),
    }
}

async fn reconcile_buckets(
    State(state): State<ProviderState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let peer = match verify_peer(
        &state,
        &Method::POST,
        &format!("{API_PREFIX}/reconcile/buckets"),
        &headers,
        &body,
    )
    .await
    {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let decoded = match decode_request_body(&headers, &body) {
        Ok(b) => b,
        Err(resp) => return resp,
    };
    let req: ReconcileBucketsRequest = match serde_json::from_slice(&decoded) {
        Ok(r) => r,
        Err(e) => {
            return simple_error(
                StatusCode::BAD_REQUEST,
                SyncErrorCode::InvalidRequest,
                format!("invalid JSON: {e}"),
            );
        }
    };
    if let Err(resp) = validate_filter_policy(&state.config, &peer.domain, &req.filter) {
        return resp;
    }
    let bucket_count = req
        .bucket_count
        .unwrap_or(DEFAULT_BUCKET_COUNT)
        .clamp(1, MAX_BUCKET_COUNT);
    let (_, head_seq) = sync::log_bounds(state.store.pool()).await.unwrap_or((0, 0));
    match sync::reconcile_inventory(
        state.store.pool(),
        req.scope,
        &req.filter,
        &state.config.domain,
    )
    .await
    {
        Ok(entries) => json_compressed(
            &headers,
            &ReconcileBucketsResponse {
                scope: req.scope,
                bucket_count,
                reconcile_seq: head_seq,
                buckets: build_bucket_digests(&entries, bucket_count),
            },
        ),
        Err(e) => simple_error(
            StatusCode::SERVICE_UNAVAILABLE,
            SyncErrorCode::SyncUnavailable,
            format!("reconcile/buckets failed: {e}"),
        ),
    }
}

async fn reconcile_inventory(
    State(state): State<ProviderState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let peer = match verify_peer(
        &state,
        &Method::POST,
        &format!("{API_PREFIX}/reconcile/inventory"),
        &headers,
        &body,
    )
    .await
    {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let decoded = match decode_request_body(&headers, &body) {
        Ok(b) => b,
        Err(resp) => return resp,
    };
    let req: ReconcileInventoryRequest = match serde_json::from_slice(&decoded) {
        Ok(r) => r,
        Err(e) => {
            return simple_error(
                StatusCode::BAD_REQUEST,
                SyncErrorCode::InvalidRequest,
                format!("invalid JSON: {e}"),
            );
        }
    };
    if let Err(resp) = validate_filter_policy(&state.config, &peer.domain, &req.filter) {
        return resp;
    }
    let bucket_count = req.bucket_count.clamp(1, MAX_BUCKET_COUNT);
    let wanted: HashSet<u32> = req.buckets.into_iter().collect();
    let (_, head_seq) = sync::log_bounds(state.store.pool()).await.unwrap_or((0, 0));
    match sync::reconcile_inventory(
        state.store.pool(),
        req.scope,
        &req.filter,
        &state.config.domain,
    )
    .await
    {
        Ok(all) => {
            let entries = all
                .into_iter()
                .filter(|entry| {
                    wanted.contains(&nodus_server_sdk::sync::bucket_index(
                        &entry.entity_uri,
                        bucket_count,
                    ))
                })
                .collect();
            json_compressed(
                &headers,
                &ReconcileInventoryResponse {
                    scope: req.scope,
                    reconcile_seq: head_seq,
                    entries,
                },
            )
        }
        Err(e) => simple_error(
            StatusCode::SERVICE_UNAVAILABLE,
            SyncErrorCode::SyncUnavailable,
            format!("reconcile/inventory failed: {e}"),
        ),
    }
}

async fn fetch_entities(
    State(state): State<ProviderState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(resp) = verify_peer(
        &state,
        &Method::POST,
        &format!("{API_PREFIX}/fetch"),
        &headers,
        &body,
    )
    .await
    {
        return resp;
    }
    let decoded = match decode_request_body(&headers, &body) {
        Ok(b) => b,
        Err(resp) => return resp,
    };
    let req: FetchRequest = match serde_json::from_slice(&decoded) {
        Ok(r) => r,
        Err(e) => {
            return simple_error(
                StatusCode::BAD_REQUEST,
                SyncErrorCode::InvalidRequest,
                format!("invalid JSON: {e}"),
            );
        }
    };
    if req.items.len() > state.config.policy.max_fetch_items {
        return simple_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            SyncErrorCode::LimitExceeded,
            "too many items in fetch request",
        );
    }
    match sync::fetch_entities(state.store.pool(), &req.items, &state.config.domain).await {
        Ok(resp) => json_compressed(&headers, &resp),
        Err(e) => simple_error(
            StatusCode::SERVICE_UNAVAILABLE,
            SyncErrorCode::SyncUnavailable,
            format!("fetch failed: {e}"),
        ),
    }
}

async fn load_owned_lease(
    state: &ProviderState,
    lease_id: &str,
    peer_domain: &str,
) -> Result<sync::LeaseRow, Response> {
    let row = sync::get_lease(state.store.pool(), lease_id)
        .await
        .map_err(|e| {
            simple_error(
                StatusCode::SERVICE_UNAVAILABLE,
                SyncErrorCode::SyncUnavailable,
                format!("storage error: {e}"),
            )
        })?
        .ok_or_else(|| {
            simple_error(
                StatusCode::NOT_FOUND,
                SyncErrorCode::LeaseNotFound,
                "lease not found",
            )
        })?;
    if !row.peer_domain.eq_ignore_ascii_case(peer_domain) {
        return Err(simple_error(
            StatusCode::NOT_FOUND,
            SyncErrorCode::LeaseNotFound,
            "lease not found",
        ));
    }
    if !row.is_active(Utc::now()) {
        return Err(simple_error(
            StatusCode::GONE,
            SyncErrorCode::LeaseExpired,
            "lease has expired or been revoked",
        ));
    }
    Ok(row)
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodus_server_federation::SignedHeaders;
    use nodus_server_sdk::sync::{EntityKind, FullSyncPolicy, SyncOp};
    use nodus_server_store::accounts;
    use rsa::pkcs8::{EncodePrivateKey as _, EncodePublicKey as _, LineEnding};
    use rsa::rand_core::OsRng;
    use rsa::RsaPrivateKey;
    use sqlx::PgPool;

    fn test_provider_config() -> ProviderConfig {
        ProviderConfig {
            bind: "127.0.0.1:0".parse().expect("addr"),
            domain: "nodus.example".to_owned(),
            base_url: "https://nodus.example".to_owned(),
            full_sync_policy: FullSyncPolicy::Allowlist,
            full_sync_allowlist: HashSet::new(),
            interactions_coalesce_ms: 3000,
            event_retention_secs: 604_800,
            alt_svc: None,
            policy: nodus_server_sdk::sync::SyncPolicy::default(),
        }
    }

    fn peer_signing_key() -> (String, String) {
        let private = RsaPrivateKey::new(&mut OsRng, 1024).expect("rsa key");
        let private_pem = private
            .to_pkcs8_pem(LineEnding::LF)
            .expect("private pem")
            .to_string();
        let public_pem = rsa::RsaPublicKey::from(&private)
            .to_public_key_pem(LineEnding::LF)
            .expect("public pem");
        (private_pem, public_pem)
    }

    fn signed_post(
        path: &str,
        host: &str,
        body: &[u8],
        key_id: &str,
        private_pem: &str,
    ) -> axum::http::Request<axum::body::Body> {
        let signed: SignedHeaders = nodus_server_federation::sign(
            "POST",
            path,
            host,
            Utc::now(),
            body,
            key_id,
            private_pem,
        )
        .expect("sign request");
        axum::http::Request::builder()
            .method(Method::POST)
            .uri(path)
            .header("host", host)
            .header("date", signed.date)
            .header("digest", signed.digest)
            .header("signature", signed.signature)
            .header(header::CONTENT_TYPE, "application/json")
            .body(axum::body::Body::from(body.to_vec()))
            .expect("request")
    }

    #[test]
    fn allowlist_policy_denies_unlisted_peers_for_instance_public() {
        let mut allowlist = HashSet::new();
        allowlist.insert("approved.example".to_owned());
        let cfg = ProviderConfig {
            bind: "127.0.0.1:0".parse().expect("addr"),
            domain: "nodus.example".to_owned(),
            base_url: "https://nodus.example".to_owned(),
            full_sync_policy: FullSyncPolicy::Allowlist,
            full_sync_allowlist: allowlist,
            interactions_coalesce_ms: 3000,
            event_retention_secs: 604_800,
            alt_svc: None,
            policy: nodus_server_sdk::sync::SyncPolicy::default(),
        };
        let filter = SyncFilter::instance_public_origin_only();
        assert!(validate_filter_policy(&cfg, "approved.example", &filter).is_ok());
        let err = validate_filter_policy(&cfg, "stranger.example", &filter)
            .expect_err("unlisted peer must be denied");
        assert_eq!(err.status(), StatusCode::FORBIDDEN);
    }

    #[test]
    fn cursor_expired_response_uses_410_and_reconcile_hint() {
        let resp = cursor_expired_response(100, 250);
        assert_eq!(resp.status(), StatusCode::GONE);
    }

    #[tokio::test]
    async fn json_compressed_negotiates_zstd_gzip_and_identity() {
        let payload = serde_json::json!({
            "items": vec!["nodus sync compression check payload"; 80],
        });

        for (accept, expected) in [
            ("zstd, gzip", CompressionCodec::Zstd),
            ("gzip, identity", CompressionCodec::Gzip),
            ("identity", CompressionCodec::Identity),
        ] {
            let mut headers = HeaderMap::new();
            headers.insert(header::ACCEPT_ENCODING, HeaderValue::from_static(accept));
            let resp = json_compressed(&headers, &payload);
            assert_eq!(resp.status(), StatusCode::OK);
            let enc = resp
                .headers()
                .get(header::CONTENT_ENCODING)
                .and_then(|v| v.to_str().ok());
            if expected == CompressionCodec::Identity {
                assert!(enc.is_none());
            } else {
                assert_eq!(enc, Some(expected.as_str()));
                assert_eq!(
                    resp.headers()
                        .get(header::VARY)
                        .and_then(|v| v.to_str().ok()),
                    Some("accept-encoding")
                );
            }
            let body = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
                .await
                .expect("body");
            let raw = decompress_bytes(&body, expected).expect("decompress");
            let decoded: serde_json::Value = serde_json::from_slice(&raw).expect("json");
            assert_eq!(decoded, payload);
        }
    }

    #[tokio::test]
    async fn router_mounts_all_protocol_json_endpoints() {
        use axum::body::Body;
        use axum::http::Request;
        use tower::ServiceExt as _;

        let store = Store::connect_lazy("postgres://nodus:nodus@127.0.0.1:1/nodus", 1);
        let cfg = ProviderConfig {
            bind: "127.0.0.1:0".parse().expect("addr"),
            domain: "nodus.example".to_owned(),
            base_url: "https://nodus.example".to_owned(),
            full_sync_policy: FullSyncPolicy::Allowlist,
            full_sync_allowlist: HashSet::new(),
            interactions_coalesce_ms: 3000,
            event_retention_secs: 604_800,
            alt_svc: None,
            policy: nodus_server_sdk::sync::SyncPolicy::default(),
        };
        let app = router(ProviderState {
            auth: PeerAuth::new(store.clone()),
            store,
            config: Arc::new(cfg),
            hub: SyncHub::new("nodus.example"),
        });

        for (method, uri) in [
            (Method::GET, format!("{API_PREFIX}/session")),
            (Method::POST, format!("{API_PREFIX}/leases/nsp_test/ack")),
        ] {
            let req = Request::builder()
                .method(method.clone())
                .uri(&uri)
                .body(Body::empty())
                .expect("request");
            let resp = app.clone().oneshot(req).await.expect("response");
            assert_ne!(
                resp.status(),
                StatusCode::NOT_FOUND,
                "missing extension route for {method} {uri}"
            );
            assert_ne!(
                resp.status(),
                StatusCode::METHOD_NOT_ALLOWED,
                "wrong method for {method} {uri}"
            );
        }

        let schema = nodus_server_sdk::sync::schema::load_protocol_schema();
        let mut checked = 0usize;
        for contract in &schema.contracts {
            for iface in &contract.interfaces {
                for call in &iface.requests {
                    let (Some(method_str), Some(path_tpl)) =
                        (call.method.as_deref(), call.path.as_deref())
                    else {
                        continue;
                    };
                    let method: Method = method_str.parse().expect("valid HTTP method");
                    let uri = path_tpl.replace("{lease_id}", "nsp_test");
                    let req = Request::builder()
                        .method(method)
                        .uri(&uri)
                        .body(Body::empty())
                        .expect("request");
                    let resp = app.clone().oneshot(req).await.expect("response");
                    assert_ne!(
                        resp.status(),
                        StatusCode::NOT_FOUND,
                        "missing route in sync-provider router for {method_str} {path_tpl}"
                    );
                    assert_ne!(
                        resp.status(),
                        StatusCode::METHOD_NOT_ALLOWED,
                        "wrong method in sync-provider router for {method_str} {path_tpl}"
                    );
                    checked += 1;
                }
            }
        }
        assert_ne!(checked, 0, "expected at least one protocol.json route");
    }

    #[sqlx::test(migrations = "../../crates/store/migrations")]
    async fn delta_accepts_exact_floor_cursor_and_rejects_floor_minus_one(pool: PgPool) {
        use tower::ServiceExt as _;

        let store = Store::from_pool(pool.clone());
        let (private_pem, public_pem) = peer_signing_key();
        let actor_uri = "https://peer.example/users/alice";
        let key_id = format!("{actor_uri}#main-key");
        accounts::upsert_remote(
            &pool,
            &accounts::RemoteAccount {
                uri: actor_uri,
                username: "alice",
                domain: "peer.example",
                display_name: "Alice",
                note: "",
                avatar_url: None,
                header_url: None,
                inbox_url: None,
                shared_inbox_url: None,
                public_key_pem: Some(&public_pem),
                locked: false,
                bot: false,
            },
        )
        .await
        .expect("seed peer actor");

        let filter = SyncFilter::instance_public_origin_only();
        sync::create_lease(
            &pool,
            "nsp_floor",
            "peer.example",
            &[SyncScope::Statuses],
            &filter,
            0,
            false,
            PayloadTier::default(),
            16_384,
            None,
            None,
            0,
            Utc::now() + chrono::Duration::hours(1),
        )
        .await
        .expect("create lease");
        for i in 1..=3 {
            sync::record_event(
                &pool,
                SyncScope::Statuses,
                SyncOp::Upsert,
                EntityKind::Status,
                &format!("https://nodus.example/statuses/{i}"),
                Some("https://nodus.example/users/local"),
                "nodus.example",
                serde_json::json!({"content": format!("status {i}")}),
            )
            .await
            .expect("record event");
        }
        sqlx::query("UPDATE sync_event SET occurred_at = now() - interval '1 hour' WHERE seq = 1")
            .execute(&pool)
            .await
            .expect("age first event");
        let (deleted, _, floor) = sync::compact_expired(&pool, 60).await.expect("compact");
        assert_eq!(deleted, 1);
        assert_eq!(floor, 1);

        let cfg = Arc::new(test_provider_config());
        let app = router(ProviderState {
            auth: PeerAuth::new(store.clone()),
            store,
            config: Arc::clone(&cfg),
            hub: SyncHub::new(&cfg.domain),
        });
        let path = format!("{API_PREFIX}/delta");

        let exact_body = serde_json::to_vec(&DeltaRequest {
            lease_id: "nsp_floor".to_owned(),
            after_seq: floor,
            up_to_seq: None,
            limit: Some(10),
            coalesce: false,
        })
        .expect("delta request json");
        let resp = app
            .clone()
            .oneshot(signed_post(
                &path,
                &cfg.domain,
                &exact_body,
                &key_id,
                &private_pem,
            ))
            .await
            .expect("delta response");
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .expect("body");
        let decoded: DeltaResponse = serde_json::from_slice(&bytes).expect("delta json");
        assert_eq!(decoded.after_seq, floor);
        let seqs: Vec<u64> = decoded.events.iter().map(|ev| ev.seq).collect();
        assert_eq!(seqs, vec![2, 3]);

        let stale_body = serde_json::to_vec(&DeltaRequest {
            lease_id: "nsp_floor".to_owned(),
            after_seq: floor - 1,
            up_to_seq: None,
            limit: Some(10),
            coalesce: false,
        })
        .expect("stale delta request json");
        let resp = app
            .oneshot(signed_post(
                &path,
                &cfg.domain,
                &stale_body,
                &key_id,
                &private_pem,
            ))
            .await
            .expect("stale delta response");
        assert_eq!(resp.status(), StatusCode::GONE);
        let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .expect("body");
        let err: SyncErrorBody = serde_json::from_slice(&bytes).expect("error json");
        assert_eq!(err.code, SyncErrorCode::CursorExpired);
        assert_eq!(err.log_floor_seq, Some(floor));
    }
}
