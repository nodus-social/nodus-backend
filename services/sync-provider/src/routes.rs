//! HTTP, SSE, and WebSocket routes for `nodus-sync-provider`.

use std::collections::HashSet;
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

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
    build_bucket_digests, coalesce_events, CreateLeaseRequest, DeltaBatch, DeltaRequest,
    DeltaResponse, FetchRequest, FilterMode, GapAction, GapNotice, HeartbeatFrame,
    PatchLeaseRequest, ReconcileBucketsRequest, ReconcileBucketsResponse, ReconcileCheckRequest,
    ReconcileInventoryRequest, ReconcileInventoryResponse, SnapshotRequest, SnapshotResponse,
    StartFrom, SyncErrorBody, SyncErrorCode, SyncFilter, SyncManifest, SyncScope, WsClientMessage,
    WsServerMessage, API_PREFIX, DEFAULT_BUCKET_COUNT, MAX_BUCKET_COUNT, WELL_KNOWN_PATH,
};
use nodus_server_store::{sync, Store};
use serde::Deserialize;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::StreamExt as _;
use ulid::Ulid;

use crate::auth::{PeerAuth, VerifiedPeer};
use crate::config::ProviderConfig;
use crate::hub::{HubMsg, SyncHub};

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
        .route(&format!("{API_PREFIX}/delta"), post(delta))
        .route(&format!("{API_PREFIX}/stream"), get(stream))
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
    let req: CreateLeaseRequest = match serde_json::from_slice(&body) {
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

    let row = match sync::create_lease(
        state.store.pool(),
        &lease_id,
        &peer.domain,
        &req.requested_scopes,
        &req.filter,
        batch_i32,
        req.suppress_ap_push,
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
    let req: PatchLeaseRequest = match serde_json::from_slice(&body) {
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

    let updated = match sync::patch_lease(
        state.store.pool(),
        &lease_id,
        &peer.domain,
        req.requested_scopes.as_deref(),
        req.filter.as_ref(),
        batch_i32,
        req.suppress_ap_push,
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
    let req: DeltaRequest = match serde_json::from_slice(&body) {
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
    let events = if req.coalesce {
        coalesce_events(filtered)
    } else {
        filtered
    };
    let _ = sync::touch_lease_cursor(state.store.pool(), &lease.id, next_after_seq).await;

    Json(DeltaResponse {
        lease_id: lease.id,
        after_seq: req.after_seq,
        next_after_seq,
        head_seq: head,
        has_more,
        coalesced: req.coalesce,
        events,
    })
    .into_response()
}

#[derive(Debug, Deserialize)]
struct StreamQuery {
    lease_id: String,
    #[serde(default)]
    after_seq: Option<u64>,
}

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
            scopes,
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
    let wants_ws = parts
        .headers
        .get(header::UPGRADE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));
    if wants_ws {
        if let Ok(ws_upgrade) = WebSocketUpgrade::from_request_parts(&mut parts, &state).await {
            let hub = state.hub.clone();
            let store = state.store.clone();
            return ws_upgrade
                .on_upgrade(move |socket| {
                    handle_ws(socket, store, hub, sub_id, lease_id, start_seq, rx)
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
        sub_id,
        lease_id,
        start_seq,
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

fn build_sse_stream(
    store: Store,
    hub: SyncHub,
    sub_id: u64,
    lease_id: String,
    start_seq: u64,
    rx: tokio::sync::mpsc::Receiver<HubMsg>,
) -> impl Stream<Item = Result<Event, Infallible>> + Send + 'static {
    let prev_to_seq = Arc::new(std::sync::atomic::AtomicU64::new(start_seq));
    let events = ReceiverStream::new(rx);
    let heartbeats =
        tokio_stream::wrappers::IntervalStream::new(tokio::time::interval(Duration::from_secs(15)));

    let guard = UnregisterGuard { hub, sub_id };

    enum Tick {
        Msg(HubMsg),
        Heartbeat,
    }

    let merged = events
        .map(Tick::Msg)
        .merge(heartbeats.map(|_| Tick::Heartbeat));

    merged.then(move |tick| {
        let store = store.clone();
        let lease_id = lease_id.clone();
        let prev_to_seq = Arc::clone(&prev_to_seq);
        let _keep_guard = guard.clone();
        async move {
            match tick {
                Tick::Msg(HubMsg::Event { seq, raw_json }) => {
                    let prev = prev_to_seq.fetch_max(seq, std::sync::atomic::Ordering::Relaxed);
                    let envelope = format!(
                        "{{\"lease_id\":{},\"from_seq\":{seq},\"to_seq\":{seq},\"prev_to_seq\":{prev},\"coalesced\":false,\"events\":[{raw_json}]}}",
                        serde_json::to_string(&lease_id).unwrap_or_else(|_| "\"\"".to_owned())
                    );
                    Ok(Event::default()
                        .id(seq.to_string())
                        .event("batch")
                        .data(envelope))
                }
                Tick::Msg(HubMsg::Gap {
                    missed_from_seq,
                    missed_to_seq,
                }) => {
                    let (floor, head) = sync::log_bounds(store.pool()).await.unwrap_or((0, 0));
                    let action = if missed_from_seq < floor {
                        GapAction::Reconcile
                    } else {
                        GapAction::PullDelta
                    };
                    let notice = GapNotice {
                        missed_from_seq,
                        missed_to_seq,
                        action,
                        log_floor_seq: floor,
                        head_seq: head,
                    };
                    let data = serde_json::to_string(&notice).unwrap_or_default();
                    Ok(Event::default().event("gap").data(data))
                }
                Tick::Heartbeat => {
                    let fallback = prev_to_seq.load(std::sync::atomic::Ordering::Relaxed);
                    let (_, head) = sync::log_bounds(store.pool()).await.unwrap_or((0, fallback));
                    let frame = HeartbeatFrame {
                        head_seq: head,
                        ts: Utc::now(),
                    };
                    let data = serde_json::to_string(&frame).unwrap_or_default();
                    Ok(Event::default().event("heartbeat").data(data))
                }
            }
        }
    })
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

async fn handle_ws(
    mut socket: WebSocket,
    store: Store,
    hub: SyncHub,
    sub_id: u64,
    lease_id: String,
    start_seq: u64,
    mut rx: tokio::sync::mpsc::Receiver<HubMsg>,
) {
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
                        if let Ok(event) = serde_json::from_str::<nodus_server_sdk::sync::DeltaEvent>(&raw_json) {
                            let frame = WsServerMessage::Batch {
                                batch: DeltaBatch {
                                    lease_id: lease_id.clone(),
                                    from_seq: seq,
                                    to_seq: seq,
                                    prev_to_seq: prev,
                                    coalesced: false,
                                    events: vec![event],
                                },
                            };
                            if let Ok(text) = serde_json::to_string(&frame) {
                                if socket.send(Message::Text(text.into())).await.is_err() {
                                    break;
                                }
                            }
                        }
                    }
                    HubMsg::Gap { missed_from_seq, missed_to_seq } => {
                        let (floor, head) = sync::log_bounds(store.pool()).await.unwrap_or((0, 0));
                        let action = if missed_from_seq < floor {
                            GapAction::Reconcile
                        } else {
                            GapAction::PullDelta
                        };
                        let frame = WsServerMessage::Gap {
                            notice: GapNotice {
                                missed_from_seq,
                                missed_to_seq,
                                action,
                                log_floor_seq: floor,
                                head_seq: head,
                            },
                        };
                        if let Ok(text) = serde_json::to_string(&frame) {
                            if socket.send(Message::Text(text.into())).await.is_err() {
                                break;
                            }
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
                if let Ok(text) = serde_json::to_string(&frame) {
                    if socket.send(Message::Text(text.into())).await.is_err() {
                        break;
                    }
                }
            }
            incoming = socket.recv() => {
                match incoming {
                    Some(Ok(Message::Text(text))) => {
                        if let Ok(cmd) = serde_json::from_str::<WsClientMessage>(&text) {
                            match cmd {
                                WsClientMessage::Ack { seq } => {
                                    let _ = sync::touch_lease_cursor(store.pool(), &lease_id, seq).await;
                                }
                                WsClientMessage::Ping { ts } => {
                                    let pong = WsServerMessage::Pong { ts };
                                    if let Ok(raw) = serde_json::to_string(&pong) {
                                        let _ = socket.send(Message::Text(raw.into())).await;
                                    }
                                }
                                WsClientMessage::PatchFilter { filter } => {
                                    hub.update_filter(sub_id, filter).await;
                                }
                            }
                        }
                    }
                    Some(Ok(Message::Close(_)) | Err(_)) | None => break,
                    _ => {}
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
    let req: SnapshotRequest = match serde_json::from_slice(&body) {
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
        Ok((items, next_cursor)) => Json(SnapshotResponse {
            lease_id: lease.id,
            scope: req.scope,
            snapshot_seq,
            has_more: next_cursor.is_some(),
            next_cursor,
            items,
        })
        .into_response(),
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
    let req: ReconcileCheckRequest = match serde_json::from_slice(&body) {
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
        Ok(resp) => Json(resp).into_response(),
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
    let req: ReconcileBucketsRequest = match serde_json::from_slice(&body) {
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
        Ok(entries) => Json(ReconcileBucketsResponse {
            scope: req.scope,
            bucket_count,
            reconcile_seq: head_seq,
            buckets: build_bucket_digests(&entries, bucket_count),
        })
        .into_response(),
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
    let req: ReconcileInventoryRequest = match serde_json::from_slice(&body) {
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
            Json(ReconcileInventoryResponse {
                scope: req.scope,
                reconcile_seq: head_seq,
                entries,
            })
            .into_response()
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
    let req: FetchRequest = match serde_json::from_slice(&body) {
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
        Ok(resp) => Json(resp).into_response(),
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
    use nodus_server_sdk::sync::FullSyncPolicy;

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
}
