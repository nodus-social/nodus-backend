//! `GET /api/v1/sync/ws`: multiplexed client sync protocol (`nodus.client_sync.v1`).
//!
//! One WebSocket per client multiplexes:
//! - private account streams (`home`, `notifications`),
//! - public account/thread backfill notifications (`account:<id>`, `thread:<id>`), and
//! - shared remote Misskey timeline channels (`remote_timeline:<host>:<channel>`), reusing
//!   [`crate::remote_stream`] so all viewers share a single upstream WebSocket per host.
//!
//! Each session carries a monotonic `seq` counter and a bounded replay ring (`256` frames)
//! kept alive for `120s` after disconnect so brief mobile/network drops resume cleanly.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::str::FromStr;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use axum::body::Bytes;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Query, State};
use axum::http::header::AUTHORIZATION;
use axum::http::HeaderMap;
use axum::response::Response;
use futures_util::StreamExt;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{json, Value};
use tokio::sync::{broadcast, mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time;

use nodus_server_core::Id;
use nodus_server_store::live::{self, LiveEvent};
use nodus_server_store::statuses;

use crate::auth::{authenticate, Auth, Peer};
use crate::error::{ApiError, ApiResult};
use crate::remote_stream::{self, MisskeyChannel, StreamEvent};
use crate::state::AppState;

/// Server heartbeat interval in milliseconds.
pub const HEARTBEAT_MS: u64 = 20_000;
/// Inactivity deadline after which a silent socket is dropped.
pub const DEAD_TIMEOUT: Duration = Duration::from_secs(45);
/// How long a disconnected session remains resumable.
pub const RESUME_TTL: Duration = Duration::from_secs(120);
/// Maximum number of concurrent topics allowed on one session.
pub const MAX_TOPICS: usize = 64;
/// Maximum number of sequenced events retained per session for resume replay.
pub const RING_CAPACITY: usize = 256;

const BACKFILL_CHANNEL_CAPACITY: usize = 256;
const REMOTE_EVENT_CHANNEL_CAPACITY: usize = 128;

/// Process-local broadcast channel for `backfill.done` notifications.
///
/// Zero-allocation when no client sync socket has ever subscribed (or when all
/// receivers have dropped).
static BACKFILL_TX: OnceLock<broadcast::Sender<String>> = OnceLock::new();

/// Process-wide session hub for resumable client sync sessions.
static HUB: OnceLock<Arc<ClientSyncHub>> = OnceLock::new();

/// Notifies active client sync subscribers watching `topic` that a backfill completed.
pub(crate) fn notify_backfill_done(topic: &str) {
    if let Some(tx) = BACKFILL_TX.get() {
        if tx.receiver_count() > 0 {
            let _ = tx.send(topic.to_owned());
        }
    }
}

fn subscribe_backfill() -> broadcast::Receiver<String> {
    BACKFILL_TX
        .get_or_init(|| broadcast::channel(BACKFILL_CHANNEL_CAPACITY).0)
        .subscribe()
}

fn global_hub() -> Arc<ClientSyncHub> {
    Arc::clone(
        HUB.get_or_init(|| Arc::new(ClientSyncHub::new(RING_CAPACITY, MAX_TOPICS, RESUME_TTL))),
    )
}

/// Query string accepted by `GET /api/v1/sync/ws`.
#[derive(Debug, Deserialize)]
pub struct WsQuery {
    /// Optional bearer token (for browser `WebSocket` clients that cannot set headers).
    pub access_token: Option<String>,
}

/// Error returned when parsing a canonical [`SyncTopic`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid sync topic {topic:?}: {reason}")]
pub struct SyncTopicParseError {
    pub topic: String,
    pub reason: &'static str,
}

impl SyncTopicParseError {
    fn new(topic: &str, reason: &'static str) -> Self {
        Self {
            topic: topic.to_owned(),
            reason,
        }
    }
}

/// Canonical subscribable topic for `nodus.client_sync.v1`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum SyncTopic {
    Home,
    Notifications,
    Account(String),
    Thread(String),
    RemoteTimeline { host: String, channel: String },
}

impl SyncTopic {
    pub const fn is_private(&self) -> bool {
        matches!(self, Self::Home | Self::Notifications)
    }

    pub fn as_canonical(&self) -> String {
        self.to_string()
    }
}

impl fmt::Display for SyncTopic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Home => f.write_str("home"),
            Self::Notifications => f.write_str("notifications"),
            Self::Account(id) => write!(f, "account:{id}"),
            Self::Thread(id) => write!(f, "thread:{id}"),
            Self::RemoteTimeline { host, channel } => {
                write!(f, "remote_timeline:{host}:{channel}")
            }
        }
    }
}

impl FromStr for SyncTopic {
    type Err = SyncTopicParseError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        let trimmed = raw.trim();
        if trimmed == "home" {
            return Ok(Self::Home);
        }
        if trimmed == "notifications" {
            return Ok(Self::Notifications);
        }
        if let Some(id) = trimmed.strip_prefix("account:") {
            validate_segment(
                trimmed,
                id,
                "account id must not be empty or contain whitespace",
            )?;
            return Ok(Self::Account(id.to_owned()));
        }
        if let Some(id) = trimmed.strip_prefix("thread:") {
            validate_segment(
                trimmed,
                id,
                "thread id must not be empty or contain whitespace",
            )?;
            return Ok(Self::Thread(id.to_owned()));
        }
        if let Some(rest) = trimmed.strip_prefix("remote_timeline:") {
            let Some((host, channel)) = rest.split_once(':') else {
                return Err(SyncTopicParseError::new(
                    trimmed,
                    "expected remote_timeline:<host>:<channel>",
                ));
            };
            if host.is_empty() || host.chars().any(char::is_whitespace) || host.contains(':') {
                return Err(SyncTopicParseError::new(
                    trimmed,
                    "remote timeline host is invalid",
                ));
            }
            if channel.is_empty()
                || channel.chars().any(char::is_whitespace)
                || channel.contains(':')
            {
                return Err(SyncTopicParseError::new(
                    trimmed,
                    "remote timeline channel is invalid",
                ));
            }
            return Ok(Self::RemoteTimeline {
                host: host.to_ascii_lowercase(),
                channel: channel.to_ascii_lowercase(),
            });
        }
        Err(SyncTopicParseError::new(trimmed, "unknown topic prefix"))
    }
}

fn validate_segment(
    topic: &str,
    value: &str,
    reason: &'static str,
) -> Result<(), SyncTopicParseError> {
    if value.is_empty() || value.chars().any(char::is_whitespace) {
        return Err(SyncTopicParseError::new(topic, reason));
    }
    Ok(())
}

impl Serialize for SyncTopic {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for SyncTopic {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::from_str(&raw).map_err(serde::de::Error::custom)
    }
}

/// Commands accepted from the client over `GET /api/v1/sync/ws`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum ClientSyncCommand {
    Hello {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        last_seq: Option<u64>,
    },
    Subscribe {
        topics: Vec<String>,
    },
    Unsubscribe {
        topics: Vec<String>,
    },
    Ping {
        ts: i64,
    },
    Pong {
        ts: i64,
    },
}

/// Frames sent from the server over `GET /api/v1/sync/ws`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum ServerSyncFrame {
    Welcome {
        session_id: String,
        seq: u64,
        resumed: bool,
        heartbeat_ms: u64,
        max_topics: usize,
    },
    Subscribed {
        topics: Vec<String>,
    },
    Unsubscribed {
        topics: Vec<String>,
    },
    Event {
        seq: u64,
        topic: String,
        kind: String,
        payload: Value,
    },
    Resync {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        topic: Option<String>,
        reason: String,
    },
    Ping {
        ts: i64,
    },
    Pong {
        ts: i64,
    },
    Error {
        code: String,
        message: String,
    },
}

type BufferedEvent = (u64, String, String, Value);

struct SessionState {
    seq: u64,
    ring: VecDeque<BufferedEvent>,
    topics: HashSet<String>,
    owner_account_id: Option<String>,
    disconnected_at: Option<Instant>,
}

struct ResumeOutcome {
    session_id: String,
    seq: u64,
    resumed: bool,
    replay: Vec<BufferedEvent>,
    resync_reason: Option<&'static str>,
    topics: HashSet<String>,
}

/// In-memory session hub managing replay buffers, topic sets, and resume TTLs.
pub struct ClientSyncHub {
    ring_capacity: usize,
    max_topics: usize,
    resume_ttl: Duration,
    sessions: Mutex<HashMap<String, SessionState>>,
}

impl ClientSyncHub {
    pub fn new(ring_capacity: usize, max_topics: usize, resume_ttl: Duration) -> Self {
        Self {
            ring_capacity: ring_capacity.max(1),
            max_topics,
            resume_ttl,
            sessions: Mutex::new(HashMap::new()),
        }
    }

    fn cleanup_locked(&self, sessions: &mut HashMap<String, SessionState>, now: Instant) {
        let ttl = self.resume_ttl;
        sessions.retain(|_, session| match session.disconnected_at {
            Some(at) => now.saturating_duration_since(at) <= ttl,
            None => true,
        });
    }

    pub fn cleanup_expired(&self, now: Instant) {
        if let Ok(mut sessions) = self.sessions.lock() {
            self.cleanup_locked(&mut sessions, now);
        }
    }

    fn create_or_resume(
        &self,
        requested_session_id: Option<&str>,
        last_seq: Option<u64>,
        owner_account_id: Option<&str>,
        now: Instant,
    ) -> ResumeOutcome {
        let mut sessions = self
            .sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.cleanup_locked(&mut sessions, now);

        if let Some(requested_id) = requested_session_id {
            if let Some(session) = sessions.get_mut(requested_id) {
                let expired = session
                    .disconnected_at
                    .is_some_and(|at| now.saturating_duration_since(at) > self.resume_ttl);
                if !expired && session.owner_account_id.as_deref() == owner_account_id {
                    session.disconnected_at = None;
                    let mut replay = Vec::new();
                    let mut resync_reason = None;
                    if let Some(last) = last_seq {
                        if last > session.seq {
                            resync_reason = Some("seq_ahead");
                        } else if last < session.seq {
                            match session.ring.front() {
                                Some((oldest_seq, _, _, _))
                                    if *oldest_seq <= last.saturating_add(1) =>
                                {
                                    replay = session
                                        .ring
                                        .iter()
                                        .filter(|(s, _, _, _)| *s > last)
                                        .cloned()
                                        .collect();
                                }
                                _ => {
                                    resync_reason = Some("buffer_expired");
                                }
                            }
                        }
                    }
                    return ResumeOutcome {
                        session_id: requested_id.to_owned(),
                        seq: session.seq,
                        resumed: true,
                        replay,
                        resync_reason,
                        topics: session.topics.clone(),
                    };
                }
            }
        }

        let session_id = Id::new().to_string();
        sessions.insert(
            session_id.clone(),
            SessionState {
                seq: 0,
                ring: VecDeque::with_capacity(self.ring_capacity.min(64)),
                topics: HashSet::new(),
                owner_account_id: owner_account_id.map(str::to_owned),
                disconnected_at: None,
            },
        );
        ResumeOutcome {
            session_id,
            seq: 0,
            resumed: false,
            replay: Vec::new(),
            resync_reason: None,
            topics: HashSet::new(),
        }
    }

    fn detach(&self, session_id: &str, now: Instant) {
        if let Ok(mut sessions) = self.sessions.lock() {
            if let Some(session) = sessions.get_mut(session_id) {
                session.disconnected_at = Some(now);
            }
            self.cleanup_locked(&mut sessions, now);
        }
    }

    fn record_event(&self, session_id: &str, topic: String, kind: String, payload: Value) -> u64 {
        let mut sessions = self
            .sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(session) = sessions.get_mut(session_id) else {
            return 0;
        };
        session.seq = session.seq.saturating_add(1);
        let seq = session.seq;
        if session.ring.len() >= self.ring_capacity {
            session.ring.pop_front();
        }
        session.ring.push_back((seq, topic, kind, payload));
        seq
    }

    fn add_topics(
        &self,
        session_id: &str,
        raw_topics: &[String],
        authenticated: bool,
    ) -> (Vec<String>, Vec<ServerSyncFrame>) {
        let mut accepted = Vec::new();
        let mut errors = Vec::new();
        let mut sessions = self
            .sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(session) = sessions.get_mut(session_id) else {
            errors.push(ServerSyncFrame::Error {
                code: "no_session".to_owned(),
                message: "Session not found".to_owned(),
            });
            return (accepted, errors);
        };

        for raw in raw_topics {
            let parsed = match SyncTopic::from_str(raw) {
                Ok(topic) => topic,
                Err(error) => {
                    errors.push(ServerSyncFrame::Error {
                        code: "invalid_topic".to_owned(),
                        message: error.to_string(),
                    });
                    continue;
                }
            };
            if parsed.is_private() && !authenticated {
                errors.push(ServerSyncFrame::Error {
                    code: "unauthorized".to_owned(),
                    message: format!("Authentication required for topic {parsed}"),
                });
                continue;
            }
            let canonical = parsed.as_canonical();
            if session.topics.contains(&canonical) {
                if !accepted.contains(&canonical) {
                    accepted.push(canonical);
                }
                continue;
            }
            if session.topics.len() >= self.max_topics {
                errors.push(ServerSyncFrame::Error {
                    code: "topic_limit".to_owned(),
                    message: format!("Maximum of {} topics per session exceeded", self.max_topics),
                });
                continue;
            }
            session.topics.insert(canonical.clone());
            accepted.push(canonical);
        }

        (accepted, errors)
    }

    fn remove_topics(&self, session_id: &str, raw_topics: &[String]) -> Vec<String> {
        let mut removed = Vec::new();
        let mut sessions = self
            .sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(session) = sessions.get_mut(session_id) else {
            return removed;
        };
        for raw in raw_topics {
            let key = SyncTopic::from_str(raw)
                .map_or_else(|_| raw.trim().to_owned(), |t| t.as_canonical());
            if session.topics.remove(&key) {
                removed.push(key);
            }
        }
        removed
    }

    #[cfg(test)]
    fn session_count(&self) -> usize {
        self.sessions.lock().map_or(0, |s| s.len())
    }
}

/// Extracts an optional bearer token from `?access_token=` or `Authorization`.
///
/// Returns `Err(401)` when an `Authorization` header is present but malformed.
fn optional_token<'a>(query: &'a WsQuery, headers: &'a HeaderMap) -> ApiResult<Option<&'a str>> {
    if let Some(raw) = query.access_token.as_deref() {
        if !raw.is_empty() {
            return Ok(Some(raw));
        }
    }
    if let Some(value) = headers.get(AUTHORIZATION) {
        let raw = value
            .to_str()
            .map_err(|_| ApiError::unauthorized("The access token is invalid"))?;
        if raw.is_empty() {
            return Ok(None);
        }
        let token = raw
            .strip_prefix("Bearer ")
            .or_else(|| raw.strip_prefix("bearer "))
            .ok_or_else(|| ApiError::unauthorized("The access token is invalid"))?;
        if token.is_empty() {
            return Err(ApiError::unauthorized("The access token is invalid"));
        }
        return Ok(Some(token));
    }
    Ok(None)
}

/// `GET /api/v1/sync/ws`: upgrades to the multiplexed client sync WebSocket.
///
/// Accepts optional `Authorization: Bearer` or `?access_token=`. An invalid non-empty
/// token is rejected with `401` before upgrading; anonymous callers are allowed for
/// public topics (`account:*`, `thread:*`, `remote_timeline:*:*`).
pub(crate) async fn ws(
    State(state): State<AppState>,
    Query(query): Query<WsQuery>,
    headers: HeaderMap,
    peer: Peer,
    ws: WebSocketUpgrade,
) -> ApiResult<Response> {
    let auth = if let Some(token) = optional_token(&query, &headers)? {
        Some(Auth(authenticate(&state, token, peer).await?))
    } else {
        None
    };

    Ok(ws.on_upgrade(move |socket| handle_socket(state, auth, socket)))
}

struct RemoteWorkers {
    tasks: HashMap<String, JoinHandle<()>>,
    tx: mpsc::Sender<(String, StreamEvent)>,
}

impl RemoteWorkers {
    async fn ensure(&mut self, state: &AppState, topic_key: &str) -> Result<(), ServerSyncFrame> {
        if self.tasks.contains_key(topic_key) {
            return Ok(());
        }
        let parsed = SyncTopic::from_str(topic_key).map_err(|error| ServerSyncFrame::Error {
            code: "invalid_topic".to_owned(),
            message: error.to_string(),
        })?;
        let SyncTopic::RemoteTimeline { host, channel } = parsed else {
            return Ok(());
        };
        let valid_host =
            crate::remote::validate_remote_stream_host(&host, &state.instance().domain).map_err(
                |error| ServerSyncFrame::Error {
                    code: "invalid_host".to_owned(),
                    message: error.message().to_owned(),
                },
            )?;
        let ch = MisskeyChannel::parse(Some(&channel)).map_err(|error| ServerSyncFrame::Error {
            code: "invalid_channel".to_owned(),
            message: error.message().to_owned(),
        })?;
        remote_stream::ensure_host_allowed(state, &valid_host)
            .await
            .map_err(|error| ServerSyncFrame::Error {
                code: "forbidden".to_owned(),
                message: error.message().to_owned(),
            })?;
        let mut sub = remote_stream::subscribe(state, &valid_host, ch).map_err(|error| {
            ServerSyncFrame::Error {
                code: "stream_unavailable".to_owned(),
                message: error.message().to_owned(),
            }
        })?;
        let key = topic_key.to_owned();
        let tx = self.tx.clone();
        let handle = tokio::spawn(async move {
            loop {
                match sub.recv().await {
                    Ok(event) => {
                        if tx.send((key.clone(), event)).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {}
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        });
        self.tasks.insert(topic_key.to_owned(), handle);
        Ok(())
    }

    fn stop(&mut self, topic_key: &str) {
        if let Some(handle) = self.tasks.remove(topic_key) {
            handle.abort();
        }
    }

    fn stop_all(&mut self) {
        for (_, handle) in self.tasks.drain() {
            handle.abort();
        }
    }
}

impl Drop for RemoteWorkers {
    fn drop(&mut self) {
        self.stop_all();
    }
}

struct SessionDetachGuard {
    hub: Arc<ClientSyncHub>,
    session_id: Option<String>,
}

impl Drop for SessionDetachGuard {
    fn drop(&mut self) {
        if let Some(session_id) = self.session_id.take() {
            self.hub.detach(&session_id, Instant::now());
        }
    }
}

async fn send_frame(socket: &mut WebSocket, frame: &ServerSyncFrame) -> bool {
    let Ok(json) = serde_json::to_string(frame) else {
        return true;
    };
    socket.send(Message::Text(json.into())).await.is_ok()
}

async fn wait_shutdown(rx: &mut Option<watch::Receiver<bool>>) {
    match rx {
        Some(rx) => {
            let _ = rx.changed().await;
        }
        None => std::future::pending::<()>().await,
    }
}

async fn emit_event(
    socket: &mut WebSocket,
    hub: &ClientSyncHub,
    session_id: &str,
    topic: &str,
    kind: &str,
    payload: Value,
) -> bool {
    let seq = hub.record_event(
        session_id,
        topic.to_owned(),
        kind.to_owned(),
        payload.clone(),
    );
    let frame = ServerSyncFrame::Event {
        seq,
        topic: topic.to_owned(),
        kind: kind.to_owned(),
        payload,
    };
    send_frame(socket, &frame).await
}

fn ensure_session<'a>(
    hub: &ClientSyncHub,
    detach_guard: &'a mut SessionDetachGuard,
    owner_account_id: Option<&str>,
) -> &'a str {
    if detach_guard.session_id.is_none() {
        let created = hub.create_or_resume(None, None, owner_account_id, Instant::now());
        detach_guard.session_id = Some(created.session_id);
    }
    detach_guard.session_id.as_deref().unwrap_or_default()
}

#[allow(clippy::too_many_lines)]
async fn handle_socket(state: AppState, auth: Option<Auth>, mut socket: WebSocket) {
    let hub = global_hub();
    let owner_account_id = auth.as_ref().map(|a| a.0.account.id.clone());
    let mut detach_guard = SessionDetachGuard {
        hub: Arc::clone(&hub),
        session_id: None,
    };
    let mut topics: HashSet<String> = HashSet::new();
    let mut live_sub: Option<live::Subscription> = None;
    let mut backfill_rx = subscribe_backfill();
    let (remote_tx, mut remote_rx) = mpsc::channel(REMOTE_EVENT_CHANNEL_CAPACITY);
    let mut remote_workers = RemoteWorkers {
        tasks: HashMap::new(),
        tx: remote_tx,
    };
    let mut shutdown = live::shutdown();
    let heartbeat_period = Duration::from_millis(HEARTBEAT_MS);
    let mut heartbeat =
        time::interval_at(time::Instant::now() + heartbeat_period, heartbeat_period);
    heartbeat.set_missed_tick_behavior(time::MissedTickBehavior::Delay);
    let mut last_activity = Instant::now();

    loop {
        if shutdown.as_ref().is_some_and(|rx| *rx.borrow()) {
            let _ = socket.send(Message::Close(None)).await;
            break;
        }
        tokio::select! {
            biased;
            () = wait_shutdown(&mut shutdown) => {
                let _ = socket.send(Message::Close(None)).await;
                break;
            }
            _ = heartbeat.tick() => {
                hub.cleanup_expired(Instant::now());
                if last_activity.elapsed() >= DEAD_TIMEOUT {
                    tracing::debug!(
                        session = ?detach_guard.session_id,
                        "client sync socket timed out waiting for pong"
                    );
                    let _ = socket.send(Message::Close(None)).await;
                    break;
                }
                if socket.send(Message::Ping(Bytes::new())).await.is_err() {
                    break;
                }
                let ts = chrono::Utc::now().timestamp_millis();
                if !send_frame(&mut socket, &ServerSyncFrame::Ping { ts }).await {
                    break;
                }
            }
            inbound = socket.next() => {
                match inbound {
                    Some(Ok(msg)) => {
                        last_activity = Instant::now();
                        match msg {
                            Message::Text(text) => {
                                let cmd = match serde_json::from_str::<ClientSyncCommand>(text.as_str()) {
                                    Ok(cmd) => cmd,
                                    Err(error) => {
                                        let err = ServerSyncFrame::Error {
                                            code: "invalid_command".to_owned(),
                                            message: error.to_string(),
                                        };
                                        if !send_frame(&mut socket, &err).await {
                                            break;
                                        }
                                        continue;
                                    }
                                };
                                if !handle_command(
                                    &state,
                                    auth.as_ref(),
                                    &hub,
                                    &mut detach_guard,
                                    &mut topics,
                                    &mut live_sub,
                                    &mut remote_workers,
                                    &mut socket,
                                    cmd,
                                )
                                .await
                                {
                                    break;
                                }
                            }
                            Message::Ping(payload) => {
                                if socket.send(Message::Pong(payload)).await.is_err() {
                                    break;
                                }
                            }
                            Message::Pong(_) | Message::Binary(_) => {}
                            Message::Close(_) => break,
                        }
                    }
                    Some(Err(_)) | None => break,
                }
            }
            Ok(topic) = backfill_rx.recv() => {
                if topics.contains(&topic) {
                    let session_id = ensure_session(&hub, &mut detach_guard, owner_account_id.as_deref()).to_owned();
                    let payload = json!({ "topic": topic });
                    if !emit_event(&mut socket, &hub, &session_id, &topic, "backfill.done", payload).await {
                        break;
                    }
                }
            }
            live_evt = recv_live(&mut live_sub) => {
                if let Some(event) = live_evt {
                    if !forward_live_event(
                        &state,
                        auth.as_ref(),
                        &hub,
                        &mut detach_guard,
                        &topics,
                        &mut socket,
                        &event,
                    )
                    .await
                    {
                        break;
                    }
                }
            }
            Some((topic, event)) = remote_rx.recv() => {
                if !topics.contains(&topic) {
                    continue;
                }
                let session_id = ensure_session(&hub, &mut detach_guard, owner_account_id.as_deref()).to_owned();
                if !forward_remote_event(
                    &state,
                    owner_account_id.as_deref(),
                    &hub,
                    &session_id,
                    &topic,
                    event,
                    &mut socket,
                )
                .await
                {
                    break;
                }
            }
        }
    }

    remote_workers.stop_all();
    drop(live_sub);
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn handle_command(
    state: &AppState,
    auth: Option<&Auth>,
    hub: &ClientSyncHub,
    detach_guard: &mut SessionDetachGuard,
    topics: &mut HashSet<String>,
    live_sub: &mut Option<live::Subscription>,
    remote_workers: &mut RemoteWorkers,
    socket: &mut WebSocket,
    cmd: ClientSyncCommand,
) -> bool {
    let owner_id = auth.map(|a| a.0.account.id.as_str());
    match cmd {
        ClientSyncCommand::Hello {
            session_id,
            last_seq,
        } => {
            if let Some(previous) = detach_guard.session_id.take() {
                hub.detach(&previous, Instant::now());
            }
            remote_workers.stop_all();
            let outcome =
                hub.create_or_resume(session_id.as_deref(), last_seq, owner_id, Instant::now());
            detach_guard.session_id = Some(outcome.session_id.clone());
            *topics = outcome.topics;
            if auth.is_some() && !topics.is_empty() && live_sub.is_none() {
                if let Some(id) = owner_id {
                    *live_sub = Some(live::subscribe_account(id));
                }
            }
            let welcome = ServerSyncFrame::Welcome {
                session_id: outcome.session_id,
                seq: outcome.seq,
                resumed: outcome.resumed,
                heartbeat_ms: HEARTBEAT_MS,
                max_topics: MAX_TOPICS,
            };
            if !send_frame(socket, &welcome).await {
                return false;
            }
            if let Some(reason) = outcome.resync_reason {
                let resync = ServerSyncFrame::Resync {
                    topic: None,
                    reason: reason.to_owned(),
                };
                if !send_frame(socket, &resync).await {
                    return false;
                }
            } else {
                for (seq, topic, kind, payload) in outcome.replay {
                    let frame = ServerSyncFrame::Event {
                        seq,
                        topic,
                        kind,
                        payload,
                    };
                    if !send_frame(socket, &frame).await {
                        return false;
                    }
                }
            }
            let restore: Vec<String> = topics.iter().cloned().collect();
            for key in restore {
                if key.starts_with("remote_timeline:") {
                    if let Err(err) = remote_workers.ensure(state, &key).await {
                        if !send_frame(socket, &err).await {
                            return false;
                        }
                    }
                }
            }
            true
        }
        ClientSyncCommand::Subscribe {
            topics: requested_topics,
        } => {
            let session_id = ensure_session(hub, detach_guard, owner_id).to_owned();
            let (accepted, errors) = hub.add_topics(&session_id, &requested_topics, auth.is_some());
            for err in errors {
                if !send_frame(socket, &err).await {
                    return false;
                }
            }
            let mut active = Vec::new();
            for key in accepted {
                if key.starts_with("remote_timeline:") {
                    if let Err(err) = remote_workers.ensure(state, &key).await {
                        hub.remove_topics(&session_id, std::slice::from_ref(&key));
                        if !send_frame(socket, &err).await {
                            return false;
                        }
                        continue;
                    }
                }
                topics.insert(key.clone());
                active.push(key);
            }
            if let Some(id) = owner_id {
                if live_sub.is_none() && topics.iter().any(|t| !t.starts_with("remote_timeline:")) {
                    *live_sub = Some(live::subscribe_account(id));
                }
            }
            if !active.is_empty()
                && !send_frame(socket, &ServerSyncFrame::Subscribed { topics: active }).await
            {
                return false;
            }
            true
        }
        ClientSyncCommand::Unsubscribe {
            topics: removed_topics,
        } => {
            let session_id = ensure_session(hub, detach_guard, owner_id).to_owned();
            let removed = hub.remove_topics(&session_id, &removed_topics);
            for key in &removed {
                topics.remove(key);
                remote_workers.stop(key);
            }
            if !removed.is_empty()
                && !send_frame(socket, &ServerSyncFrame::Unsubscribed { topics: removed }).await
            {
                return false;
            }
            true
        }
        ClientSyncCommand::Ping { ts } => send_frame(socket, &ServerSyncFrame::Pong { ts }).await,
        ClientSyncCommand::Pong { .. } => true,
    }
}

async fn recv_live(live_sub: &mut Option<live::Subscription>) -> Option<Arc<LiveEvent>> {
    let sub = live_sub.as_mut()?;
    loop {
        match sub.recv().await {
            Ok(event) => return Some(event),
            Err(broadcast::error::RecvError::Lagged(_)) => {}
            Err(broadcast::error::RecvError::Closed) => {
                *live_sub = None;
                return None;
            }
        }
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "maps every LiveEvent variant onto its client sync topics in one flat match"
)]
async fn forward_live_event(
    state: &AppState,
    auth: Option<&Auth>,
    hub: &ClientSyncHub,
    detach_guard: &mut SessionDetachGuard,
    topics: &HashSet<String>,
    socket: &mut WebSocket,
    event: &LiveEvent,
) -> bool {
    let Some(auth) = auth else {
        return true;
    };
    let owner_id = auth.0.account.id.as_str();
    match event {
        LiveEvent::Update { status_id } => {
            let has_candidate = topics.contains("home")
                || topics.contains(&format!("thread:{status_id}"))
                || topics
                    .iter()
                    .any(|t| t.starts_with("account:") || t.starts_with("thread:"));
            if !has_candidate {
                return true;
            }
            let Ok(Some(status)) = statuses::by_id(state.store().pool(), status_id).await else {
                return true;
            };
            let mut matched = Vec::new();
            if topics.contains("home") {
                matched.push("home".to_owned());
            }
            let account_topic = format!("account:{}", status.account_id);
            if topics.contains(&account_topic) {
                matched.push(account_topic);
            }
            let thread_topic = format!("thread:{}", status.id);
            if topics.contains(&thread_topic) {
                matched.push(thread_topic);
            }
            if let Some(parent_id) = status.in_reply_to_id.as_deref() {
                let parent_topic = format!("thread:{parent_id}");
                if topics.contains(&parent_topic) {
                    matched.push(parent_topic);
                }
            }
            if matched.is_empty() {
                return true;
            }
            let Ok(dto) = crate::statuses::dto(state, &status, Some(auth)).await else {
                return true;
            };
            let Ok(payload) = serde_json::to_value(&dto) else {
                return true;
            };
            let session_id = ensure_session(hub, detach_guard, Some(owner_id)).to_owned();
            for topic in matched {
                if !emit_event(
                    socket,
                    hub,
                    &session_id,
                    &topic,
                    "status.upsert",
                    payload.clone(),
                )
                .await
                {
                    return false;
                }
            }
            true
        }
        LiveEvent::Delete { status_id } => {
            let mut matched = Vec::new();
            if topics.contains("home") {
                matched.push("home".to_owned());
            }
            let thread_topic = format!("thread:{status_id}");
            if topics.contains(&thread_topic) {
                matched.push(thread_topic);
            }
            if matched.is_empty() {
                return true;
            }
            let payload = json!({ "id": status_id });
            let session_id = ensure_session(hub, detach_guard, Some(owner_id)).to_owned();
            for topic in matched {
                if !emit_event(
                    socket,
                    hub,
                    &session_id,
                    &topic,
                    "status.delete",
                    payload.clone(),
                )
                .await
                {
                    return false;
                }
            }
            true
        }
        LiveEvent::Notification { notification_id } => {
            if !topics.contains("notifications") {
                return true;
            }
            let Ok(Some(row)) = nodus_server_store::social::notification_by_id(
                state.store().pool(),
                owner_id,
                notification_id,
            )
            .await
            else {
                return true;
            };
            let Ok(dto) = crate::notifications::dto(state, &row, Some(auth)).await else {
                return true;
            };
            let Ok(payload) = serde_json::to_value(&dto) else {
                return true;
            };
            let session_id = ensure_session(hub, detach_guard, Some(owner_id)).to_owned();
            emit_event(
                socket,
                hub,
                &session_id,
                "notifications",
                "notification",
                payload,
            )
            .await
        }
        LiveEvent::Conversation { .. } | LiveEvent::FiltersChanged => true,
    }
}

async fn forward_remote_event(
    state: &AppState,
    viewer_id: Option<&str>,
    hub: &ClientSyncHub,
    session_id: &str,
    topic: &str,
    event: StreamEvent,
    socket: &mut WebSocket,
) -> bool {
    match event {
        StreamEvent::Update(status_id) => {
            let Ok(Some(row)) = statuses::by_id(state.store().pool(), &status_id).await else {
                return true;
            };
            let payload = match crate::pages::hydrate_statuses(
                state,
                vec![row],
                viewer_id,
                &[],
                None,
            )
            .await
            {
                Ok((mut items, _, _)) => items
                    .pop()
                    .and_then(|dto| serde_json::to_value(&dto).ok())
                    .unwrap_or_else(|| json!({ "id": status_id })),
                Err(_) => json!({ "id": status_id }),
            };
            emit_event(socket, hub, session_id, topic, "remote.status", payload).await
        }
        StreamEvent::Delete(status_id) => {
            let payload = json!({ "id": status_id });
            emit_event(socket, hub, session_id, topic, "remote.delete", payload).await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topic_parsing_validates_format_and_privacy() {
        let home = SyncTopic::from_str("home").expect("home");
        assert!(home.is_private());
        assert_eq!(home.as_canonical(), "home");

        let notifs = SyncTopic::from_str("notifications").expect("notifications");
        assert!(notifs.is_private());
        assert_eq!(notifs.as_canonical(), "notifications");

        let acct = SyncTopic::from_str("account:01abc").expect("account");
        assert!(!acct.is_private());
        assert_eq!(acct.as_canonical(), "account:01abc");

        let thread = SyncTopic::from_str("thread:01xyz").expect("thread");
        assert!(!thread.is_private());
        assert_eq!(thread.as_canonical(), "thread:01xyz");

        let remote = SyncTopic::from_str("remote_timeline:Misskey.IO:Local").expect("remote");
        assert!(!remote.is_private());
        assert_eq!(remote.as_canonical(), "remote_timeline:misskey.io:local");

        for bad in [
            "",
            "unknown",
            "account:",
            "account:a b",
            "thread:",
            "remote_timeline:misskey.io",
            "remote_timeline::local",
            "remote_timeline:misskey.io:",
            "remote_timeline:misskey.io:local:extra",
        ] {
            assert!(
                SyncTopic::from_str(bad).is_err(),
                "expected error for {bad:?}"
            );
        }
    }

    #[test]
    fn ring_buffer_replays_missed_events_on_resume() {
        let hub = ClientSyncHub::new(4, MAX_TOPICS, Duration::from_secs(120));
        let now = Instant::now();
        let initial = hub.create_or_resume(None, None, Some("acct-1"), now);
        assert!(!initial.resumed);
        assert_eq!(initial.seq, 0);

        for idx in 1..=3 {
            let seq = hub.record_event(
                &initial.session_id,
                "home".to_owned(),
                "status.upsert".to_owned(),
                json!({ "n": idx }),
            );
            assert_eq!(seq, idx);
        }
        hub.detach(&initial.session_id, now);

        let resumed = hub.create_or_resume(
            Some(&initial.session_id),
            Some(1),
            Some("acct-1"),
            now + Duration::from_secs(10),
        );
        assert!(resumed.resumed);
        assert_eq!(resumed.session_id, initial.session_id);
        assert_eq!(resumed.seq, 3);
        assert_eq!(resumed.resync_reason, None);
        assert_eq!(
            resumed
                .replay
                .iter()
                .map(|(s, _, _, _)| *s)
                .collect::<Vec<_>>(),
            vec![2, 3]
        );
    }

    #[test]
    fn evicted_gap_and_seq_ahead_emit_resync() {
        let hub = ClientSyncHub::new(3, MAX_TOPICS, Duration::from_secs(120));
        let now = Instant::now();
        let initial = hub.create_or_resume(None, None, None, now);

        for idx in 1..=5 {
            hub.record_event(
                &initial.session_id,
                "thread:1".to_owned(),
                "backfill.done".to_owned(),
                json!({ "n": idx }),
            );
        }
        hub.detach(&initial.session_id, now);

        // Ring holds [3, 4, 5], so last_seq=1 has a gap (missing seq 2).
        let expired = hub.create_or_resume(
            Some(&initial.session_id),
            Some(1),
            None,
            now + Duration::from_secs(5),
        );
        assert!(expired.resumed);
        assert_eq!(expired.resync_reason, Some("buffer_expired"));
        assert!(expired.replay.is_empty());

        // last_seq=2 is exactly contiguous with oldest buffered seq 3.
        let exact = hub.create_or_resume(
            Some(&initial.session_id),
            Some(2),
            None,
            now + Duration::from_secs(6),
        );
        assert!(exact.resumed);
        assert_eq!(exact.resync_reason, None);
        assert_eq!(
            exact
                .replay
                .iter()
                .map(|(s, _, _, _)| *s)
                .collect::<Vec<_>>(),
            vec![3, 4, 5]
        );

        // Client claiming a future seq triggers resync.
        let ahead = hub.create_or_resume(
            Some(&initial.session_id),
            Some(99),
            None,
            now + Duration::from_secs(7),
        );
        assert!(ahead.resumed);
        assert_eq!(ahead.resync_reason, Some("seq_ahead"));
    }

    #[test]
    fn resume_ttl_expires_disconnected_sessions() {
        let hub = ClientSyncHub::new(8, MAX_TOPICS, Duration::from_secs(120));
        let t0 = Instant::now();
        let initial = hub.create_or_resume(None, None, None, t0);
        hub.detach(&initial.session_id, t0);
        assert_eq!(hub.session_count(), 1);

        let after_ttl = t0 + Duration::from_secs(121);
        let fresh = hub.create_or_resume(Some(&initial.session_id), Some(0), None, after_ttl);
        assert!(!fresh.resumed);
        assert_ne!(fresh.session_id, initial.session_id);
        assert_eq!(hub.session_count(), 1);
    }

    #[test]
    fn owner_mismatch_refuses_resume() {
        let hub = ClientSyncHub::new(8, MAX_TOPICS, Duration::from_secs(120));
        let now = Instant::now();
        let alice = hub.create_or_resume(None, None, Some("alice"), now);
        hub.detach(&alice.session_id, now);

        let bob = hub.create_or_resume(
            Some(&alice.session_id),
            Some(0),
            Some("bob"),
            now + Duration::from_secs(1),
        );
        assert!(!bob.resumed);
        assert_ne!(bob.session_id, alice.session_id);
    }

    #[test]
    fn topic_limit_and_private_auth_are_enforced() {
        let hub = ClientSyncHub::new(8, 2, Duration::from_secs(120));
        let now = Instant::now();
        let anon = hub.create_or_resume(None, None, None, now);

        let (accepted, errors) = hub.add_topics(
            &anon.session_id,
            &[
                "home".to_owned(),
                "notifications".to_owned(),
                "account:1".to_owned(),
                "thread:1".to_owned(),
                "thread:2".to_owned(),
            ],
            false,
        );
        assert_eq!(accepted, vec!["account:1", "thread:1"]);
        assert_eq!(errors.len(), 3);
        assert!(matches!(
            &errors[0],
            ServerSyncFrame::Error { code, .. } if code == "unauthorized"
        ));
        assert!(matches!(
            &errors[1],
            ServerSyncFrame::Error { code, .. } if code == "unauthorized"
        ));
        assert!(matches!(
            &errors[2],
            ServerSyncFrame::Error { code, .. } if code == "topic_limit"
        ));

        let authed = hub.create_or_resume(None, None, Some("acct-1"), now);
        let (ok, errs) = hub.add_topics(
            &authed.session_id,
            &["home".to_owned(), "notifications".to_owned()],
            true,
        );
        assert_eq!(ok, vec!["home", "notifications"]);
        assert!(errs.is_empty());
    }

    #[tokio::test]
    async fn notify_backfill_done_delivers_to_subscribers() {
        let mut rx = subscribe_backfill();
        notify_backfill_done("account:01test");
        let received = rx.recv().await.expect("topic received");
        assert_eq!(received, "account:01test");
    }
}
