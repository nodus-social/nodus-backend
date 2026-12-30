//! Signed HTTP, SSE, and WebSocket client for talking to NSP v1 providers.

use std::time::Duration;

use chrono::Utc;
use nodus_server_federation::sign;
use nodus_server_sdk::sync::{
    decompress_bytes, AckWindowRequest, AckWindowResponse, CompressionCodec, CreateLeaseRequest,
    DeltaRequest, DeltaResponse, FetchRequest, FetchResponse, Lease, PatchLeaseRequest,
    ReconcileBucketsRequest, ReconcileBucketsResponse, ReconcileCheckRequest,
    ReconcileCheckResponse, ReconcileInventoryRequest, ReconcileInventoryResponse, SnapshotRequest,
    SnapshotResponse, SyncErrorBody, SyncErrorCode, SyncManifest, API_PREFIX, WELL_KNOWN_PATH,
};
use reqwest::header::{HeaderMap, HeaderValue, ACCEPT_ENCODING, CONTENT_ENCODING, RETRY_AFTER};
use reqwest::{Method, StatusCode};
use serde::de::DeserializeOwned;
use serde::Serialize;
use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
use tokio_tungstenite::tungstenite::http::HeaderValue as WsHeaderValue;
use url::Url;

/// Minimum/maximum clamp for peer `Retry-After` cooldowns (`30s..=900s`).
pub const RETRY_AFTER_MIN_SECS: u64 = 30;
pub const RETRY_AFTER_MAX_SECS: u64 = 900;

/// Typed error distinguishing recoverable `410` and `429`/`503` backoff conditions.
#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    #[error("cursor expired (floor={floor}, head={head})")]
    CursorExpired { floor: u64, head: u64 },
    #[error("lease expired or revoked")]
    LeaseExpired,
    #[error("rate limited / unavailable; retry after {retry_after_secs}s")]
    Backoff { retry_after_secs: u64 },
    #[error("HTTP {status}: {message}")]
    Http { status: StatusCode, message: String },
    #[error("transport error: {0}")]
    Transport(String),
    #[error("signing error: {0}")]
    Signing(String),
}

/// Signed NSP v1 client shared across all peer supervisor tasks.
#[derive(Clone)]
pub struct SyncClient {
    http: reqwest::Client,
    stream_http: reqwest::Client,
    key_id: String,
    private_key_pem: Option<String>,
}

impl SyncClient {
    /// Builds a client using standard `rustls` TLS (ALPN negotiates HTTP/2 or HTTP/1.1;
    /// HTTP/3 is handled at the edge proxy).
    pub fn new(key_id: String, private_key_pem: Option<String>) -> Self {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        let stream_http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(15))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            http,
            stream_http,
            key_id,
            private_key_pem,
        }
    }

    /// Fetches `GET /.well-known/nodus-sync` from `base_url`.
    pub async fn discover(&self, base_url: &str) -> Result<SyncManifest, ClientError> {
        let url = format!("{}{WELL_KNOWN_PATH}", base_url.trim_end_matches('/'));
        let resp = self
            .http
            .get(&url)
            .send()
            .await
            .map_err(|e| ClientError::Transport(e.to_string()))?;
        if !resp.status().is_success() {
            return Err(classify_error(resp).await);
        }
        resp.json::<SyncManifest>()
            .await
            .map_err(|e| ClientError::Transport(e.to_string()))
    }

    /// Creates a new Level 2 lease via `POST /federation/sync/v1/leases`.
    pub async fn create_lease(
        &self,
        base_url: &str,
        req: &CreateLeaseRequest,
    ) -> Result<Lease, ClientError> {
        self.post_json(base_url, &format!("{API_PREFIX}/leases"), req)
            .await
    }

    /// Renews or updates an existing lease via `PATCH /federation/sync/v1/leases/{lease_id}`.
    pub async fn patch_lease(
        &self,
        base_url: &str,
        lease_id: &str,
        req: &PatchLeaseRequest,
    ) -> Result<Lease, ClientError> {
        let path = format!("{API_PREFIX}/leases/{lease_id}");
        self.send_json(Method::PATCH, base_url, &path, req).await
    }

    /// Revokes a lease via `DELETE /federation/sync/v1/leases/{lease_id}`.
    pub async fn revoke_lease(&self, base_url: &str, lease_id: &str) -> Result<(), ClientError> {
        let path = format!("{API_PREFIX}/leases/{lease_id}");
        let url = format!("{}{path}", base_url.trim_end_matches('/'));
        let headers = self.signing_headers("DELETE", &url, b"")?;
        let resp = self
            .http
            .delete(&url)
            .headers(headers)
            .send()
            .await
            .map_err(|e| ClientError::Transport(e.to_string()))?;
        if resp.status().is_success() || resp.status() == StatusCode::NOT_FOUND {
            Ok(())
        } else {
            Err(classify_error(resp).await)
        }
    }

    /// Sends a deterministic ACK window and optional selective NACK ranges via
    /// `POST /federation/sync/v1/leases/{lease_id}/ack`.
    pub async fn ack_window(
        &self,
        base_url: &str,
        req: &AckWindowRequest,
    ) -> Result<AckWindowResponse, ClientError> {
        let path = format!("{API_PREFIX}/leases/{}/ack", req.lease_id);
        self.post_json(base_url, &path, req).await
    }

    /// Fetches a coalesced catch-up range via `POST /federation/sync/v1/delta`.
    pub async fn delta(
        &self,
        base_url: &str,
        req: &DeltaRequest,
    ) -> Result<DeltaResponse, ClientError> {
        self.post_json(base_url, &format!("{API_PREFIX}/delta"), req)
            .await
    }

    /// Fetches one cold-start snapshot page via `POST /federation/sync/v1/snapshot`.
    pub async fn snapshot(
        &self,
        base_url: &str,
        req: &SnapshotRequest,
    ) -> Result<SnapshotResponse, ClientError> {
        self.post_json(base_url, &format!("{API_PREFIX}/snapshot"), req)
            .await
    }

    /// Level 1 1-RTT version-vector check.
    pub async fn reconcile_check(
        &self,
        base_url: &str,
        req: &ReconcileCheckRequest,
    ) -> Result<ReconcileCheckResponse, ClientError> {
        self.post_json(base_url, &format!("{API_PREFIX}/reconcile/check"), req)
            .await
    }

    /// Level 1 bucket digest comparison.
    pub async fn reconcile_buckets(
        &self,
        base_url: &str,
        req: &ReconcileBucketsRequest,
    ) -> Result<ReconcileBucketsResponse, ClientError> {
        self.post_json(base_url, &format!("{API_PREFIX}/reconcile/buckets"), req)
            .await
    }

    /// Level 1 inventory fetch for mismatched buckets.
    pub async fn reconcile_inventory(
        &self,
        base_url: &str,
        req: &ReconcileInventoryRequest,
    ) -> Result<ReconcileInventoryResponse, ClientError> {
        self.post_json(base_url, &format!("{API_PREFIX}/reconcile/inventory"), req)
            .await
    }

    /// Level 1 targeted entity fetch.
    pub async fn fetch_entities(
        &self,
        base_url: &str,
        req: &FetchRequest,
    ) -> Result<FetchResponse, ClientError> {
        self.post_json(base_url, &format!("{API_PREFIX}/fetch"), req)
            .await
    }

    /// Opens a signed SSE live stream (`GET /federation/sync/v1/stream`).
    pub async fn open_sse_stream(
        &self,
        base_url: &str,
        lease_id: &str,
        after_seq: u64,
    ) -> Result<reqwest::Response, ClientError> {
        let url = format!(
            "{}{API_PREFIX}/stream?lease_id={lease_id}&after_seq={after_seq}",
            base_url.trim_end_matches('/')
        );
        let mut headers = self.signing_headers("GET", &url, b"")?;
        headers.insert(
            reqwest::header::ACCEPT,
            HeaderValue::from_static("text/event-stream"),
        );
        if let Ok(val) = HeaderValue::from_str(&after_seq.to_string()) {
            headers.insert("last-event-id", val);
        }
        let resp = self
            .stream_http
            .get(&url)
            .headers(headers)
            .send()
            .await
            .map_err(|e| ClientError::Transport(e.to_string()))?;
        if !resp.status().is_success() {
            return Err(classify_error(resp).await);
        }
        Ok(resp)
    }

    /// Opens a signed multiplexed WebSocket session (`GET /federation/sync/v1/session`).
    pub async fn open_session_ws(
        &self,
        base_url: &str,
    ) -> Result<
        tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
        ClientError,
    > {
        let http_url = format!("{}{API_PREFIX}/session", base_url.trim_end_matches('/'));
        self.connect_ws(&http_url).await
    }

    /// Opens a signed WebSocket live stream (`GET /federation/sync/v1/stream`).
    pub async fn open_ws_stream(
        &self,
        base_url: &str,
        lease_id: &str,
        after_seq: u64,
    ) -> Result<
        tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
        ClientError,
    > {
        let http_url = format!(
            "{}{API_PREFIX}/stream?lease_id={lease_id}&after_seq={after_seq}",
            base_url.trim_end_matches('/')
        );
        self.connect_ws(&http_url).await
    }

    async fn connect_ws(
        &self,
        http_url: &str,
    ) -> Result<
        tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
        ClientError,
    > {
        let ws_url = http_url
            .replacen("https://", "wss://", 1)
            .replacen("http://", "ws://", 1);
        let mut req = ws_url
            .into_client_request()
            .map_err(|e| ClientError::Transport(e.to_string()))?;
        let sig_headers = self.signing_headers("GET", http_url, b"")?;
        for (name, value) in &sig_headers {
            if let Ok(val) = value.to_str() {
                if let (Ok(ws_name), Ok(ws_val)) = (
                    tokio_tungstenite::tungstenite::http::HeaderName::from_bytes(
                        name.as_str().as_bytes(),
                    ),
                    WsHeaderValue::from_str(val),
                ) {
                    req.headers_mut().insert(ws_name, ws_val);
                }
            }
        }
        let (ws, _) = tokio_tungstenite::connect_async(req)
            .await
            .map_err(classify_ws_error)?;
        Ok(ws)
    }

    async fn post_json<T: Serialize, R: DeserializeOwned>(
        &self,
        base_url: &str,
        path: &str,
        body: &T,
    ) -> Result<R, ClientError> {
        self.send_json(Method::POST, base_url, path, body).await
    }

    async fn send_json<T: Serialize, R: DeserializeOwned>(
        &self,
        method: Method,
        base_url: &str,
        path: &str,
        body: &T,
    ) -> Result<R, ClientError> {
        let url = format!("{}{path}", base_url.trim_end_matches('/'));
        let bytes = serde_json::to_vec(body).map_err(|e| ClientError::Transport(e.to_string()))?;
        let mut headers = self.signing_headers(method.as_str(), &url, &bytes)?;
        headers.insert(
            reqwest::header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        headers.insert(ACCEPT_ENCODING, HeaderValue::from_static("zstd, gzip"));
        let resp = self
            .http
            .request(method, &url)
            .headers(headers)
            .body(bytes)
            .send()
            .await
            .map_err(|e| ClientError::Transport(e.to_string()))?;
        if !resp.status().is_success() {
            return Err(classify_error(resp).await);
        }
        let content_encoding = resp
            .headers()
            .get(CONTENT_ENCODING)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let raw_bytes = resp
            .bytes()
            .await
            .map_err(|e| ClientError::Transport(e.to_string()))?;
        let decoded = decode_response_body(content_encoding.as_deref(), &raw_bytes)?;
        serde_json::from_slice::<R>(&decoded).map_err(|e| ClientError::Transport(e.to_string()))
    }

    fn signing_headers(
        &self,
        method: &str,
        full_url: &str,
        body: &[u8],
    ) -> Result<HeaderMap, ClientError> {
        let mut headers = HeaderMap::new();
        let Some(ref pem) = self.private_key_pem else {
            return Ok(headers);
        };
        let parsed = Url::parse(full_url).map_err(|e| ClientError::Signing(e.to_string()))?;
        let host = parsed
            .host_str()
            .map(|h| match parsed.port() {
                Some(p) => format!("{h}:{p}"),
                None => h.to_owned(),
            })
            .ok_or_else(|| ClientError::Signing("missing host in URL".to_owned()))?;
        let target = match parsed.query() {
            Some(q) => format!("{}?{q}", parsed.path()),
            None => parsed.path().to_owned(),
        };
        let signed = sign(method, &target, &host, Utc::now(), body, &self.key_id, pem)
            .map_err(|e| ClientError::Signing(e.to_string()))?;
        for (k, v) in signed.pairs() {
            let val = HeaderValue::from_str(v).map_err(|e| ClientError::Signing(e.to_string()))?;
            headers.insert(k, val);
        }
        Ok(headers)
    }
}

/// Decompresses an HTTP response body according to its `Content-Encoding` header.
pub fn decode_response_body(
    content_encoding: Option<&str>,
    bytes: &[u8],
) -> Result<Vec<u8>, ClientError> {
    let raw_enc = content_encoding.map_or("identity", str::trim);
    let codec = CompressionCodec::parse_str(raw_enc).ok_or_else(|| {
        ClientError::Transport(format!("unsupported Content-Encoding: {raw_enc}"))
    })?;
    if codec == CompressionCodec::Identity {
        return Ok(bytes.to_vec());
    }
    decompress_bytes(bytes, codec).map_err(|e| ClientError::Transport(e.to_string()))
}

fn classify_ws_error(err: tokio_tungstenite::tungstenite::Error) -> ClientError {
    if let tokio_tungstenite::tungstenite::Error::Http(resp) = err {
        let code = resp.status().as_u16();
        let status = StatusCode::from_u16(code).unwrap_or(StatusCode::BAD_GATEWAY);
        if status == StatusCode::TOO_MANY_REQUESTS || status == StatusCode::SERVICE_UNAVAILABLE {
            let retry_after = resp
                .headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok());
            return ClientError::Backoff {
                retry_after_secs: clamp_retry_after(retry_after, None),
            };
        }
        return ClientError::Http {
            status,
            message: format!("WebSocket upgrade rejected with HTTP {code}"),
        };
    }
    ClientError::Transport(err.to_string())
}

/// Parses and clamps `Retry-After` seconds into `30..=900`.
#[must_use]
pub fn clamp_retry_after(raw: Option<&str>, body_hint: Option<u64>) -> u64 {
    let parsed = raw
        .and_then(|s| s.trim().parse::<u64>().ok())
        .or(body_hint)
        .unwrap_or(60);
    parsed.clamp(RETRY_AFTER_MIN_SECS, RETRY_AFTER_MAX_SECS)
}

async fn classify_error(resp: reqwest::Response) -> ClientError {
    let status = resp.status();
    let retry_after_hdr = resp
        .headers()
        .get(RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let text = resp.text().await.unwrap_or_default();
    let parsed: Option<SyncErrorBody> = serde_json::from_str(&text).ok();

    if status == StatusCode::TOO_MANY_REQUESTS || status == StatusCode::SERVICE_UNAVAILABLE {
        let secs = clamp_retry_after(
            retry_after_hdr.as_deref(),
            parsed.as_ref().and_then(|b| b.retry_after_secs),
        );
        return ClientError::Backoff {
            retry_after_secs: secs,
        };
    }
    if status == StatusCode::GONE {
        if let Some(body) = parsed {
            if body.code == SyncErrorCode::CursorExpired {
                return ClientError::CursorExpired {
                    floor: body.log_floor_seq.unwrap_or(0),
                    head: body.log_head_seq.unwrap_or(0),
                };
            }
            if body.code == SyncErrorCode::LeaseExpired {
                return ClientError::LeaseExpired;
            }
        }
    }
    ClientError::Http {
        status,
        message: text,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_after_is_clamped_to_polite_bounds() {
        assert_eq!(clamp_retry_after(Some("5"), None), RETRY_AFTER_MIN_SECS);
        assert_eq!(clamp_retry_after(Some("120"), None), 120);
        assert_eq!(clamp_retry_after(Some("5000"), None), RETRY_AFTER_MAX_SECS);
        assert_eq!(clamp_retry_after(None, Some(90)), 90);
        assert_eq!(clamp_retry_after(None, None), 60);
    }

    #[test]
    fn decode_response_body_handles_zstd_gzip_and_identity() {
        let sample = br#"{"hello":"nodus sync compression test payload"}"#.repeat(16);
        assert_eq!(decode_response_body(None, &sample).expect("id"), sample);
        assert_eq!(
            decode_response_body(Some("identity"), &sample).expect("id"),
            sample
        );
        for codec in [CompressionCodec::Zstd, CompressionCodec::Gzip] {
            let (used, compressed) =
                nodus_server_sdk::sync::compress_bytes(&sample, codec, 64).expect("compress");
            assert_eq!(used, codec);
            let decoded =
                decode_response_body(Some(codec.as_str()), &compressed).expect("decompress");
            assert_eq!(decoded, sample);
        }
        assert!(decode_response_body(Some("br"), &sample).is_err());
    }
}
