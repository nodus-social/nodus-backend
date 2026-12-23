//! Sending the notifications slice 1 stored: RFC 8291 `aes128gcm` encryption and VAPID.
//!
//! A push message is encrypted to the browser's own key (`p256dh`), authenticated with its
//! `auth` secret, and signed for the push service with the instance's VAPID key. Nothing
//! here reads a table the API may write; the queue lives in [`nodus_server_store::push`].
//!
//! The sender is a loop in this process, like the mail outbox. One dead endpoint is never
//! allowed to hold back the batch: each subscription is tried, its failure counted, and
//! the next one starts. Every endpoint is dialled through [`crate::remote::outbound_client`],
//! which refuses non-public addresses and never follows redirects.

use std::time::Duration;

use aes_gcm::aead::{Aead, KeyInit, Payload};
use aes_gcm::{Aes128Gcm, Nonce};
use base64::Engine;
use hkdf::Hkdf;
use p256::ecdh::EphemeralSecret;
use p256::elliptic_curve::rand_core::{OsRng, RngCore};
use p256::elliptic_curve::sec1::ToEncodedPoint;
use p256::PublicKey;
use sha2::Sha256;
use sqlx::PgPool;

use nodus_server_runtime::Vapid;
use nodus_server_store::push;

/// How many failed deliveries retire a subscription. Ten transient errors — a laptop
/// asleep for ten send windows — is long enough that a working browser is not dropped,
/// and short enough that a removed profile stops costing a request per notification.
pub const MAX_FAILURES: i32 = 10;

/// Seconds a push service may keep a message for a device that is offline.
const TTL_SECONDS: u32 = 3600;
/// The largest record this sender emits. One record holds the whole payload.
const RECORD_SIZE: u32 = 4096;
/// The largest plaintext payload, in bytes, that one record can carry.
///
/// RFC 8291 section 4 requires `rs` to be strictly greater than the payload plus the
/// padding delimiter (1 byte) and the authentication tag (16 bytes), so a payload must
/// stay below `RECORD_SIZE - 17` bytes.
pub const MAX_PAYLOAD_BYTES: usize = RECORD_SIZE as usize - 18;
/// How often the queue is read when it is empty.
const POLL: Duration = Duration::from_secs(5);
/// How many queue rows one pass takes.
const BATCH: i64 = 20;
/// How long one worker owns a claimed notification. A row fans out to every subscription
/// on the account, each endpoint given up to `TIMEOUT`, so the lease outlives the slowest
/// batch while still letting a crashed worker's row return on a later pass.
const CLAIM_LEASE_SECS: i64 = 300;
/// How long one push service is given before it counts as failed.
const TIMEOUT: Duration = Duration::from_secs(10);

/// What one pass did, for the log line and the tests.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DeliveryReport {
    pub sent: usize,
    pub failed: usize,
    pub removed: usize,
}

/// Encrypts `payload` for one browser subscription, exactly as RFC 8291 section 3.3.
///
/// # Errors
///
/// Fails when either key is not base64url (padded or unpadded), when `p256dh` is not a
/// P-256 point, when `auth` is not a 16-byte secret, when the payload exceeds
/// [`MAX_PAYLOAD_BYTES`], or when the AES-GCM primitive refuses the inputs. A malformed
/// stored row fails only its own send.
pub fn encrypt(p256dh: &str, auth: &str, payload: &[u8]) -> Result<Vec<u8>, String> {
    let ua_public = decode_public_key(p256dh)?;
    let auth_secret = decode_auth(auth)?;

    let ephemeral = EphemeralSecret::random(&mut OsRng);
    let as_public = ephemeral.public_key().to_encoded_point(false);
    let shared = ephemeral.diffie_hellman(&ua_public);
    // RFC 8291 section 3.3: the receiver key in `key_info` is the uncompressed point,
    // even when the client stored a compressed one.
    let ua_public = ua_public.to_encoded_point(false);

    let mut salt = [0u8; 16];
    OsRng.fill_bytes(&mut salt);
    seal(
        ua_public.as_bytes(),
        as_public.as_bytes(),
        shared.raw_secret_bytes(),
        &auth_secret,
        &salt,
        payload,
    )
}

/// Checks the two browser-supplied keys before a subscription row is stored.
///
/// # Errors
///
/// Fails when `p256dh` does not decode to a P-256 point or when `auth` does not decode to
/// a 16-byte secret.
pub fn validate_keys(p256dh: &str, auth: &str) -> Result<(), String> {
    let _ = decode_public_key(p256dh)?;
    let _ = decode_auth(auth)?;
    Ok(())
}

fn decode_public_key(p256dh: &str) -> Result<PublicKey, String> {
    let bytes = decode(p256dh).map_err(|error| format!("p256dh: {error}"))?;
    PublicKey::from_sec1_bytes(&bytes)
        .map_err(|error| format!("p256dh is not a P-256 point: {error}"))
}

fn decode_auth(auth: &str) -> Result<Vec<u8>, String> {
    let secret = decode(auth).map_err(|error| format!("auth: {error}"))?;
    if secret.len() != 16 {
        return Err(format!("auth must be 16 bytes, got {}", secret.len()));
    }
    Ok(secret)
}

/// Seals one payload with the derived keys, header and RFC 8188 record framing.
fn seal(
    ua_public: &[u8],
    as_public: &[u8],
    shared_secret: &[u8],
    auth_secret: &[u8],
    salt: &[u8; 16],
    payload: &[u8],
) -> Result<Vec<u8>, String> {
    if payload.len() > MAX_PAYLOAD_BYTES {
        return Err(format!(
            "payload is {} bytes, one aes128gcm record carries at most {MAX_PAYLOAD_BYTES} bytes",
            payload.len()
        ));
    }
    // RFC 8291 section 3.4: the auth secret salts the ECDH output, and the two public
    // keys are the info that binds the result to this subscription and this sender. The
    // receiver key is always the 65-byte uncompressed point, even when stored compressed.
    let mut auth_info = Vec::with_capacity(14 + ua_public.len() + as_public.len());
    auth_info.extend_from_slice(b"WebPush: info\x00");
    auth_info.extend_from_slice(ua_public);
    auth_info.extend_from_slice(as_public);
    let ikm_hkdf = Hkdf::<Sha256>::new(Some(auth_secret), shared_secret);
    let mut ikm = [0u8; 32];
    ikm_hkdf
        .expand(&auth_info, &mut ikm)
        .map_err(|error| format!("key derivation failed: {error}"))?;

    let hkdf = Hkdf::<Sha256>::new(Some(salt), &ikm);
    let mut cek = [0u8; 16];
    hkdf.expand(b"Content-Encoding: aes128gcm\x00", &mut cek)
        .map_err(|error| format!("content key derivation failed: {error}"))?;
    let mut nonce = [0u8; 12];
    hkdf.expand(b"Content-Encoding: nonce\x00", &mut nonce)
        .map_err(|error| format!("nonce derivation failed: {error}"))?;

    let mut header = Vec::with_capacity(16 + 4 + 1 + as_public.len());
    header.extend_from_slice(salt);
    header.extend_from_slice(&RECORD_SIZE.to_be_bytes());
    header.push(u8::try_from(as_public.len()).map_err(|_| "sender key is too long")?);
    header.extend_from_slice(as_public);

    // 0x02 is the last-record delimiter: no padding follows this payload.
    let mut plaintext = payload.to_vec();
    plaintext.push(0x02);
    let cipher = Aes128Gcm::new_from_slice(&cek).map_err(|error| error.to_string())?;
    let ciphertext = cipher
        .encrypt(
            Nonce::from_slice(&nonce),
            Payload {
                msg: &plaintext,
                // RFC 8188 section 2 authenticates the plaintext with empty AAD; the
                // header is authenticated through the derived key, not as AAD.
                aad: &[],
            },
        )
        .map_err(|error| format!("payload could not be encrypted: {error}"))?;

    let mut body = header;
    body.extend_from_slice(&ciphertext);
    Ok(body)
}

/// Claims and sends every queued notification that is still owed.
///
/// The claim keeps another replica from sending the same row while this worker holds its
/// lease. A row is marked sent even when every subscription for it failed: the queue is a
/// list of notifications, not of endpoints, and a retry would repeat the same dead
/// delivery. The subscription's own failure counter is what remembers a bad endpoint.
///
/// # Errors
///
/// Fails only when the queue itself cannot be read or written. Per-endpoint errors are
/// counted on the subscription row.
pub async fn deliver_due(
    pool: &PgPool,
    vapid: &Vapid,
    limit: i64,
) -> Result<DeliveryReport, sqlx::Error> {
    let rows = push::claim(pool, limit, CLAIM_LEASE_SECS).await?;
    let mut report = DeliveryReport::default();

    for job in rows {
        let Some(notice) = push::notice(pool, &job.account_id, &job.notification_id).await? else {
            // The notification was deleted before it could be sent; there is nothing to
            // say and no reason to keep the row.
            push::mark_sent(pool, &job.id).await?;
            continue;
        };
        let payload = payload_for(&job.kind, &notice);
        let body = payload_bytes(payload);

        let subscriptions = push::list(pool, &job.account_id).await?;
        for subscription in subscriptions {
            if !alert_enabled(&subscription.alerts, &job.kind) {
                continue;
            }
            match send_one(vapid, &subscription, &body).await {
                Ok(()) => {
                    push::record_success(pool, &subscription.account_id, &subscription.endpoint)
                        .await?;
                    report.sent += 1;
                }
                Err(SendFailure::Gone) => {
                    push::delete(pool, &subscription.account_id, &subscription.endpoint).await?;
                    report.removed += 1;
                }
                Err(SendFailure::Failed(error)) => {
                    tracing::warn!(
                        endpoint = %subscription.endpoint,
                        %error,
                        "push delivery failed"
                    );
                    if let Some(row) =
                        push::record_failure(pool, &subscription.account_id, &subscription.endpoint)
                            .await?
                    {
                        if row.failure_count >= MAX_FAILURES {
                            push::delete(pool, &row.account_id, &row.endpoint).await?;
                            report.removed += 1;
                        }
                    }
                    report.failed += 1;
                }
            }
        }
        push::mark_sent(pool, &job.id).await?;
    }
    Ok(report)
}

/// The queue's delivery loop. The first pass runs immediately so a restart drains what was
/// queued while the previous process was exiting.
pub async fn run(pool: PgPool, vapid: Vapid) {
    let mut ticker = tokio::time::interval(POLL);
    loop {
        ticker.tick().await;
        match deliver_due(&pool, &vapid, BATCH).await {
            Ok(report) if report != DeliveryReport::default() => {
                tracing::info!(
                    sent = report.sent,
                    failed = report.failed,
                    removed = report.removed,
                    "push delivered"
                );
            }
            Ok(_) => {}
            Err(error) => tracing::error!(%error, "push queue could not be read"),
        }
    }
}

/// The JSON a service worker shows. `access_token` is omitted: a push subscription has no
/// per-device token, and inventing one would make a client present a credential this
/// instance never issued.
///
/// `tag` exists so a browser coalesces replacements instead of stacking them: two
/// notifications about the same thing share a tag and the second REPLACES the first; two
/// notifications about different things never share one, because a shared tag would
/// silently swallow the older notification. The target is the status for status kinds and
/// the actor's account for follow kinds; a kind with no target id in this row (an appeal,
/// a moderation notice, an admin report) uses the notification's own id, which can never
/// collide with another notification.
///
/// `renotify` makes a replacement alert again. Chrome replaces a same-tag notification
/// silently unless the new one sets it, so without it only the first favourite of a post
/// is ever heard. It is set for the kinds where a replacement is a new event and omitted
/// for the kinds where it is a duplicate of one fact. See [`renotify`].
fn payload_for(kind: &str, notice: &push::NoticeRow) -> serde_json::Value {
    let body = notice
        .note
        .as_deref()
        .map(plain_text)
        .filter(|text| !text.is_empty())
        .or_else(|| status_body(notice))
        .unwrap_or_else(|| sentence(kind).to_owned());
    let mut payload = serde_json::json!({
        "title": notice.actor.as_deref().unwrap_or("Nodus"),
        "body": body,
        "tag": tag(kind, notice),
        "data": { "url": target_url(kind, notice) },
        "icon": crate::assets::ICON_PATH,
    });
    if renotify(kind) {
        payload["renotify"] = serde_json::Value::Bool(true);
    }
    payload
}

/// The words a push shows for a status: the content warning when one is set, otherwise
/// the status text. `None` when neither carries text, so the caller falls back to the
/// kind's own sentence.
fn status_body(notice: &push::NoticeRow) -> Option<String> {
    notice
        .status_spoiler
        .as_deref()
        .map(plain_text)
        .filter(|text| !text.is_empty())
        .or_else(|| {
            notice
                .status_text
                .as_deref()
                .map(plain_text)
                .filter(|text| !text.is_empty())
        })
}

/// One line of plain text for a notification banner: markup removed, stored entities
/// decoded and runs of whitespace collapsed, because a push service shows the body
/// verbatim and a stored status may still carry the HTML it was rendered from or the
/// escapes written into plain-text fields.
fn plain_text(raw: &str) -> String {
    let stripped = strip_markup(raw);
    let decoded = crate::html::unescape_text(&stripped);
    decoded.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Removes spans that are HTML markup, leaving a bare `<` in text such as `1 < 2` alone.
fn strip_markup(raw: &str) -> String {
    let mut text = String::with_capacity(raw.len());
    let mut rest = raw;
    while let Some(open) = rest.find('<') {
        text.push_str(&rest[..open]);
        let after = &rest[open + 1..];
        if let Some(len) = markup_len(after) {
            rest = &after[len..];
        } else {
            text.push('<');
            rest = after;
        }
    }
    text.push_str(rest);
    text
}

/// The bytes of an HTML tag at the start of `rest` (just after `<`), through its closing
/// `>`, or `None` when the `<` is ordinary text.
fn markup_len(rest: &str) -> Option<usize> {
    let bytes = rest.as_bytes();
    let first = *bytes.first()?;
    if !(first.is_ascii_alphabetic() || matches!(first, b'/' | b'!' | b'?')) {
        return None;
    }
    if first == b'/' && !bytes.get(1).is_some_and(u8::is_ascii_alphabetic) {
        return None;
    }
    if first.is_ascii_alphabetic() || first == b'/' {
        let mut index = usize::from(first == b'/');
        let name_start = index;
        while bytes.get(index).is_some_and(u8::is_ascii_alphanumeric) {
            index += 1;
        }
        if index == name_start {
            return None;
        }
        // A tag name ends at whitespace, a self-closing slash, or the closing `>`.
        if !bytes
            .get(index)
            .is_some_and(|byte| byte.is_ascii_whitespace() || matches!(byte, b'/' | b'>'))
        {
            return None;
        }
    } else {
        let next = *bytes.get(1)?;
        let declaration = match first {
            b'!' => next.is_ascii_alphabetic() || next == b'-',
            _ => next.is_ascii_alphabetic(),
        };
        if !declaration {
            return None;
        }
    }
    let end = rest.find('>')?;
    if rest[..end].contains('<') {
        return None;
    }
    Some(end + 1)
}

/// Serializes one payload, shortening its `body` text when a long note would push the
/// JSON past [`MAX_PAYLOAD_BYTES`] and overflow the single RFC 8188 record.
fn payload_bytes(mut payload: serde_json::Value) -> Vec<u8> {
    let mut body = payload
        .get("body")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
        .to_owned();
    loop {
        let bytes = serde_json::to_vec(&payload).unwrap_or_default();
        if bytes.len() <= MAX_PAYLOAD_BYTES || body.is_empty() {
            return bytes;
        }
        let excess = bytes.len() - MAX_PAYLOAD_BYTES;
        let mut keep = body.len().saturating_sub(excess);
        while !body.is_char_boundary(keep) {
            keep -= 1;
        }
        body.truncate(keep);
        payload["body"] = serde_json::Value::String(body.clone());
    }
}

/// Whether a same-tag replacement should alert again.
///
/// `mention`: another reply is a different person's words — news.
/// `favourite`: another favouriter is a different person — news.
/// `reblog`: another booster is a different person — news.
/// `follow`: two notices about the same follower repeat one fact — not news, stay silent.
/// Every other kind keeps the conservative answer, alert: inheriting silence would drop a
/// notification the reader never saw, which is worse than one extra buzz.
fn renotify(kind: &str) -> bool {
    match kind {
        // A second notice about the same follower repeats one fact.
        "follow" => false,
        // Mention, favourite and reblog (and any kind added later): a replacement is a
        // new event from a different person, and silence would drop it.
        _ => true,
    }
}

/// The replacement key. Two notifications with the same key are about the same target and
/// the newer one wins in the browser; keys for different targets must not meet.
fn tag(kind: &str, notice: &push::NoticeRow) -> String {
    match kind {
        "mention" | "favourite" | "reblog" | "poll" | "status" | "update" => notice
            .status_id
            .as_deref()
            .map_or_else(|| notification_tag(notice), |id| format!("{kind}:{id}")),
        "follow" | "follow_request" | "admin.sign_up" => {
            format!("{kind}:{}", notice.from_account_id)
        }
        // An appeal, a moderation notice and an admin report carry no target id in this
        // row; the notification id is unique, so these never coalesce with anything.
        _ => notification_tag(notice),
    }
}

fn notification_tag(notice: &push::NoticeRow) -> String {
    format!("notification:{}", notice.id)
}

/// The path a click opens. A status notification opens the status's permalink (whichever
/// account wrote it), a follow opens the actor's profile, and a notice with no target page
/// opens the notification list. A remote account is named by `username@domain`: a bare
/// `/@username` would route to a local profile that does not exist. The path is relative
/// because no base URL is known here; the web client resolves it against its own origin.
fn target_url(kind: &str, notice: &push::NoticeRow) -> String {
    match kind {
        "mention" | "favourite" | "reblog" | "poll" | "status" | "update" => {
            match (notice.status_author.as_deref(), notice.status_id.as_deref()) {
                (Some(author), Some(id)) => format!(
                    "/@{}/{id}",
                    acct(author, notice.status_author_domain.as_deref())
                ),
                _ => "/notifications".to_owned(),
            }
        }
        "follow" | "follow_request" => notice.actor_username.as_deref().map_or_else(
            || "/notifications".to_owned(),
            |name| format!("/@{}", acct(name, notice.actor_domain.as_deref())),
        ),
        _ => "/notifications".to_owned(),
    }
}

/// The account part of a profile path: `name@host` for a remote account, `name` for one
/// hosted here (whose `domain` column is absent).
fn acct(username: &str, domain: Option<&str>) -> String {
    match domain.filter(|domain| !domain.is_empty()) {
        Some(domain) => format!("{username}@{domain}"),
        None => username.to_owned(),
    }
}

fn sentence(kind: &str) -> &'static str {
    match kind {
        "mention" => "You were mentioned",
        "reblog" => "Someone boosted your post",
        "follow" => "You have a new follower",
        "follow_request" => "You have a new follow request",
        "favourite" => "Someone favourited your post",
        "poll" => "A poll you voted in has ended",
        "status" => "Someone you follow posted",
        "update" => "A post you interacted with was edited",
        "admin.sign_up" => "A new account signed up",
        "admin.report" => "A new report needs moderation",
        _ => "You have a new notification",
    }
}

fn alert_enabled(alerts: &serde_json::Value, kind: &str) -> bool {
    alerts
        .get(kind)
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false)
}

enum SendFailure {
    /// The push service says the subscription no longer exists.
    Gone,
    /// A transport or server error worth counting.
    Failed(String),
}

async fn send_one(
    vapid: &Vapid,
    subscription: &push::SubscriptionRow,
    body: &[u8],
) -> Result<(), SendFailure> {
    let client = crate::remote::outbound_client(&subscription.endpoint, TIMEOUT)
        .await
        .map_err(|error| SendFailure::Failed(error.message().to_owned()))?;
    let authorization = vapid
        .authorization(&subscription.endpoint)
        .map_err(SendFailure::Failed)?;
    let encrypted =
        encrypt(&subscription.p256dh, &subscription.auth, body).map_err(SendFailure::Failed)?;
    let response = client
        .post(&subscription.endpoint)
        .header(reqwest::header::AUTHORIZATION, authorization)
        .header(reqwest::header::CONTENT_ENCODING, "aes128gcm")
        .header(reqwest::header::CONTENT_TYPE, "application/octet-stream")
        .header("TTL", TTL_SECONDS.to_string())
        .body(encrypted)
        .send()
        .await
        .map_err(|error| SendFailure::Failed(error.to_string()))?;
    let status = response.status();
    if status.is_success() {
        return Ok(());
    }
    if status == reqwest::StatusCode::NOT_FOUND || status == reqwest::StatusCode::GONE {
        return Err(SendFailure::Gone);
    }
    Err(SendFailure::Failed(format!(
        "push service answered {status}"
    )))
}

fn decode(value: &str) -> Result<Vec<u8>, String> {
    let value = value.trim().trim_end_matches('=');
    base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(value)
        .or_else(|_| base64::engine::general_purpose::STANDARD_NO_PAD.decode(value))
        .map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bare_notice() -> push::NoticeRow {
        push::NoticeRow {
            id: "notification:1".to_owned(),
            from_account_id: "actor".to_owned(),
            status_id: None,
            note: None,
            actor: None,
            actor_username: None,
            actor_domain: None,
            status_text: None,
            status_spoiler: None,
            status_author: None,
            status_author_domain: None,
        }
    }

    /// A kind the match has never seen must alert, not inherit the silent replacement a
    /// missing `renotify` gives.
    #[test]
    fn an_unknown_kind_alerts_rather_than_replacing_silently() {
        let payload = payload_for("kind.added.later", &bare_notice());
        assert_eq!(
            payload.get("renotify"),
            Some(&serde_json::Value::Bool(true))
        );
    }

    /// A content warning hides the post behind its own words, and neither the warning nor
    /// the body may carry the markup they were stored with into the banner.
    #[test]
    fn a_content_warning_is_preferred_and_html_is_stripped() {
        let mut notice = bare_notice();
        notice.status_id = Some("status-1".to_owned());
        notice.status_author = Some("alice".to_owned());
        notice.status_text = Some("<p>Hello <b>world</b></p>".to_owned());
        let payload = payload_for("mention", &notice);
        assert_eq!(payload["body"], "Hello world");

        notice.status_spoiler = Some("<strong>Spoiler</strong> ahead".to_owned());
        let payload = payload_for("mention", &notice);
        assert_eq!(payload["body"], "Spoiler ahead");

        notice.status_spoiler = Some("   ".to_owned());
        let payload = payload_for("mention", &notice);
        assert_eq!(payload["body"], "Hello world");
    }

    /// Stored status text and content warnings are plain text that the federation path
    /// escaped: push decodes the entities once and leaves a bare `<` alone.
    #[test]
    fn stored_plain_text_is_unescaped_without_eating_bare_angle_brackets() {
        let mut notice = bare_notice();
        notice.status_id = Some("status-1".to_owned());
        notice.status_author = Some("alice".to_owned());

        notice.status_text = Some("Cats &amp; dogs".to_owned());
        assert_eq!(payload_for("mention", &notice)["body"], "Cats & dogs");

        notice.status_spoiler = Some("Don&#39;t spoil".to_owned());
        assert_eq!(payload_for("mention", &notice)["body"], "Don't spoil");

        notice.status_spoiler = None;
        notice.status_text = Some("1 < 2, me <3 you, and </3> too".to_owned());
        assert_eq!(
            payload_for("mention", &notice)["body"],
            "1 < 2, me <3 you, and </3> too"
        );

        notice.status_text = Some("&lt;b&gt;literal&lt;/b&gt;".to_owned());
        assert_eq!(payload_for("mention", &notice)["body"], "<b>literal</b>");
    }

    /// A remote account has to be named with its domain or the click lands on a local
    /// profile that does not exist; a local account keeps the bare handle.
    #[test]
    fn a_remote_profile_path_names_the_domain() {
        let mut notice = bare_notice();
        notice.status_id = Some("status-1".to_owned());
        notice.status_author = Some("bob".to_owned());
        notice.status_author_domain = Some("peer.test".to_owned());
        notice.actor_username = Some("carol".to_owned());
        notice.actor_domain = Some("peer.test".to_owned());

        assert_eq!(target_url("mention", &notice), "/@bob@peer.test/status-1");
        assert_eq!(target_url("follow", &notice), "/@carol@peer.test");

        notice.status_author_domain = None;
        notice.actor_domain = None;
        assert_eq!(target_url("mention", &notice), "/@bob/status-1");
        assert_eq!(target_url("follow", &notice), "/@carol");
    }

    /// A status that was deleted before the push went out has no words and no permalink;
    /// the notice still goes out, with the kind's own sentence and the notification list.
    #[test]
    fn a_deleted_status_falls_back_to_the_notification_list() {
        let mut notice = bare_notice();
        notice.status_id = Some("status-1".to_owned());
        let payload = payload_for("mention", &notice);
        assert_eq!(payload["body"], "You were mentioned");
        assert_eq!(payload["data"]["url"], "/notifications");
    }

    fn test_secret(seed: u8) -> p256::SecretKey {
        let mut scalar = [0u8; 32];
        scalar[31] = seed;
        p256::SecretKey::from_slice(&scalar).expect("test scalar")
    }

    fn test_keys(seed: u8) -> (String, String) {
        let p256dh = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(
            test_secret(seed)
                .public_key()
                .to_encoded_point(false)
                .as_bytes(),
        );
        let auth = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode([seed; 16]);
        (p256dh, auth)
    }

    fn decrypt_body(secret: &p256::SecretKey, auth: &[u8], body: &[u8]) -> Vec<u8> {
        let salt = &body[..16];
        let key_len = body[20] as usize;
        let sender_bytes = &body[21..21 + key_len];
        let ciphertext = &body[21 + key_len..];
        let ua_public = secret.public_key().to_encoded_point(false);
        let sender = p256::PublicKey::from_sec1_bytes(sender_bytes).expect("sender key");
        let shared = p256::ecdh::diffie_hellman(secret.to_nonzero_scalar(), sender.as_affine());
        let mut info = b"WebPush: info\x00".to_vec();
        info.extend_from_slice(ua_public.as_bytes());
        info.extend_from_slice(sender_bytes);
        let mut ikm = [0u8; 32];
        Hkdf::<Sha256>::new(Some(auth), shared.raw_secret_bytes())
            .expand(&info, &mut ikm)
            .expect("ikm");
        let hkdf = Hkdf::<Sha256>::new(Some(salt), &ikm);
        let mut cek = [0u8; 16];
        hkdf.expand(b"Content-Encoding: aes128gcm\x00", &mut cek)
            .expect("cek");
        let mut nonce = [0u8; 12];
        hkdf.expand(b"Content-Encoding: nonce\x00", &mut nonce)
            .expect("nonce");
        let cipher = Aes128Gcm::new_from_slice(&cek).expect("cipher");
        let mut plaintext = cipher
            .decrypt(
                Nonce::from_slice(&nonce),
                Payload {
                    msg: ciphertext,
                    aad: &[],
                },
            )
            .expect("decrypt");
        assert_eq!(plaintext.pop(), Some(0x02), "single last-record delimiter");
        plaintext
    }

    #[test]
    fn decode_accepts_padded_and_unpadded_base64_alphabets() {
        let raw = [0xfb, 0xff, 0xef, 0x01, 0x80];
        for encoded in [
            base64::engine::general_purpose::STANDARD.encode(raw),
            base64::engine::general_purpose::STANDARD_NO_PAD.encode(raw),
            base64::engine::general_purpose::URL_SAFE.encode(raw),
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(raw),
        ] {
            assert_eq!(decode(&encoded).expect("decode"), raw, "{encoded}");
        }
    }

    #[test]
    fn validate_keys_checks_the_point_and_the_auth_length() {
        let (p256dh, auth) = test_keys(3);
        validate_keys(&p256dh, &auth).expect("valid keys");
        assert!(validate_keys("not base64!", &auth).is_err());
        let short_auth = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode([0u8; 15]);
        assert!(validate_keys(&p256dh, &short_auth).is_err());
    }

    #[test]
    fn rfc_8291_section_5_vector_seals_to_the_published_body() {
        let payload =
            decode("V2hlbiBJIGdyb3cgdXAsIEkgd2FudCB0byBiZSBhIHdhdGVybWVsb24").expect("plaintext");
        let ua_public = decode(
            "BCVxsr7N_eNgVRqvHtD0zTZsEc6-VV-JvLexhqUzORcxaOzi6-AYWXvTBHm4bjyPjs7Vd8pZGH6SRpkNtoIAiw4",
        )
        .expect("ua_public");
        let as_public = decode(
            "BP4z9KsN6nGRTbVYI_c7VJSPQTBtkgcy27mlmlMoZIIgDll6e3vCYLocInmYWAmS6TlzAC8wEqKK6PBru3jl7A8",
        )
        .expect("as_public");
        assert_eq!(ua_public.len(), 65, "uncompressed P-256 point");
        assert_eq!(as_public.len(), 65, "uncompressed P-256 point");
        let shared_secret =
            decode("kyrL1jIIOHEzg3sM2ZWRHDRB62YACZhhSlknJ672kSs").expect("shared secret");
        let auth_secret = decode("BTBZMqHH6r4Tts7J_aSIgg").expect("auth secret");
        let salt: [u8; 16] = decode("DGv6ra1nlYgDCS1FRnbzlw")
            .expect("salt")
            .try_into()
            .expect("salt is 16 bytes");
        let body = seal(
            &ua_public,
            &as_public,
            &shared_secret,
            &auth_secret,
            &salt,
            &payload,
        )
        .expect("seal");
        let mut expected = decode(
            "DGv6ra1nlYgDCS1FRnbzlwAAEABBBP4z9KsN6nGRTbVYI_c7VJSPQTBtkgcy27mlmlMoZIIgDll6e3vCYLocInmYWAmS6TlzAC8wEqKK6PBru3jl7A8",
        )
        .expect("header");
        expected.extend_from_slice(
            &decode(
                "8pfeW0KbunFT06SuDKoJH9Ql87S1QUrdirN6GcG7sFz1y1sqLgVi1VhjVkHsUoEsbI_0LpXMuGvnzQ",
            )
            .expect("ciphertext"),
        );
        assert_eq!(body, expected, "RFC 8291 section 5 push message body");
    }

    #[test]
    fn padded_base64_and_a_compressed_key_decrypt_with_the_uncompressed_point() {
        let secret = test_secret(7);
        let uncompressed = secret.public_key().to_encoded_point(false);
        let compressed = secret.public_key().to_encoded_point(true);
        assert_eq!(compressed.as_bytes().len(), 33, "compressed point");
        let auth_bytes = [0xfb_u8; 16];
        let cases = [
            (
                base64::engine::general_purpose::STANDARD.encode(uncompressed.as_bytes()),
                base64::engine::general_purpose::STANDARD.encode(auth_bytes),
            ),
            (
                base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(compressed.as_bytes()),
                base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(auth_bytes),
            ),
        ];
        for (p256dh, auth) in cases {
            let body = encrypt(&p256dh, &auth, b"hello").expect("encrypt");
            assert_eq!(
                decrypt_body(&secret, &auth_bytes, &body),
                b"hello",
                "the receiver key is the 65-byte uncompressed point"
            );
        }
    }

    #[test]
    fn a_payload_over_the_record_capacity_is_refused() {
        let (p256dh, auth) = test_keys(5);
        let largest = vec![b'x'; MAX_PAYLOAD_BYTES];
        assert!(encrypt(&p256dh, &auth, &largest).is_ok());
        let oversized = vec![b'x'; MAX_PAYLOAD_BYTES + 1];
        let error = encrypt(&p256dh, &auth, &oversized).expect_err("payload over the record cap");
        assert!(error.contains("at most"), "{error}");
    }

    #[test]
    fn a_long_note_is_shortened_to_fit_one_record() {
        let mut notice = bare_notice();
        notice.note = Some("é".repeat(MAX_PAYLOAD_BYTES));
        let bytes = payload_bytes(payload_for("mention", &notice));
        assert!(bytes.len() <= MAX_PAYLOAD_BYTES, "{} bytes", bytes.len());
        let payload: serde_json::Value = serde_json::from_slice(&bytes).expect("payload JSON");
        assert!(
            payload["body"]
                .as_str()
                .is_some_and(|body| !body.is_empty()),
            "a shortened body still carries text: {payload}"
        );
    }

    /// Every non-public address family is refused by the outbound guard before a request is
    /// sent, and a plain-http endpoint is refused before any DNS lookup.
    #[tokio::test]
    async fn non_public_endpoints_are_refused_before_any_request_is_sent() {
        let vapid = Vapid::parse(
            "BEQ_vQvXWheO53GFQiNgkzAPA5_PbzspTHLPG1b2uHLYT_DzvrHtcf1oJS5Sml9X1-STaOZWADZPdPxc7n0ma8c",
            "Dn6X2fr0gIb2-WHOc8sJ5JGcPXBCVLWd2wpeeW0mWtI",
            "mailto:admin@social.test",
        )
        .expect("test VAPID key pair");
        for (endpoint, expected) in [
            ("http://push.example/push", "only https URLs can be fetched"),
            ("http://127.0.0.1/push", "only https URLs can be fetched"),
            ("https://127.0.0.1/push", "not reachable from here"),
            ("https://10.0.0.1/push", "not reachable from here"),
            ("https://169.254.169.254/push", "not reachable from here"),
            ("https://[fe80::1]/push", "not reachable from here"),
            ("https://localhost/push", "not reachable from here"),
        ] {
            let subscription = push::SubscriptionRow {
                id: "subscription:1".to_owned(),
                account_id: "account:1".to_owned(),
                endpoint: endpoint.to_owned(),
                p256dh: String::new(),
                auth: String::new(),
                alerts: serde_json::json!({}),
                user_agent: None,
                created_at: chrono::Utc::now(),
                last_success_at: None,
                failure_count: 0,
            };
            let error = send_one(&vapid, &subscription, b"{}")
                .await
                .expect_err(endpoint);
            let SendFailure::Failed(message) = error else {
                panic!("{endpoint} must be a counted failure, not a removal");
            };
            assert!(
                message.contains(expected),
                "{endpoint} was refused with {message:?}, expected {expected:?}"
            );
        }
    }
}
