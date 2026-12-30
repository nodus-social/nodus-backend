//! Media upload, metadata and byte serving.
//!
//! Uploads are content-addressed: the catalogue id is ours, the stored name is the
//! digest. Re-uploading bytes the account already holds therefore reuses its attachment,
//! so a retry leaves one catalogue row rather than two.

use std::path::PathBuf;
use std::time::Duration;

use axum::extract::{DefaultBodyLimit, Multipart, Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::PgPool;

use nodus_server_core::id::Id;
use nodus_server_core::limits::{IMAGE_SIZE_LIMIT, PAGE_MAX, VIDEO_SIZE_LIMIT};
use nodus_server_core::mime::is_attachable_media_type;
use nodus_server_core::PageSize;
use nodus_server_media::{
    expires_in, plan_with_permissions, CachePolicy, Kind, Layer, LosslessPermissions, VariantSpec,
};
use nodus_server_store::media::{self, MediaRow, VariantRow};

use crate::auth::Auth;
use crate::dto::MediaAttachmentDto;
use crate::error::{ApiError, ApiResult};
use crate::state::AppState;

pub(crate) const MAX_UPLOAD: usize = 40 * 1024 * 1024;
pub(crate) const MAX_DESCRIPTION: usize = 1_500;

/// `/api/v1/media`, `/api/v2/media`.
///
/// Uploads and their metadata. The bytes are served by `nodus-media`, which reads the same
/// catalogue.
pub fn router() -> Router<AppState> {
    Router::new()
        .route("/api/v1/media", post(upload))
        .route("/api/v2/media", post(upload_deferred))
        .route("/api/v1/media/library", get(library))
        .route("/api/v1/media/library/{id}", delete(delete_library))
        .route("/api/v1/media/{id}", get(show).put(update))
        .layer(DefaultBodyLimit::max(MAX_UPLOAD))
}

/// Where originals are kept: the deployment decides, the default is for a checkout.
pub(crate) fn storage_dir() -> PathBuf {
    std::env::var_os("NODUS_MEDIA_DIR").map_or_else(|| PathBuf::from("./media"), PathBuf::from)
}

/// Where generated variants are kept, beside the originals unless the deployment separates them.
pub(crate) fn variants_dir() -> PathBuf {
    std::env::var_os("NODUS_MEDIA_VARIANTS_DIR")
        .map_or_else(|| storage_dir().join("variants"), PathBuf::from)
}

/// Removes a digest's bytes for good, across the cluster when there is one.
///
/// The media service answers the delete and fans it out to every member, which is the only
/// way an old replica that stopped being the owner loses its copy. With no cluster token
/// there is no peer to ask, so the local copy is unlinked exactly as before; the same
/// unlink is the fallback when the media service does not confirm.
pub async fn delete_original(digest: &str) {
    let token = std::env::var("NODUS_MEDIA_CLUSTER_TOKEN")
        .ok()
        .filter(|token| !token.is_empty());
    if let Some(token) = token {
        let base = std::env::var("NODUS_MEDIA_INTERNAL_URL")
            .ok()
            .filter(|url| !url.is_empty())
            .unwrap_or_else(|| "http://127.0.0.1:3003".to_owned());
        if nodus_server_media::cluster::request_delete(&base, &token, digest).await {
            return;
        }
        tracing::warn!(%digest, %base, "the media service did not confirm a cluster delete");
    }
    remove_local_original(digest).await;
}

/// The single-node fallback: unlink this process's copy, tolerating absence.
async fn remove_local_original(digest: &str) {
    if !is_digest(digest) {
        return;
    }
    let path = storage_dir().join(digest);
    match tokio::fs::remove_file(&path).await {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            tracing::warn!(%error, path = %path.display(), "could not remove a media original");
        }
    }
}

/// How long the API waits for a media node to accept an original.
///
/// The upload has not answered yet while this runs, so it is the user's wait: long enough
/// for a healthy node on the same network, short enough that a dead one becomes a local
/// write and a warning instead of a hung request.
const CLUSTER_PUT_TIMEOUT: Duration = Duration::from_secs(10);

/// The media cluster the API hands originals to, read from the environment.
///
/// Both halves are required: a URL without a token cannot address the internal routes, and
/// a token without a URL names no node. With either one missing this instance is
/// unclustered and the upload path is exactly what it was before the cluster existed.
#[derive(Debug, Clone)]
pub(crate) struct ClusterUpload {
    /// The node every original is written through. Caddy hashes the path onto one member,
    /// so this can be the same public name the website uses.
    base: String,
    token: String,
}

impl ClusterUpload {
    pub(crate) fn from_env() -> Option<Self> {
        let base = std::env::var("NODUS_MEDIA_CLUSTER_URL")
            .ok()
            .filter(|value| !value.is_empty())?;
        let token = std::env::var("NODUS_MEDIA_CLUSTER_TOKEN")
            .ok()
            .filter(|value| !value.is_empty())?;
        Some(Self {
            base: base.trim_end_matches('/').to_owned(),
            token,
        })
    }

    /// `PUT {base}/internal/media/{digest}`, bounded by [`CLUSTER_PUT_TIMEOUT`].
    ///
    /// The body is the original itself. A 2xx means a media node now owns the digest: it
    /// replicates it, repairs it, and serves it from then on.
    pub(crate) async fn put(&self, digest: &str, bytes: &[u8]) -> Result<(), String> {
        let url = format!("{}/internal/media/{digest}", self.base);
        let response = cluster_client()
            .put(&url)
            .header(nodus_server_media::cluster::TOKEN_HEADER, &self.token)
            .timeout(CLUSTER_PUT_TIMEOUT)
            .body(bytes.to_vec())
            .send()
            .await
            .map_err(|error| error.to_string())?;
        let status = response.status();
        if status.is_success() {
            Ok(())
        } else {
            Err(format!("the node answered {status}"))
        }
    }
}

/// One client for every cluster upload: a client owns the connection pool, and building
/// one per upload would throw that away on every request.
fn cluster_client() -> &'static reqwest::Client {
    static CLIENT: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();
    CLIENT.get_or_init(reqwest::Client::new)
}

/// Where an upload's original went, and where a renderer can read the bytes back.
enum Original {
    /// Written under `NODUS_MEDIA_DIR` and served from this host.
    Local(PathBuf),
    /// Accepted by a media node. This copy exists only for variant rendering, which needs a
    /// file, and is deleted once the variants are made.
    Scratch(PathBuf),
}

impl Original {
    fn path(&self) -> &PathBuf {
        match self {
            Self::Local(path) | Self::Scratch(path) => path,
        }
    }

    const fn is_scratch(&self) -> bool {
        matches!(self, Self::Scratch(_))
    }
}

/// Writes the original, through the cluster when one is configured.
///
/// A node that answers 2xx owns the digest, and the bytes are not written under
/// `NODUS_MEDIA_DIR` here at all. Every other answer — a 4xx, a 5xx, a connection that
/// never lands inside [`CLUSTER_PUT_TIMEOUT`] — falls back to the local write with a
/// warning: the user has already sent the bytes, and a media node that is down must not
/// turn that into a failed upload.
///
/// Variants stay local either way. This process renders them into
/// `NODUS_MEDIA_VARIANTS_DIR` from the bytes in hand, which is why a cluster upload keeps a
/// scratch copy while processing runs; a media node never generates variants, and on a read
/// miss it fetches the original from a peer, so the original is the only byte path the
/// cluster carries.
async fn store_original(
    dir: &std::path::Path,
    digest: &str,
    bytes: &[u8],
    cluster: Option<&ClusterUpload>,
) -> ApiResult<Original> {
    if let Some(cluster) = cluster {
        match cluster.put(digest, bytes).await {
            Ok(()) => {
                tracing::debug!(%digest, base = %cluster.base, "the media cluster accepted an original");
                let scratch = std::env::temp_dir().join(format!("nodus-upload-{}", Id::new()));
                tokio::fs::write(&scratch, bytes).await?;
                return Ok(Original::Scratch(scratch));
            }
            Err(error) => {
                tracing::warn!(
                    %error,
                    %digest,
                    base = %cluster.base,
                    "the media cluster did not accept an original; writing it locally"
                );
            }
        }
    }
    let path = dir.join(digest);
    tokio::fs::write(&path, bytes).await?;
    Ok(Original::Local(path))
}

/// The digest becomes a file name, so only a lowercase SHA-256 hex string may reach it.
pub(crate) fn is_digest(digest: &str) -> bool {
    digest.len() == 64
        && digest
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// `POST /api/v1/media` — multipart `file`, `description`, `sensitive`.
pub async fn upload(
    State(state): State<AppState>,
    auth: Auth,
    multipart: Multipart,
) -> ApiResult<Response> {
    receive(state, auth, multipart, false).await
}

/// `POST /api/v2/media` — Mastodon's asynchronous upload.
///
/// The answer is `202` with an id to poll; the variants are rendered behind it. The
/// `id` is the same attachment `/api/v1/media/{id}` reports.
pub async fn upload_deferred(
    State(state): State<AppState>,
    auth: Auth,
    multipart: Multipart,
) -> ApiResult<Response> {
    receive(state, auth, multipart, true).await
}

/// The body both upload routes share. `deferred` only decides the shape of the answer:
/// v2 hands back an id before the variants exist, v1 answers with the full row.
async fn receive(
    state: AppState,
    auth: Auth,
    mut multipart: Multipart,
    deferred: bool,
) -> ApiResult<Response> {
    auth.require_scope("write")?;
    let mut bytes: Option<Vec<u8>> = None;
    let mut content_type = "application/octet-stream".to_owned();
    let mut description = String::new();
    let mut sensitive = false;
    let mut lossless = false;

    while let Some(field) = multipart
        .next_field()
        .await
        .map_err(|_| ApiError::unprocessable("Malformed multipart body"))?
    {
        let name = field.name().unwrap_or_default().to_owned();
        match name.as_str() {
            "file" => {
                if let Some(value) = field.content_type() {
                    content_type = value.to_owned();
                }
                bytes = Some(
                    field
                        .bytes()
                        .await
                        .map_err(|_| ApiError::unprocessable("Could not read the upload"))?
                        .to_vec(),
                );
            }
            "description" => {
                description = field
                    .text()
                    .await
                    .map_err(|_| ApiError::unprocessable("Invalid description"))?;
            }
            "sensitive" => {
                sensitive = field
                    .text()
                    .await
                    .map_err(|_| ApiError::unprocessable("Invalid sensitive flag"))?
                    .parse()
                    .unwrap_or(false);
            }
            "lossless" => {
                lossless = field
                    .text()
                    .await
                    .map_err(|_| ApiError::unprocessable("Invalid lossless flag"))?
                    .parse()
                    .unwrap_or(false);
            }
            _ => {}
        }
    }

    let bytes = bytes.ok_or_else(|| ApiError::unprocessable("A file is required"))?;
    let row = ingest_upload(
        &state,
        &auth,
        UploadFile {
            bytes: &bytes,
            content_type: &content_type,
            description: &description,
            sensitive,
            lossless,
        },
    )
    .await?;
    Ok(media_response(&row, state.instance(), deferred))
}

/// One uploaded file, before it has a catalogue row.
pub(crate) struct UploadFile<'a> {
    pub bytes: &'a [u8],
    pub content_type: &'a str,
    pub description: &'a str,
    pub sensitive: bool,
    pub lossless: bool,
}

/// Validates and stores one uploaded file, then starts its variant render.
///
/// This is the body of `POST /api/v1/media` once the multipart fields are read, and the
/// profile-picture form on `update_credentials` calls it with the same fields: a second
/// writer would have to repeat every limit and refusal and would drift from this one.
///
/// The returned row may be one this account already had: bytes it stored before are not
/// stored or catalogued again.
#[expect(
    clippy::too_many_lines,
    reason = "one ingest path enforces every upload limit, deduplication check, and enqueue"
)]
pub(crate) async fn ingest_upload(
    state: &AppState,
    auth: &Auth,
    upload: UploadFile<'_>,
) -> ApiResult<MediaRow> {
    let UploadFile {
        bytes,
        content_type,
        description,
        sensitive,
        lossless,
    } = upload;
    if bytes.is_empty() {
        return Err(ApiError::unprocessable("The upload is empty"));
    }
    let content_type = content_type.split(';').next().unwrap_or_default().trim();
    if !is_attachable_media_type(content_type) {
        return Err(ApiError::unprocessable("Unsupported media type"));
    }
    if description.chars().count() > MAX_DESCRIPTION {
        return Err(ApiError::unprocessable("The description is too long"));
    }

    let kind = Kind::from_content_type(content_type);
    let size_limit = if kind == Kind::Video {
        VIDEO_SIZE_LIMIT
    } else {
        IMAGE_SIZE_LIMIT
    };
    if u64::try_from(bytes.len()).unwrap_or(u64::MAX) > size_limit {
        return Err(ApiError::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "The upload is too large",
        ));
    }
    let permissions = LosslessPermissions {
        images: auth.0.account.lossless_images_allowed,
        videos: auth.0.account.lossless_videos_allowed,
    };
    if lossless && !permissions.allows(kind) {
        return Err(ApiError::unprocessable(
            "Lossless media is not allowed for this account",
        ));
    }

    let digest = hex(&Sha256::digest(bytes));

    // Reuse is a hit only inside one account: the digest addresses bytes, but the
    // attachment is the account's, and handing one account's row to another would leak
    // its description and id. A differing description is refused rather than written,
    // because the first uploader's words are not this uploader's to change.
    if let Some(existing) =
        media::reusable(state.store().pool(), &auth.0.account.id, &digest).await?
    {
        if !description.is_empty() && existing.description != description {
            return Err(ApiError::unprocessable(
                "This picture is already in your library with a different description",
            ));
        }
        return Ok(existing);
    }

    let dir = storage_dir();
    tokio::fs::create_dir_all(&dir).await?;
    tokio::fs::create_dir_all(variants_dir()).await?;
    let cluster = ClusterUpload::from_env();
    let original = store_original(&dir, &digest, bytes, cluster.as_ref()).await?;
    let source = original.path().clone();
    // A cluster upload leaves no original here, so the copy the renderer reads is thrown
    // away as soon as the variants exist.
    let scratch = original.is_scratch().then(|| source.clone());

    let id = Id::new().to_string();
    let mut row = MediaRow {
        id: id.clone(),
        account_id: auth.0.account.id.clone(),
        status_id: None,
        digest,
        content_type: content_type.to_owned(),
        size: i64::try_from(bytes.len()).unwrap_or(i64::MAX),
        width: None,
        height: None,
        blurhash: None,
        description: description.to_owned(),
        sensitive,
        lossless,
        processing_state: "pending".to_owned(),
        processing_progress: 0,
        processing_error: None,
        original_pruned: false,
        remote: false,
        content_hash: None,
        perceptual_hash: None,
        quarantine_state: "none".to_owned(),
        quarantine_set: None,
        remote_url: None,
        created_at: Utc::now(),
    };

    if row.content_type.starts_with("image/") {
        match nodus_server_media::blurhash(bytes) {
            Ok(preview) => {
                row.blurhash = Some(preview.blurhash);
                row.width = i32::try_from(preview.width).ok();
                row.height = i32::try_from(preview.height).ok();
            }
            Err(error) => tracing::warn!(%error, "could not build a media placeholder"),
        }
    } else if kind == Kind::Video {
        match nodus_server_media::process::video_thumbnail_preview(&source).await {
            Ok(preview) => {
                row.blurhash = Some(preview.blurhash);
                row.width = i32::try_from(preview.width).ok();
                row.height = i32::try_from(preview.height).ok();
            }
            Err(error) => {
                tracing::warn!(%error, "could not build a video media placeholder");
                if let Some((width, height)) =
                    nodus_server_media::process::video_dimensions(&source).await
                {
                    row.width = i32::try_from(width).ok();
                    row.height = i32::try_from(height).ok();
                }
            }
        }
    }

    media::insert(state.store().pool(), &row).await?;

    let plan = plan_with_permissions(
        kind,
        u32::try_from(row.width.unwrap_or(1280)).unwrap_or(1280),
        u32::try_from(row.height.unwrap_or(720)).unwrap_or(720),
        lossless,
        permissions,
    )
    .map_err(|error| ApiError::unprocessable(error.to_string()))?;
    let pool = state.store().pool().clone();
    let media_id = id.clone();
    let source_digest = row.digest.clone();
    let content_type = row.content_type.clone();
    tokio::spawn(async move {
        let outcome = process_upload(
            pool.clone(),
            media_id.clone(),
            source,
            source_digest,
            content_type,
            kind,
            plan,
            lossless,
        )
        .await;
        publish_outcome(&pool, &media_id, &outcome).await;
        if let Some(path) = scratch {
            if let Err(error) = tokio::fs::remove_file(&path).await {
                tracing::warn!(%error, path = %path.display(), "could not remove an upload's scratch copy");
            }
        }
    });

    Ok(row)
}

/// What a media route answers for a row.
///
/// A `202` is only honest while something is still running: once the row is `ready` or
/// `failed` the client gets the full attachment either way. A reuse answers `200` with the
/// existing attachment, not `201`: the id and urls are the ones the account already had,
/// and a client that saw `201` would be entitled to expect a new picture.
fn media_response(
    row: &MediaRow,
    instance: &crate::state::InstanceConfig,
    deferred: bool,
) -> Response {
    if deferred && MediaAttachmentDto::processing(&row.processing_state) == "pending" {
        return (StatusCode::ACCEPTED, Json(AcceptedMedia::from_row(row))).into_response();
    }
    Json(MediaAttachmentDto::from_row(row, instance)).into_response()
}

/// The `202` body Mastodon's asynchronous upload answers with: an id to poll, and the
/// fields a client reads unconditionally set to null because they do not exist yet.
#[derive(Debug, Serialize)]
struct AcceptedMedia {
    id: String,
    #[serde(rename = "type")]
    kind: &'static str,
    url: Option<String>,
    preview_url: Option<String>,
    description: Option<String>,
    blurhash: Option<String>,
    meta: serde_json::Value,
    processing: &'static str,
}

impl AcceptedMedia {
    fn from_row(row: &MediaRow) -> Self {
        Self {
            id: row.id.clone(),
            kind: MediaAttachmentDto::kind_name(&row.content_type),
            url: None,
            preview_url: None,
            description: (!row.description.is_empty()).then(|| row.description.clone()),
            blurhash: None,
            meta: serde_json::json!({}),
            processing: "pending",
        }
    }
}

/// What the render step concluded, before anything publishes it.
///
/// [`publish_outcome`] is the only writer of the terminal media state, so a poller sees
/// the same verdict the pipeline reached.
#[derive(Debug)]
enum UploadOutcome {
    Ready,
    Failed(String),
}

#[allow(clippy::too_many_arguments)]
async fn process_upload(
    pool: PgPool,
    id: String,
    source: PathBuf,
    source_digest: String,
    source_content_type: String,
    kind: Kind,
    plan: Vec<VariantSpec>,
    lossless: bool,
) -> UploadOutcome {
    process_upload_in(
        pool,
        id,
        source,
        source_digest,
        source_content_type,
        kind,
        plan,
        lossless,
        &variants_dir(),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn process_upload_in(
    pool: PgPool,
    id: String,
    source: PathBuf,
    source_digest: String,
    source_content_type: String,
    kind: Kind,
    plan: Vec<VariantSpec>,
    lossless: bool,
    variant_dir: &std::path::Path,
) -> UploadOutcome {
    if let Err(error) = media::set_processing(&pool, &id, "processing", 5, None).await {
        tracing::error!(%error, %id, "could not mark media processing");
        return UploadOutcome::Failed(error.to_string());
    }
    let mut rows = Vec::new();
    let total = plan.len().max(1);
    for (index, spec) in plan.iter().enumerate() {
        if spec.layer == Layer::Lossless && !lossless {
            continue;
        }
        match render_variant_row(
            &pool,
            &id,
            &source,
            &source_digest,
            &source_content_type,
            kind,
            spec,
            variant_dir,
        )
        .await
        {
            Ok(row) => rows.push(row),
            Err(error) => return UploadOutcome::Failed(error),
        }
        let progress = i16::try_from((index + 1) * 95 / total).unwrap_or(95);
        let _ = media::set_processing(&pool, &id, "processing", progress, None).await;
    }
    if let Err(error) = media::replace_variants(&pool, &id, &rows).await {
        return UploadOutcome::Failed(error.to_string());
    }
    UploadOutcome::Ready
}

/// Renders one planned variant, stores its bytes under the content digest and returns its
/// catalogue row.
#[allow(clippy::too_many_arguments)]
async fn render_variant_row(
    pool: &PgPool,
    id: &str,
    source: &std::path::Path,
    source_digest: &str,
    source_content_type: &str,
    kind: Kind,
    spec: &VariantSpec,
    variant_dir: &std::path::Path,
) -> Result<VariantRow, String> {
    let rendered = nodus_server_media::process::render_one(source, kind, spec)
        .await
        .map_err(|error| error.to_string())?;
    let digest = hex(&Sha256::digest(&rendered.bytes));
    let dimensions = nodus_server_media::process::image_dimensions(&rendered.bytes);
    write_variant_file(variant_dir, &digest, &rendered.bytes).await?;
    if spec.layer == Layer::Preview && rendered.content_type.starts_with("image/") {
        match nodus_server_media::blurhash(&rendered.bytes) {
            Ok(preview) => {
                if let Err(error) = media::fill_preview_missing(
                    pool,
                    id,
                    Some(&preview.blurhash),
                    i32::try_from(preview.width).ok(),
                    i32::try_from(preview.height).ok(),
                )
                .await
                {
                    tracing::debug!(%error, %id, "could not fill missing preview metadata");
                }
            }
            Err(error) => {
                tracing::debug!(%error, %id, "could not compute blurhash for preview variant");
            }
        }
    }
    let policy = CachePolicy::default();
    Ok(VariantRow {
        media_id: id.to_owned(),
        layer: spec.layer.as_str().to_owned(),
        max_edge: i64::from(spec.max_edge),
        object_key: nodus_server_media::object_key(source_digest, &digest, spec.layer),
        content_type: if spec.layer == Layer::Lossless {
            source_content_type.to_owned()
        } else {
            rendered.content_type.to_owned()
        },
        digest,
        size: i64::try_from(rendered.bytes.len()).unwrap_or(i64::MAX),
        width: dimensions.and_then(|(width, _)| i32::try_from(width).ok()),
        height: dimensions.and_then(|(_, height)| i32::try_from(height).ok()),
        expires_at: expires_in(policy, spec).and_then(|ttl| {
            chrono::Duration::from_std(ttl)
                .ok()
                .map(|ttl| Utc::now() + ttl)
        }),
        created_at: Utc::now(),
    })
}

/// Writes one content-addressed variant file atomically, tolerating an existing copy.
async fn write_variant_file(
    variant_dir: &std::path::Path,
    digest: &str,
    bytes: &[u8],
) -> Result<(), String> {
    tokio::fs::create_dir_all(variant_dir)
        .await
        .map_err(|error| error.to_string())?;
    let target = variant_dir.join(digest);
    if tokio::fs::metadata(&target).await.is_ok() {
        return Ok(());
    }
    let staged = variant_dir.join(format!(".{digest}.{}.part", Id::new()));
    if let Err(error) = tokio::fs::write(&staged, bytes).await {
        let _ = tokio::fs::remove_file(&staged).await;
        return Err(error.to_string());
    }
    if let Err(error) = tokio::fs::rename(&staged, &target).await {
        let _ = tokio::fs::remove_file(&staged).await;
        return Err(error.to_string());
    }
    Ok(())
}

/// Renders and persists the preview and compressed variants for a post attachment that
/// did not go through the upload pipeline.
///
/// Federated attachments are promoted with only an original blob and catalogue row, and
/// older rows may still lack variants. Remote media has no lossless opt-in, so only
/// `Preview` and `Compressed` are planned. Callers only pass post attachments
/// (`status_id` is set), because replacing variants clears every layer for the id and
/// profile layers are managed separately.
/// `variant_dir` is normally [`variants_dir`]; taking it explicitly keeps tests and
/// callers with a separate directory independent of process-wide environment.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn render_attachment_variants(
    pool: &PgPool,
    media_id: &str,
    source: &std::path::Path,
    source_digest: &str,
    content_type: &str,
    width: u32,
    height: u32,
    variant_dir: &std::path::Path,
) -> Result<(), String> {
    let trimmed = content_type.split(';').next().unwrap_or_default().trim();
    if !(trimmed.starts_with("image/") || trimmed.starts_with("video/")) {
        return Ok(());
    }
    if width == 0 || height == 0 {
        return Err("attachment dimensions are unknown".to_owned());
    }
    let kind = Kind::from_content_type(content_type);
    let plan = plan_with_permissions(kind, width, height, false, LosslessPermissions::none())
        .map_err(|error| error.to_string())?;
    let mut rows = Vec::with_capacity(plan.len());
    for spec in &plan {
        if spec.layer == Layer::Lossless {
            continue;
        }
        rows.push(
            render_variant_row(
                pool,
                media_id,
                source,
                source_digest,
                content_type,
                kind,
                spec,
                variant_dir,
            )
            .await?,
        );
    }
    if rows.is_empty() {
        return Err("no preview or compressed variant was planned".to_owned());
    }
    media::replace_variants(pool, media_id, &rows)
        .await
        .map_err(|error| error.to_string())
}

/// Which profile picture a media id was chosen for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProfileSlot {
    Avatar,
    Header,
}

impl ProfileSlot {
    /// The layer that keeps the animation, and the name stored in the account row.
    pub(crate) const fn layer(self) -> Layer {
        match self {
            Self::Avatar => Layer::Avatar,
            Self::Header => Layer::Header,
        }
    }

    /// The layer name a profile reference ends in.
    pub(crate) const fn reference(self) -> &'static str {
        match self {
            Self::Avatar => "avatar",
            Self::Header => "header",
        }
    }
}

/// Renders a profile picture's variants behind the profile update.
///
/// The request stores the reference and answers; a picture already at the preview size
/// keeps working through the preview fallback until these land on the next request.
pub(crate) fn spawn_profile_render(state: &AppState, media_id: &str, slot: ProfileSlot) {
    let state = state.clone();
    let media_id = media_id.to_owned();
    tokio::spawn(async move {
        if let Err(error) = render_profile_variants(&state, &media_id, slot).await {
            tracing::warn!(
                %error,
                %media_id,
                slot = slot.reference(),
                "could not render a profile picture's variants"
            );
        }
    });
}

async fn render_profile_variants(
    state: &AppState,
    media_id: &str,
    slot: ProfileSlot,
) -> Result<(), String> {
    let row = media::by_id(state.store().pool(), media_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| "the media row is gone".to_owned())?;
    let kind = Kind::from_content_type(&row.content_type);
    let (source, scratch) = profile_source(&row).await?;
    let result = write_profile_variants(state, &row, kind, &source, slot).await;
    if scratch {
        let _ = tokio::fs::remove_file(&source).await;
    }
    result
}

async fn write_profile_variants(
    state: &AppState,
    row: &MediaRow,
    kind: Kind,
    source: &std::path::Path,
    slot: ProfileSlot,
) -> Result<(), String> {
    nodus_server_media::profile::write_layers(
        state.store().pool(),
        &variants_dir(),
        row,
        kind,
        source,
        slot.layer(),
    )
    .await
    .map(drop)
}

/// A local path to the original, fetching it from the media cluster when this host does
/// not hold it. The bool says the file is a scratch copy to remove afterwards.
async fn profile_source(row: &MediaRow) -> Result<(PathBuf, bool), String> {
    let local = storage_dir().join(&row.digest);
    if tokio::fs::metadata(&local).await.is_ok() {
        return Ok((local, false));
    }
    let Some(cluster) = ClusterUpload::from_env() else {
        return Err(
            "the original is not on this host and no media cluster is configured".to_owned(),
        );
    };
    let url = format!("{}/media/{}", cluster.base, row.id);
    let response = cluster_client()
        .get(&url)
        .timeout(CLUSTER_PUT_TIMEOUT)
        .send()
        .await
        .map_err(|error| error.to_string())?;
    if !response.status().is_success() {
        return Err(format!("the media service answered {}", response.status()));
    }
    let bytes = response.bytes().await.map_err(|error| error.to_string())?;
    let scratch = std::env::temp_dir().join(format!("nodus-profile-{}", Id::new()));
    tokio::fs::write(&scratch, &bytes)
        .await
        .map_err(|error| error.to_string())?;
    Ok((scratch, true))
}

/// Writes the render's verdict to the media row — the last write of the pipeline.
async fn publish_outcome(pool: &PgPool, id: &str, outcome: &UploadOutcome) {
    match outcome {
        UploadOutcome::Ready => {
            let _ = media::set_processing(pool, id, "ready", 100, None).await;
        }
        UploadOutcome::Failed(message) => {
            tracing::warn!(%id, %message, "media processing failed");
            let _ = media::set_processing(pool, id, "failed", 0, Some(message)).await;
        }
    }
}

/// `GET /api/v1/media/{id}` — processing state and metadata for the author.
pub async fn show(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
) -> ApiResult<Json<MediaAttachmentDto>> {
    let Some(row) = media::by_id(state.store().pool(), &id).await? else {
        return Err(ApiError::not_found("Record not found"));
    };
    if row.account_id != auth.0.account.id {
        return Err(ApiError::not_found("Record not found"));
    }
    Ok(Json(MediaAttachmentDto::from_row(&row, state.instance())))
}

#[derive(Debug, serde::Deserialize)]
pub struct MediaUpdate {
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub sensitive: Option<bool>,
}

/// `PUT /api/v1/media/{id}` — author-controlled description and sensitivity.
pub async fn update(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
    Json(body): Json<MediaUpdate>,
) -> ApiResult<Json<MediaAttachmentDto>> {
    auth.require_scope("write")?;
    let Some(existing) = media::by_id(state.store().pool(), &id).await? else {
        return Err(ApiError::not_found("Record not found"));
    };
    if existing.account_id != auth.0.account.id {
        return Err(ApiError::not_found("Record not found"));
    }
    let description = body.description.unwrap_or(existing.description);
    if description.chars().count() > MAX_DESCRIPTION {
        return Err(ApiError::unprocessable("The description is too long"));
    }
    let sensitive = body.sensitive.unwrap_or(existing.sensitive);
    if !media::update(
        state.store().pool(),
        &id,
        &auth.0.account.id,
        &description,
        sensitive,
    )
    .await?
    {
        return Err(ApiError::not_found("Record not found"));
    }
    let row = media::by_id(state.store().pool(), &id)
        .await?
        .ok_or_else(|| ApiError::not_found("Record not found"))?;
    Ok(Json(MediaAttachmentDto::from_row(&row, state.instance())))
}

#[derive(Debug, Deserialize)]
pub struct LibraryQuery {
    pub limit: Option<u32>,
}

/// One row of `GET /api/v1/media/library`.
///
/// The usage fields are two names for one fact: `usage` says which kind of thing holds the
/// id, and `usage_id` is that thing's id when it has one. A published style is the account
/// document, so it names no separate id.
#[derive(Debug, Serialize)]
struct LibraryItem {
    id: String,
    url: String,
    preview_url: String,
    #[serde(rename = "type")]
    kind: String,
    description: String,
    size: i64,
    width: Option<i32>,
    height: Option<i32>,
    created_at: DateTime<Utc>,
    digest: String,
    usage: &'static str,
    usage_id: Option<String>,
    duplicate_of: Option<String>,
}

#[derive(Debug, Serialize)]
struct LibraryPayload {
    media: Vec<LibraryItem>,
    limit: u32,
}

/// `GET /api/v1/media/library` — the caller's uploaded pictures, newest first.
///
/// Mastodon has no such route: `GET /api/v1/media/{id}` reports one attachment, but there
/// is no page that says what the account holds or what still uses it. The bound is a
/// limit rather than a cursor because this is a repair view, not a feed: a reader removes
/// what is unused and reloads.
async fn library(
    State(state): State<AppState>,
    auth: Auth,
    Query(query): Query<LibraryQuery>,
) -> ApiResult<Json<LibraryPayload>> {
    auth.require_scope("read:accounts")?;
    let account = &auth.0.account.id;
    let limit = PageSize::clamp(query.limit, PAGE_MAX);
    let rows = media::library(state.store().pool(), account, limit.as_i64()).await?;
    let ids: Vec<String> = rows.iter().map(|row| row.id.clone()).collect();
    let references = media::references_for(state.store().pool(), &ids).await?;
    let media = rows
        .into_iter()
        .map(|row| {
            let (usage, usage_id) = match references.get(&row.id) {
                Some(refs) if refs.status_id.is_some() => ("status", refs.status_id.clone()),
                Some(refs) if refs.published_style || refs.private_style => ("style", None),
                Some(refs) if refs.library_id.is_some() => ("library", refs.library_id.clone()),
                Some(refs) if refs.scheduled_id.is_some() => ("status", refs.scheduled_id.clone()),
                _ => ("none", None),
            };
            LibraryItem {
                url: state
                    .instance()
                    .url(&format!("/media/{}/compressed", row.id)),
                preview_url: state.instance().url(&format!("/media/{}/preview", row.id)),
                kind: MediaAttachmentDto::kind_name(&row.content_type).to_owned(),
                id: row.id,
                description: row.description,
                size: row.size,
                width: row.width,
                height: row.height,
                created_at: row.created_at,
                digest: row.digest,
                usage,
                usage_id,
                duplicate_of: row.duplicate_of,
            }
        })
        .collect();
    Ok(Json(LibraryPayload {
        media,
        limit: limit.get(),
    }))
}

/// `DELETE /api/v1/media/library/{id}` — removes an upload nothing uses.
///
/// A picture a live status, profile, published style, library cover or scheduled post
/// still names is refused with what names it; deleting it would leave that visible thing
/// broken. The refusal is a `422`, not a `404`: the row exists and the caller can see it in
/// the library. An id from another account is not in this account's library, so it is a
/// `404`.
async fn delete_library(
    State(state): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
) -> ApiResult<StatusCode> {
    auth.require_scope("write:accounts")?;
    let account = &auth.0.account.id;
    let pool = state.store().pool();
    let Some(row) = media::by_id(pool, &id).await? else {
        return Err(ApiError::not_found("Record not found"));
    };
    if row.account_id != *account || row.remote {
        return Err(ApiError::not_found("Record not found"));
    }
    let refs = media::references(pool, &row.id).await?.unwrap_or_default();
    if let Some(status_id) = refs.status_id {
        return Err(ApiError::unprocessable(format!(
            "This picture is used by status {status_id}"
        )));
    }
    if refs.published_style {
        return Err(ApiError::unprocessable(
            "This picture is used by your published style",
        ));
    }
    if refs.private_style {
        return Err(ApiError::unprocessable(
            "This picture is used by your profile style",
        ));
    }
    if let Some(scheduled_id) = refs.scheduled_id {
        return Err(ApiError::unprocessable(format!(
            "This picture is used by scheduled post {scheduled_id}"
        )));
    }
    if let Some(library_id) = refs.library_id {
        return Err(ApiError::unprocessable(format!(
            "This picture is used as the cover of library {library_id}"
        )));
    }
    // A profile picture has no status, but the account names it as `<media id>/<layer>`
    // and deleting it would remove the face the profile still points at. It is not one of
    // the library's `usage` values because a profile is not a thing with its own id; it is
    // only a refusal here.
    if refs.avatar {
        return Err(ApiError::unprocessable(
            "This picture is used by your avatar",
        ));
    }
    if refs.header {
        return Err(ApiError::unprocessable(
            "This picture is used by your header",
        ));
    }
    if !media::delete(pool, &row.id).await? {
        return Err(ApiError::not_found("Record not found"));
    }
    release_digest(&state, &row.digest).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Deletes the bytes behind a digest nobody references any more.
///
/// The unlink is the cluster-aware one, so every media node loses its copy. A digest still
/// named by another attachment (a duplicate upload, or one whose original was not pruned)
/// stays on disk.
async fn release_digest(state: &AppState, digest: &str) -> ApiResult<()> {
    if media::original_digest_referenced(state.store().pool(), digest).await? {
        return Ok(());
    }
    delete_original(digest).await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;
    use std::sync::Arc;

    use nodus_server_store::accounts::{self, NewAccount};

    fn test_png(width: u32, height: u32) -> Vec<u8> {
        let image = image::RgbImage::from_fn(width, height, |x, y| {
            let value = ((x
                .wrapping_mul(31)
                .wrapping_add(y.wrapping_mul(17))
                .wrapping_add(x.wrapping_mul(y)))
                & 0xFF) as u8;
            image::Rgb([
                value,
                value.wrapping_mul(3).wrapping_add((x & 0xFF) as u8),
                (y & 0xFF) as u8,
            ])
        });
        let mut png = Cursor::new(Vec::new());
        image::DynamicImage::ImageRgb8(image)
            .write_to(&mut png, image::ImageFormat::Png)
            .expect("encode png");
        png.into_inner()
    }

    #[sqlx::test(migrations = "../store/migrations")]
    async fn render_attachment_variants_renders_distinct_preview_and_compressed(pool: PgPool) {
        let dir = std::env::temp_dir().join(format!("nodus-api-variants-test-{}", Id::new()));
        let media_root = dir.join("media");
        let variant_dir = dir.join("variants");
        tokio::fs::create_dir_all(&media_root).await.unwrap();

        let bytes = test_png(1600, 1200);
        let source_digest = hex(&Sha256::digest(&bytes));
        let source = media_root.join(&source_digest);
        tokio::fs::write(&source, &bytes).await.unwrap();

        let account = accounts::insert(
            &pool,
            &NewAccount {
                username: &format!("variants_{}", Id::new()),
                display_name: "Variants Test",
                note: "",
                bot: false,
                locked: false,
            },
        )
        .await
        .unwrap();

        let media_id = Id::new().to_string();
        media::insert(
            &pool,
            &MediaRow {
                id: media_id.clone(),
                account_id: account.id.clone(),
                status_id: None,
                digest: source_digest.clone(),
                content_type: "image/png".to_owned(),
                size: i64::try_from(bytes.len()).unwrap(),
                width: Some(1600),
                height: Some(1200),
                blurhash: None,
                description: String::new(),
                sensitive: false,
                lossless: false,
                processing_state: "ready".to_owned(),
                processing_progress: 100,
                processing_error: None,
                original_pruned: false,
                remote: false,
                content_hash: None,
                perceptual_hash: None,
                quarantine_state: "none".to_owned(),
                quarantine_set: None,
                remote_url: None,
                created_at: Utc::now(),
            },
        )
        .await
        .unwrap();

        render_attachment_variants(
            &pool,
            &media_id,
            &source,
            &source_digest,
            "image/png",
            1600,
            1200,
            &variant_dir,
        )
        .await
        .expect("render attachment variants");

        let variants = media::variants(&pool, &media_id).await.unwrap();
        assert_eq!(variants.len(), 2, "no lossless layer for a post attachment");
        let preview = variants
            .iter()
            .find(|variant| variant.layer == "preview")
            .expect("preview variant row");
        let compressed = variants
            .iter()
            .find(|variant| variant.layer == "compressed")
            .expect("compressed variant row");
        assert_ne!(preview.digest, compressed.digest);
        assert_ne!(preview.digest, source_digest);
        assert_ne!(compressed.digest, source_digest);

        let preview_bytes = tokio::fs::read(variant_dir.join(&preview.digest))
            .await
            .unwrap();
        let compressed_bytes = tokio::fs::read(variant_dir.join(&compressed.digest))
            .await
            .unwrap();
        assert_ne!(preview_bytes, compressed_bytes);
        assert!(
            preview_bytes.len() < compressed_bytes.len(),
            "preview should be smaller than compressed: {} vs {}",
            preview_bytes.len(),
            compressed_bytes.len()
        );
        assert!(
            compressed_bytes.len() < bytes.len(),
            "compressed should be smaller than the original: {} vs {}",
            compressed_bytes.len(),
            bytes.len()
        );
        assert_eq!(
            nodus_server_media::process::image_dimensions(&preview_bytes),
            Some((1280, 960))
        );
        assert_eq!(
            nodus_server_media::process::image_dimensions(&compressed_bytes),
            Some((1600, 1200))
        );

        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[sqlx::test(migrations = "../store/migrations")]
    async fn process_upload_succeeds_for_720p_video_with_multiple_compressed_renditions(
        pool: PgPool,
    ) {
        let dir = std::env::temp_dir().join(format!("nodus-api-video-test-{}", Id::new()));
        let variant_dir = dir.join("variants");
        tokio::fs::create_dir_all(&variant_dir).await.unwrap();

        let source = dir.join("source_video");
        let ffmpeg_bin =
            std::env::var_os("NODUS_FFMPEG").map_or_else(|| PathBuf::from("ffmpeg"), PathBuf::from);
        let status = tokio::process::Command::new(ffmpeg_bin)
            .arg("-v")
            .arg("error")
            .arg("-f")
            .arg("lavfi")
            .arg("-i")
            .arg("color=c=blue:size=1280x720:rate=1:duration=1")
            .arg("-frames:v")
            .arg("1")
            .arg("-f")
            .arg("mp4")
            .arg(&source)
            .status()
            .await
            .expect("ffmpeg must run");
        assert!(status.success(), "ffmpeg failed to synthesize 720p mp4");

        let bytes = tokio::fs::read(&source).await.unwrap();
        let source_digest = hex(&Sha256::digest(&bytes));
        let account = accounts::insert(
            &pool,
            &NewAccount {
                username: &format!("vidtest_{}", Id::new()),
                display_name: "Video Test",
                note: "",
                bot: false,
                locked: false,
            },
        )
        .await
        .unwrap();

        let media_id = Id::new().to_string();
        media::insert(
            &pool,
            &MediaRow {
                id: media_id.clone(),
                account_id: account.id.clone(),
                status_id: None,
                digest: source_digest.clone(),
                content_type: "video/mp4".to_owned(),
                size: i64::try_from(bytes.len()).unwrap(),
                width: Some(1280),
                height: Some(720),
                blurhash: None,
                description: String::new(),
                sensitive: false,
                lossless: false,
                processing_state: "pending".to_owned(),
                processing_progress: 0,
                processing_error: None,
                original_pruned: false,
                remote: false,
                content_hash: None,
                perceptual_hash: None,
                quarantine_state: "none".to_owned(),
                quarantine_set: None,
                remote_url: None,
                created_at: Utc::now(),
            },
        )
        .await
        .unwrap();

        let plan =
            plan_with_permissions(Kind::Video, 1280, 720, false, LosslessPermissions::none())
                .unwrap();
        assert_eq!(plan.len(), 3);

        let outcome = process_upload_in(
            pool.clone(),
            media_id.clone(),
            source.clone(),
            source_digest,
            "video/mp4".to_owned(),
            Kind::Video,
            plan,
            false,
            &variant_dir,
        )
        .await;
        assert!(
            matches!(outcome, UploadOutcome::Ready),
            "processing failed: {outcome:?}"
        );
        publish_outcome(&pool, &media_id, &outcome).await;

        let row = media::by_id(&pool, &media_id)
            .await
            .unwrap()
            .expect("media row");
        assert_eq!(
            row.processing_state, "ready",
            "processing failed: {:?}",
            row.processing_error
        );
        assert_eq!(row.processing_progress, 100);
        assert_eq!(row.processing_error, None);

        let variants = media::variants(&pool, &media_id).await.unwrap();
        assert_eq!(variants.len(), 3);
        let compressed: Vec<i64> = variants
            .iter()
            .filter(|v| v.layer == "compressed")
            .map(|v| v.max_edge)
            .collect();
        assert_eq!(compressed, vec![360, 720]);
        for variant in &variants {
            assert!(variant_dir.join(&variant.digest).exists());
        }

        let best = media::variant(&pool, &media_id, "compressed")
            .await
            .unwrap()
            .expect("best compressed");
        assert_eq!(best.max_edge, 720);

        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    /// A media node's internal `PUT`, reduced to what the upload tests assert on.
    #[derive(Debug, Clone, PartialEq, Eq)]
    struct Put {
        path: String,
        token: String,
        body: Vec<u8>,
    }

    /// A one-route fake: reads a `PUT`, records it, and answers `status`.
    async fn fake_node(status: u16) -> (String, Arc<std::sync::Mutex<Vec<Put>>>) {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind a fake media node");
        let base = format!("http://{}", listener.local_addr().expect("fake address"));
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded = Arc::clone(&seen);
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    return;
                };
                let recorded = Arc::clone(&recorded);
                tokio::spawn(async move {
                    let mut buffer = Vec::new();
                    let mut chunk = [0u8; 4096];
                    loop {
                        let read = stream.read(&mut chunk).await.unwrap_or(0);
                        if read == 0 {
                            return;
                        }
                        buffer.extend_from_slice(&chunk[..read]);
                        let Some(head_end) = buffer.windows(4).position(|w| w == b"\r\n\r\n")
                        else {
                            continue;
                        };
                        let head = String::from_utf8_lossy(&buffer[..head_end]).to_owned();
                        let length = head
                            .lines()
                            .find_map(|line| {
                                let (name, value) = line.split_once(':')?;
                                name.eq_ignore_ascii_case("content-length")
                                    .then(|| value.trim().parse::<usize>().unwrap_or(0))
                            })
                            .unwrap_or(0);
                        if buffer.len() < head_end + 4 + length {
                            continue;
                        }
                        let request = head.lines().next().unwrap_or_default();
                        let path = request.split(' ').nth(1).unwrap_or_default().to_owned();
                        let token = head
                            .lines()
                            .find_map(|line| {
                                let (name, value) = line.split_once(':')?;
                                name.eq_ignore_ascii_case("x-nodus-cluster")
                                    .then(|| value.trim().to_owned())
                            })
                            .unwrap_or_default();
                        recorded.lock().expect("fake node state").push(Put {
                            path,
                            token,
                            body: buffer[head_end + 4..head_end + 4 + length].to_vec(),
                        });
                        let response = format!(
                            "HTTP/1.1 {status} fake\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        );
                        let _ = stream.write_all(response.as_bytes()).await;
                        let _ = stream.shutdown().await;
                        return;
                    }
                });
            }
        });
        (base, seen)
    }

    fn scratch_dir() -> PathBuf {
        std::env::temp_dir().join(format!("nodus-api-media-test-{}", Id::new()))
    }

    /// The cluster owns the bytes: the node got the exact original, and this host has no
    /// copy under the digest's name, so there is nothing here for a peer to disagree with.
    #[tokio::test]
    async fn a_cluster_that_accepts_the_original_leaves_no_local_copy() {
        let (base, seen) = fake_node(201).await;
        let dir = scratch_dir();
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let bytes = b"an original the cluster takes".to_vec();
        let digest = hex(&Sha256::digest(&bytes));
        let cluster = ClusterUpload {
            base,
            token: "secret".to_owned(),
        };

        let original = store_original(&dir, &digest, &bytes, Some(&cluster))
            .await
            .expect("the cluster accepted the write");

        assert!(matches!(&original, Original::Scratch(_)));
        assert_eq!(tokio::fs::read(original.path()).await.unwrap(), bytes);
        assert!(
            !dir.join(&digest).exists(),
            "a cluster upload must not be written locally"
        );
        let seen = seen.lock().unwrap().clone();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].path, format!("/internal/media/{digest}"));
        assert_eq!(seen[0].token, "secret");
        assert_eq!(seen[0].body, bytes);

        let _ = tokio::fs::remove_file(original.path()).await;
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    /// A node that answers 500 must not lose the upload: the local write happens, and the
    /// file is byte-for-byte the digest a read will look for.
    #[tokio::test]
    async fn a_cluster_that_answers_500_still_stores_the_original_locally() {
        let (base, seen) = fake_node(500).await;
        let dir = scratch_dir();
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let bytes = b"an original the cluster refuses".to_vec();
        let digest = hex(&Sha256::digest(&bytes));
        let cluster = ClusterUpload {
            base,
            token: "secret".to_owned(),
        };

        let original = store_original(&dir, &digest, &bytes, Some(&cluster))
            .await
            .expect("a refused upload falls back instead of failing");

        assert!(matches!(&original, Original::Local(_)));
        assert_eq!(original.path(), &dir.join(&digest));
        let stored = tokio::fs::read(dir.join(&digest)).await.unwrap();
        assert_eq!(
            hex(&Sha256::digest(&stored)),
            digest,
            "the fallback file must be the digest a read serves"
        );
        assert_eq!(seen.lock().unwrap().len(), 1, "the node was still asked");

        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    /// No cluster configured is the old path, untouched: no HTTP, just the write.
    #[tokio::test]
    async fn without_a_cluster_the_original_is_written_locally() {
        let dir = scratch_dir();
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let bytes = b"an unclustered original".to_vec();
        let digest = hex(&Sha256::digest(&bytes));

        let original = store_original(&dir, &digest, &bytes, None).await.unwrap();

        assert!(matches!(&original, Original::Local(_)));
        assert_eq!(tokio::fs::read(dir.join(&digest)).await.unwrap(), bytes);

        let _ = tokio::fs::remove_dir_all(&dir).await;
    }
}
