//! `nodus-docs` — opt-in, push-based internal gRPC `OpenAPI` aggregator,
//! fleet version-drift detector, automatic historical archive, and Swagger UI.
//!
//! Zero polling: backend containers (`nodus-api`, `nodus-auth`, `nodus-media`, ...)
//! push their compile-time `OpenAPI` 3.1 spec over internal gRPC (`DocsRegistry`)
//! on startup and renew their lease periodically. Operators who do not want public
//! API docs simply omit this container.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{header, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use nodus_server_proto::docs::docs_registry_server::{DocsRegistry, DocsRegistryServer};
use nodus_server_proto::docs::{
    DeregisterInstanceRequest, DeregisterInstanceResponse, RegisterSpecRequest,
    RegisterSpecResponse,
};
use nodus_server_runtime as runtime;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::{watch, RwLock};
use tonic::{Request, Response as TonicResponse, Status};
use tracing::info;

pub const DEFAULT_HTTP_BIND: &str = "0.0.0.0:3006";
pub const DEFAULT_GRPC_BIND: &str = "0.0.0.0:3007";

#[derive(Debug, Clone)]
struct LiveInstance {
    instance_id: String,
    service: String,
    version: String,
    git_sha: String,
    spec: Value,
    expires_at: Instant,
}

#[derive(Debug, Clone, Serialize)]
struct InstanceSummary {
    instance_id: String,
    service: String,
    version: String,
    git_sha: String,
}

#[derive(Debug, Clone, Serialize)]
struct ServiceVersionSummary {
    service: String,
    version: String,
    instances: Vec<String>,
    spec_url: String,
}

#[derive(Debug, Default)]
struct Registry {
    /// Active pushed instances keyed by `instance_id`.
    instances: BTreeMap<String, LiveInstance>,
    /// Archived historical specs loaded from `archive_dir` keyed by `(service, version)`.
    archived_specs: BTreeMap<(String, String), String>,
}

impl Registry {
    fn prune_expired(&mut self) {
        let now = Instant::now();
        self.instances.retain(|_, inst| inst.expires_at > now);
    }

    fn live_grouped(&self) -> BTreeMap<(String, String), (Vec<String>, Value)> {
        let now = Instant::now();
        let mut grouped: BTreeMap<(String, String), (Vec<String>, Value)> = BTreeMap::new();
        for inst in self.instances.values() {
            if inst.expires_at <= now {
                continue;
            }
            let key = (inst.service.clone(), inst.version.clone());
            let entry = grouped
                .entry(key)
                .or_insert_with(|| (Vec::new(), inst.spec.clone()));
            entry.0.push(inst.instance_id.clone());
        }
        grouped
    }

    fn drifted_services(&self) -> BTreeSet<String> {
        let now = Instant::now();
        let mut by_service: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
        for inst in self.instances.values() {
            if inst.expires_at <= now {
                continue;
            }
            by_service
                .entry(inst.service.as_str())
                .or_default()
                .insert(inst.version.as_str());
        }
        by_service
            .into_iter()
            .filter(|(_, vers)| vers.len() > 1)
            .map(|(svc, _)| svc.to_owned())
            .collect()
    }
}

#[derive(Clone)]
struct AppState {
    registry: Arc<RwLock<Registry>>,
    archive_dir: PathBuf,
}

#[tonic::async_trait]
impl DocsRegistry for AppState {
    async fn register_spec(
        &self,
        request: Request<RegisterSpecRequest>,
    ) -> Result<TonicResponse<RegisterSpecResponse>, Status> {
        let req = request.into_inner();
        if req.instance_id.trim().is_empty() || req.service.trim().is_empty() {
            return Err(Status::invalid_argument(
                "instance_id and service are required",
            ));
        }
        let spec: Value = serde_json::from_str(&req.openapi_json)
            .map_err(|e| Status::invalid_argument(format!("invalid openapi_json: {e}")))?;

        let service = sanitize_key(&req.service);
        let version = sanitize_key(if req.version.trim().is_empty() {
            "unknown"
        } else {
            &req.version
        });
        let ttl = Duration::from_secs(req.ttl_secs.clamp(15, 3600));

        let mut reg = self.registry.write().await;
        reg.prune_expired();
        reg.instances.insert(
            req.instance_id.clone(),
            LiveInstance {
                instance_id: req.instance_id.clone(),
                service: service.clone(),
                version: version.clone(),
                git_sha: req.git_sha,
                spec: spec.clone(),
                expires_at: Instant::now() + ttl,
            },
        );

        let key = (service.clone(), version.clone());
        if let std::collections::btree_map::Entry::Vacant(entry) = reg.archived_specs.entry(key) {
            if let Ok(pretty) = serde_json::to_string_pretty(&spec) {
                if std::fs::create_dir_all(&self.archive_dir).is_ok() {
                    let file = self.archive_dir.join(format!("{service}__{version}.json"));
                    let _ = std::fs::write(&file, &pretty);
                }
                entry.insert(pretty);
            }
        }

        let drift_detected = reg.drifted_services().contains(&service);
        info!(
            instance_id = %req.instance_id,
            %service,
            %version,
            drift_detected,
            "registered OpenAPI spec via gRPC"
        );
        Ok(TonicResponse::new(RegisterSpecResponse {
            accepted: true,
            drift_detected,
        }))
    }

    async fn deregister_instance(
        &self,
        request: Request<DeregisterInstanceRequest>,
    ) -> Result<TonicResponse<DeregisterInstanceResponse>, Status> {
        let id = request.into_inner().instance_id;
        let mut reg = self.registry.write().await;
        let removed = reg.instances.remove(&id).is_some();
        info!(instance_id = %id, removed, "deregistered instance via gRPC");
        Ok(TonicResponse::new(DeregisterInstanceResponse { removed }))
    }
}

/// Describes what this role would start and where it would listen (for `--dry-run`).
pub fn plan() -> (&'static str, &'static str, String) {
    plan_on("NODUS_BIND", DEFAULT_HTTP_BIND)
}

/// Same as [`plan`], reading the HTTP bind address from `var` (used by `nodus aio`).
pub fn plan_on(var: &str, default_http: &str) -> (&'static str, &'static str, String) {
    let http = std::env::var(var).unwrap_or_else(|_| default_http.to_owned());
    let grpc =
        std::env::var("NODUS_DOCS_GRPC_BIND").unwrap_or_else(|_| DEFAULT_GRPC_BIND.to_owned());
    ("docs", "nodus_docs::run", format!("{http} (gRPC {grpc})"))
}

/// Runs `nodus-docs` standalone, reading bind addresses from the environment.
pub async fn run() -> anyhow::Result<()> {
    let agent = runtime::init_with_default_filter("docs", "nodus_docs=info");
    let http_bind: SocketAddr = std::env::var("NODUS_BIND")
        .unwrap_or_else(|_| DEFAULT_HTTP_BIND.to_owned())
        .parse()?;
    let grpc_bind: SocketAddr = std::env::var("NODUS_DOCS_GRPC_BIND")
        .unwrap_or_else(|_| DEFAULT_GRPC_BIND.to_owned())
        .parse()?;
    let telemetry = runtime::read_telemetry()
        .map_err(|error| anyhow::anyhow!("{error}"))?
        .map(|address| runtime::serve_telemetry(address, agent));
    let (stop_tx, stop_rx) = watch::channel(false);
    let shutdown = tokio::spawn(async move {
        runtime::shutdown().await;
        let _ = stop_tx.send(true);
    });
    let result = run_until(http_bind, grpc_bind, stop_rx).await;
    shutdown.abort();
    runtime::stop_telemetry(telemetry).await;
    result
}

/// Runs `nodus-docs` on explicit HTTP and gRPC addresses until `stop` becomes `true`.
pub async fn run_until(
    http_bind: SocketAddr,
    grpc_bind: SocketAddr,
    stop: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let archive_dir = PathBuf::from(
        std::env::var("NODUS_DOCS_ARCHIVE_DIR")
            .unwrap_or_else(|_| "/var/lib/nodus/openapi-archive".to_owned()),
    );

    let initial_archive = load_archive(&archive_dir);
    info!(
        archived = initial_archive.len(),
        archive_dir = %archive_dir.display(),
        %http_bind,
        %grpc_bind,
        "starting nodus-docs (push-based gRPC)"
    );

    let state = AppState {
        registry: Arc::new(RwLock::new(Registry {
            instances: BTreeMap::new(),
            archived_specs: initial_archive,
        })),
        archive_dir,
    };

    let http_app = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/", get(swagger_ui))
        .route("/api/docs", get(swagger_ui))
        .route("/api/docs/status", get(fleet_status))
        .route("/api/docs/specs/{service}/{version}", get(serve_spec))
        .with_state(state.clone());

    let http_listener = tokio::net::TcpListener::bind(http_bind).await?;
    let mut http_stop = stop.clone();
    let mut grpc_stop = stop;

    let http_server = axum::serve(http_listener, http_app).with_graceful_shutdown(async move {
        wait_stop(&mut http_stop).await;
    });
    let grpc_server = tonic::transport::Server::builder()
        .add_service(DocsRegistryServer::new(state))
        .serve_with_shutdown(grpc_bind, async move {
            wait_stop(&mut grpc_stop).await;
        });

    tokio::try_join!(
        async { http_server.await.map_err(anyhow::Error::from) },
        async { grpc_server.await.map_err(anyhow::Error::from) },
    )?;
    Ok(())
}

async fn wait_stop(stop: &mut watch::Receiver<bool>) {
    loop {
        if *stop.borrow_and_update() {
            return;
        }
        if stop.changed().await.is_err() {
            return;
        }
    }
}

fn sanitize_key(s: &str) -> String {
    s.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | '+') {
                c
            } else {
                '_'
            }
        })
        .collect()
}

fn load_archive(dir: &Path) -> BTreeMap<(String, String), String> {
    let mut out = BTreeMap::new();
    let Ok(rd) = std::fs::read_dir(dir) else {
        return out;
    };
    for entry in rd.flatten() {
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
            continue;
        };
        let Some((service, version)) = stem.split_once("__") else {
            continue;
        };
        if let Ok(body) = std::fs::read_to_string(&path) {
            out.insert((service.to_owned(), version.to_owned()), body);
        }
    }
    out
}

/// `GET /api/docs/status` — live pushed fleet health, drift detection, and archive list.
async fn fleet_status(State(state): State<AppState>) -> Json<Value> {
    let reg = state.registry.read().await;
    let drifted = reg.drifted_services();
    let grouped = reg.live_grouped();
    let now = Instant::now();

    let live: Vec<ServiceVersionSummary> = grouped
        .iter()
        .map(|((svc, ver), (instances, _))| ServiceVersionSummary {
            service: svc.clone(),
            version: ver.clone(),
            instances: instances.clone(),
            spec_url: format!("/api/docs/specs/{svc}/{ver}"),
        })
        .collect();

    let instances: Vec<InstanceSummary> = reg
        .instances
        .values()
        .filter(|i| i.expires_at > now)
        .map(|i| InstanceSummary {
            instance_id: i.instance_id.clone(),
            service: i.service.clone(),
            version: i.version.clone(),
            git_sha: i.git_sha.clone(),
        })
        .collect();

    let archived: Vec<Value> = reg
        .archived_specs
        .keys()
        .filter(|k| !grouped.contains_key(*k))
        .map(|(svc, ver)| {
            json!({
                "service": svc,
                "version": ver,
                "spec_url": format!("/api/docs/specs/{svc}/{ver}")
            })
        })
        .collect();

    Json(json!({
        "drift_detected": !drifted.is_empty(),
        "drifted_services": drifted,
        "live": live,
        "instances": instances,
        "archived": archived,
    }))
}

#[derive(Debug, Default, Deserialize)]
struct SpecQuery {
    tag: Option<String>,
}

/// `GET /api/docs/specs/{service}/{version}` — serves a live or archived `OpenAPI` 3.1 spec.
async fn serve_spec(
    State(state): State<AppState>,
    AxumPath((service, version)): AxumPath<(String, String)>,
    Query(query): Query<SpecQuery>,
) -> Response {
    let ver = version.strip_suffix(".json").unwrap_or(&version).to_owned();
    let key = (service, ver);
    let reg = state.registry.read().await;
    let grouped = reg.live_grouped();

    let doc: Option<Value> = grouped.get(&key).map(|(_, v)| v.clone()).or_else(|| {
        reg.archived_specs
            .get(&key)
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
    });

    let Some(mut doc) = doc else {
        return StatusCode::NOT_FOUND.into_response();
    };

    if let Some(wanted_tag) = query
        .tag
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if let Some(paths) = doc.get_mut("paths").and_then(Value::as_object_mut) {
            paths.retain(|_, methods| {
                let Some(obj) = methods.as_object_mut() else {
                    return false;
                };
                obj.retain(|_, op| {
                    op.get("tags")
                        .and_then(Value::as_array)
                        .is_some_and(|tags| tags.iter().any(|t| t.as_str() == Some(wanted_tag)))
                });
                !obj.is_empty()
            });
        }
    }

    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json; charset=utf-8")],
        serde_json::to_string(&doc).unwrap_or_else(|_| "{}".to_owned()),
    )
        .into_response()
}

/// `GET /api/docs` — interactive Swagger UI with live fleet, drift badge, and historical navigation.
async fn swagger_ui(State(state): State<AppState>) -> Html<String> {
    let reg = state.registry.read().await;
    let drifted = reg.drifted_services();
    let grouped = reg.live_grouped();

    let mut urls = Vec::new();
    for ((svc, ver), (instances, _)) in &grouped {
        let drift_mark = if drifted.contains(svc) {
            " [DRIFT]"
        } else {
            ""
        };
        let count = instances.len();
        urls.push(json!({
            "name": format!("Live — {svc} ({ver}, {count}x){drift_mark}"),
            "url": format!("/api/docs/specs/{svc}/{ver}")
        }));
    }
    for (svc, ver) in reg.archived_specs.keys() {
        if grouped.contains_key(&(svc.clone(), ver.clone())) {
            continue;
        }
        urls.push(json!({
            "name": format!("Archive — {svc} ({ver})"),
            "url": format!("/api/docs/specs/{svc}/{ver}")
        }));
    }

    let urls_json = serde_json::to_string(&urls).unwrap_or_else(|_| "[]".to_owned());
    let drift_banner = if drifted.is_empty() {
        String::new()
    } else {
        let list: Vec<&str> = drifted.iter().map(String::as_str).collect();
        format!(
            "<div style=\"background:#78350f;color:#fef3c7;padding:8px 16px;font:13px/1.4 system-ui,sans-serif;\">Version drift detected across running containers: <strong>{}</strong>. Both versions are selectable in the dropdown below.</div>",
            list.join(", ")
        )
    };

    Html(format!(
        r#"<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <link rel="icon" type="image/svg+xml" href="/icon.svg" />
  <title>Nodus Open API Docs</title>
  <link rel="stylesheet" href="https://unpkg.com/swagger-ui-dist@5/swagger-ui.css" />
</head>
<body style="margin:0">
  {drift_banner}
  <div id="swagger-ui"></div>
  <script src="https://unpkg.com/swagger-ui-dist@5/swagger-ui-bundle.js"></script>
  <script src="https://unpkg.com/swagger-ui-dist@5/swagger-ui-standalone-preset.js"></script>
  <script>
    window.onload = () => {{
      SwaggerUIBundle({{
        urls: {urls_json},
        dom_id: '#swagger-ui',
        presets: [SwaggerUIBundle.presets.apis, SwaggerUIStandalonePreset],
        layout: 'StandaloneLayout',
        docExpansion: 'list',
        filter: true
      }});
    }};
  </script>
</body>
</html>"#
    ))
}
