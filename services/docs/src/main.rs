//! `nodus-docs` — opt-in OpenAPI aggregator, fleet version-drift detector,
//! automatic historical archive, and interactive Swagger UI.
//!
//! Operators who do not want to expose API documentation simply omit this
//! container; backend services (`nodus-api`, `nodus-auth`, `nodus-media`) only
//! serve lightweight compile-time JSON specs on `/openapi.json`.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{StatusCode, header};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::RwLock;
use tracing::{info, warn};

#[derive(Debug, Clone)]
struct UpstreamTarget {
    name: String,
    url: String,
}

#[derive(Debug, Clone, Serialize)]
struct UpstreamStatus {
    name: String,
    url: String,
    ok: bool,
    service: Option<String>,
    version: Option<String>,
    git_sha: Option<String>,
    error: Option<String>,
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
    /// Latest poll status per configured upstream instance.
    upstreams: Vec<UpstreamStatus>,
    /// Live specs keyed by `(service, version)`.
    live_specs: BTreeMap<(String, String), (Vec<String>, Value)>,
    /// Archived historical specs loaded from `archive_dir` keyed by `(service, version)`.
    archived_specs: BTreeMap<(String, String), String>,
}

#[derive(Clone)]
struct AppState {
    registry: Arc<RwLock<Registry>>,
    archive_dir: PathBuf,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "nodus_docs=info".into()),
        )
        .init();

    let bind: SocketAddr = std::env::var("NODUS_BIND")
        .unwrap_or_else(|_| "0.0.0.0:3006".to_owned())
        .parse()?;
    let upstreams = parse_upstreams(
        &std::env::var("NODUS_DOCS_UPSTREAMS").unwrap_or_else(|_| {
            "api=http://127.0.0.1:3001/api/openapi.json,auth=http://127.0.0.1:3001/auth/openapi.json,media=http://127.0.0.1:3003/media/openapi.json".to_owned()
        }),
    );
    let archive_dir = PathBuf::from(
        std::env::var("NODUS_DOCS_ARCHIVE_DIR")
            .unwrap_or_else(|_| "/var/lib/nodus/openapi-archive".to_owned()),
    );
    let poll_secs: u64 = std::env::var("NODUS_DOCS_POLL_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(30)
        .max(5);

    let initial_archive = load_archive(&archive_dir);
    info!(
        upstreams = upstreams.len(),
        archived = initial_archive.len(),
        archive_dir = %archive_dir.display(),
        "starting nodus-docs"
    );

    let state = AppState {
        registry: Arc::new(RwLock::new(Registry {
            upstreams: Vec::new(),
            live_specs: BTreeMap::new(),
            archived_specs: initial_archive,
        })),
        archive_dir,
    };

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()?;

    // Initial poll before serving, then background refresh loop.
    poll_all(&client, &upstreams, &state).await;
    {
        let bg_state = state.clone();
        let bg_client = client.clone();
        let bg_upstreams = upstreams.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(poll_secs));
            interval.tick().await;
            loop {
                interval.tick().await;
                poll_all(&bg_client, &bg_upstreams, &bg_state).await;
            }
        });
    }

    let app = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/", get(swagger_ui))
        .route("/api/docs", get(swagger_ui))
        .route("/api/docs/status", get(fleet_status))
        .route("/api/docs/specs/{service}/{version}", get(serve_spec))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(bind).await?;
    info!(%bind, "nodus-docs listening");
    axum::serve(listener, app).await?;
    Ok(())
}

fn parse_upstreams(raw: &str) -> Vec<UpstreamTarget> {
    raw.split(',')
        .filter_map(|item| {
            let trimmed = item.trim();
            if trimmed.is_empty() {
                return None;
            }
            let (name, url) = trimmed.split_once('=')?;
            Some(UpstreamTarget {
                name: name.trim().to_owned(),
                url: url.trim().to_owned(),
            })
        })
        .collect()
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

async fn poll_all(client: &reqwest::Client, upstreams: &[UpstreamTarget], state: &AppState) {
    let mut statuses = Vec::with_capacity(upstreams.len());
    let mut live: BTreeMap<(String, String), (Vec<String>, Value)> = BTreeMap::new();
    let mut new_archives: Vec<(String, String, String)> = Vec::new();

    for target in upstreams {
        match client.get(&target.url).send().await {
            Ok(resp) if resp.status().is_success() => match resp.json::<Value>().await {
                Ok(doc) => {
                    let service = doc
                        .pointer("/info/x-service")
                        .and_then(Value::as_str)
                        .unwrap_or(&target.name)
                        .to_owned();
                    let version = doc
                        .pointer("/info/version")
                        .and_then(Value::as_str)
                        .unwrap_or("unknown")
                        .to_owned();
                    let git_sha = doc
                        .pointer("/info/x-git-sha")
                        .and_then(Value::as_str)
                        .map(str::to_owned);

                    let key = (sanitize_key(&service), sanitize_key(&version));
                    let entry = live
                        .entry(key.clone())
                        .or_insert_with(|| (Vec::new(), doc.clone()));
                    entry.0.push(target.name.clone());

                    if let Ok(pretty) = serde_json::to_string_pretty(&doc) {
                        new_archives.push((key.0, key.1, pretty));
                    }

                    statuses.push(UpstreamStatus {
                        name: target.name.clone(),
                        url: target.url.clone(),
                        ok: true,
                        service: Some(service),
                        version: Some(version),
                        git_sha,
                        error: None,
                    });
                }
                Err(err) => {
                    warn!(upstream = %target.name, %err, "invalid OpenAPI JSON from upstream");
                    statuses.push(UpstreamStatus {
                        name: target.name.clone(),
                        url: target.url.clone(),
                        ok: false,
                        service: None,
                        version: None,
                        git_sha: None,
                        error: Some(err.to_string()),
                    });
                }
            },
            Ok(resp) => {
                let code = resp.status();
                warn!(upstream = %target.name, %code, "upstream returned non-2xx");
                statuses.push(UpstreamStatus {
                    name: target.name.clone(),
                    url: target.url.clone(),
                    ok: false,
                    service: None,
                    version: None,
                    git_sha: None,
                    error: Some(format!("HTTP {code}")),
                });
            }
            Err(err) => {
                warn!(upstream = %target.name, %err, "failed to reach upstream");
                statuses.push(UpstreamStatus {
                    name: target.name.clone(),
                    url: target.url.clone(),
                    ok: false,
                    service: None,
                    version: None,
                    git_sha: None,
                    error: Some(err.to_string()),
                });
            }
        }
    }

    let mut reg = state.registry.write().await;
    reg.upstreams = statuses;
    reg.live_specs = live;

    for (svc, ver, body) in new_archives {
        let key = (svc.clone(), ver.clone());
        if !reg.archived_specs.contains_key(&key) {
            if std::fs::create_dir_all(&state.archive_dir).is_ok() {
                let file = state.archive_dir.join(format!("{svc}__{ver}.json"));
                let _ = std::fs::write(&file, &body);
            }
            reg.archived_specs.insert(key, body);
        }
    }
}

fn drifted_services(reg: &Registry) -> BTreeSet<String> {
    let mut versions_by_service: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    for (svc, ver) in reg.live_specs.keys() {
        versions_by_service
            .entry(svc.as_str())
            .or_default()
            .insert(ver.as_str());
    }
    versions_by_service
        .into_iter()
        .filter(|(_, vers)| vers.len() > 1)
        .map(|(svc, _)| svc.to_owned())
        .collect()
}

/// `GET /api/docs/status` — live fleet health, running versions, drift detection, and archive list.
async fn fleet_status(State(state): State<AppState>) -> Json<Value> {
    let reg = state.registry.read().await;
    let drifted = drifted_services(&reg);

    let live: Vec<ServiceVersionSummary> = reg
        .live_specs
        .iter()
        .map(|((svc, ver), (instances, _))| ServiceVersionSummary {
            service: svc.clone(),
            version: ver.clone(),
            instances: instances.clone(),
            spec_url: format!("/api/docs/specs/{svc}/{ver}"),
        })
        .collect();

    let archived: Vec<Value> = reg
        .archived_specs
        .keys()
        .filter(|k| !reg.live_specs.contains_key(*k))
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
        "archived": archived,
        "upstreams": reg.upstreams,
    }))
}

#[derive(Debug, Default, Deserialize)]
struct SpecQuery {
    tag: Option<String>,
}

/// `GET /api/docs/specs/{service}/{version}` — serves a live or archived OpenAPI 3.1 spec.
async fn serve_spec(
    State(state): State<AppState>,
    AxumPath((service, version)): AxumPath<(String, String)>,
    Query(query): Query<SpecQuery>,
) -> Response {
    let ver = version.strip_suffix(".json").unwrap_or(&version).to_owned();
    let key = (service, ver);
    let reg = state.registry.read().await;

    let doc: Option<Value> = reg
        .live_specs
        .get(&key)
        .map(|(_, v)| v.clone())
        .or_else(|| {
            reg.archived_specs
                .get(&key)
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        });

    let Some(mut doc) = doc else {
        return StatusCode::NOT_FOUND.into_response();
    };

    if let Some(wanted_tag) = query.tag.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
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
    let drifted = drifted_services(&reg);

    let mut urls = Vec::new();
    for ((svc, ver), (instances, _)) in &reg.live_specs {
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
        if reg.live_specs.contains_key(&(svc.clone(), ver.clone())) {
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
