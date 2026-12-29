//! One binary, several roles.
//!
//! The deployed units keep their names and their behaviour: `nodus-api`, `nodus-media`,
//! `nodus-feed`, `nodus-scan`, `nodus-prune`, `nodus-calc`, `nodus-docs` and
//! `nodus-propagator` are still what systemd/Docker start. This binary is the additive
//! entrypoint a host can use instead, and it starts the *same* run paths those units
//! start rather than a copy of them.
//!
//! Nine roles:
//!
//! | Role | What starts |
//! | --- | --- |
//! | `api` | the API process, on `NODUS_BIND` |
//! | `media-worker` | the media process, on `NODUS_BIND` |
//! | `feed` | the feed process, on `NODUS_BIND` |
//! | `scan` | the scanner sweep, with a control listener when telemetry is configured |
//! | `prune` | the pruning worker, with a control listener when telemetry is configured |
//! | `calc` | the recommendation worker, with a control listener when telemetry is configured |
//! | `docs` | the OpenAPI aggregator & Swagger UI, on `NODUS_BIND` / `NODUS_DOCS_GRPC_BIND` |
//! | `propagator` | the micro-batched update propagator, on `NODUS_BIND` / `NODUS_PROPAGATOR_GRPC_BIND` |
//! | `aio` | api, media-worker, docs and propagator in one process (workers stay separate) |

use std::future::Future;
use std::net::SocketAddr;
use std::process::ExitCode;
use std::time::Duration;

use anyhow::anyhow;
use nodus_server_runtime as runtime;
use nodus_server_transport::Address;
use tokio::sync::{mpsc, watch};

/// The port `nodus-media.service` binds. `aio` uses it when `NODUS_MEDIA_BIND` says
/// nothing, so the combined process answers where the split deployment answers.
const DEFAULT_MEDIA_BIND: &str = "0.0.0.0:3003";
const DEFAULT_DOCS_GRPC_BIND: &str = "127.0.0.1:3007";
const DEFAULT_PROPAGATOR_GRPC_BIND: &str = "127.0.0.1:3009";

/// How long a role gets to finish its graceful stop before the process gives up on it.
const STOP_GRACE: Duration = Duration::from_secs(10);

/// Set this, or pass `--dry-run`, to print what a role would start and where it would
/// listen, then exit 0 without binding anything.
const DRY_RUN_ENV: &str = "NODUS_ROLE_DRY_RUN";

const HELP: &str = "\
nodus — one binary, several roles

Usage:
  nodus <role> [--dry-run]

Roles:
  api           the Mastodon API, ActivityPub documents and auth pages
                listens on NODUS_BIND (default 0.0.0.0:3000)
  media-worker  serves uploaded media and its variants
                listens on NODUS_BIND (default 0.0.0.0:3000)
  feed          the recommendation, browse and sync surface the client reads
                listens on NODUS_BIND (default 0.0.0.0:3000)
  scan          the scanner sweep: asks the configured scanners, applies what they say
                answers for a pass now on NODUS_TELEMETRY_SOCKET / NODUS_TELEMETRY_BIND
  prune         the pruning worker: media, sessions, codes and stale rows on a clock
                answers for a pass now on NODUS_TELEMETRY_SOCKET / NODUS_TELEMETRY_BIND
  calc          the recommendation worker: crawling, recomputing and retention
                answers for a maintenance tick on NODUS_TELEMETRY_SOCKET / NODUS_TELEMETRY_BIND
  docs          the opt-in push-based gRPC OpenAPI aggregator and Swagger UI
                listens on NODUS_BIND (default 0.0.0.0:3006) and NODUS_DOCS_GRPC_BIND (0.0.0.0:3007)
  propagator    the micro-batched update propagator (SSE + internal gRPC)
                listens on NODUS_BIND (default 0.0.0.0:3008) and NODUS_PROPAGATOR_GRPC_BIND (0.0.0.0:3009)
  sync-provider the Nodus Sync Protocol v1 (nodus.sync.v1) provider service (HTTP/SSE/WS)
                listens on NODUS_SYNC_PROVIDER_BIND / NODUS_BIND (default 0.0.0.0:3010)
  sync-listener the Nodus Sync Protocol v1 (nodus.sync.v1) subscriber worker
                answers for a sync/reconcile pass on NODUS_TELEMETRY_SOCKET / NODUS_TELEMETRY_BIND
  aio           api, media-worker, docs and propagator in one process (nothing else: the
                three workers are long-running loops, not listeners, so they stay separate roles)
                api on NODUS_BIND, media on NODUS_MEDIA_BIND (default 0.0.0.0:3003),
                docs on NODUS_DOCS_BIND (default 0.0.0.0:3006, opt-out NODUS_AIO_DISABLE_DOCS=1),
                propagator on NODUS_PROPAGATOR_BIND (default 0.0.0.0:3008, opt-out NODUS_AIO_DISABLE_PROPAGATOR=1)

With no role, or with --help, this text is printed and nothing starts.

--dry-run (or NODUS_ROLE_DRY_RUN=1) prints the role, the run path it calls and the address
it would listen on, then exits 0 without binding.

The deployed units are unchanged: nodus-api, nodus-media, nodus-feed, nodus-scan,
nodus-prune, nodus-calc, nodus-docs and nodus-propagator still start their own binaries.
See docs/entrypoints.md.";

type Plan = (&'static str, &'static str, String);

fn env_truthy(var: &str) -> bool {
    std::env::var(var).is_ok_and(|v| matches!(v.trim(), "1" | "true" | "TRUE" | "yes" | "YES"))
}

#[expect(
    clippy::too_many_lines,
    reason = "CLI dispatch table lists every role in one flat match"
)]
#[tokio::main]
async fn main() -> ExitCode {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let dry_run = std::env::var_os(DRY_RUN_ENV).is_some()
        || arguments.iter().any(|argument| argument == "--dry-run");
    let roles: Vec<&str> = arguments
        .iter()
        .map(String::as_str)
        .filter(|argument| !argument.starts_with('-'))
        .collect();
    let wanted_help = arguments
        .iter()
        .any(|argument| argument == "-h" || argument == "--help");
    let role = roles.first().copied();

    if wanted_help || role.is_none() {
        println!("{HELP}");
        return ExitCode::SUCCESS;
    }

    match role.unwrap_or_default() {
        "api" => {
            start(
                nodus_server_api::run::plan,
                nodus_server_api::run(),
                dry_run,
            )
            .await
        }
        "media-worker" => {
            start(
                nodus_server_media::run::plan,
                nodus_server_media::run(),
                dry_run,
            )
            .await
        }
        "feed" => start(nodus_server_feed::plan, nodus_server_feed::run(), dry_run).await,
        "scan" => {
            start(
                nodus_server_scan::run::plan,
                nodus_server_scan::run(),
                dry_run,
            )
            .await
        }
        "prune" => {
            start(
                nodus_server_prune::run::plan,
                nodus_server_prune::run(),
                dry_run,
            )
            .await
        }
        "calc" => {
            start(
                nodus_server_calc::run::plan,
                nodus_server_calc::run(),
                dry_run,
            )
            .await
        }
        "docs" => start(nodus_docs::plan, nodus_docs::run(), dry_run).await,
        "propagator" => start(nodus_propagator::plan, nodus_propagator::run(), dry_run).await,
        "sync-provider" => {
            start(
                nodus_sync_provider::plan,
                nodus_sync_provider::run(),
                dry_run,
            )
            .await
        }
        "sync-listener" => {
            start(
                nodus_sync_listener::plan,
                nodus_sync_listener::run(),
                dry_run,
            )
            .await
        }
        "aio" => {
            if dry_run {
                let api = nodus_server_api::run::plan();
                let media =
                    nodus_server_media::run::plan_on("NODUS_MEDIA_BIND", DEFAULT_MEDIA_BIND);
                let docs = (!env_truthy("NODUS_AIO_DISABLE_DOCS"))
                    .then(|| nodus_docs::plan_on("NODUS_DOCS_BIND", nodus_docs::DEFAULT_HTTP_BIND));
                let propagator = (!env_truthy("NODUS_AIO_DISABLE_PROPAGATOR")).then(|| {
                    nodus_propagator::plan_on(
                        "NODUS_PROPAGATOR_BIND",
                        nodus_propagator::DEFAULT_HTTP_BIND,
                    )
                });
                return announce_aio(&api, &media, docs, propagator);
            }
            finish(aio().await)
        }
        other => {
            eprintln!(
                "nodus: unknown role `{other}`; expected one of: api, media-worker, feed, \
                 scan, prune, calc, docs, propagator, sync-provider, sync-listener, aio\n\
                 Run `nodus --help` for what each role does."
            );
            ExitCode::from(2)
        }
    }
}

async fn start<F>(plan: fn() -> Plan, role_run: F, dry_run: bool) -> ExitCode
where
    F: Future<Output = anyhow::Result<()>>,
{
    if dry_run {
        return announce(plan());
    }
    finish(role_run.await)
}

fn announce((role, path, listen): Plan) -> ExitCode {
    println!("nodus {role} dry run: would start {path} on {listen}");
    ExitCode::SUCCESS
}

fn announce_aio(
    api: &Plan,
    media: &Plan,
    docs: Option<Plan>,
    propagator: Option<Plan>,
) -> ExitCode {
    let mut parts = vec![
        format!("{} on {}", api.1, api.2),
        format!("{} on {}", media.1, media.2),
    ];
    if let Some(d) = docs {
        parts.push(format!("{} on {}", d.1, d.2));
    }
    if let Some(p) = propagator {
        parts.push(format!("{} on {}", p.1, p.2));
    }
    println!("nodus aio dry run: would start {}", parts.join(", and "));
    ExitCode::SUCCESS
}

fn finish(result: anyhow::Result<()>) -> ExitCode {
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("nodus: {error:#}");
            ExitCode::FAILURE
        }
    }
}

/// Runs `api`, `media-worker`, and (unless opted out) `docs` and `propagator` in one
/// process, each on its own listener, sharing one stop signal.
#[expect(
    clippy::too_many_lines,
    reason = "starts and supervises all co-located roles with one shared shutdown signal"
)]
async fn aio() -> anyhow::Result<()> {
    let agent = runtime::init("aio");
    let api_address = address("NODUS_BIND", runtime::DEFAULT_BIND)?;
    let media_address = address("NODUS_MEDIA_BIND", DEFAULT_MEDIA_BIND)?;
    let api = runtime::read_with_bind(api_address.clone()).map_err(|error| anyhow!("{error}"))?;
    let media =
        runtime::read_with_bind(media_address.clone()).map_err(|error| anyhow!("{error}"))?;

    let docs_enabled = !env_truthy("NODUS_AIO_DISABLE_DOCS");
    let propagator_enabled = !env_truthy("NODUS_AIO_DISABLE_PROPAGATOR");

    let docs_binds = if docs_enabled {
        let http: SocketAddr = std::env::var("NODUS_DOCS_BIND")
            .unwrap_or_else(|_| nodus_docs::DEFAULT_HTTP_BIND.to_owned())
            .parse()
            .map_err(|e| anyhow!("NODUS_DOCS_BIND: {e}"))?;
        let grpc: SocketAddr = std::env::var("NODUS_DOCS_GRPC_BIND")
            .unwrap_or_else(|_| DEFAULT_DOCS_GRPC_BIND.to_owned())
            .parse()
            .map_err(|e| anyhow!("NODUS_DOCS_GRPC_BIND: {e}"))?;
        Some((http, grpc))
    } else {
        None
    };

    let propagator_binds = if propagator_enabled {
        let http: SocketAddr = std::env::var("NODUS_PROPAGATOR_BIND")
            .unwrap_or_else(|_| nodus_propagator::DEFAULT_HTTP_BIND.to_owned())
            .parse()
            .map_err(|e| anyhow!("NODUS_PROPAGATOR_BIND: {e}"))?;
        let grpc: SocketAddr = std::env::var("NODUS_PROPAGATOR_GRPC_BIND")
            .unwrap_or_else(|_| DEFAULT_PROPAGATOR_GRPC_BIND.to_owned())
            .parse()
            .map_err(|e| anyhow!("NODUS_PROPAGATOR_GRPC_BIND: {e}"))?;
        Some((http, grpc))
    } else {
        None
    };

    let telemetry = api
        .telemetry
        .clone()
        .map(|address| runtime::serve_telemetry(address, agent));

    let announce = match std::env::var("NODUS_AIO_ANNOUNCE_SECS") {
        Ok(value) => Some(
            value
                .parse::<u64>()
                .map_err(|error| anyhow!("NODUS_AIO_ANNOUNCE_SECS is not a number: {error}"))?,
        ),
        Err(_) => None,
    };

    let (stop, stop_rx) = watch::channel(false);
    let (done_tx, mut done_rx) = mpsc::channel::<(&'static str, anyhow::Result<()>)>(4);

    tracing::info!(
        api = %api_address,
        media = %media_address,
        docs = ?docs_binds,
        propagator = ?propagator_binds,
        "aio: starting listeners in one process"
    );
    if let Some(seconds) = announce {
        println!("nodus aio: api on {api_address}");
        println!("nodus aio: media on {media_address}");
        if let Some((http, grpc)) = docs_binds {
            println!("nodus aio: docs on {http} (gRPC {grpc})");
        }
        if let Some((http, grpc)) = propagator_binds {
            println!("nodus aio: propagator on {http} (gRPC {grpc})");
        }
        let stop = stop.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(seconds)).await;
            let _ = stop.send(true);
        });
    }

    let mut tasks: Vec<(&'static str, tokio::task::JoinHandle<()>)> = Vec::new();
    tasks.push((
        "api",
        tokio::spawn(forward(
            "api",
            done_tx.clone(),
            nodus_server_api::run::serve(api, stopped(stop_rx.clone())),
        )),
    ));
    tasks.push((
        "media",
        tokio::spawn(forward(
            "media",
            done_tx.clone(),
            nodus_server_media::run::serve(media, stopped(stop_rx.clone())),
        )),
    ));
    if let Some((http, grpc)) = docs_binds {
        tasks.push((
            "docs",
            tokio::spawn(forward(
                "docs",
                done_tx.clone(),
                nodus_docs::run_until(http, grpc, stop_rx.clone()),
            )),
        ));
        // Report `nodus-api` and `nodus-media` compile-time OpenAPI specs into the
        // local AIO `nodus-docs` gRPC listener if the operator did not override it.
        if std::env::var_os("NODUS_DOCS_GRPC_URL").is_none() {
            let docs_url = format!("http://{grpc}");
            std::env::set_var("NODUS_DOCS_GRPC_URL", &docs_url);
        }
        let domain = std::env::var("NODUS_DOMAIN").unwrap_or_else(|_| "localhost".to_owned());
        nodus_server_proto::spawn_docs_reporter(
            "nodus-api",
            nodus_server_api::openapi::BUILD_VERSION,
            nodus_server_api::openapi::BUILD_SHA,
            nodus_server_api::openapi::spec_json(&domain),
        );
        nodus_server_proto::spawn_docs_reporter(
            "nodus-media",
            nodus_server_media::serve::MEDIA_BUILD_VERSION,
            nodus_server_media::serve::MEDIA_BUILD_SHA,
            nodus_server_media::serve::openapi_json().to_owned(),
        );
    }
    if let Some((http, grpc)) = propagator_binds {
        tasks.push((
            "propagator",
            tokio::spawn(forward(
                "propagator",
                done_tx.clone(),
                nodus_propagator::run_until(http, grpc, stop_rx.clone()),
            )),
        ));
    }
    drop(done_tx);

    let first = tokio::select! {
        () = runtime::shutdown() => None,
        () = stopped(stop_rx.clone()) => None,
        done = done_rx.recv() => done,
    };

    let mut failure = match &first {
        Some((role, Ok(()))) => Some(anyhow!(
            "the {role} role stopped serving; stopping the other roles so the process \
             cannot look healthy with part of its listeners gone"
        )),
        Some((role, Err(error))) => Some(anyhow!("the {role} role failed: {error:#}")),
        None => None,
    };

    let _ = stop.send(true);
    let finished_role = first.as_ref().map(|(r, _)| *r);
    for (role, task) in tasks {
        if finished_role == Some(role) {
            continue;
        }
        match tokio::time::timeout(STOP_GRACE, task).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                failure.get_or_insert_with(|| anyhow!("the {role} role did not stop: {error}"));
            }
            Err(_) => {
                failure.get_or_insert_with(|| {
                    anyhow!("the {role} role did not stop within {STOP_GRACE:?}")
                });
            }
        }
    }

    runtime::stop_telemetry(telemetry).await;
    match failure {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

async fn forward<F>(
    role: &'static str,
    done: mpsc::Sender<(&'static str, anyhow::Result<()>)>,
    role_run: F,
) where
    F: Future<Output = anyhow::Result<()>>,
{
    let result = role_run.await;
    let _ = done.send((role, result)).await;
}

async fn stopped(mut stop: watch::Receiver<bool>) {
    loop {
        if *stop.borrow_and_update() {
            return;
        }
        if stop.changed().await.is_err() {
            return;
        }
    }
}

fn address(variable: &str, default: &str) -> anyhow::Result<Address> {
    let value = std::env::var(variable).unwrap_or_else(|_| default.to_owned());
    nodus_server_transport::parse(&value).map_err(|error| anyhow!("{variable}: {error}"))
}
