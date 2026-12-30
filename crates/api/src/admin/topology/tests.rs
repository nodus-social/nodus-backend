//! The log collector against streams that end, fail, or stay open forever, and the
//! target list the topology view builds from the process environment.

use std::path::Path;
use std::time::Duration;

use axum::http::StatusCode;
use futures_util::{stream, StreamExt};
use nodus_server_proto::telemetry::LogEntry;
use nodus_server_transport::Address;
use tonic::Status;

use super::{collect_logs, resolve_targets, Target};

fn sample_entry(message: &str) -> LogEntry {
    LogEntry {
        timestamp: "2025-01-01T00:00:00Z".to_owned(),
        level: 2,
        target: "nodus_server_api".to_owned(),
        message: message.to_owned(),
    }
}

fn names(targets: &[Target]) -> Vec<&str> {
    targets.iter().map(Target::name).collect()
}

fn socket<'a>(targets: &'a [Target], name: &str) -> &'a Path {
    match targets.iter().find(|target| target.name() == name) {
        Some(Target::Socket { path, .. }) => path,
        other => panic!("{name} is not a socket target: {other:?}"),
    }
}

fn url<'a>(targets: &'a [Target], name: &str) -> &'a str {
    match targets.iter().find(|target| target.name() == name) {
        Some(Target::Http { url, .. }) => url,
        other => panic!("{name} is not an HTTP target: {other:?}"),
    }
}

#[test]
fn an_unconfigured_process_has_no_nodes() {
    assert!(resolve_targets("", None, None).is_empty());
}

#[test]
fn a_process_with_its_own_socket_shows_itself_sorted_with_the_others() {
    let self_address = Address::Path("/run/nodus/api-telemetry.sock".into());
    let targets = resolve_targets("", Some(&self_address), None);
    assert_eq!(names(&targets), vec!["api"]);
    assert_eq!(
        socket(&targets, "api"),
        Path::new("/run/nodus/api-telemetry.sock")
    );

    let targets = resolve_targets(
        "scan=unix:/run/nodus/scan.sock",
        Some(&self_address),
        Some("api2"),
    );
    assert_eq!(names(&targets), vec!["api2", "scan"]);
}

#[test]
fn a_self_tcp_bind_is_probed_on_loopback() {
    let v4 = Address::Tcp("0.0.0.0:9091".parse().expect("IPv4 socket"));
    let targets = resolve_targets("", Some(&v4), Some("api"));
    assert_eq!(names(&targets), vec!["api"]);
    assert_eq!(url(&targets, "api"), "http://127.0.0.1:9091");

    let v6 = Address::Tcp("[::]:9092".parse().expect("IPv6 socket"));
    let targets = resolve_targets("", Some(&v6), Some("api"));
    assert_eq!(url(&targets, "api"), "http://[::1]:9092");
}

#[test]
fn the_full_union_is_complete_and_sorted() {
    let listed = "propagator=unix:/run/propagator.sock,api2=unix:/run/api2.sock,\
                  scan=unix:/run/scan.sock,media=unix:/run/media.sock,\
                  docs=http://docs:3006,prune=unix:/run/prune.sock,\
                  media2=unix:/run/media2.sock,api=unix:/run/api.sock";
    let self_address = Address::Path("/run/api.sock".into());
    let targets = resolve_targets(listed, Some(&self_address), Some("api"));
    assert_eq!(
        names(&targets),
        vec![
            "api",
            "api2",
            "docs",
            "media",
            "media2",
            "propagator",
            "prune",
            "scan"
        ]
    );
    assert_eq!(targets.len(), 8);
}

#[test]
fn unix_and_http_addresses_keep_their_transport() {
    let targets = resolve_targets(
        "a=unix:/run/a.sock,b=unix:///run/b.sock,c=http://host:9091,\
         d=https://host:9092,e=tcp://host:9093",
        None,
        None,
    );
    assert_eq!(names(&targets), vec!["a", "b", "c", "d", "e"]);
    assert_eq!(socket(&targets, "a"), Path::new("/run/a.sock"));
    assert_eq!(socket(&targets, "b"), Path::new("/run/b.sock"));
    assert_eq!(url(&targets, "c"), "http://host:9091");
    assert_eq!(url(&targets, "d"), "https://host:9092");
    assert_eq!(url(&targets, "e"), "tcp://host:9093");
    assert_eq!(targets[0].transport(), "unix");
    assert_eq!(targets[2].transport(), "http");
}

#[test]
fn duplicate_names_keep_the_first_entry() {
    let targets = resolve_targets(
        "api=unix:/first.sock,media=unix:/media.sock,api=unix:/second.sock",
        None,
        None,
    );
    assert_eq!(names(&targets), vec!["api", "media"]);
    assert_eq!(socket(&targets, "api"), Path::new("/first.sock"));
}

#[test]
fn malformed_entries_are_skipped_without_dropping_valid_ones() {
    let targets = resolve_targets(
        ",,missing-equals,=unix:/empty.sock,api=,api=unix:,scan=ftp://bad,\
         prune = unix:/run/prune.sock ",
        None,
        None,
    );
    assert_eq!(names(&targets), vec!["prune"]);
    assert_eq!(socket(&targets, "prune"), Path::new("/run/prune.sock"));
}

#[tokio::test]
async fn collection_stops_at_the_limit() {
    let mut stream = stream::iter(vec![
        Ok::<LogEntry, Status>(sample_entry("one")),
        Ok(sample_entry("two")),
        Ok(sample_entry("three")),
    ]);
    let mut entries = Vec::new();
    collect_logs(&mut stream, 2, &mut entries)
        .await
        .expect("two entries reach the limit");
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].message, "one");
    assert_eq!(entries[1].message, "two");
}

#[tokio::test]
async fn a_finished_stream_returns_every_entry_it_had() {
    let mut stream = stream::iter(vec![Ok::<LogEntry, Status>(sample_entry("only"))]);
    let mut entries = Vec::new();
    collect_logs(&mut stream, 10, &mut entries)
        .await
        .expect("the stream ends cleanly");
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].message, "only");
}

#[tokio::test]
async fn entries_gathered_before_the_budget_expires_survive_the_timeout() {
    let mut stream = stream::iter(vec![Ok::<LogEntry, Status>(sample_entry("buffered"))])
        .chain(stream::pending::<Result<LogEntry, Status>>());
    let mut entries = Vec::new();
    let outcome = tokio::time::timeout(
        Duration::from_millis(10),
        collect_logs(&mut stream, 10, &mut entries),
    )
    .await;
    assert!(
        outcome.is_err(),
        "the open stream never finishes on its own"
    );
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].message, "buffered");
}

#[tokio::test]
async fn a_stream_failure_before_any_entry_is_bad_gateway() {
    let failure = Status::unavailable("telemetry gone");
    let mut stream = stream::iter(vec![Err::<LogEntry, Status>(failure)]);
    let mut entries = Vec::new();
    let error = collect_logs(&mut stream, 10, &mut entries)
        .await
        .expect_err("no entry arrived, so the failure is reported");
    assert_eq!(error.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(entries.len(), 0);
}

#[tokio::test]
async fn a_stream_failure_after_an_entry_keeps_the_entries() {
    let failure = Status::unavailable("telemetry gone");
    let mut stream = stream::iter(vec![
        Ok::<LogEntry, Status>(sample_entry("buffered")),
        Err(failure),
    ]);
    let mut entries = Vec::new();
    collect_logs(&mut stream, 10, &mut entries)
        .await
        .expect("entries already gathered are returned");
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].message, "buffered");
}
