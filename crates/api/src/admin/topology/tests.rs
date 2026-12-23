//! The log collector against streams that end, fail, or stay open forever.

use std::time::Duration;

use axum::http::StatusCode;
use futures_util::{stream, StreamExt};
use nodus_server_proto::telemetry::LogEntry;
use tonic::Status;

use super::collect_logs;

fn sample_entry(message: &str) -> LogEntry {
    LogEntry {
        timestamp: "2025-01-01T00:00:00Z".to_owned(),
        level: 2,
        target: "nodus_server_api".to_owned(),
        message: message.to_owned(),
    }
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
