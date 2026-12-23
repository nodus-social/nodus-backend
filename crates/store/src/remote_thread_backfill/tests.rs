use chrono::{DateTime, Duration, Utc};

use super::{is_due, ThreadBackfillState, RETRY_AFTER_FAILURE, TTL};

fn at(text: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(text)
        .expect("timestamp")
        .with_timezone(&Utc)
}

fn row(fetched_at: DateTime<Utc>, failed: bool) -> ThreadBackfillState {
    ThreadBackfillState {
        status_id: "status".to_owned(),
        fetched_at,
        failed,
        last_error: failed.then(|| "peer down".to_owned()),
    }
}

#[test]
fn a_thread_never_fetched_is_due() {
    assert!(is_due(None, at("2026-01-01T00:00:00Z")));
}

#[test]
fn a_success_is_trusted_for_the_ttl() {
    let now = at("2026-01-01T00:15:00Z");
    let fresh = row(now - TTL + Duration::seconds(1), false);
    assert!(!is_due(Some(&fresh), now));
    let stale = row(now - TTL, false);
    assert!(is_due(Some(&stale), now));
}

#[test]
fn a_failure_is_retried_after_the_shorter_window() {
    let now = at("2026-01-01T00:05:00Z");
    let recent = row(now - RETRY_AFTER_FAILURE + Duration::seconds(1), true);
    assert!(!is_due(Some(&recent), now));
    let elapsed = row(now - RETRY_AFTER_FAILURE, true);
    assert!(
        is_due(Some(&elapsed), now),
        "a failed attempt waits only a minute, not the full TTL"
    );
}
