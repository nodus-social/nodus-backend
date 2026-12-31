use chrono::{DateTime, Duration, Utc};

use super::{is_due, RefetchState, RETRY_AFTER_FAILURE};

fn at(text: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(text)
        .expect("timestamp")
        .with_timezone(&Utc)
}

fn row(attempted_at: DateTime<Utc>, failed: bool) -> RefetchState {
    RefetchState {
        status_id: "status".to_owned(),
        attempted_at,
        failed,
        last_error: failed.then(|| "peer down".to_owned()),
    }
}

#[test]
fn a_never_refetched_status_is_due() {
    assert!(is_due(None, at("2026-01-01T00:00:00Z")));
}

#[test]
fn a_failed_refetch_waits_out_the_retry_window() {
    let now = at("2026-01-01T00:30:00Z");
    let recent = row(now - RETRY_AFTER_FAILURE + Duration::seconds(1), true);
    assert!(!is_due(Some(&recent), now));
    let elapsed = row(now - RETRY_AFTER_FAILURE, true);
    assert!(is_due(Some(&elapsed), now));
}

#[test]
fn a_success_allows_a_later_resurrection_after_another_prune() {
    let now = at("2026-01-01T00:00:01Z");
    let restored = row(now - Duration::seconds(1), false);
    assert!(
        is_due(Some(&restored), now),
        "a restored row that was pruned again may be refetched immediately"
    );
}
