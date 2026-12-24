use std::time::Duration;

use super::*;

fn spec(per_minute: u32, burst: u32) -> BucketSpec {
    BucketSpec { per_minute, burst }
}

#[test]
fn a_burst_is_spent_then_refilled_by_the_minute_rate() {
    let start = Instant::now();
    let mut bucket = TokenBucket::new(spec(60, 2), start);

    let first = bucket.try_take(start);
    assert!(first.allowed);
    assert_eq!(first.remaining, 1);
    let second = bucket.try_take(start);
    assert!(second.allowed);
    assert_eq!(second.remaining, 0);
    let third = bucket.try_take(start);
    assert!(!third.allowed);
    assert_eq!(third.remaining, 0);
    assert_eq!(third.retry_after_secs, 1, "60/min is one token per second");

    let later = start + Duration::from_secs(1);
    let fourth = bucket.try_take(later);
    assert!(fourth.allowed, "one second refills one token at 60/min");
    assert_eq!(fourth.remaining, 0);
}

#[test]
fn fractional_refill_waits_for_a_whole_token() {
    let start = Instant::now();
    let mut bucket = TokenBucket::new(spec(60, 1), start);
    assert!(bucket.try_take(start).allowed);

    let half = bucket.try_take(start + Duration::from_millis(500));
    assert!(!half.allowed, "half a token is not a token");
    assert_eq!(half.retry_after_secs, 1, "500ms rounds up to one second");

    let full = bucket.try_take(start + Duration::from_secs(1));
    assert!(full.allowed);
}

#[test]
fn reset_is_the_time_until_the_bucket_is_full_again() {
    let start = Instant::now();
    let mut bucket = TokenBucket::new(spec(60, 3), start);
    assert!(bucket.try_take(start).allowed);
    assert_eq!(bucket.reset_secs(), 1, "one token spent costs one second");
    assert!(bucket.try_take(start).allowed);
    assert!(bucket.try_take(start).allowed);
    assert_eq!(
        bucket.reset_secs(),
        3,
        "three tokens spent cost three seconds"
    );
}

#[test]
fn full_buckets_are_dropped_before_spent_ones() {
    let start = Instant::now();
    let mut buckets = HashMap::new();
    let full = TokenBucket::new(spec(60, 1), start);
    let mut spent = TokenBucket::new(spec(60, 1), start);
    assert!(spent.try_take(start).allowed);
    buckets.insert("full".to_owned(), full);
    buckets.insert("spent".to_owned(), spent);

    make_room(&mut buckets, 2, start);
    assert_eq!(buckets.len(), 1);
    assert!(
        buckets.contains_key("spent"),
        "a full bucket carries no state a fresh one would lack"
    );
}

#[test]
fn the_coldest_spent_bucket_is_evicted_when_all_are_live() {
    let start = Instant::now();
    let mut buckets = HashMap::new();
    let mut older = TokenBucket::new(spec(60, 1), start);
    assert!(older.try_take(start).allowed);
    let later = start + Duration::from_millis(1);
    let mut newer = TokenBucket::new(spec(60, 1), later);
    assert!(newer.try_take(later).allowed);
    buckets.insert("older".to_owned(), older);
    buckets.insert("newer".to_owned(), newer);

    make_room(&mut buckets, 2, later);
    assert_eq!(buckets.len(), 1);
    assert!(buckets.contains_key("newer"), "the colder bucket leaves");
}
