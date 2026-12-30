use std::sync::Arc;
use std::time::{Duration, Instant};

use super::{
    BudgetDenial, RemoteBudget, RemoteBudgetConfig, MAX_FLIGHT_GATES, MAX_FLIGHT_KEY_LEN,
    MAX_HOST_BUCKETS,
};

fn generous() -> RemoteBudgetConfig {
    RemoteBudgetConfig {
        concurrency: 8,
        per_host_per_minute: 600,
        per_host_burst: 20,
        global_per_minute: 1_200,
        global_burst: 40,
        acquire_timeout: Duration::from_millis(50),
    }
}

#[test]
fn a_host_bucket_limits_one_host_without_blocking_another() {
    let start = Instant::now();
    let budget = RemoteBudget::new(RemoteBudgetConfig {
        per_host_per_minute: 60,
        per_host_burst: 1,
        ..generous()
    });

    assert_eq!(budget.try_tokens_at("a.test", start), Ok(()));
    assert_eq!(
        budget.try_tokens_at("a.test", start),
        Err(BudgetDenial::Host)
    );
    assert_eq!(
        budget.try_tokens_at("b.test", start),
        Ok(()),
        "a second host has its own bucket"
    );

    let refilled = start + Duration::from_secs(1);
    assert_eq!(budget.try_tokens_at("a.test", refilled), Ok(()));
}

#[test]
fn the_global_bucket_limits_every_host() {
    let budget = RemoteBudget::new(RemoteBudgetConfig {
        global_per_minute: 60,
        global_burst: 1,
        ..generous()
    });
    // The budget's clock starts at construction; take the test clock afterwards so one
    // elapsed second is a whole second of global refill rather than a truncated 999ms.
    let start = Instant::now() + Duration::from_millis(1);

    assert_eq!(budget.try_tokens_at("a.test", start), Ok(()));
    assert_eq!(
        budget.try_tokens_at("b.test", start),
        Err(BudgetDenial::Global)
    );
    assert_eq!(
        budget.try_tokens_at("b.test", start),
        Err(BudgetDenial::Global)
    );

    let refilled = start + Duration::from_secs(1);
    assert_eq!(budget.try_tokens_at("b.test", refilled), Ok(()));
}

#[test]
fn the_host_map_stays_bounded() {
    let start = Instant::now();
    let budget = RemoteBudget::new(RemoteBudgetConfig {
        global_burst: 5_000,
        ..generous()
    });
    for index in 0..1_100 {
        assert_eq!(
            budget.try_tokens_at(&format!("host-{index}.test"), start),
            Ok(())
        );
    }
    let tokens = budget
        .tokens
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    assert!(
        tokens.hosts.len() <= MAX_HOST_BUCKETS,
        "the host map grew past its bound: {}",
        tokens.hosts.len()
    );
}

#[tokio::test]
async fn a_concurrency_slot_is_bounded_by_the_acquire_timeout() {
    let budget = RemoteBudget::new(RemoteBudgetConfig {
        concurrency: 1,
        acquire_timeout: Duration::from_millis(15),
        ..generous()
    });
    let first = budget.acquire("a.test").await.expect("first permit");
    assert!(
        budget.acquire("a.test").await.is_none(),
        "a full concurrency pool refuses the second caller after its bounded wait"
    );
    drop(first);
    assert!(
        budget.acquire("a.test").await.is_some(),
        "dropping the earlier permit frees the slot again"
    );
}

#[tokio::test]
async fn the_same_logical_key_shares_one_flight_gate() {
    let budget = RemoteBudget::new(generous());
    let one = budget.single_flight("account:a");
    let two = budget.single_flight("account:a");
    let other = budget.single_flight("account:b");
    assert!(Arc::ptr_eq(&one, &two));
    assert!(!Arc::ptr_eq(&one, &other));

    let held = one.lock().await;
    assert!(
        two.try_lock().is_err(),
        "a second caller waits for the inflight refresh"
    );
    drop(held);
    assert!(two.try_lock().is_ok());
}

#[test]
fn a_full_gate_map_keeps_in_flight_gates_and_uses_an_unshared_overflow_gate() {
    let budget = RemoteBudget::new(generous());
    let held = budget.single_flight("held");
    let held_guard = held.try_lock().expect("hold the in-flight gate");
    let mut others = Vec::new();
    for index in 0..MAX_FLIGHT_GATES - 1 {
        others.push(budget.single_flight(&format!("key-{index}")));
    }
    assert_eq!(
        budget
            .flights
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len(),
        MAX_FLIGHT_GATES
    );

    let overflow = budget.single_flight("overflow");
    let overflow_again = budget.single_flight("overflow");
    assert!(
        !Arc::ptr_eq(&overflow, &overflow_again),
        "a full map never clears in-flight gates; overflow gets an unshared fallback"
    );
    let same_held = budget.single_flight("held");
    assert!(
        Arc::ptr_eq(&held, &same_held),
        "the in-flight gate stays shared while the map is full"
    );
    assert!(
        same_held.try_lock().is_err(),
        "the overflow fallback did not disturb the held gate"
    );
    let gates = budget
        .flights
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    assert_eq!(gates.len(), MAX_FLIGHT_GATES, "the map stays bounded");
    drop(gates);
    drop(held_guard);
    drop(others);
}

#[tokio::test]
async fn acquire_wait_waits_for_a_refilling_host_token() {
    let budget = RemoteBudget::new(RemoteBudgetConfig {
        per_host_per_minute: 600,
        per_host_burst: 1,
        acquire_timeout: Duration::from_millis(50),
        ..generous()
    });
    let started = Instant::now();
    let first = budget.acquire("a.test").await.expect("burst token");
    drop(first);
    assert!(budget.acquire("a.test").await.is_none());
    let second = budget
        .acquire_wait("a.test", Duration::from_millis(400))
        .await
        .expect("waits for the host bucket to refill");
    assert!(
        started.elapsed() >= Duration::from_millis(80),
        "the wait covered the time the spent token needed to refill: {:?}",
        started.elapsed()
    );
    drop(second);
}

#[tokio::test]
async fn acquire_wait_times_out_and_records_one_denial() {
    let budget = RemoteBudget::new(RemoteBudgetConfig {
        per_host_per_minute: 60,
        per_host_burst: 1,
        acquire_timeout: Duration::from_millis(20),
        ..generous()
    });
    let first = budget.acquire("a.test").await.expect("burst token");
    drop(first);
    let started = Instant::now();
    assert!(
        budget
            .acquire_wait("a.test", Duration::from_millis(80))
            .await
            .is_none(),
        "a bucket that cannot refill within the timeout still denies"
    );
    assert!(started.elapsed() >= Duration::from_millis(70));
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "the bounded wait returns promptly after its deadline"
    );
    assert_eq!(
        budget.denials.load(std::sync::atomic::Ordering::Relaxed),
        1,
        "polling for a refill records one final denial, not one per poll"
    );
}

#[tokio::test]
async fn acquire_wait_waits_for_a_released_concurrency_slot() {
    let budget = RemoteBudget::new(RemoteBudgetConfig {
        concurrency: 1,
        acquire_timeout: Duration::from_millis(15),
        ..generous()
    });
    let first = budget.acquire("a.test").await.expect("only slot");
    let release = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(40)).await;
        drop(first);
    });
    let second = budget
        .acquire_wait("a.test", Duration::from_millis(500))
        .await
        .expect("waits for the slot to be released");
    drop(second);
    release.await.expect("release task");
}

#[test]
fn a_long_single_flight_key_is_capped_before_lookup_and_storage() {
    let budget = RemoteBudget::new(generous());
    let long = "x".repeat(MAX_FLIGHT_KEY_LEN + 500);
    let gate = budget.single_flight(&long);
    let prefix: String = long.chars().take(MAX_FLIGHT_KEY_LEN).collect();
    let same = budget.single_flight(&prefix);
    assert!(
        Arc::ptr_eq(&gate, &same),
        "keys are compared after the length cap"
    );
    let gates = budget
        .flights
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    assert_eq!(gates.len(), 1);
    assert!(
        gates
            .keys()
            .all(|key| key.chars().count() <= MAX_FLIGHT_KEY_LEN),
        "no stored key exceeds the length cap"
    );
}
