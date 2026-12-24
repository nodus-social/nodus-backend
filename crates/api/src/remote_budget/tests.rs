use std::sync::Arc;
use std::time::{Duration, Instant};

use super::{BudgetDenial, RemoteBudget, RemoteBudgetConfig, MAX_HOST_BUCKETS};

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
