//! Concurrent delivery of the transactional mail outbox.
//!
//! Every API replica runs a mail worker. One queued row must reach exactly one worker:
//! the claim lease keeps a second replica from sending the same confirmation or password
//! reset while the first is on the SMTP socket.

mod support;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use nodus_auth::outbox::{deliver_due, enqueue};
use nodus_mail::{Message, SendFuture, Transport};
use support::run_db_test;

/// Holds the claimed row long enough that a second worker without a claim would select it.
struct SlowRecording {
    sends: Arc<AtomicUsize>,
}

impl Transport for SlowRecording {
    fn send<'a>(&'a self, _message: &'a Message) -> SendFuture<'a> {
        Box::pin(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            self.sends.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
    }
}

#[tokio::test]
async fn two_replicas_deliver_one_queued_email_once() {
    run_db_test(|pool| async move {
        enqueue(
            &pool,
            &Message {
                to: "ada@example.test".to_owned(),
                subject: "Welcome".to_owned(),
                text: "Confirm your account".to_owned(),
                html: None,
            },
        )
        .await
        .expect("enqueue mail");

        let sends = Arc::new(AtomicUsize::new(0));
        let transport = SlowRecording {
            sends: Arc::clone(&sends),
        };
        let (first, second) = tokio::join!(
            deliver_due(&pool, &transport),
            deliver_due(&pool, &transport)
        );
        let first = first.expect("first delivery pass");
        let second = second.expect("second delivery pass");

        assert_eq!(
            first.sent + second.sent,
            1,
            "exactly one worker claims and sends the queued message"
        );
        assert_eq!(sends.load(Ordering::SeqCst), 1, "one SMTP send");
    })
    .await;
}
