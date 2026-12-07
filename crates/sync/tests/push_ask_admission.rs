//! Engine push-ask admission is per account id, and honours holds.
//!
//! An engine push subscribe is never cancelled, so an ask the provider never
//! answers outlives the attachment that started it. The one-unresolved-ask
//! limit is therefore kept per account id across attachments, or a consumer
//! detaching and re-attaching against a silent provider would leave one
//! pending task per cycle. And a consumer asking again while the provider's
//! refusal of an earlier ask still holds is told when to try again rather
//! than sent to the provider.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bifrost_sync::{Error, PushAskStall, SyncEngine};
use bifrost_types::{
    AccountError, AccountFactory, AccountFuture, AccountId, AttemptCause, Cause, CursorScope,
    FolderId, PrimaryCause, PushCapability, ServerCause, ThrottleBudget, ThrottleKey,
    ThrottleScope, TransmissionState,
};

use common::{PushLog, StubAccount, StubFactory};

fn inbox() -> Vec<CursorScope> {
    vec![CursorScope::Folder(FolderId("inbox".into()))]
}

fn pushing(label: &str, log: &Arc<PushLog>) -> StubAccount {
    let mut caps = common::caps();
    caps.push = PushCapability::Webhook;
    StubAccount {
        caps,
        push_lane_specs: StubAccount::registration_lanes(),
        push_label: label.to_owned(),
        push_log: Arc::clone(log),
        ..StubAccount::new(inbox())
    }
}

async fn settle(mut done: impl FnMut() -> bool) {
    for _ in 0..10_000 {
        if done() {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("condition never held");
}

fn calls_on(log: &PushLog, label: &str) -> usize {
    log.subscribed()
        .iter()
        .filter(|(account, _)| account == label)
        .count()
}

const BUDGET: &str = "push-admission-test";

fn budget_key(name: &str) -> ThrottleKey {
    ThrottleKey::Budget(ThrottleBudget::new(name))
}

/// A refusal that names only a provider budget, which the engine's bucket
/// keys apart from the account: the account-wide hold stays clear.
fn budget_refusal(seconds: u64) -> AccountError {
    named_budget_refusal(BUDGET, seconds)
}

fn named_budget_refusal(budget: &str, seconds: u64) -> AccountError {
    bifrost_types::AccountErrorBuilder::new(PrimaryCause::Server(ServerCause::RateLimited {
        throttle: Default::default(),
        retry_hint: Some(bifrost_types::RetryHint::After(Duration::from_secs(
            seconds,
        ))),
    }))
    .push_cause(Cause::Attempt(AttemptCause::new(TransmissionState::Unsent)))
    .operation(bifrost_types::AccountOperation::PushSubscribe)
    .with_throttle(|throttle| throttle.scope = Some(ThrottleScope::Account))
    .with_throttle(|throttle| throttle.add_budget(ThrottleBudget::new(budget)))
    .try_build()
    .expect("valid throttle")
}

/// A refusal that asks the whole account to wait.
fn account_refusal(seconds: u64) -> AccountError {
    bifrost_types::AccountErrorBuilder::new(PrimaryCause::Server(ServerCause::RateLimited {
        throttle: Default::default(),
        retry_hint: Some(bifrost_types::RetryHint::After(Duration::from_secs(
            seconds,
        ))),
    }))
    .push_cause(Cause::Attempt(AttemptCause::new(TransmissionState::Unsent)))
    .operation(bifrost_types::AccountOperation::PushSubscribe)
    .with_throttle(|throttle| throttle.scope = Some(ThrottleScope::Account))
    .try_build()
    .expect("valid throttle")
}

/// A subscribe left unanswered by a detached attachment holds off the next
/// attachment of the same id: its subscribe is refused without reaching the
/// provider until the first ask has settled, and goes through after.
///
/// Ablation: a fresh slot per attachment sends `later`'s ask at once.
#[tokio::test(start_paused = true)]
async fn an_unanswered_ask_holds_off_the_next_attachment_of_the_same_id() {
    let id = AccountId("push-admission-cycle".into());
    let log = Arc::new(PushLog::default());
    let first = Arc::new(pushing("first", &log));
    let gate = Arc::new(tokio::sync::Notify::new());
    *first.push_subscribe_park.lock().expect("park lock") = Some((0, Arc::clone(&gate)));
    let later = Arc::new(pushing("later", &log));

    let engine = Arc::new(
        SyncEngine::builder(Arc::new(bifrost_sync::InMemoryCheckpointStore::new()))
            .build()
            .expect("engine"),
    );
    let factory: Arc<dyn AccountFactory> = Arc::new(StubFactory::queue(vec![Arc::clone(&first)]));
    engine.attach(id.clone(), factory).await.expect("attach");
    let stalled = engine.subscribe_push(&id, &inbox()).await;
    assert!(
        matches!(
            stalled,
            Err(Error::PushSubscribeStalled {
                stall: PushAskStall::TimedOut,
                ..
            })
        ),
        "{stalled:?}"
    );
    engine.detach(&id).await.expect("detach");

    let second: Arc<dyn AccountFactory> = Arc::new(StubFactory::queue(vec![Arc::clone(&later)]));
    engine.attach(id.clone(), second).await.expect("re-attach");
    let refused = engine.subscribe_push(&id, &inbox()).await;
    assert!(
        matches!(
            refused,
            Err(Error::PushSubscribeStalled {
                stall: PushAskStall::Backpressure,
                ..
            })
        ),
        "{refused:?}"
    );
    assert_eq!(calls_on(&log, "later"), 0, "never sent");

    // The late subscription is deleted on the account that made it, and the
    // slot stays held until that delete has answered.
    let delete = Arc::new(tokio::sync::Notify::new());
    *first.push_unsubscribe_park.lock().expect("park lock") = Some(Arc::clone(&delete));
    gate.notify_one();
    settle(|| log.unsubscribed().iter().any(|(label, _)| label == "first")).await;
    let deleting = engine.subscribe_push(&id, &inbox()).await;
    assert!(
        matches!(
            deleting,
            Err(Error::PushSubscribeStalled {
                stall: PushAskStall::Backpressure,
                ..
            })
        ),
        "{deleting:?}"
    );
    assert_eq!(calls_on(&log, "later"), 0, "never sent");
    delete.notify_one();
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    engine
        .subscribe_push(&id, &inbox())
        .await
        .expect("the earlier ask settled");
    assert_eq!(calls_on(&log, "later"), 1);
    engine.detach(&id).await.expect("detach");
}

/// A subscribe refused with a provider hold is followed by a consumer retry
/// inside that hold: the retry is refused with the time left and never
/// reaches the provider, and one after the hold has run does.
///
/// Ablation: without the declared registration keys the retry reaches the
/// provider, since the refusal stamps only a budget the account-wide read
/// does not cover.
#[tokio::test(start_paused = true)]
async fn a_retry_inside_a_refusals_hold_is_told_to_wait() {
    let id = AccountId("push-admission-hold".into());
    let log = Arc::new(PushLog::default());
    let mut account = pushing("held", &log);
    account.push_keys = vec![budget_key(BUDGET)];
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    account.lanes.push.push_subscribe =
        Some(Arc::new(move |_: &[CursorScope]| -> AccountFuture<_> {
            counted.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Err(budget_refusal(60)) })
        }));

    let engine = Arc::new(
        SyncEngine::builder(Arc::new(bifrost_sync::InMemoryCheckpointStore::new()))
            .build()
            .expect("engine"),
    );
    let factory: Arc<dyn AccountFactory> = Arc::new(StubFactory::queue(vec![Arc::new(account)]));
    engine.attach(id.clone(), factory).await.expect("attach");

    let refused = engine.subscribe_push(&id, &inbox()).await;
    assert!(matches!(refused, Err(Error::Account(_))), "{refused:?}");
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    tokio::time::sleep(Duration::from_secs(10)).await;
    let held = engine.subscribe_push(&id, &inbox()).await;
    match held {
        Err(Error::PushSubscribeStalled {
            stall: PushAskStall::Held { wait },
            ..
        }) => assert!(
            wait > Duration::from_secs(45) && wait <= Duration::from_secs(50),
            "{wait:?}"
        ),
        other => panic!("expected a hold: {other:?}"),
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1, "never sent");

    tokio::time::sleep(Duration::from_secs(51)).await;
    let again = engine.subscribe_push(&id, &inbox()).await;
    assert!(matches!(again, Err(Error::Account(_))), "{again:?}");
    assert_eq!(calls.load(Ordering::SeqCst), 2, "sent once the hold ran");
    engine.detach(&id).await.expect("detach");
}

/// An account-wide refusal that arrives after its attachment detached holds
/// off the next attachment's subscribe. The retired attachment can no longer
/// write account holds into the throttle bucket, so only the admission's own
/// deadline carries it.
///
/// Ablation: without the admission's refusal deadline the next attachment's
/// subscribe reaches the provider.
#[tokio::test(start_paused = true)]
async fn a_refusal_after_detach_holds_off_the_next_attachment() {
    let id = AccountId("push-admission-late-refusal".into());
    let log = Arc::new(PushLog::default());
    let mut first = pushing("first", &log);
    let gate = Arc::new(tokio::sync::Notify::new());
    let released = Arc::clone(&gate);
    first.lanes.push.push_subscribe =
        Some(Arc::new(move |_: &[CursorScope]| -> AccountFuture<_> {
            let released = Arc::clone(&released);
            Box::pin(async move {
                released.notified().await;
                Err(account_refusal(60))
            })
        }));
    let later = Arc::new(pushing("later", &log));

    let engine = Arc::new(
        SyncEngine::builder(Arc::new(bifrost_sync::InMemoryCheckpointStore::new()))
            .build()
            .expect("engine"),
    );
    let factory: Arc<dyn AccountFactory> = Arc::new(StubFactory::queue(vec![Arc::new(first)]));
    engine.attach(id.clone(), factory).await.expect("attach");
    let stalled = engine.subscribe_push(&id, &inbox()).await;
    assert!(
        matches!(
            stalled,
            Err(Error::PushSubscribeStalled {
                stall: PushAskStall::TimedOut,
                ..
            })
        ),
        "{stalled:?}"
    );
    engine.detach(&id).await.expect("detach");
    gate.notify_one();
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }

    let second: Arc<dyn AccountFactory> = Arc::new(StubFactory::queue(vec![Arc::clone(&later)]));
    engine.attach(id.clone(), second).await.expect("re-attach");
    let held = engine.subscribe_push(&id, &inbox()).await;
    assert!(
        matches!(
            held,
            Err(Error::PushSubscribeStalled {
                stall: PushAskStall::Held { .. },
                ..
            })
        ),
        "{held:?}"
    );
    assert_eq!(calls_on(&log, "later"), 0, "never sent");
    engine.detach(&id).await.expect("detach");
}

/// A budget-only refusal that arrives after its attachment detached (so the
/// attachment has retired and the admission keeps no budget deadline) still
/// holds off the next attachment declaring the same budget: the retired
/// attachment's bucket write of a `Budget` key is allowed, and is read back
/// through the declaration once the slot is free.
///
/// Ablation: fencing budget writes on retirement, like account writes, sends
/// `later`'s subscribe.
#[tokio::test(start_paused = true)]
async fn a_budget_refusal_after_detach_holds_off_the_next_attachment() {
    let id = AccountId("push-admission-late-budget".into());
    let log = Arc::new(PushLog::default());
    let mut first = pushing("first", &log);
    first.push_keys = vec![budget_key(BUDGET)];
    let gate = Arc::new(tokio::sync::Notify::new());
    let released = Arc::clone(&gate);
    first.lanes.push.push_subscribe =
        Some(Arc::new(move |_: &[CursorScope]| -> AccountFuture<_> {
            let released = Arc::clone(&released);
            Box::pin(async move {
                released.notified().await;
                Err(budget_refusal(60))
            })
        }));
    let mut later = pushing("later", &log);
    later.push_keys = vec![budget_key(BUDGET)];
    let later = Arc::new(later);

    let engine = Arc::new(
        SyncEngine::builder(Arc::new(bifrost_sync::InMemoryCheckpointStore::new()))
            .build()
            .expect("engine"),
    );
    let factory: Arc<dyn AccountFactory> = Arc::new(StubFactory::queue(vec![Arc::new(first)]));
    engine.attach(id.clone(), factory).await.expect("attach");
    let stalled = engine.subscribe_push(&id, &inbox()).await;
    assert!(
        matches!(
            stalled,
            Err(Error::PushSubscribeStalled {
                stall: PushAskStall::TimedOut,
                ..
            })
        ),
        "{stalled:?}"
    );
    // Detach has returned, so the attachment is retired before the refusal.
    engine.detach(&id).await.expect("detach");
    gate.notify_one();
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }

    let second: Arc<dyn AccountFactory> = Arc::new(StubFactory::queue(vec![Arc::clone(&later)]));
    engine.attach(id.clone(), second).await.expect("re-attach");
    // `Held`, not `Backpressure`: the old ask has settled and released the
    // slot, and the hold is read from the bucket.
    let held = engine.subscribe_push(&id, &inbox()).await;
    assert!(
        matches!(
            held,
            Err(Error::PushSubscribeStalled {
                stall: PushAskStall::Held { .. },
                ..
            })
        ),
        "{held:?}"
    );
    assert_eq!(calls_on(&log, "later"), 0, "never sent");
    engine.detach(&id).await.expect("detach");
}

/// An account whose push registration is refused on budget A holds off the
/// next attachment's subscribe only while that attachment still declares A.
/// Once the registration routes to budget B, B's subscribe is sent.
///
/// Ablation: one merged admission deadline for every budget refuses the
/// second attachment's subscribe with `Held`.
#[tokio::test(start_paused = true)]
async fn a_refusal_on_one_budget_does_not_hold_an_ask_spending_another() {
    let id = AccountId("push-admission-keyed".into());
    let log = Arc::new(PushLog::default());
    let mut first = pushing("first", &log);
    first.push_keys = vec![budget_key("budget-a")];
    first.lanes.push.push_subscribe = Some(Arc::new(|_: &[CursorScope]| -> AccountFuture<_> {
        Box::pin(async { Err(named_budget_refusal("budget-a", 60)) })
    }));
    let mut later = pushing("later", &log);
    later.push_keys = vec![budget_key("budget-b")];

    let engine = Arc::new(
        SyncEngine::builder(Arc::new(bifrost_sync::InMemoryCheckpointStore::new()))
            .build()
            .expect("engine"),
    );
    let factory: Arc<dyn AccountFactory> = Arc::new(StubFactory::queue(vec![Arc::new(first)]));
    engine.attach(id.clone(), factory).await.expect("attach");
    let refused = engine.subscribe_push(&id, &inbox()).await;
    assert!(matches!(refused, Err(Error::Account(_))), "{refused:?}");
    engine.detach(&id).await.expect("detach");

    let second: Arc<dyn AccountFactory> = Arc::new(StubFactory::queue(vec![Arc::new(later)]));
    engine.attach(id.clone(), second).await.expect("re-attach");
    engine
        .subscribe_push(&id, &inbox())
        .await
        .expect("budget B is not held");
    assert_eq!(calls_on(&log, "later"), 1);
    engine.detach(&id).await.expect("detach");
}

/// A budget a sibling account's refusal recorded holds a registration that
/// declares it, without reaching the provider, and does not hold one whose
/// registration declares nothing (a webhook create that is unmetered).
///
/// Ablation: reading only the account-wide hold at admission sends the
/// declaring sibling's subscribe.
#[tokio::test(start_paused = true)]
async fn a_sibling_budget_hold_refuses_only_a_registration_that_declares_it() {
    let log = Arc::new(PushLog::default());
    let mut refusing = pushing("refusing", &log);
    refusing.push_keys = vec![budget_key("shared")];
    refusing.lanes.push.push_subscribe = Some(Arc::new(|_: &[CursorScope]| -> AccountFuture<_> {
        Box::pin(async { Err(named_budget_refusal("shared", 60)) })
    }));
    let mut declaring = pushing("declaring", &log);
    declaring.push_keys = vec![budget_key("shared")];
    let unmetered = pushing("unmetered", &log);

    let engine = Arc::new(
        SyncEngine::builder(Arc::new(bifrost_sync::InMemoryCheckpointStore::new()))
            .build()
            .expect("engine"),
    );
    let ids = [
        AccountId("push-sibling-refusing".into()),
        AccountId("push-sibling-declaring".into()),
        AccountId("push-sibling-unmetered".into()),
    ];
    for (id, account) in ids.iter().zip([refusing, declaring, unmetered]) {
        let factory: Arc<dyn AccountFactory> =
            Arc::new(StubFactory::queue(vec![Arc::new(account)]));
        engine.attach(id.clone(), factory).await.expect("attach");
    }
    let refused = engine.subscribe_push(&ids[0], &inbox()).await;
    assert!(matches!(refused, Err(Error::Account(_))), "{refused:?}");

    let held = engine.subscribe_push(&ids[1], &inbox()).await;
    assert!(
        matches!(
            held,
            Err(Error::PushSubscribeStalled {
                stall: PushAskStall::Held { .. },
                ..
            })
        ),
        "{held:?}"
    );
    assert_eq!(calls_on(&log, "declaring"), 0, "never sent");

    engine
        .subscribe_push(&ids[2], &inbox())
        .await
        .expect("an undeclared budget does not hold");
    assert_eq!(calls_on(&log, "unmetered"), 1);
    for id in &ids {
        engine.detach(id).await.expect("detach");
    }
}
