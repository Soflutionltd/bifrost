//! Every write to the push registry is sealed against detach.
//!
//! Detach cancels the slot's shutdown token BEFORE it takes and discards the
//! account's registry entry, and it does not wait for consumer-driven work. A
//! registry write that lands after that take sits under an id a later `attach`
//! of the same `AccountId` inherits, and is handed to the provider as if live.
//! The orphan restores were sealed first (`detach_orphan_race`); these cover the
//! two writes that were not: a consumer's `subscribe_push` registering its
//! handle, and a reattach commit installing the replacement's handles.
//!
//! Sealing the write is half of each fix. The subscription the refused write
//! names is LIVE on the provider, so each case also asserts it was torn down
//! rather than dropped on the floor.
//!
//! Both stage detach with the park gates: the write is held at the point just
//! before it happens, detach runs to completion, and only then is the gate
//! released.

mod common;

use std::sync::Arc;

use bifrost_sync::{Error, SyncEngine};
use bifrost_types::{AccountFactory, AccountId, CursorScope, FolderId, PushCapability};

use common::{PushLog, StubAccount, StubFactory};

fn inbox() -> Vec<CursorScope> {
    vec![CursorScope::Folder(FolderId("inbox".into()))]
}

fn pushing(label: &str, log: &Arc<PushLog>) -> Arc<StubAccount> {
    let mut caps = common::caps();
    caps.push = PushCapability::Webhook;
    Arc::new(StubAccount {
        caps,
        push_lane_specs: StubAccount::registration_lanes(),
        push_label: label.to_owned(),
        push_log: Arc::clone(log),
        ..StubAccount::new(inbox())
    })
}

/// Yield until `done` holds, bounded by iterations so a state that never arrives
/// fails the test instead of hanging it.
async fn settle(mut done: impl FnMut() -> bool) {
    for _ in 0..10_000 {
        if done() {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("condition never held");
}

fn unsubscribed_on(log: &PushLog, label: &str) -> usize {
    log.unsubscribed()
        .iter()
        .filter(|(account, _)| account == label)
        .count()
}

/// A `subscribe_push` whose provider call is still in flight when detach
/// completes.
///
/// `subscribe_push` waits for its provider call only within the close budget,
/// and never cancels it, so the call outlives both that wait and detach. The
/// caller is told the account is gone; the subscription the call creates
/// afterwards is live on the provider and reachable by nobody, so the engine
/// must delete it on the account that made it, and must not hand it to a
/// later incarnation.
///
/// Ablation, ownership: dropping a late answer without retiring it (or
/// cancelling the call) leaves `first` with no unsubscribe. Ablation,
/// registry: registering a late answer would hand the handle to `later`.
#[tokio::test(start_paused = true)]
async fn a_subscription_answered_after_detach_is_torn_down_not_inherited() {
    let id = AccountId("detach-record-race".into());
    let log = Arc::new(PushLog::default());
    let first = pushing("first", &log);
    let gate = Arc::new(tokio::sync::Notify::new());
    *first.push_subscribe_park.lock().expect("park lock") = Some((0, Arc::clone(&gate)));
    let later = pushing("later", &log);

    let engine = Arc::new(
        SyncEngine::builder(Arc::new(bifrost_sync::InMemoryCheckpointStore::new()))
            .build()
            .expect("engine"),
    );
    let factory: Arc<dyn AccountFactory> = Arc::new(StubFactory::queue(vec![Arc::clone(&first)]));
    engine.attach(id.clone(), factory).await.expect("attach");

    let subscribing = {
        let engine = Arc::clone(&engine);
        let id = id.clone();
        tokio::spawn(async move { engine.subscribe_push(&id, &inbox()).await })
    };
    // The provider call is logged on entry, then parks on the gate.
    settle(|| !log.subscribed().is_empty()).await;

    engine.detach(&id).await.expect("detach");

    let outcome = subscribing.await.expect("subscribe task");
    assert!(
        matches!(outcome, Err(Error::AccountNotAttached(_))),
        "a subscription that could not be registered is an error, not a success the \
         consumer will never be able to tear down: {outcome:?}"
    );
    assert_eq!(
        unsubscribed_on(&log, "first"),
        0,
        "the provider call is still unanswered: nothing to delete yet"
    );

    gate.notify_one();
    settle(|| unsubscribed_on(&log, "first") == 1).await;

    let second: Arc<dyn AccountFactory> = Arc::new(StubFactory::queue(vec![Arc::clone(&later)]));
    engine.attach(id.clone(), second).await.expect("re-attach");
    engine
        .unsubscribe_push(&id)
        .await
        .expect("nothing to tear down");
    assert_eq!(
        unsubscribed_on(&log, "later"),
        0,
        "the new incarnation inherited a handle minted by the detached one: {:?}",
        log.unsubscribed()
    );

    engine.detach(&id).await.expect("detach");
}

/// The same race against a teardown departure: the subscribe's provider call
/// is still unanswered when `detach_with_teardown` reads the account's push
/// debt, so whatever it creates cannot be certified torn down. The departure
/// must say so, even though no handle is known yet, rather than answer `Ok`.
///
/// Ablation: leaving in-flight asks out of the departure's debt read (or its
/// wait) answers `Ok`.
#[tokio::test(start_paused = true)]
async fn a_departure_reports_an_unanswered_subscribe_as_unconfirmed() {
    let id = AccountId("detach-record-race-refused".into());
    let log = Arc::new(PushLog::default());
    let mut caps = common::caps();
    caps.push = PushCapability::Webhook;
    let first = Arc::new(StubAccount {
        caps,
        push_lane_specs: StubAccount::registration_lanes(),
        push_label: "first".to_owned(),
        push_log: Arc::clone(&log),
        push_unsubscribe_refused: vec!["first".to_owned()],
        ..StubAccount::new(inbox())
    });
    let gate = Arc::new(tokio::sync::Notify::new());
    *first.push_subscribe_park.lock().expect("park lock") = Some((0, Arc::clone(&gate)));

    let engine = Arc::new(
        SyncEngine::builder(Arc::new(bifrost_sync::InMemoryCheckpointStore::new()))
            .build()
            .expect("engine"),
    );
    let factory: Arc<dyn AccountFactory> = Arc::new(StubFactory::queue(vec![Arc::clone(&first)]));
    engine.attach(id.clone(), factory).await.expect("attach");

    let subscribing = {
        let engine = Arc::clone(&engine);
        let id = id.clone();
        tokio::spawn(async move { engine.subscribe_push(&id, &inbox()).await })
    };
    settle(|| !log.subscribed().is_empty()).await;
    let departed = engine.detach_with_teardown(&id).await;
    assert!(
        matches!(
            departed,
            Err(Error::PushTeardownUnconfirmed { known: 0, .. })
        ),
        "an unanswered subscribe is uncertain, not a known handle: {departed:?}"
    );
    let outcome = subscribing.await.expect("subscribe task");
    assert!(
        matches!(outcome, Err(Error::AccountNotAttached(_))),
        "{outcome:?}"
    );

    // The late subscription is still deleted on the account that made it; the
    // provider refuses here, and the sealed registry has nowhere to keep it.
    gate.notify_one();
    settle(|| unsubscribed_on(&log, "first") == 1).await;
}

/// A subscribe whose provider call answers within its wait but after detach
/// sealed the registry: the handle cannot be registered, so it is deleted on
/// the spot, and when the provider refuses that delete the subscription is
/// live with no handle anywhere the consumer can reach. The caller must be
/// told the teardown is unconfirmed rather than only that the account is gone.
///
/// Ablation: discarding the compensating delete's result answers
/// `AccountNotAttached` here.
#[tokio::test(start_paused = true)]
async fn a_refused_compensating_delete_is_reported_as_unconfirmed() {
    let id = AccountId("detach-record-race-refused-in-time".into());
    let log = Arc::new(PushLog::default());
    let mut caps = common::caps();
    caps.push = PushCapability::Webhook;
    let first = Arc::new(StubAccount {
        caps,
        push_lane_specs: StubAccount::registration_lanes(),
        push_label: "first".to_owned(),
        push_log: Arc::clone(&log),
        push_unsubscribe_refused: vec!["first".to_owned()],
        ..StubAccount::new(inbox())
    });
    let gate = Arc::new(tokio::sync::Notify::new());
    *first.push_subscribe_park.lock().expect("park lock") = Some((0, Arc::clone(&gate)));

    let engine = Arc::new(
        SyncEngine::builder(Arc::new(bifrost_sync::InMemoryCheckpointStore::new()))
            .build()
            .expect("engine"),
    );
    let factory: Arc<dyn AccountFactory> = Arc::new(StubFactory::queue(vec![Arc::clone(&first)]));
    engine.attach(id.clone(), factory).await.expect("attach");

    let subscribing = {
        let engine = Arc::clone(&engine);
        let id = id.clone();
        tokio::spawn(async move { engine.subscribe_push(&id, &inbox()).await })
    };
    settle(|| !log.subscribed().is_empty()).await;
    let detaching = {
        let engine = Arc::clone(&engine);
        let id = id.clone();
        tokio::spawn(async move { engine.detach(&id).await })
    };
    // Detach seals the registry at once, then waits for the reopen lock the
    // subscribe holds; the provider answers well inside the subscribe's wait.
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    gate.notify_one();

    let outcome = subscribing.await.expect("subscribe task");
    assert!(
        matches!(
            outcome,
            Err(Error::PushTeardownUnconfirmed { known: 1, .. })
        ),
        "a subscription that is still live and unreachable is reported: {outcome:?}"
    );
    assert_eq!(
        unsubscribed_on(&log, "first"),
        1,
        "the delete was attempted"
    );
    detaching.await.expect("detach task").expect("detach");
}

/// A reattach parked before its cutover while detach runs to completion.
///
/// The reattach's ask to the replacement is parked inside `push_subscribe`.
/// The reattach stops waiting when detach begins, unwinds instead of swapping,
/// and reports failure; the ask is not cancelled. Once it answers, the
/// replacement's handle is live on the provider and no registry entry may hold
/// it, so it must be deleted (on the replacement, which is closed only after
/// that), and a later attach must inherit nothing.
///
/// This used to commit the swap and reach the registry's sealed install, which
/// refused it. A reattach now swaps only under the slot's cutover seal, which
/// detach sets before it cancels, so a refused install needs detach to begin
/// between the swap and the install on another thread and has no
/// deterministic test here; the registry's own seal stays as the guard for it,
/// pinned directly by the engine's reattach unit tests.
#[tokio::test(start_paused = true)]
async fn a_reattach_outlasted_by_detach_tears_down_what_it_could_not_register() {
    let id = AccountId("detach-replace-race".into());
    let log = Arc::new(PushLog::default());
    let old = pushing("old", &log);
    let replacement = pushing("replacement", &log);
    let gate = Arc::new(tokio::sync::Notify::new());
    *replacement.push_subscribe_park.lock().expect("park lock") = Some((0, Arc::clone(&gate)));
    let later = pushing("later", &log);

    let engine = Arc::new(
        SyncEngine::builder(Arc::new(bifrost_sync::InMemoryCheckpointStore::new()))
            .build()
            .expect("engine"),
    );
    let first: Arc<dyn AccountFactory> = Arc::new(StubFactory::queue(vec![
        Arc::clone(&old),
        Arc::clone(&replacement),
    ]));
    engine.attach(id.clone(), first).await.expect("attach");
    engine
        .subscribe_push(&id, &inbox())
        .await
        .expect("consumer subscribes");

    let reattach = {
        let engine = Arc::clone(&engine);
        let id = id.clone();
        tokio::spawn(async move { engine.reattach(&id).await })
    };
    // The replacement's recreation of the consumer's subscription is logged on
    // entry, then parks.
    settle(|| {
        log.subscribed()
            .iter()
            .any(|(label, _)| label == "replacement")
    })
    .await;

    engine.detach(&id).await.expect("detach");

    let outcome = reattach.await.expect("reattach task");
    assert!(
        matches!(outcome, Err(Error::ShuttingDown)),
        "detach began before the cutover, so nothing was swapped: {outcome:?}"
    );
    assert_eq!(
        replacement.closed.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "the replacement stays open while its ask is unanswered, so the ask's \
         handle can still be deleted where it was made"
    );
    gate.notify_one();
    settle(|| unsubscribed_on(&log, "replacement") == 1).await;
    settle(|| replacement.closed.load(std::sync::atomic::Ordering::SeqCst) == 1).await;

    let second: Arc<dyn AccountFactory> = Arc::new(StubFactory::queue(vec![Arc::clone(&later)]));
    engine.attach(id.clone(), second).await.expect("re-attach");
    engine
        .unsubscribe_push(&id)
        .await
        .expect("nothing to tear down");
    assert_eq!(
        unsubscribed_on(&log, "later"),
        0,
        "the new incarnation inherited a handle minted by the detached one: {:?}",
        log.unsubscribed()
    );

    engine.detach(&id).await.expect("detach");
}
