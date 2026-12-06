//! `detach_with_teardown` is one slot-owned transition, and a teardown that
//! meets a panicking provider still gives the id back.
//!
//! The opt-in used to be `unsubscribe_push` followed by `detach`, two lookups
//! of the id: a plain detach could retire the slot while the unsubscribe was
//! parked in a provider delete, a same-id attach could install a successor,
//! and the trailing detach then removed the successor. Now the slot is claimed
//! before any provider call, so a racing detach finds nothing to retire.
//!
//! Separately, a panic inside the owned teardown task used to unwind it before
//! it released the id's lifecycle reservation, so every later attach of that
//! id was refused for the engine's lifetime.

mod common;

use std::sync::Arc;

use bifrost_sync::{Error, SyncEngine};
use bifrost_types::{AccountFactory, AccountId, CursorScope, FolderId, PushCapability};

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

/// Yield until `done` holds, bounded by iterations so a state that never arrives
/// fails the test instead of hanging it.
async fn settle(mut done: impl FnMut() -> bool) {
    for _ in 0..100_000 {
        if done() {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("condition never held");
}

/// With the provider delete parked, a plain `detach` and a same-id `attach`
/// both arrive. Neither may act: the slot already belongs to the teardown in
/// flight. Once the delete answers, the teardown reports success, and only
/// then can the id be attached again, and that attachment stays attached.
///
/// Ablation: composed as `unsubscribe_push` then `detach`, the racing plain
/// detach succeeds while the delete is parked.
#[tokio::test]
async fn a_detach_racing_a_parked_teardown_finds_the_slot_already_claimed() {
    let id = AccountId("teardown-claims-first".into());
    let log = Arc::new(PushLog::default());
    let old = Arc::new(pushing("old", &log));
    let gate = Arc::new(tokio::sync::Notify::new());
    *old.push_unsubscribe_park.lock().expect("park lock") = Some(Arc::clone(&gate));

    let engine = Arc::new(
        SyncEngine::builder(Arc::new(bifrost_sync::InMemoryCheckpointStore::new()))
            .build()
            .expect("engine"),
    );
    let first: Arc<dyn AccountFactory> = Arc::new(StubFactory::queue(vec![Arc::clone(&old)]));
    engine.attach(id.clone(), first).await.expect("attach");
    engine
        .subscribe_push(&id, &inbox())
        .await
        .expect("consumer subscribes");

    let teardown = {
        let engine = Arc::clone(&engine);
        let id = id.clone();
        tokio::spawn(async move { engine.detach_with_teardown(&id).await })
    };
    // The delete is logged on entry, then parks.
    settle(|| log.unsubscribed().len() == 1).await;

    assert!(
        matches!(engine.detach(&id).await, Err(Error::AccountNotAttached(_))),
        "the teardown in flight owns the slot; a racing detach must not retire it"
    );
    let successor = Arc::new(pushing("successor", &log));
    let racing: Arc<dyn AccountFactory> =
        Arc::new(StubFactory::queue(vec![Arc::clone(&successor)]));
    assert!(
        engine.attach(id.clone(), racing).await.is_err(),
        "the id stays reserved until the teardown finishes"
    );

    gate.notify_one();
    teardown
        .await
        .expect("teardown task")
        .expect("the parked delete succeeded, so the teardown did");

    let later: Arc<dyn AccountFactory> = Arc::new(StubFactory::queue(vec![successor]));
    engine.attach(id.clone(), later).await.expect("re-attach");
    assert_eq!(
        engine.attached_account_ids(),
        vec![id.clone()],
        "nothing left over from the teardown may retire the new attachment"
    );
    engine.detach(&id).await.expect("final detach");
}

/// A provider whose `close` panics must not take the teardown task down with
/// it: the detach answers, and the id can be attached again.
///
/// Ablation: without the panic containment around `close`, the panic reaches
/// the outer task boundary instead, which still releases the id but answers
/// `TeardownPanicked`, so the detach's `expect` fails. With neither layer,
/// the reservation is never released and the re-attach is refused.
#[tokio::test]
async fn a_panicking_provider_close_still_releases_the_id() {
    let id = AccountId("close-panics".into());
    let mut panicking = StubAccount::new(inbox());
    panicking.lanes.lifecycle.close = Some(Arc::new(|| panic!("provider close panicked")));
    let engine = SyncEngine::builder(Arc::new(bifrost_sync::InMemoryCheckpointStore::new()))
        .build()
        .expect("engine");
    let first: Arc<dyn AccountFactory> = Arc::new(StubFactory::queue(vec![Arc::new(panicking)]));
    engine.attach(id.clone(), first).await.expect("attach");

    engine
        .detach(&id)
        .await
        .expect("a panicking close is contained like a refused one");

    let second: Arc<dyn AccountFactory> = Arc::new(StubFactory::queue(vec![Arc::new(
        StubAccount::new(inbox()),
    )]));
    engine
        .attach(id.clone(), second)
        .await
        .expect("the id was released");
    engine.detach(&id).await.expect("final detach");
}
