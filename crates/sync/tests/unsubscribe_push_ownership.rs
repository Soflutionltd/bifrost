//! `unsubscribe_push` owns what it takes even when its caller gives up.
//!
//! It takes every record out of the push registry before deleting them, so
//! the orphan retrier and detach never race an in-flight delete. That made the
//! caller's future the only owner of the batch: dropping it mid-loop discarded
//! every record not yet deleted, with nothing left able to retry them.

mod common;

use std::sync::Arc;

use bifrost_sync::SyncEngine;
use bifrost_types::{AccountFactory, AccountId, CursorScope, FolderId, PushCapability};

use common::{PushLog, StubAccount, StubFactory};

fn inbox() -> Vec<CursorScope> {
    vec![CursorScope::Folder(FolderId("inbox".into()))]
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

/// Two subscriptions; the first delete parks and the caller is dropped while
/// it does. Once the delete answers, the second is still deleted, and nothing
/// is left in the registry for a later call to find.
///
/// Ablation: running the delete loop in the caller's future (as before) drops
/// the second record with the caller, so it is never unsubscribed and the
/// `settle` on two deletes never holds.
#[tokio::test]
async fn a_dropped_unsubscribe_still_deletes_every_taken_subscription() {
    let id = AccountId("unsubscribe-dropped".into());
    let log = Arc::new(PushLog::default());
    let mut caps = common::caps();
    caps.push = PushCapability::Webhook;
    let account = Arc::new(StubAccount {
        caps,
        push_lane_specs: StubAccount::registration_lanes(),
        push_label: "acct".to_owned(),
        push_log: Arc::clone(&log),
        ..StubAccount::new(inbox())
    });
    let engine = Arc::new(
        SyncEngine::builder(Arc::new(bifrost_sync::InMemoryCheckpointStore::new()))
            .build()
            .expect("engine"),
    );
    let factory: Arc<dyn AccountFactory> = Arc::new(StubFactory::queue(vec![Arc::clone(&account)]));
    engine.attach(id.clone(), factory).await.expect("attach");
    engine
        .subscribe_push(&id, &inbox())
        .await
        .expect("first subscription");
    engine
        .subscribe_push(&id, &inbox())
        .await
        .expect("second subscription");

    let gate = Arc::new(tokio::sync::Notify::new());
    *account.push_unsubscribe_park.lock().expect("park lock") = Some(Arc::clone(&gate));
    let unsubscribing = {
        let engine = Arc::clone(&engine);
        let id = id.clone();
        tokio::spawn(async move { engine.unsubscribe_push(&id).await })
    };
    // The first delete is logged on entry, then parks.
    settle(|| log.unsubscribed().len() == 1).await;
    unsubscribing.abort();
    assert!(
        unsubscribing
            .await
            .expect_err("the caller was dropped")
            .is_cancelled()
    );

    gate.notify_one();
    settle(|| account.push_deleted.lock().expect("deleted lock").len() == 2).await;

    engine
        .unsubscribe_push(&id)
        .await
        .expect("nothing left to tear down");
    assert_eq!(
        log.unsubscribed().len(),
        2,
        "every record was settled by the dropped call; none was left for this one"
    );
    engine.detach(&id).await.expect("detach");
}
