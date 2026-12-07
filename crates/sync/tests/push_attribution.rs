//! Attributed consumer push across a real reattach and a re-attach: the
//! revision `SyncEngine::topology` hands out is the one the sink judges a
//! push against, so the cutover counter and the installed incarnation's
//! generation move together.

mod common;

use bifrost_sync::{InMemoryCheckpointStore, SinkPush, SyncEngine, WatchEvent};
use bifrost_types::{AccountFactory, AccountId, CursorScope, Warning, WarningKind};
use common::StubAccount;
use common::StubFactory;
use std::sync::Arc;

fn advice() -> WatchEvent {
    WatchEvent::Warning(Warning::user_safe(WarningKind::Other, "advice"))
}

/// Ablation: registering the sink identity with an attachment other than
/// the slot's first revision supersedes the current revision too; a sink
/// that compared against a counter the cutover does not advance would
/// still accept the pre-reattach revision.
#[tokio::test]
async fn an_attributed_push_follows_the_installed_incarnation() {
    let account_id = AccountId("attributed-push".to_owned());
    let stub = || Arc::new(StubAccount::new(vec![CursorScope::Account]));
    let factory: Arc<dyn AccountFactory> =
        Arc::new(StubFactory::queue(vec![stub(), stub(), stub()]));
    let engine = SyncEngine::builder(Arc::new(InMemoryCheckpointStore::new()))
        .build()
        .expect("default engine config is valid");
    let sink = engine.invalidation_sink();

    engine
        .attach(account_id.clone(), Arc::clone(&factory))
        .await
        .expect("attach");
    let first = engine.topology(&account_id).expect("topology").revision;
    assert!(matches!(
        sink.push_attributed(account_id.clone(), first, advice()),
        SinkPush::Accepted
    ));

    engine.reattach(&account_id).await.expect("reattach");
    let second = engine.topology(&account_id).expect("topology").revision;
    assert_ne!(first, second);
    assert!(matches!(
        sink.push_attributed(account_id.clone(), first, advice()),
        SinkPush::Superseded
    ));
    assert!(matches!(
        sink.push_attributed(account_id.clone(), second, advice()),
        SinkPush::Accepted
    ));

    engine.detach(&account_id).await.expect("detach");
    engine
        .attach(account_id.clone(), factory)
        .await
        .expect("attach again");
    let third = engine.topology(&account_id).expect("topology").revision;
    assert!(matches!(
        sink.push_attributed(account_id.clone(), second, advice()),
        SinkPush::Superseded
    ));
    assert!(matches!(
        sink.push_attributed(account_id.clone(), third, advice()),
        SinkPush::Accepted
    ));
    engine.detach(&account_id).await.expect("detach");
}

/// A detach that has begun admits no consumer push, though its teardown is
/// still running (here parked in `Account::close`). Ablation: drop the
/// `retire_route` call in `SyncEngine::detach_as` and both pushes answer
/// `Accepted` until the teardown's registrations drop.
#[tokio::test(start_paused = true)]
async fn a_detach_in_progress_admits_no_push() {
    let account_id = AccountId("detaching-push".to_owned());
    let mut stub = StubAccount::new(vec![CursorScope::Account]);
    stub.close_gate = Some(Arc::new(tokio::sync::Notify::new()));
    let stub = Arc::new(stub);
    let closed = Arc::clone(&stub.closed);
    let factory: Arc<dyn AccountFactory> = Arc::new(StubFactory::queue(vec![stub]));
    let engine = Arc::new(
        SyncEngine::builder(Arc::new(InMemoryCheckpointStore::new()))
            .build()
            .expect("default engine config is valid"),
    );
    let sink = engine.invalidation_sink();
    engine
        .attach(account_id.clone(), factory)
        .await
        .expect("attach");
    let revision = engine.topology(&account_id).expect("topology").revision;
    let detaching = tokio::spawn({
        let engine = Arc::clone(&engine);
        let account_id = account_id.clone();
        async move { engine.detach(&account_id).await }
    });
    while closed.load(std::sync::atomic::Ordering::SeqCst) == 0 {
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    assert!(
        !detaching.is_finished(),
        "the teardown is still in its close"
    );
    assert!(matches!(
        sink.push(account_id.clone(), WatchEvent::Reconnected),
        SinkPush::NotAttached
    ));
    assert!(matches!(
        sink.push_attributed(account_id.clone(), revision, advice()),
        SinkPush::NotAttached
    ));
    detaching
        .await
        .expect("detach task")
        .expect("a hung close is absorbed at its budget");
}
