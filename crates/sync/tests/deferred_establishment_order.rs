//! Cold-start establishment: concurrent walks, discovery order with viewed
//! scopes first, and the worker's own retry of a transiently failed walk.

mod common;

use bifrost_sync::{CheckpointStore, InMemoryCheckpointStore, SyncEngine};
use bifrost_types::{
    AccountErrorBuilder, AccountId, AccountOperation, AttemptCause, Cause, Checkpoint, CursorScope,
    FolderId, InventoryEvent, PrimaryCause, TransmissionState, TransportCause, TransportErrorKind,
};
use common::cursor_for;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn folder(name: &str) -> CursorScope {
    CursorScope::Folder(FolderId(name.into()))
}

fn engine() -> (SyncEngine, Arc<InMemoryCheckpointStore>) {
    let store = Arc::new(InMemoryCheckpointStore::default());
    let engine = SyncEngine::builder(Arc::clone(&store) as Arc<dyn CheckpointStore>)
        .build()
        .expect("engine");
    (engine, store)
}

fn established(scope: &CursorScope) -> Vec<InventoryEvent> {
    vec![InventoryEvent::Done(
        bifrost_types::InventoryCompletion::complete(
            bifrost_types::CoverageDomain::full(scope.clone()),
            Some(Checkpoint::Change(cursor_for(scope, b"established"))),
            bifrost_types::PartitionEnd::Exhausted,
        ),
    )]
}

/// A provider can exclude a folder from push while it has no live cursor.
/// Establishment restores eligibility even when membership discovery stalls.
#[tokio::test(start_paused = true)]
async fn deferred_inventory_restores_push_before_refreshing_memberships() {
    use bifrost_types::Account;

    let scope = folder("shared");
    let mut account = common::StubAccount::new(vec![scope.clone()]);
    account.establishment = |_| bifrost_types::CursorEstablishment::EstablishViaInventory;
    account.inventory_hook = Some(Arc::new(established));
    let account = Arc::new(account);
    let id = AccountId("deferred-push-restore".into());
    let (engine, _) = engine();
    engine
        .attach(
            id.clone(),
            Arc::new(common::StubFactory::queue(vec![Arc::clone(&account)])),
        )
        .await
        .expect("attach");
    account.push_withdraw_scope(&scope);
    let (probe, parked, _) = common::StallProbe::install();
    let release = Arc::new(tokio::sync::Notify::new());
    *account.memberships_stall.lock().expect("stall lock") =
        Some((Arc::clone(&release), Some(probe)));
    let _reader = engine.account_changes_stream(&id).expect("subscribe");
    tokio::time::timeout(Duration::from_secs(5), parked)
        .await
        .expect("membership refresh after cursor install")
        .expect("refresh parked");
    assert_eq!(
        *account.push_log.eligibility.lock().expect("eligibility"),
        [(scope.clone(), true), (scope, false)],
    );
    release.notify_one();
    engine.detach(&id).await.expect("detach");
}

async fn until(what: &str, mut done: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(60), async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}"));
}

/// Several folders establish at once, up to the provider's ceiling, and they
/// start in discovery order: no folder waits for an unrelated one to finish.
#[tokio::test(start_paused = true)]
async fn deferred_walks_run_concurrently_up_to_the_provider_ceiling() {
    let scopes = vec![folder("inbox"), folder("archive"), folder("sent")];
    let mut account = common::StubAccount::new(scopes.clone());
    account.establishment = |_| bifrost_types::CursorEstablishment::EstablishViaInventory;
    account.establishment_concurrency = std::num::NonZeroUsize::new(2);
    // Every walk stays open, holding its turn, until the test ends.
    account.inventory_stall = Some(Arc::new(tokio::sync::Notify::new()));
    let opened = Arc::clone(&account.inventory_opened);
    let id = AccountId("concurrent-establishment".into());
    let (engine, _store) = engine();
    engine
        .attach(
            id.clone(),
            Arc::new(common::StubFactory::queue(vec![Arc::new(account)])),
        )
        .await
        .expect("attach");
    let _receiver = engine.account_changes_stream(&id).expect("subscribe");
    until("two walks open at once", || {
        opened.lock().expect("opened").len() >= 2
    })
    .await;
    tokio::time::sleep(Duration::from_secs(600)).await;
    assert_eq!(
        *opened.lock().expect("opened"),
        [folder("inbox"), folder("archive")],
        "the ceiling holds the third back, and discovery order decides who starts"
    );
    engine.detach(&id).await.expect("detach");
}

/// With one walk at a time, a folder the user is viewing starts before the
/// discovery order, and the rest follow that order.
#[tokio::test(start_paused = true)]
async fn a_viewed_scope_establishes_first() {
    let scopes = vec![folder("inbox"), folder("archive"), folder("projects")];
    let mut account = common::StubAccount::new(scopes.clone());
    account.establishment = |_| bifrost_types::CursorEstablishment::EstablishViaInventory;
    account.establishment_concurrency = std::num::NonZeroUsize::new(1);
    account.inventory_hook = Some(Arc::new(established));
    let opened = Arc::clone(&account.inventory_opened);
    let id = AccountId("viewed-first".into());
    let (engine, _store) = engine();
    engine
        .attach(
            id.clone(),
            Arc::new(common::StubFactory::queue(vec![Arc::new(account)])),
        )
        .await
        .expect("attach");
    engine
        .set_viewed_scopes(
            &id,
            engine.topology(&id).expect("topology").revision,
            &[folder("projects")],
        )
        .expect("view");
    let mut receiver = engine.account_changes_stream(&id).expect("subscribe");
    let reader = tokio::spawn(async move { while receiver.recv().await.is_ok() {} });
    until("every folder walked", || {
        opened.lock().expect("opened").len() >= 3
    })
    .await;
    assert_eq!(
        *opened.lock().expect("opened"),
        [folder("projects"), folder("inbox"), folder("archive")],
    );
    engine.detach(&id).await.expect("detach");
    reader.abort();
}

/// A walk ended by a transient failure (the network dropped mid-listing) is
/// retried by the worker after its backoff, and the folder establishes. It
/// is not left cursorless for the rest of the attachment.
#[tokio::test(start_paused = true)]
async fn a_transiently_failed_walk_is_retried_until_it_establishes() {
    let scope = folder("inbox");
    let mut account = common::StubAccount::new(vec![scope.clone()]);
    account.establishment = |_| bifrost_types::CursorEstablishment::EstablishViaInventory;
    let attempts = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&attempts);
    account.inventory_hook = Some(Arc::new(move |scope| {
        if counted.fetch_add(1, Ordering::SeqCst) == 0 {
            vec![InventoryEvent::Terminated(
                AccountErrorBuilder::new(PrimaryCause::Transport(TransportCause::new(
                    TransportErrorKind::Network,
                    None,
                )))
                .push_cause(Cause::Attempt(AttemptCause::new(TransmissionState::Unsent)))
                .operation(AccountOperation::SyncInventory)
                .scope(bifrost_types::ErrorScope::Cursor(scope.clone()))
                .try_build()
                .expect("valid"),
            )]
        } else {
            established(scope)
        }
    }));
    let id = AccountId("retried-establishment".into());
    let (engine, store) = engine();
    engine
        .attach(
            id.clone(),
            Arc::new(common::StubFactory::queue(vec![Arc::new(account)])),
        )
        .await
        .expect("attach");
    let mut receiver = engine.account_changes_stream(&id).expect("subscribe");
    let acked = Arc::new(Mutex::new(false));
    let engine = Arc::new(engine);
    let reader = {
        let engine = Arc::clone(&engine);
        let id = id.clone();
        let acked = Arc::clone(&acked);
        tokio::spawn(async move {
            while let Ok(event) = receiver.recv().await {
                if event.checkpoint.is_some()
                    && let Some(token) = event.ack_token().cloned()
                {
                    let _ = engine.ack(&id, token).await.expect("ack");
                    *acked.lock().expect("acked") = true;
                }
            }
        })
    };
    until("the retried walk establishes the folder", || {
        *acked.lock().expect("acked")
    })
    .await;
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert_eq!(
        store
            .get_change_cursor(&id, &scope)
            .await
            .expect("stored cursor"),
        Some(cursor_for(&scope, b"established")),
    );
    engine.detach(&id).await.expect("detach");
    reader.abort();
}
