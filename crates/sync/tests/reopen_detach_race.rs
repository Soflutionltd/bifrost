//! `SyncEngine::reattach` is public and consumer-driven, and `detach`
//! deliberately does not wait for consumer-driven activity. Nothing else
//! excludes the two, so the replacement open has to observe the teardown
//! itself.

mod common;

use std::sync::Arc;
use std::sync::atomic::Ordering;

use bifrost_types::{
    Account, AccountError, AccountFactory, AccountFuture, AccountId, CursorScope, FolderId,
    OpenedAccount,
};

use common::StubAccount;

/// Serves the first account immediately and parks every later open for good,
/// so a detach or the reopen step budget lands inside the replacement open.
struct GatedFactory {
    first: Arc<StubAccount>,
    replacement: Arc<StubAccount>,
    opens: std::sync::atomic::AtomicUsize,
    started: Arc<tokio::sync::Notify>,
}

impl AccountFactory for GatedFactory {
    fn open(&self, _account: AccountId) -> AccountFuture<Result<OpenedAccount, AccountError>> {
        let nth = self.opens.fetch_add(1, Ordering::SeqCst);
        if nth == 0 {
            let account: Arc<dyn Account> = Arc::<StubAccount>::clone(&self.first);
            return Box::pin(async move { Ok(OpenedAccount::complete(account)) });
        }
        let account: Arc<dyn Account> = Arc::<StubAccount>::clone(&self.replacement);
        let started = Arc::clone(&self.started);
        Box::pin(async move {
            started.notify_one();
            std::future::pending::<()>().await;
            Ok(OpenedAccount::complete(account))
        })
    }
}

/// A replacement open in flight when the slot is torn down is ABANDONED, not
/// swapped into a slot nothing owns any more.
///
/// The window: `reopen` registers its activity just before `detach` flips the
/// boundary to `Stop`, so the open proceeds while detach removes the slot.
/// The open used to be awaited with no shutdown arm, so detach waited on the
/// reopen lock behind it and the reattach then had to close what it opened.
/// The open now races the slot's shutdown token and is dropped under the lock
/// (the `AccountFactory::open` contract makes that safe), so detach does not
/// wait for a factory that may never answer, no replacement ever exists, and
/// the old handle is closed exactly once.
#[tokio::test(start_paused = true)]
async fn a_detach_abandons_an_in_flight_replacement_open() {
    let scopes = vec![CursorScope::Folder(FolderId("inbox".into()))];
    let first = Arc::new(StubAccount::new(scopes.clone()));
    let replacement = Arc::new(StubAccount::new(scopes));
    let factory = Arc::new(GatedFactory {
        first: Arc::clone(&first),
        replacement: Arc::clone(&replacement),
        opens: std::sync::atomic::AtomicUsize::new(0),
        started: Arc::new(tokio::sync::Notify::new()),
    });

    let engine = Arc::new(
        bifrost_sync::SyncEngine::builder(Arc::new(bifrost_sync::InMemoryCheckpointStore::new()))
            .build()
            .expect("engine"),
    );
    let account_id = AccountId("reopen-detach-race".into());
    engine
        .attach(
            account_id.clone(),
            Arc::clone(&factory) as Arc<dyn AccountFactory>,
        )
        .await
        .expect("attach");

    let reopening = {
        let engine = Arc::clone(&engine);
        let account_id = account_id.clone();
        tokio::spawn(async move { engine.reattach(&account_id).await })
    };

    // The replacement open is in flight and holds the reopen guard.
    factory.started.notified().await;

    // The factory is never released: detach must finish regardless. Under
    // paused time this bound elapses only once every task is idle.
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        engine.detach(&account_id),
    )
    .await
    .expect("detach does not wait for the parked open")
    .expect("detach");
    let outcome = reopening.await.expect("reopen task");
    assert!(
        outcome.is_err(),
        "a reopen whose slot was detached under it must not report success"
    );
    assert_eq!(
        replacement.closed.load(Ordering::SeqCst),
        0,
        "the abandoned open never produced a replacement to close"
    );
    assert_eq!(
        first.closed.load(Ordering::SeqCst),
        1,
        "detach still closes the handle it knew about, exactly once"
    );
}

/// A server that hangs the replacement open costs one reopen step budget and
/// a retryable transport timeout, not a reopen that never returns.
#[tokio::test(start_paused = true)]
async fn a_hung_replacement_open_times_out_with_a_retryable_error() {
    let scopes = vec![CursorScope::Folder(FolderId("inbox".into()))];
    let first = Arc::new(StubAccount::new(scopes.clone()));
    let replacement = Arc::new(StubAccount::new(scopes));
    let factory = Arc::new(GatedFactory {
        first: Arc::clone(&first),
        replacement: Arc::clone(&replacement),
        opens: std::sync::atomic::AtomicUsize::new(0),
        started: Arc::new(tokio::sync::Notify::new()),
    });
    let engine =
        bifrost_sync::SyncEngine::builder(Arc::new(bifrost_sync::InMemoryCheckpointStore::new()))
            .build()
            .expect("engine");
    let account_id = AccountId("hung-open".into());
    engine
        .attach(
            account_id.clone(),
            Arc::clone(&factory) as Arc<dyn AccountFactory>,
        )
        .await
        .expect("attach");
    let budget = bifrost_sync::EngineConfig::default().reopen_step_timeout;
    let started = tokio::time::Instant::now();
    let outcome = engine.reattach(&account_id).await;
    assert_eq!(started.elapsed(), budget);
    match outcome {
        Err(bifrost_sync::Error::Account(error)) => {
            assert_eq!(
                *error.kind(),
                bifrost_types::AccountErrorKind::Transport(
                    bifrost_types::TransportErrorKind::Timeout
                )
            );
            assert!(matches!(
                error.recovery(),
                bifrost_types::RecoveryClass::Retry(_)
            ));
        }
        other => panic!("expected a timeout: {other:?}"),
    }
    assert_eq!(
        first.closed.load(Ordering::SeqCst),
        0,
        "the old account stays"
    );
    engine.detach(&account_id).await.expect("detach");
}

/// Serves the first account, then the replacement, both immediately.
struct SequenceFactory {
    first: Arc<StubAccount>,
    replacement: Arc<StubAccount>,
    opens: std::sync::atomic::AtomicUsize,
}

impl AccountFactory for SequenceFactory {
    fn open(&self, _account: AccountId) -> AccountFuture<Result<OpenedAccount, AccountError>> {
        let account: Arc<dyn Account> = if self.opens.fetch_add(1, Ordering::SeqCst) == 0 {
            Arc::<StubAccount>::clone(&self.first)
        } else {
            Arc::<StubAccount>::clone(&self.replacement)
        };
        Box::pin(async move { Ok(OpenedAccount::complete(account)) })
    }
}

/// The later half of the same window: the replacement is already open and
/// past the post-open shutdown check, parked inside the swap phase (its
/// membership read) when detach arrives.
///
/// Detach used to load `current` and close it without waiting, closing the
/// OLD account while the reattach went on to swap the replacement in and close
/// the old account a second time - leaving the replacement owned by nothing
/// and never closed. Detach waits for the reopen lock the reattach holds (the
/// parked open above pins that wait), and the membership read now ends on
/// detach's cancellation, so the reattach aborts at once instead of holding
/// detach for its whole lock budget: it releases the lock, closes its
/// replacement, and each account is closed exactly once. A partial membership
/// index is never installed.
///
/// Ablation: without the membership read's cancellation arm the reattach is
/// still parked when the gate is due, and detach has spent its lock budget.
#[tokio::test(start_paused = true)]
async fn a_detach_landing_inside_a_reattach_swap_closes_each_account_once() {
    let scopes = vec![CursorScope::Folder(FolderId("inbox".into()))];
    let first = Arc::new(StubAccount::new(scopes.clone()));
    let replacement = Arc::new(StubAccount::new(scopes));
    let gate = Arc::new(tokio::sync::Notify::new());
    let (probe, parked, _destroyed) = common::StallProbe::install();
    *replacement
        .memberships_stall
        .lock()
        .expect("memberships stall lock") = Some((Arc::clone(&gate), Some(probe)));
    let factory = Arc::new(SequenceFactory {
        first: Arc::clone(&first),
        replacement: Arc::clone(&replacement),
        opens: std::sync::atomic::AtomicUsize::new(0),
    });

    let engine = Arc::new(
        bifrost_sync::SyncEngine::builder(Arc::new(bifrost_sync::InMemoryCheckpointStore::new()))
            .build()
            .expect("engine"),
    );
    let account_id = AccountId("detach-inside-swap".into());
    engine
        .attach(
            account_id.clone(),
            Arc::clone(&factory) as Arc<dyn AccountFactory>,
        )
        .await
        .expect("attach");

    let reopening = {
        let engine = Arc::clone(&engine);
        let account_id = account_id.clone();
        tokio::spawn(async move { engine.reattach(&account_id).await })
    };
    // The replacement is open and parked in the swap phase, holding the
    // reopen lock.
    parked
        .await
        .expect("the replacement's membership read parks");

    let detaching = {
        let engine = Arc::clone(&engine);
        let account_id = account_id.clone();
        tokio::spawn(async move { engine.detach(&account_id).await })
    };
    // The reattach ends on detach's cancellation, with the read still parked.
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(1), reopening)
        .await
        .expect("the membership read yields to detach")
        .expect("reopen task");
    assert!(
        matches!(outcome, Err(bifrost_sync::Error::ShuttingDown)),
        "a reattach detach began under must not report a cutover: {outcome:?}"
    );
    detaching.await.expect("detach task").expect("detach");
    gate.notify_one();
    assert_eq!(
        first.closed.load(Ordering::SeqCst),
        1,
        "the old account is closed once"
    );
    assert_eq!(
        replacement.closed.load(Ordering::SeqCst),
        1,
        "the replacement is closed once"
    );
}

/// The same window when the membership read outlasts detach entirely: detach
/// gives up on the reopen lock, closes the account it finds and returns, and
/// only then does the reattach resume. The cutover seal detach set must refuse
/// the swap, so the reattach closes its replacement and reports failure.
///
/// Without the seal the reattach swapped the replacement into the removed slot
/// and closed the old account a second time: the old account was closed twice,
/// the replacement never, and the reattach reported success. (Confirmed by
/// ablation: removing the cutover's sealed check together with the two
/// earlier shutdown checks fails it; the sealed check alone keeps it green.)
#[tokio::test(start_paused = true)]
async fn a_reattach_outlasting_detach_refuses_its_cutover_and_closes_its_replacement() {
    let scopes = vec![CursorScope::Folder(FolderId("inbox".into()))];
    let first = Arc::new(StubAccount::new(scopes.clone()));
    let replacement = Arc::new(StubAccount::new(scopes));
    let gate = Arc::new(tokio::sync::Notify::new());
    let (probe, parked, _destroyed) = common::StallProbe::install();
    *replacement
        .memberships_stall
        .lock()
        .expect("memberships stall lock") = Some((Arc::clone(&gate), Some(probe)));
    let factory = Arc::new(SequenceFactory {
        first: Arc::clone(&first),
        replacement: Arc::clone(&replacement),
        opens: std::sync::atomic::AtomicUsize::new(0),
    });

    let engine = Arc::new(
        bifrost_sync::SyncEngine::builder(Arc::new(bifrost_sync::InMemoryCheckpointStore::new()))
            .build()
            .expect("engine"),
    );
    let account_id = AccountId("reattach-outlasts-detach".into());
    engine
        .attach(
            account_id.clone(),
            Arc::clone(&factory) as Arc<dyn AccountFactory>,
        )
        .await
        .expect("attach");

    let reopening = {
        let engine = Arc::clone(&engine);
        let account_id = account_id.clone();
        tokio::spawn(async move { engine.reattach(&account_id).await })
    };
    parked
        .await
        .expect("the replacement's membership read parks");

    // Detach runs to completion while the reattach is still parked: its
    // reopen-lock wait times out and it closes the account it loaded.
    engine.detach(&account_id).await.expect("detach");
    assert_eq!(
        first.closed.load(Ordering::SeqCst),
        1,
        "detach closed the installed account without the lock"
    );
    gate.notify_one();

    let outcome = reopening.await.expect("reopen task");
    assert!(
        outcome.is_err(),
        "a reattach refused at the cutover must not report success"
    );
    assert_eq!(
        first.closed.load(Ordering::SeqCst),
        1,
        "the old account is closed once, by detach"
    );
    assert_eq!(
        replacement.closed.load(Ordering::SeqCst),
        1,
        "the replacement is closed once, by the refused reattach"
    );
}
