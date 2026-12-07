//! A reattach against pending provider deletions, and against a stalled
//! checkpoint store.

use super::*;
use crate::test_common as common;
use std::sync::atomic::{AtomicBool, Ordering};

type StoreFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

fn folder(name: &str) -> CursorScope {
    CursorScope::Folder(bifrost_types::FolderId(name.into()))
}

async fn turns() {
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
}

async fn attached(
    accounts: Vec<Arc<common::StubAccount>>,
) -> (SyncEngine, AccountId, Arc<AccountSlot>) {
    let engine = SyncEngine::builder(Arc::new(crate::InMemoryCheckpointStore::new()))
        .build()
        .expect("engine");
    let id = AccountId("deleted-during-reopen".into());
    engine
        .attach(id.clone(), Arc::new(common::StubFactory::queue(accounts)))
        .await
        .expect("attach");
    let slot = Arc::clone(engine.accounts.get(&id).expect("slot").value());
    (engine, id, slot)
}

/// A replacement that lists a folder whose provider deletion is still pending
/// does not establish it: nothing is installed or persisted for it at the
/// cutover. Once the deletion clears, the listener asks the installed
/// replacement again, and a folder it still lists (recreated since) is
/// established then.
///
/// Bites both ways: without the mark check discovery installs the folder at
/// the cutover; without the owed revalidation it is never established.
#[tokio::test(start_paused = true)]
async fn a_folder_deleted_during_a_reopen_is_established_only_after_its_deletion_clears() {
    let recreated = folder("recreated");
    let (engine, id, slot) = attached(vec![
        Arc::new(common::StubAccount::new(vec![])),
        Arc::new(common::StubAccount::new(vec![recreated.clone()])),
    ])
    .await;
    let mark = slot.pending_deletions.mark(recreated.clone());

    engine.reattach(&id).await.expect("cutover");
    turns().await;
    assert!(
        slot.cursors.snapshot(&recreated).is_none(),
        "a folder whose deletion is pending is not installed"
    );
    assert!(
        engine
            .checkpoints
            .get_change_cursor(&id, &recreated)
            .await
            .expect("read")
            .is_none(),
        "nor made durable"
    );

    drop(mark);
    for _ in 0..20 {
        if slot.cursors.snapshot(&recreated).is_some() {
            break;
        }
        turns().await;
    }
    assert!(
        slot.cursors.snapshot(&recreated).is_some(),
        "a folder the replacement still lists once its deletion cleared is established"
    );
    engine.detach(&id).await.expect("detach");
}

/// A deletion whose request is dropped unhandled after discovery skipped its
/// folder, but before the cutover, still leaves the folder owed its
/// revalidation: no mark is pending at the cutover and no deletion was raised
/// since discovery read the revision, so only the skip itself records it.
///
/// Ablation: owing only scopes pending at the cutover never establishes it.
#[tokio::test(start_paused = true)]
async fn a_deletion_dropped_before_the_cutover_still_owes_the_skipped_folder_its_revalidation() {
    let (recreated, trigger) = (folder("recreated"), folder("trigger"));
    let held: Arc<std::sync::Mutex<Option<crate::multiplexer::DeletionMark>>> =
        Arc::new(std::sync::Mutex::new(None));
    let mut next = common::StubAccount::new(vec![recreated.clone(), trigger.clone()]);
    // Consulted for `trigger`, after discovery skipped `recreated`: the
    // deletion's request is dropped there, as a cancelled send would.
    next.defer_establishment_hook = Some({
        let held = Arc::clone(&held);
        let trigger = trigger.clone();
        Arc::new(move |scope| {
            if scope == &trigger {
                drop(held.lock().expect("held").take());
            }
            false
        })
    });
    let (engine, id, slot) = attached(vec![
        Arc::new(common::StubAccount::new(vec![])),
        Arc::new(next),
    ])
    .await;
    *held.lock().expect("held") = Some(slot.pending_deletions.mark(recreated.clone()));

    engine.reattach(&id).await.expect("cutover");
    assert!(held.lock().expect("held").is_none(), "the hook ran");
    for _ in 0..20 {
        if slot.cursors.snapshot(&recreated).is_some() {
            break;
        }
        turns().await;
    }
    assert!(slot.cursors.snapshot(&recreated).is_some());
    engine.detach(&id).await.expect("detach");
}

/// One rediscovery serves a whole batch: a folder the installed account still
/// lists is established, one it no longer lists is not, and one owed to an
/// incarnation since replaced is dropped without asking. Held back while any
/// deletion of the scope is pending, the first of two included.
///
/// Bites: a revalidation that never asks the provider establishes nothing; one
/// that skips the listing check establishes the vanished folder too; one that
/// ignores the generation establishes the stale folder.
#[tokio::test(start_paused = true)]
async fn one_rediscovery_establishes_only_listed_folders_of_the_installed_incarnation() {
    let (gone, listed, stale) = (folder("gone"), folder("listed"), folder("stale"));
    let account = Arc::new(common::StubAccount::new(vec![
        listed.clone(),
        stale.clone(),
    ]));
    let (engine, id, slot) = attached(vec![Arc::clone(&account)]).await;
    // Attach established both listed folders; retire them, as a deletion
    // would, so the revalidation has something to decide.
    for scope in [&listed, &stale] {
        crate::multiplexer::retire_deleted_scope(&slot.cursors, &slot.control, scope);
    }
    let asked = account.discover_calls.load(Ordering::SeqCst);
    let generation = slot.current.load().generation();
    let first = slot.pending_deletions.mark(gone.clone());
    let second = slot.pending_deletions.mark(gone.clone());
    slot.pending_deletions
        .owe_revalidation(gone.clone(), generation);
    slot.pending_deletions
        .owe_revalidation(listed.clone(), generation);
    slot.pending_deletions
        .owe_revalidation(stale.clone(), crate::types::AccountGeneration::for_test(99));
    drop(first);
    turns().await;
    assert!(
        slot.pending_deletions.pending(&gone),
        "the second deletion still holds"
    );
    drop(second);
    for _ in 0..20 {
        if slot.cursors.snapshot(&listed).is_some() {
            break;
        }
        turns().await;
    }
    // `gone` became runnable only when its second mark dropped, so it may run
    // in a batch of its own after `listed`'s.
    for _ in 0..5 {
        turns().await;
    }
    assert!(slot.cursors.snapshot(&listed).is_some());
    assert!(slot.cursors.snapshot(&gone).is_none());
    assert!(slot.cursors.snapshot(&stale).is_none());
    assert!(
        account.discover_calls.load(Ordering::SeqCst) > asked,
        "the provider was asked again"
    );
    assert!(
        slot.pending_deletions.take_runnable().is_empty(),
        "every answered revalidation is spent"
    );
    engine.detach(&id).await.expect("detach");
}

/// A reattach whose discovery listed `late` while a deletion of it was in
/// flight, the deletion ending (its request dropped unhandled) before the
/// loop reached `late`: `marked_before` holds the mark from before the reopen,
/// otherwise the mark is taken and dropped after the listing. By the time the
/// loop reaches `late` no mark is pending, so it is established; the test
/// then retires it after the swap while the old close is gated, standing in for a
/// scope that ends the attempt cursorless, so the revalidation has to ask the
/// provider. Returns how many times the replacement was asked to list.
async fn second_look_after_a_dropped_deletion(marked_before: bool) -> usize {
    let (trigger, late) = (folder("trigger"), folder("late"));
    let slot_cell: Arc<std::sync::OnceLock<Arc<AccountSlot>>> =
        Arc::new(std::sync::OnceLock::new());
    let held: Arc<std::sync::Mutex<Option<crate::multiplexer::DeletionMark>>> =
        Arc::new(std::sync::Mutex::new(None));
    let mut next = common::StubAccount::new(vec![trigger.clone(), late.clone()]);
    next.defer_establishment_hook = Some({
        let slot_cell = Arc::clone(&slot_cell);
        let held = Arc::clone(&held);
        let (trigger, late) = (trigger.clone(), late.clone());
        Arc::new(move |scope| {
            if scope == &trigger {
                drop(held.lock().expect("held").take());
                if !marked_before && let Some(slot) = slot_cell.get() {
                    drop(slot.pending_deletions.mark(late.clone()));
                }
            }
            false
        })
    });
    let next = Arc::new(next);
    let close_gate = Arc::new(tokio::sync::Notify::new());
    let mut initial = common::StubAccount::new(vec![]);
    initial.close_gate = Some(Arc::clone(&close_gate));
    let (engine, id, slot) = attached(vec![Arc::new(initial), Arc::clone(&next)]).await;
    let _ = slot_cell.set(Arc::clone(&slot));
    if marked_before {
        *held.lock().expect("held") = Some(slot.pending_deletions.mark(late.clone()));
    }

    let mut controls = engine.account_control_stream(&id).expect("controls");
    let (reconnected, ()) = tokio::join!(engine.reattach(&id), async {
        loop {
            if matches!(
                controls.recv().await.expect("control event"),
                AccountControl::Replaced(_)
            ) {
                break;
            }
        }
        // Reconnect completion can race the listener. Retire while the
        // committed tail still holds the reopen lock for the old close.
        crate::multiplexer::retire_deleted_scope(&slot.cursors, &slot.control, &late);
        close_gate.notify_one();
    });
    reconnected.expect("cutover");
    for _ in 0..20 {
        if next.discover_calls.load(Ordering::SeqCst) > 1 {
            break;
        }
        turns().await;
    }
    let asked = next.discover_calls.load(Ordering::SeqCst);
    engine.detach(&id).await.expect("detach");
    asked
}

/// A deletion raised and dropped after the replacement listed its folder but
/// before the reattach reached it leaves no mark and no moved revision by the
/// time the loop gets there, yet the listing predates the deletion: the folder
/// is owed a second look, which asks the provider again.
///
/// Ablation: reading each scope's revision when the loop reaches it, rather
/// than before the listing, asks the provider only once.
#[tokio::test(start_paused = true)]
async fn a_deletion_raised_after_the_listing_owes_its_folder_a_second_look() {
    assert_eq!(second_look_after_a_dropped_deletion(false).await, 2);
}

/// A deletion already pending when the replacement listed its folder, and
/// dropped before the reattach reached it, leaves the same debt: the listing
/// may be stale.
///
/// Ablation: a snapshot of revisions alone, without the pending marks, asks
/// the provider only once.
#[tokio::test(start_paused = true)]
async fn a_deletion_pending_at_the_listing_owes_its_folder_a_second_look() {
    assert_eq!(second_look_after_a_dropped_deletion(true).await, 2);
}

/// A rediscovery that fails is retried on the capacity recheck, judged against
/// the epoch the failed attempt sampled: a folder retired meanwhile with no
/// deletion raised (a quarantine) stays retired, and one left alone is
/// established by the retry.
///
/// Ablation: sampling the epoch afresh at the retry establishes the
/// quarantined folder too.
#[tokio::test(start_paused = true)]
async fn a_failed_rediscovery_retries_without_undoing_a_quarantine_since() {
    let (kept, quarantined) = (folder("kept"), folder("quarantined"));
    let account = Arc::new(common::StubAccount::new(vec![
        kept.clone(),
        quarantined.clone(),
    ]));
    let (engine, id, slot) = attached(vec![Arc::clone(&account)]).await;
    for scope in [&kept, &quarantined] {
        crate::multiplexer::retire_deleted_scope(&slot.cursors, &slot.control, scope);
    }
    let asked = account.discover_calls.load(Ordering::SeqCst);
    account.discover_fail.store(true, Ordering::SeqCst);
    let generation = slot.current.load().generation();
    for scope in [&kept, &quarantined] {
        slot.pending_deletions
            .owe_revalidation(scope.clone(), generation);
    }
    for _ in 0..20 {
        if account.discover_calls.load(Ordering::SeqCst) > asked {
            break;
        }
        turns().await;
    }
    assert_eq!(account.discover_calls.load(Ordering::SeqCst), asked + 1);
    account.discover_fail.store(false, Ordering::SeqCst);
    crate::multiplexer::retire_deleted_scope(&slot.cursors, &slot.control, &quarantined);

    tokio::time::sleep(super::super::recovery::CAPACITY_RECHECK + Duration::from_secs(1)).await;
    for _ in 0..20 {
        if slot.cursors.snapshot(&kept).is_some() {
            break;
        }
        turns().await;
    }
    assert_eq!(account.discover_calls.load(Ordering::SeqCst), asked + 2);
    assert!(slot.cursors.snapshot(&kept).is_some());
    assert!(
        slot.cursors.snapshot(&quarantined).is_none(),
        "a retirement during the retry delay is not undone"
    );
    engine.detach(&id).await.expect("detach");
}

/// An in-memory store whose checkpoint writes park while `stall` is set, and
/// whose ledger writes park while `stall_ledger` is.
struct StallingStore {
    inner: Arc<crate::cursor::InMemoryCheckpointStore>,
    stall: Arc<AtomicBool>,
    stall_ledger: Arc<AtomicBool>,
    ledger_entered: Option<Arc<tokio::sync::Notify>>,
    release: Arc<tokio::sync::Notify>,
}

impl crate::cursor::CheckpointStore for StallingStore {
    crate::delegate_store_bookkeeping!(inner);

    fn clear_account_checkpoints<'a>(
        &'a self,
        account: &'a AccountId,
        fence: crate::cursor::AttachmentFence,
        ledger: crate::cursor::DebtLedger,
    ) -> StoreFuture<'a, Result<(), Error>> {
        self.inner.clear_account_checkpoints(account, fence, ledger)
    }

    fn apply_transition<'a>(
        &'a self,
        account: &'a AccountId,
        fence: crate::cursor::AttachmentFence,
        transition: crate::cursor::store::CheckpointTransition,
    ) -> StoreFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            if self.stall.load(Ordering::SeqCst) {
                self.release.notified().await;
            }
            self.inner
                .apply_transition(account, fence, transition)
                .await
        })
    }

    fn get_change_cursor<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> StoreFuture<'a, Result<Option<ChangeCursor>, Error>> {
        self.inner.get_change_cursor(account, scope)
    }

    fn read_backfill_lane<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> StoreFuture<'a, Result<crate::LaneRead<bifrost_types::BackfillCheckpoint>, Error>> {
        self.inner.read_backfill_lane(account, scope)
    }

    fn put_ledger<'a>(
        &'a self,
        account: &'a AccountId,
        fence: crate::cursor::AttachmentFence,
        ledger: crate::cursor::DebtLedger,
    ) -> StoreFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            if self.stall_ledger.load(Ordering::SeqCst) {
                if let Some(entered) = &self.ledger_entered {
                    entered.notify_one();
                }
                self.release.notified().await;
            }
            self.inner.put_ledger(account, fence, ledger).await
        })
    }

    fn get_ledger<'a>(
        &'a self,
        account: &'a AccountId,
    ) -> StoreFuture<'a, Result<crate::cursor::DebtLedger, Error>> {
        self.inner.get_ledger(account)
    }

    fn retire_lane<'a>(
        &'a self,
        account: &'a AccountId,
        fence: crate::cursor::AttachmentFence,
        scope: &'a CursorScope,
        lane: crate::PurgeLane,
        expect: crate::RetireExpect,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<bool, Error>> + Send + 'a>> {
        self.inner.retire_lane(account, fence, scope, lane, expect)
    }
}

/// A checkpoint store that stops answering while a reattach inserts its
/// provisional rows does not hold the reopen lock: the inserts give up at the
/// close budget, the abort's rollback is handed to the writer without waiting
/// on it, and the reattach fails with the old account still installed.
///
/// Ablation: awaiting the insert with no bound never returns.
#[tokio::test(start_paused = true)]
async fn a_stalled_store_bounds_a_reattach_insert_and_its_rollback() {
    let fresh = folder("fresh");
    let stall = Arc::new(AtomicBool::new(false));
    let release = Arc::new(tokio::sync::Notify::new());
    let engine = SyncEngine::builder(Arc::new(StallingStore {
        inner: Arc::new(crate::cursor::InMemoryCheckpointStore::new()),
        stall: Arc::clone(&stall),
        stall_ledger: Arc::new(AtomicBool::new(false)),
        ledger_entered: None,
        release: Arc::clone(&release),
    }))
    .build()
    .expect("engine");
    let id = AccountId("stalled-store".into());
    engine
        .attach(
            id.clone(),
            Arc::new(common::StubFactory::queue(vec![
                Arc::new(common::StubAccount::new(vec![])),
                Arc::new(common::StubAccount::new(vec![fresh.clone()])),
            ])),
        )
        .await
        .expect("attach");
    let slot = Arc::clone(engine.accounts.get(&id).expect("slot").value());
    let installed = slot.current.load().generation();
    stall.store(true, Ordering::SeqCst);

    let outcome = tokio::time::timeout(slot.close_wait * 10, engine.reattach(&id))
        .await
        .expect("a stalled store must not hold the reopen");
    assert!(
        matches!(outcome, Err(Error::CheckpointStore(_))),
        "the stalled insert fails the attempt: {outcome:?}"
    );
    assert_eq!(slot.current.load().generation(), installed);
    assert!(slot.cursors.snapshot(&fresh).is_none());
    assert!(
        slot.reopen_lock.try_lock().is_ok(),
        "the reopen lock is free once the reattach returned"
    );

    stall.store(false, Ordering::SeqCst);
    release.notify_waiters();
    engine.detach(&id).await.expect("detach");
}

/// A public reconnect queued behind a reopen-lock holder that does not let go
/// (a repair parked on a stalled checkpoint store holds it without bound)
/// answers `AccountBusy` at the reopen step budget, having opened nothing; once
/// the holder yields, the next call reconnects with the replacement the busy
/// call never consumed.
///
/// Ablation: with the lock wait unbounded, the reattach never returns.
#[tokio::test(start_paused = true)]
async fn a_reattach_behind_a_held_reopen_lock_answers_busy_and_opens_nothing() {
    let fresh = folder("fresh");
    let engine = SyncEngine::builder(Arc::new(crate::cursor::InMemoryCheckpointStore::new()))
        .build()
        .expect("engine");
    let id = AccountId("busy-reopen".into());
    engine
        .attach(
            id.clone(),
            Arc::new(common::StubFactory::queue(vec![
                Arc::new(common::StubAccount::new(vec![])),
                Arc::new(common::StubAccount::new(vec![fresh.clone()])),
            ])),
        )
        .await
        .expect("attach");
    let slot = Arc::clone(engine.accounts.get(&id).expect("slot").value());
    let installed = slot.current.load().generation();
    let held = Arc::clone(&slot.reopen_lock).lock_owned().await;

    let outcome = tokio::time::timeout(slot.reopen_step_wait * 3, engine.reattach(&id))
        .await
        .expect("a held reopen lock must not freeze the reattach");
    assert!(
        matches!(outcome, Err(Error::AccountBusy { .. })),
        "the lock wait answers busy: {outcome:?}"
    );
    assert_eq!(slot.current.load().generation(), installed);

    drop(held);
    engine
        .reattach(&id)
        .await
        .expect("the reattach proceeds once the holder yields");
    assert_ne!(slot.current.load().generation(), installed);
    assert!(
        slot.cursors.snapshot(&fresh).is_some(),
        "the replacement the busy call left unopened is the one installed"
    );
    engine.detach(&id).await.expect("detach");
}

/// A checkpoint store whose ledger writes stop answering before a reattach's
/// cutover does not freeze the account: the bounded pre-cutover exchange gives
/// up at the reopen step budget, the reattach fails with a store error, the
/// old account stays installed, and the reopen lock is free again.
///
/// Ablation: with the bounded handle awaiting its exchange unbounded, the
/// reattach never returns.
#[tokio::test(start_paused = true)]
async fn a_stalled_store_before_staging_fails_the_reattach_instead_of_freezing_it() {
    let fresh = folder("fresh");
    let stall_ledger = Arc::new(AtomicBool::new(false));
    let release = Arc::new(tokio::sync::Notify::new());
    let engine = SyncEngine::builder(Arc::new(StallingStore {
        inner: Arc::new(crate::cursor::InMemoryCheckpointStore::new()),
        stall: Arc::new(AtomicBool::new(false)),
        stall_ledger: Arc::clone(&stall_ledger),
        ledger_entered: None,
        release: Arc::clone(&release),
    }))
    .build()
    .expect("engine");
    let id = AccountId("stalled-before-staging".into());
    engine
        .attach(
            id.clone(),
            Arc::new(common::StubFactory::queue(vec![
                Arc::new(common::StubAccount::new(vec![])),
                Arc::new(common::StubAccount::new(vec![fresh.clone()])),
            ])),
        )
        .await
        .expect("attach");
    let slot = Arc::clone(engine.accounts.get(&id).expect("slot").value());
    let installed = slot.current.load().generation();
    stall_ledger.store(true, Ordering::SeqCst);

    let outcome = tokio::time::timeout(slot.reopen_step_wait * 3, engine.reattach(&id))
        .await
        .expect("a stalled store must not freeze the reattach");
    assert!(
        matches!(outcome, Err(Error::CheckpointStore(_))),
        "the stalled exchange fails the attempt: {outcome:?}"
    );
    assert_eq!(slot.current.load().generation(), installed);
    assert!(slot.cursors.snapshot(&fresh).is_none());
    assert!(
        slot.reopen_lock.try_lock().is_ok(),
        "the reopen lock is free once the reattach returned"
    );

    stall_ledger.store(false, Ordering::SeqCst);
    release.notify_waiters();
    engine.detach(&id).await.expect("detach");
}

/// A public reconnect answers while its first vanished-scope reset is
/// parked. Detach drains that admitted reset and seals out the second one.
#[tokio::test(start_paused = true)]
async fn committed_reconnect_answers_before_resets_and_detach_seals_the_tail() {
    use crate::CheckpointStore as _;

    let old_scopes = [folder("first-vanished"), folder("second-vanished")];
    let store = Arc::new(crate::InMemoryCheckpointStore::new());
    let stall = Arc::new(AtomicBool::new(false));
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let engine = Arc::new(
        SyncEngine::builder(Arc::new(StallingStore {
            inner: Arc::clone(&store),
            stall: Arc::new(AtomicBool::new(false)),
            stall_ledger: Arc::clone(&stall),
            ledger_entered: Some(Arc::clone(&entered)),
            release: Arc::clone(&release),
        }))
        .build()
        .expect("engine"),
    );
    let id = AccountId("committed-reconnect-tail".into());
    engine
        .attach(
            id.clone(),
            Arc::new(common::StubFactory::queue(vec![
                Arc::new(common::StubAccount::new(old_scopes.to_vec())),
                Arc::new(common::StubAccount::new(vec![])),
            ])),
        )
        .await
        .expect("attach");
    let slot = Arc::clone(engine.accounts.get(&id).expect("slot").value());
    let installed = slot.current.load().generation();
    stall.store(true, Ordering::SeqCst);

    tokio::time::timeout(Duration::from_secs(30), engine.reattach(&id))
        .await
        .expect("committed reconnect must answer despite the stalled store")
        .expect("reconnect");
    tokio::time::timeout(Duration::from_secs(1), entered.notified())
        .await
        .expect("the tail started a reset");
    assert_eq!(slot.current.load().generation(), installed.successor());
    assert!(
        slot.reopen_lock.try_lock().is_err(),
        "the reset owns the reopen lock"
    );

    let detach = tokio::spawn({
        let engine = Arc::clone(&engine);
        let id = id.clone();
        async move { engine.detach(&id).await }
    });
    slot.shutdown.cancelled().await;
    stall.store(false, Ordering::SeqCst);
    release.notify_one();
    detach.await.expect("detach task").expect("detach");

    let mut remaining = 0;
    for scope in &old_scopes {
        remaining += usize::from(
            store
                .get_change_cursor(&id, scope)
                .await
                .expect("read cursor")
                .is_some(),
        );
    }
    assert_eq!(
        remaining, 1,
        "only the reset admitted before detach may land"
    );
    assert!(
        slot.reopen_lock.try_lock().is_ok(),
        "channel loss or sealing ends the tail"
    );
}
