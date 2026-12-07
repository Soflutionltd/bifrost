//! Ownership of scope repair obligations across quarantine, failed purges,
//! schema clears and reattach.

use super::*;
use crate::cursor::{CheckpointStore, InMemoryCheckpointStore};
use crate::test_common as common;
use std::sync::atomic::{AtomicBool, Ordering};

type StoreFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

fn folder(name: &str) -> CursorScope {
    CursorScope::Folder(bifrost_types::FolderId(name.into()))
}

async fn turns() {
    for _ in 0..30 {
        tokio::task::yield_now().await;
    }
}

async fn step(seconds: u64) {
    tokio::time::advance(Duration::from_secs(seconds)).await;
    turns().await;
}

/// An in-memory store whose change retirement fails while `fail` is set,
/// which is what makes a restart's durable reset fail.
struct RefusingPurgeStore {
    inner: Arc<InMemoryCheckpointStore>,
    fail: Arc<AtomicBool>,
    /// Every op an invalidation was attempted under, refused or not.
    ops: std::sync::Mutex<Vec<crate::RetirementOp>>,
    /// The account clear is refused while set, deleting nothing.
    fail_clear: AtomicBool,
}

impl CheckpointStore for RefusingPurgeStore {
    crate::delegate_store_bookkeeping!(@ownership inner);
    crate::delegate_store_generations!(@metadata inner);
    crate::delegate_store_generations!(@change_read inner);

    fn invalidate_scope<'a>(
        &'a self,
        account: &'a AccountId,
        fence: crate::AttachmentFence,
        op: crate::RetirementOp,
        scopes: &'a [CursorScope],
        lanes: &'a [crate::PurgeLane],
    ) -> StoreFuture<'a, Result<(), Error>> {
        self.ops.lock().unwrap().push(op);
        if lanes.contains(&crate::PurgeLane::Change) && self.fail.load(Ordering::SeqCst) {
            return Box::pin(async { Err(Error::CheckpointStore("invalidation refused".into())) });
        }
        self.inner
            .invalidate_scope(account, fence, op, scopes, lanes)
    }

    fn clear_account_checkpoints<'a>(
        &'a self,
        account: &'a AccountId,
        fence: crate::cursor::AttachmentFence,
        ledger: crate::cursor::DebtLedger,
    ) -> StoreFuture<'a, Result<(), Error>> {
        if self.fail_clear.load(Ordering::SeqCst) {
            return Box::pin(async { Err(Error::CheckpointStore("clear refused".into())) });
        }
        self.inner.clear_account_checkpoints(account, fence, ledger)
    }

    fn apply_transition<'a>(
        &'a self,
        account: &'a AccountId,
        fence: crate::cursor::AttachmentFence,
        transition: crate::cursor::store::CheckpointTransition,
    ) -> StoreFuture<'a, Result<(), Error>> {
        self.inner.apply_transition(account, fence, transition)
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
        self.inner.put_ledger(account, fence, ledger)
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
        match lane {
            crate::PurgeLane::Change => {
                if self.fail.load(Ordering::SeqCst) {
                    return Box::pin(async {
                        Err(Error::CheckpointStore("delete refused".into()))
                    });
                }
                self.inner.retire_lane(account, fence, scope, lane, expect)
            }
            crate::PurgeLane::Backfill => {
                self.inner.retire_lane(account, fence, scope, lane, expect)
            }
        }
    }
}

/// An account that establishes every scope by an inventory walk and resumes
/// a stored cursor as an inventory position.
fn inventory_account(scopes: Vec<CursorScope>) -> common::StubAccount {
    let mut account = common::StubAccount::new(scopes);
    account.establishment = |_| CursorEstablishment::EstablishViaInventory;
    account.inventory_hook = Some(common::establishing_inventory());
    account.resume_inventory = true;
    account
}

struct Harness {
    engine: SyncEngine,
    slot: Arc<AccountSlot>,
    id: AccountId,
}

impl Harness {
    async fn new(
        store: Option<Arc<DynCheckpointStore>>,
        accounts: Vec<Arc<common::StubAccount>>,
    ) -> Self {
        Self::with_factory(store, Arc::new(common::StubFactory::queue(accounts))).await
    }

    async fn with_factory(
        store: Option<Arc<DynCheckpointStore>>,
        factory: Arc<dyn AccountFactory>,
    ) -> Self {
        let store = store.unwrap_or_else(|| Arc::new(InMemoryCheckpointStore::new()));
        let engine = SyncEngine::builder(store).build().expect("engine");
        let id = AccountId("obligations".into());
        engine.attach(id.clone(), factory).await.expect("attach");
        let slot = Arc::clone(engine.accounts.get(&id).expect("slot").value());
        Self { engine, slot, id }
    }
}

fn revoked(scope: &CursorScope) -> AccountError {
    bifrost_types::AccountErrorBuilder::new(bifrost_types::PrimaryCause::State(
        bifrost_types::StateCause::ScopeRevoked {
            scope: scope.clone(),
        },
    ))
    .operation(bifrost_types::AccountOperation::SyncChanges)
    .try_build()
    .expect("valid revocation")
}

/// A quarantine moves the scope's lifecycle epoch, so an obligation recorded
/// before it (here the establish-if-absent a superseded deferred attach item
/// sends) cannot establish the scope again; a provider `Created` read at
/// dispatch still re-enables it.
#[tokio::test(start_paused = true)]
async fn a_quarantine_revokes_an_establishment_recorded_before_it() {
    let account = Arc::new(inventory_account(vec![]));
    let harness = Harness::new(None, vec![Arc::clone(&account)]).await;
    let _consumer = harness
        .engine
        .account_changes_stream(&harness.id)
        .expect("subscribe");
    let scope = folder("revoked");
    let recorded = harness.slot.cursors.lifecycle_epoch(&scope);
    {
        let writer = harness.slot.writer();
        let ctx = harness.slot.recovery(&writer);
        let _lock = harness.slot.reopen_lock.lock().await;
        scoped::disable_scope(&ctx, scope.clone(), revoked(&scope)).await;
    }
    crate::engine::supervisor::dispatch(
        &harness.slot,
        SupervisorRequest::EstablishIfAbsent {
            scope: scope.clone(),
            epoch: recorded,
            generation: None,
            repair: ScopeRepair::Restart,
            observed_reset: harness.slot.deferred_schema_reset.completed(),
        },
        harness.slot.deferred_schema_reset.completed(),
    )
    .await;
    turns().await;
    assert_eq!(account.inventory_calls.load(Ordering::SeqCst), 0);
    assert!(harness.slot.cursors.snapshot(&scope).is_none());

    crate::engine::supervisor::dispatch(
        &harness.slot,
        ReopenRequest::ScopeCreated {
            scope: scope.clone(),
        }
        .into(),
        harness.slot.deferred_schema_reset.completed(),
    )
    .await;
    turns().await;
    assert_eq!(account.inventory_calls.load(Ordering::SeqCst), 1);
    assert!(harness.slot.cursors.snapshot(&scope).is_some());
    harness.engine.detach(&harness.id).await.expect("detach");
}

/// A restart whose durable reset fails does not walk the condemned row. The
/// purge stays owed on the slot, and a later establishment that would resume
/// the row without a reset resets it first.
#[tokio::test(start_paused = true)]
async fn a_failed_restart_reset_walks_nothing_and_the_purge_stays_owed() {
    let inner = Arc::new(InMemoryCheckpointStore::new());
    let fail = Arc::new(AtomicBool::new(true));
    let store: Arc<DynCheckpointStore> = Arc::new(RefusingPurgeStore {
        inner: Arc::clone(&inner),
        fail: Arc::clone(&fail),
        ops: Default::default(),
        fail_clear: AtomicBool::new(false),
    });
    let scope = folder("condemned");
    let id = AccountId("obligations".into());
    let fence = inner
        .claim_attachment(&id)
        .await
        .expect("claim seed ownership");
    inner
        .put_change_cursor(&id, fence, common::cursor_for(&scope, b"condemned"))
        .await
        .expect("seed row");
    let account = Arc::new(inventory_account(vec![]));
    let harness = Harness::new(Some(store), vec![Arc::clone(&account)]).await;
    let _consumer = harness
        .engine
        .account_changes_stream(&harness.id)
        .expect("subscribe");
    let epoch = harness.slot.cursors.lifecycle_epoch(&scope);
    {
        let writer = harness.slot.writer();
        let ctx = harness.slot.recovery(&writer);
        let _lock = harness.slot.reopen_lock.lock().await;
        establish_if_absent(&ctx, scope.clone(), epoch).await;
        assert_eq!(account.inventory_calls.load(Ordering::SeqCst), 0);
        assert!(ctx.deferred_repairs.owes_purge(&scope, epoch));
        assert!(
            inner
                .get_ledger(&id)
                .await
                .unwrap()
                .owed_retirement(&scope, crate::PurgeLane::Change)
                .is_some()
        );

        // A resume reaching the scope first must still not read the row.
        fail.store(false, Ordering::SeqCst);
        step(2).await;
        establish_without_reset(&ctx, scope.clone(), epoch, ScopeRepair::Resume).await;
        assert!(!ctx.deferred_repairs.owes_purge(&scope, epoch));
    }
    assert_eq!(account.inventory_resume_calls.load(Ordering::SeqCst), 0);
    assert_eq!(account.inventory_calls.load(Ordering::SeqCst), 1);
    assert!(harness.slot.cursors.snapshot(&scope).is_some());
    // The committed purge retired the wake that existed to retry it.
    let fence = harness.slot.coverage.scope_fence(&scope);
    step(60).await;
    assert_eq!(account.inventory_calls.load(Ordering::SeqCst), 1);
    assert_eq!(harness.slot.coverage.scope_fence(&scope), fence);
    harness.engine.detach(&harness.id).await.expect("detach");
}

#[tokio::test(start_paused = true)]
async fn a_deferred_restart_reuses_the_retirement_that_blocked_its_read() {
    let inner = Arc::new(InMemoryCheckpointStore::new());
    let fail = Arc::new(AtomicBool::new(true));
    let store = Arc::new(RefusingPurgeStore {
        inner: Arc::clone(&inner),
        fail: Arc::clone(&fail),
        ops: Default::default(),
        fail_clear: AtomicBool::new(false),
    });
    let scope = folder("retry-original");
    let account = Arc::new(inventory_account(vec![]));
    let harness = Harness::new(Some(store), vec![Arc::clone(&account)]).await;
    let _consumer = harness.engine.account_changes_stream(&harness.id).unwrap();
    let epoch = harness.slot.cursors.lifecycle_epoch(&scope);
    let writer = harness.slot.writer();
    {
        let ctx = harness.slot.recovery(&writer);
        let _lock = harness.slot.reopen_lock.lock().await;
        establish_if_absent(&ctx, scope.clone(), epoch).await;
        assert!(
            inner
                .get_ledger(&harness.id)
                .await
                .unwrap()
                .owed_retirement(&scope, crate::PurgeLane::Change)
                .is_some()
        );
        fail.store(false, Ordering::SeqCst);
        step(2).await;
        let retired = writer
            .read_change_lane(scope.clone())
            .await
            .unwrap()
            .generation;
        establish_if_absent(&ctx, scope.clone(), epoch).await;
        assert_eq!(
            inner
                .read_change_lane(&harness.id, &scope)
                .await
                .unwrap()
                .generation,
            retired
        );
        assert!(harness.slot.cursors.snapshot(&scope).is_some());
    }
    drop(writer);
    harness.engine.detach(&harness.id).await.unwrap();
}

/// A folder whose owed change-lane purge the store refuses does not stop the
/// account attaching: its sibling syncs, the folder is neither resumed nor
/// established, and the parked restart that owns it establishes it fresh once
/// the store lets the purge land. Bites: answering the refused settle as an
/// ordinary read failure fails `Harness::new`'s attach.
#[tokio::test(start_paused = true)]
async fn a_refused_purge_blocks_only_its_own_folder_at_attach_and_is_retried() {
    let inner = Arc::new(InMemoryCheckpointStore::new());
    let fail = Arc::new(AtomicBool::new(true));
    let store: Arc<DynCheckpointStore> = Arc::new(RefusingPurgeStore {
        inner: Arc::clone(&inner),
        fail: Arc::clone(&fail),
        ops: Default::default(),
        fail_clear: AtomicBool::new(false),
    });
    let blocked = folder("blocked");
    let sibling = folder("sibling");
    let id = AccountId("obligations".into());
    let fence = inner
        .claim_attachment(&id)
        .await
        .expect("claim seed ownership");
    inner
        .put_change_cursor(&id, fence, common::cursor_for(&blocked, b"condemned"))
        .await
        .expect("seed row");
    let mut ledger = inner.get_ledger(&id).await.expect("ledger");
    ledger.owe_purge(&blocked, crate::cursor::PurgeLane::Change);
    inner
        .put_ledger(&id, fence, ledger)
        .await
        .expect("seed mark");

    let account = Arc::new(inventory_account(vec![blocked.clone(), sibling.clone()]));
    let harness = Harness::new(Some(store), vec![Arc::clone(&account)]).await;
    let _consumer = harness
        .engine
        .account_changes_stream(&harness.id)
        .expect("subscribe");
    step(1).await;
    assert!(harness.slot.cursors.snapshot(&sibling).is_some());
    assert!(harness.slot.cursors.snapshot(&blocked).is_none());
    assert_eq!(account.inventory_resume_calls.load(Ordering::SeqCst), 0);
    assert_eq!(account.inventory_calls.load(Ordering::SeqCst), 1);

    // Still refused: the wake re-parks and walks nothing.
    step(31).await;
    assert!(harness.slot.cursors.snapshot(&blocked).is_none());
    assert_eq!(account.inventory_calls.load(Ordering::SeqCst), 1);

    fail.store(false, Ordering::SeqCst);
    step(31).await;
    assert!(harness.slot.cursors.snapshot(&blocked).is_some());
    assert_eq!(account.inventory_resume_calls.load(Ordering::SeqCst), 0);
    assert_eq!(account.inventory_calls.load(Ordering::SeqCst), 2);
    let durable = inner.get_ledger(&id).await.expect("ledger");
    assert!(!durable.purge_owed(&blocked, crate::cursor::PurgeLane::Change));
    harness.engine.detach(&harness.id).await.expect("detach");
}

/// A retirement restored from the ledger and refused at attach is carried into
/// the parked repair under its own op: the retry joins it and mints no second
/// retirement, so the store never sees an invalidation under another op.
#[tokio::test(start_paused = true)]
async fn a_restored_retirement_refused_at_attach_is_retried_under_its_own_op() {
    let inner = Arc::new(InMemoryCheckpointStore::new());
    let fail = Arc::new(AtomicBool::new(true));
    let store = Arc::new(RefusingPurgeStore {
        inner: Arc::clone(&inner),
        fail: Arc::clone(&fail),
        ops: Default::default(),
        fail_clear: AtomicBool::new(false),
    });
    let blocked = folder("restored");
    let id = AccountId("obligations".into());
    let fence = inner.claim_attachment(&id).await.expect("claim seed");
    inner
        .put_change_cursor(&id, fence, common::cursor_for(&blocked, b"condemned"))
        .await
        .expect("seed row");
    let op = crate::RetirementOp::new(fence, 1);
    let mut ledger = inner.get_ledger(&id).await.expect("ledger");
    ledger.owe_retirement(blocked.clone(), crate::PurgeLane::Change, op);
    inner
        .put_ledger(&id, fence, ledger)
        .await
        .expect("seed owed retirement");

    let account = Arc::new(inventory_account(vec![blocked.clone()]));
    let dyn_store: Arc<DynCheckpointStore> = Arc::clone(&store) as Arc<DynCheckpointStore>;
    let harness = Harness::new(Some(dyn_store), vec![Arc::clone(&account)]).await;
    let _consumer = harness.engine.account_changes_stream(&harness.id).unwrap();
    step(1).await;
    assert!(harness.slot.cursors.snapshot(&blocked).is_none());
    fail.store(false, Ordering::SeqCst);
    step(61).await;
    assert!(harness.slot.cursors.snapshot(&blocked).is_some());
    let ops = store.ops.lock().unwrap().clone();
    assert!(!ops.is_empty(), "the restored op was submitted");
    assert!(
        ops.iter().all(|submitted| *submitted == op),
        "a second retirement was minted: {ops:?}"
    );
    harness.engine.detach(&harness.id).await.unwrap();
}

/// A schema clear takes the parked cursorless obligations of its incarnation:
/// a `Restart` parked before the clear does not wake after it and reset the
/// scope the clear re-established.
#[tokio::test(start_paused = true)]
async fn a_schema_clear_absorbs_a_parked_restart() {
    let waiting = folder("waiting");
    let available = Arc::new(AtomicBool::new(false));
    let mut account = inventory_account(vec![]);
    account.defer_establishment_hook = Some({
        let available = Arc::clone(&available);
        let waiting = waiting.clone();
        Arc::new(move |scope| scope == &waiting && !available.load(Ordering::SeqCst))
    });
    let account = Arc::new(account);
    let harness = Harness::new(None, vec![Arc::clone(&account)]).await;
    let _consumer = harness
        .engine
        .account_changes_stream(&harness.id)
        .expect("subscribe");
    let epoch = harness.slot.cursors.lifecycle_epoch(&waiting);
    let generation = harness.slot.current.load().generation();
    {
        let writer = harness.slot.writer();
        let ctx = harness.slot.recovery(&writer);
        let _lock = harness.slot.reopen_lock.lock().await;
        ctx.deferred_repairs.park_capacity(
            waiting.clone(),
            epoch,
            Some(generation),
            ScopeRepair::Restart,
            ctx.slot,
        );
        let followup = handle_schema_incompatible(&ctx, HashMap::new()).await;
        ctx.park_followup(followup);
    }
    assert!(harness.slot.cursors.snapshot(&waiting).is_none());
    let fence = harness.slot.coverage.scope_fence(&waiting);
    available.store(true, Ordering::SeqCst);
    for _ in 0..4 {
        step(30).await;
    }
    assert!(
        harness.slot.cursors.snapshot(&waiting).is_some(),
        "walks: {}",
        account.inventory_calls.load(Ordering::SeqCst)
    );
    // Establishment only: no second reset raised the scope fence.
    assert_eq!(harness.slot.coverage.scope_fence(&waiting), fence);
    harness.engine.detach(&harness.id).await.expect("detach");
}

/// A parked scope wake that reaches the listener while an account clear is
/// still pending yields to it: the scope is not established from its old row
/// ahead of the clear, its obligation stays parked behind a fresh wake, and
/// the clear takes it and establishes the folder once.
///
/// Ablation: claiming and establishing in the `ParkedRepair` arm as before
/// registers the scope at the direct dispatch.
#[tokio::test(start_paused = true)]
async fn a_parked_scope_wake_yields_to_a_pending_schema_clear() {
    let waiting = folder("waiting");
    let account = Arc::new(inventory_account(vec![]));
    let harness = Harness::new(None, vec![Arc::clone(&account)]).await;
    let _consumer = harness
        .engine
        .account_changes_stream(&harness.id)
        .expect("subscribe");
    step(1).await;
    assert!(harness.slot.cursors.snapshot(&waiting).is_none());
    let epoch = harness.slot.cursors.lifecycle_epoch(&waiting);
    let generation = harness.slot.current.load().generation();
    let slot = &harness.slot;
    slot.deferred_repairs.park_until_run(
        waiting.clone(),
        epoch,
        Some(generation),
        ScopeRepair::Resume,
        slot,
    );
    slot.deferred_schema_reset.park(
        HashMap::new(),
        generation,
        false,
        slot.control.clone(),
        slot.shutdown.clone(),
        slot.reopen_tx.clone(),
    );
    let revision = slot
        .deferred_repairs
        .parked_revision(&waiting)
        .expect("parked");
    // The scope's wake dispatched ahead of the clear's.
    crate::engine::supervisor::dispatch(
        slot,
        SupervisorRequest::ParkedRepair {
            scope: waiting.clone(),
            revision,
        },
        slot.deferred_schema_reset.completed(),
    )
    .await;
    assert!(
        slot.cursors.snapshot(&waiting).is_none(),
        "the scope must not be established ahead of the pending clear"
    );
    assert_eq!(
        slot.deferred_repairs.parked_repair(&waiting),
        Some(ScopeRepair::Resume)
    );
    assert_ne!(
        slot.deferred_repairs.parked_revision(&waiting),
        Some(revision)
    );
    for _ in 0..4 {
        step(30).await;
    }
    assert!(
        slot.cursors.snapshot(&waiting).is_some(),
        "the clear owes the scope"
    );
    assert_eq!(slot.deferred_repairs.parked_repair(&waiting), None);
    harness.engine.detach(&harness.id).await.expect("detach");
}

/// One-shot establishments that reach the listener while an account clear is
/// pending yield to it as well: a provider `ScopeCreated` (through
/// `establish_if_absent`) and a recorded `Resume` obligation (through
/// `establish_without_reset`) each park in the scope table with the repair
/// they carried, and the clear takes and establishes both once it commits.
///
/// Ablation: removing the `clear_pending` checks in the scoped recovery
/// module registers both scopes at the direct dispatch.
#[tokio::test(start_paused = true)]
async fn one_shot_establishments_yield_to_a_pending_schema_clear() {
    let created = folder("created");
    let recorded = folder("recorded");
    let account = Arc::new(inventory_account(vec![]));
    let harness = Harness::new(None, vec![Arc::clone(&account)]).await;
    let _consumer = harness
        .engine
        .account_changes_stream(&harness.id)
        .expect("subscribe");
    step(1).await;
    let slot = &harness.slot;
    let generation = slot.current.load().generation();
    slot.deferred_schema_reset.park(
        HashMap::new(),
        generation,
        false,
        slot.control.clone(),
        slot.shutdown.clone(),
        slot.reopen_tx.clone(),
    );
    // Both dispatched ahead of the clear's wake.
    crate::engine::supervisor::dispatch(
        slot,
        SupervisorRequest::from(crate::ReopenRequest::ScopeCreated {
            scope: created.clone(),
        }),
        slot.deferred_schema_reset.completed(),
    )
    .await;
    crate::engine::supervisor::dispatch(
        slot,
        SupervisorRequest::EstablishIfAbsent {
            scope: recorded.clone(),
            epoch: slot.cursors.lifecycle_epoch(&recorded),
            generation: Some(generation),
            repair: ScopeRepair::Resume,
            observed_reset: harness.slot.deferred_schema_reset.completed(),
        },
        slot.deferred_schema_reset.completed(),
    )
    .await;
    for scope in [&created, &recorded] {
        assert!(
            slot.cursors.snapshot(scope).is_none(),
            "{scope:?} must not be established ahead of the pending clear"
        );
    }
    assert_eq!(
        slot.deferred_repairs.parked_repair(&created),
        Some(ScopeRepair::Restart)
    );
    assert_eq!(
        slot.deferred_repairs.parked_repair(&recorded),
        Some(ScopeRepair::Resume)
    );
    for _ in 0..4 {
        step(30).await;
    }
    for scope in [&created, &recorded] {
        assert!(
            slot.cursors.snapshot(scope).is_some(),
            "the clear owes {scope:?}"
        );
        assert_eq!(slot.deferred_repairs.parked_repair(scope), None);
    }
    harness.engine.detach(&harness.id).await.expect("detach");
}

/// An account clear takes the scope table's obligations only once it commits:
/// one that exhausts its budget leaves each parked entry with its own binding
/// and wake, so a reattach that discards the parked reset's owed map (an
/// observation of one incarnation) cannot lose a scope whose obligation is
/// bound to no connection. The clear that later commits still takes it.
///
/// Ablation: taking the entries before the clear, as before, leaves nothing
/// parked after the exhaustion.
#[tokio::test(start_paused = true)]
async fn an_exhausted_schema_clear_leaves_parked_obligations_in_the_scope_table() {
    let waiting = folder("waiting");
    let inner = Arc::new(InMemoryCheckpointStore::new());
    let store = Arc::new(RefusingPurgeStore {
        inner: Arc::clone(&inner),
        fail: Arc::new(AtomicBool::new(false)),
        ops: Default::default(),
        fail_clear: AtomicBool::new(true),
    });
    let account = Arc::new(inventory_account(vec![]));
    let dyn_store: Arc<DynCheckpointStore> = Arc::clone(&store) as Arc<DynCheckpointStore>;
    let harness = Harness::new(Some(dyn_store), vec![Arc::clone(&account)]).await;
    let _consumer = harness
        .engine
        .account_changes_stream(&harness.id)
        .expect("subscribe");
    step(1).await;
    let epoch = harness.slot.cursors.lifecycle_epoch(&waiting);
    {
        let writer = harness.slot.writer();
        let ctx = harness.slot.recovery(&writer);
        let _lock = harness.slot.reopen_lock.lock().await;
        // Unbound, as a pause-declined or yielded `ScopeCreated` parks.
        ctx.deferred_repairs.park(waiting.clone(), epoch, ctx.slot);
        let followup = handle_schema_incompatible(&ctx, HashMap::new()).await;
        let RecoveryFollowUp::ParkSchemaReset {
            scopes, started, ..
        } = &followup
        else {
            panic!("the clear should exhaust");
        };
        assert!(*started);
        assert!(
            !scopes.contains_key(&waiting),
            "the owed map must not carry the table's obligation"
        );
        ctx.park_followup(followup);
    }
    assert_eq!(
        harness.slot.deferred_repairs.parked_repair(&waiting),
        Some(ScopeRepair::Restart),
        "an exhausted clear must leave the obligation parked"
    );
    assert!(harness.slot.cursors.snapshot(&waiting).is_none());
    store.fail_clear.store(false, Ordering::SeqCst);
    harness.engine.resume_account(&harness.id).expect("resume");
    for _ in 0..4 {
        step(30).await;
    }
    assert!(harness.slot.cursors.snapshot(&waiting).is_some());
    assert_eq!(harness.slot.deferred_repairs.parked_repair(&waiting), None);
    harness.engine.detach(&harness.id).await.expect("detach");
}

/// A cursorless scope's establishment whose provider hold outlasts the
/// recovery wait allowance is parked until the hold ends, then established,
/// rather than left with no wakeup.
///
/// Ablation: returning after the warning, as before, leaves nothing parked.
#[tokio::test(start_paused = true)]
async fn a_wait_allowance_spent_on_a_hold_parks_the_scope_until_it_ends() {
    let held = folder("held");
    let mut account = inventory_account(vec![]);
    let key = bifrost_types::ThrottleKey::Budget(bifrost_types::ThrottleBudget::new("held"));
    account.scope_keys = Some({
        let key = key.clone();
        Arc::new(move |_| vec![key.clone()])
    });
    let account = Arc::new(account);
    let harness = Harness::new(None, vec![Arc::clone(&account)]).await;
    let _consumer = harness
        .engine
        .account_changes_stream(&harness.id)
        .expect("subscribe");
    step(1).await;
    assert!(harness.slot.cursors.snapshot(&held).is_none());
    let walks = account.inventory_calls.load(Ordering::SeqCst);
    let epoch = harness.slot.cursors.lifecycle_epoch(&held);
    let fence = harness.slot.coverage.scope_fence(&held);
    harness
        .slot
        .throttles
        .record(key, tokio::time::Instant::now() + Duration::from_secs(600));
    {
        let writer = harness.slot.writer();
        let ctx = harness.slot.recovery(&writer);
        scoped::re_establish_scope_with_backoff(
            &ctx,
            held.clone(),
            &ctx.control,
            fence,
            scoped::Continuation::restart(epoch, true),
        )
        .await;
    }
    assert_eq!(account.inventory_calls.load(Ordering::SeqCst), walks);
    assert!(harness.slot.cursors.snapshot(&held).is_none());
    assert_eq!(
        harness.slot.deferred_repairs.parked_repair(&held),
        Some(ScopeRepair::Resume)
    );
    // Not before the observed hold ends.
    step(200).await;
    assert!(harness.slot.cursors.snapshot(&held).is_none());
    for _ in 0..4 {
        step(60).await;
    }
    assert!(
        harness.slot.cursors.snapshot(&held).is_some(),
        "the folder fills in once the hold lifts"
    );
    harness.engine.detach(&harness.id).await.expect("detach");
}

/// A hold park meeting an unserved `Restart` already parked at its epoch keeps
/// the restart (its condemnation stands) but moves its wake behind the hold:
/// the restart purges before it paces, so an early wake would empty the
/// folder and then stall on the hold.
///
/// Ablation: keeping the pending restart's 30-second capacity wake as it was
/// establishes the scope before the hold ends.
#[tokio::test(start_paused = true)]
async fn a_hold_park_moves_a_pending_restart_behind_the_hold() {
    let held = folder("held");
    let account = Arc::new(inventory_account(vec![]));
    let harness = Harness::new(None, vec![Arc::clone(&account)]).await;
    let _consumer = harness
        .engine
        .account_changes_stream(&harness.id)
        .expect("subscribe");
    step(1).await;
    let slot = &harness.slot;
    let epoch = slot.cursors.lifecycle_epoch(&held);
    let generation = slot.current.load().generation();
    slot.deferred_repairs.park_capacity(
        held.clone(),
        epoch,
        Some(generation),
        ScopeRepair::Restart,
        slot,
    );
    slot.deferred_repairs.park_hold(
        held.clone(),
        epoch,
        Some(generation),
        ScopeRepair::Resume,
        tokio::time::Instant::now() + Duration::from_secs(300),
        slot,
    );
    assert_eq!(
        slot.deferred_repairs.parked_repair(&held),
        Some(ScopeRepair::Restart)
    );
    for _ in 0..4 {
        step(60).await;
    }
    assert!(
        slot.cursors.snapshot(&held).is_none(),
        "no wake before the hold ends"
    );
    for _ in 0..3 {
        step(60).await;
    }
    assert!(slot.cursors.snapshot(&held).is_some());
    harness.engine.detach(&harness.id).await.expect("detach");
}

/// A deferred walk drops its scope's owner before its recovery takes the
/// reopen lock. A sibling's schema clear landing in that gap raises the fence
/// without owing the cursorless scope (neither registered nor parked), and the
/// walk's own dispatch is then declined for the moved fence. The walk hands the
/// scope on instead of leaving the folder with no wakeup.
#[tokio::test(start_paused = true)]
async fn a_walk_recovery_declined_by_a_clear_in_its_gap_still_establishes_its_scope() {
    let orphan = folder("orphan");
    let account = Arc::new(inventory_account(vec![]));
    let harness = Harness::new(None, vec![Arc::clone(&account)]).await;
    let _consumer = harness
        .engine
        .account_changes_stream(&harness.id)
        .expect("subscribe");
    step(1).await;
    assert!(harness.slot.cursors.snapshot(&orphan).is_none());
    let epoch = harness.slot.cursors.lifecycle_epoch(&orphan);
    let generation = harness.slot.current.load().generation();
    let stamp = crate::Stamp::for_scope(generation, &harness.slot.cursors, &orphan, epoch);
    let walk_fence = harness.slot.coverage.scope_fence(&orphan);
    let observed = harness.slot.deferred_schema_reset.completed();
    // The sibling's clear, run in the gap.
    {
        let writer = harness.slot.writer();
        let ctx = harness.slot.recovery(&writer);
        let _lock = harness.slot.reopen_lock.lock().await;
        let followup = handle_schema_incompatible(&ctx, HashMap::new()).await;
        ctx.park_followup(followup);
    }
    assert_ne!(harness.slot.coverage.scope_fence(&orphan), walk_fence);
    assert!(harness.slot.cursors.snapshot(&orphan).is_none());
    let error = bifrost_types::AccountErrorBuilder::new(bifrost_types::PrimaryCause::State(
        bifrost_types::StateCause::SchemaIncompatible,
    ))
    .try_build()
    .expect("valid failure");
    harness
        .slot
        .recover_walk(
            error,
            generation,
            (orphan.clone(), epoch, stamp),
            walk_fence,
            observed,
        )
        .await;
    for _ in 0..4 {
        step(30).await;
    }
    assert!(
        harness.slot.cursors.snapshot(&orphan).is_some(),
        "the superseded walk's scope must be established"
    );
    harness.engine.detach(&harness.id).await.expect("detach");
}

/// A walk that terminates with a scoped directive naming another scope gets no
/// action on that scope (its epoch says nothing about it), but its own scope
/// is handed on and established. Resumed, not restarted: nothing condemned the
/// walked scope's row, so its fence is not raised.
///
/// Ablation: dispatching the directive as before declines it on the target
/// check and leaves the scope cursorless; handing it on as a `Restart` raises
/// the fence.
#[tokio::test(start_paused = true)]
async fn a_walk_failing_with_a_directive_for_another_scope_resumes_its_own() {
    let orphan = folder("orphan");
    let other = folder("other");
    let account = Arc::new(inventory_account(vec![]));
    let harness = Harness::new(None, vec![Arc::clone(&account)]).await;
    let _consumer = harness
        .engine
        .account_changes_stream(&harness.id)
        .expect("subscribe");
    step(1).await;
    assert!(harness.slot.cursors.snapshot(&orphan).is_none());
    let epoch = harness.slot.cursors.lifecycle_epoch(&orphan);
    let generation = harness.slot.current.load().generation();
    let stamp = crate::Stamp::for_scope(generation, &harness.slot.cursors, &orphan, epoch);
    let walk_fence = harness.slot.coverage.scope_fence(&orphan);
    let observed = harness.slot.deferred_schema_reset.completed();
    let other_epoch = harness.slot.cursors.lifecycle_epoch(&other);
    harness
        .slot
        .recover_walk(
            crate::engine_errors::restart_scope_error(
                other.clone(),
                bifrost_types::AccountOperation::EstablishCursor,
            ),
            generation,
            (orphan.clone(), epoch, stamp),
            walk_fence,
            observed,
        )
        .await;
    for _ in 0..4 {
        step(30).await;
    }
    assert!(
        harness.slot.cursors.snapshot(&orphan).is_some(),
        "the walked scope must be established"
    );
    assert_eq!(harness.slot.coverage.scope_fence(&orphan), walk_fence);
    assert!(harness.slot.cursors.snapshot(&other).is_none());
    assert_eq!(harness.slot.cursors.lifecycle_epoch(&other), other_epoch);
    harness.engine.detach(&harness.id).await.expect("detach");
}

/// Serves `initial` once; every later open fails with a retryable error.
struct OpensOnce {
    initial: Arc<common::StubAccount>,
    opens: std::sync::atomic::AtomicUsize,
}

impl AccountFactory for OpensOnce {
    fn open(
        &self,
        _: AccountId,
    ) -> AccountFuture<Result<bifrost_types::OpenedAccount, AccountError>> {
        let first = self.opens.fetch_add(1, Ordering::SeqCst) == 0;
        let result = if first {
            Ok(bifrost_types::OpenedAccount::complete(
                Arc::clone(&self.initial) as Arc<dyn bifrost_types::Account>,
            ))
        } else {
            Err(
                bifrost_types::AccountErrorBuilder::new(bifrost_types::PrimaryCause::Server(
                    bifrost_types::ServerCause::Unavailable { retry_hint: None },
                ))
                .try_build()
                .expect("valid failure"),
            )
        };
        Box::pin(async move { result })
    }
}

/// A walk that terminates with `RestartAccount` whose every replacement open
/// fails pauses the account; the walked scope is kept for resume as a
/// `Resume` and established once the consumer resumes.
///
/// Ablation: without `retain_walked_scope` in the give-up nothing is parked
/// and the scope stays cursorless after resume.
#[tokio::test(start_paused = true)]
async fn a_walk_restart_that_exhausts_its_budget_keeps_the_scope_for_resume() {
    let orphan = folder("orphan");
    let factory = Arc::new(OpensOnce {
        initial: Arc::new(inventory_account(vec![])),
        opens: std::sync::atomic::AtomicUsize::new(0),
    });
    let harness =
        Harness::with_factory(None, Arc::clone(&factory) as Arc<dyn AccountFactory>).await;
    let _consumer = harness
        .engine
        .account_changes_stream(&harness.id)
        .expect("subscribe");
    step(1).await;
    let epoch = harness.slot.cursors.lifecycle_epoch(&orphan);
    let generation = harness.slot.current.load().generation();
    let stamp = crate::Stamp::for_scope(generation, &harness.slot.cursors, &orphan, epoch);
    let walk_fence = harness.slot.coverage.scope_fence(&orphan);
    let observed = harness.slot.deferred_schema_reset.completed();
    let restart = bifrost_types::AccountErrorBuilder::new(bifrost_types::PrimaryCause::State(
        bifrost_types::StateCause::CapabilityChanged { delta: None },
    ))
    .try_build()
    .expect("restart error");
    harness
        .slot
        .recover_walk(
            restart,
            generation,
            (orphan.clone(), epoch, stamp),
            walk_fence,
            observed,
        )
        .await;
    assert!(factory.opens.load(Ordering::SeqCst) > 1, "the restart ran");
    assert_eq!(harness.slot.current.load().generation(), generation);
    assert_eq!(
        harness.slot.deferred_repairs.parked_repair(&orphan),
        Some(ScopeRepair::Resume)
    );
    for _ in 0..4 {
        step(30).await;
    }
    assert!(
        harness.slot.cursors.snapshot(&orphan).is_none(),
        "a paused account establishes nothing"
    );
    harness.engine.resume_account(&harness.id).expect("resume");
    for _ in 0..4 {
        step(30).await;
    }
    assert!(
        harness.slot.cursors.snapshot(&orphan).is_some(),
        "the walked scope must be established after resume"
    );
    assert_eq!(harness.slot.coverage.scope_fence(&orphan), walk_fence);
    harness.engine.detach(&harness.id).await.expect("detach");
}

/// A `Restart` parked before any reset ran condemns the row as surely as one
/// whose reset failed. Its wake is stamped with the incarnation a reattach
/// retires, so it is declined after the cutover; the replacement must still
/// not resume the stored row, and restarts the scope instead.
#[tokio::test(start_paused = true)]
async fn a_reattach_honours_a_restart_parked_before_any_reset_ran() {
    let inner = Arc::new(InMemoryCheckpointStore::new());
    let store: Arc<DynCheckpointStore> = Arc::new(RefusingPurgeStore {
        inner: Arc::clone(&inner),
        fail: Arc::new(AtomicBool::new(false)),
        ops: Default::default(),
        fail_clear: AtomicBool::new(false),
    });
    let scope = folder("condemned");
    let id = AccountId("obligations".into());
    let fence = inner
        .claim_attachment(&id)
        .await
        .expect("claim seed ownership");
    inner
        .put_change_cursor(&id, fence, common::cursor_for(&scope, b"condemned"))
        .await
        .expect("seed row");
    let next = Arc::new(inventory_account(vec![scope.clone()]));
    let harness = Harness::new(
        Some(store),
        vec![Arc::new(inventory_account(vec![])), Arc::clone(&next)],
    )
    .await;
    let _consumer = harness
        .engine
        .account_changes_stream(&harness.id)
        .expect("subscribe");
    let epoch = harness.slot.cursors.lifecycle_epoch(&scope);
    let generation = harness.slot.current.load().generation();
    harness.slot.deferred_repairs.park_capacity(
        scope.clone(),
        epoch,
        Some(generation),
        ScopeRepair::Restart,
        &harness.slot,
    );
    harness
        .engine
        .reattach(&harness.id)
        .await
        .expect("reattach");
    for _ in 0..4 {
        step(30).await;
    }
    assert_eq!(
        next.inventory_resume_calls.load(Ordering::SeqCst),
        0,
        "the condemned row was never resumed"
    );
    let installed = harness
        .slot
        .cursors
        .snapshot(&scope)
        .expect("the restart established the scope");
    assert_ne!(installed.server_state.bytes, b"condemned".to_vec());
    assert!(!harness.slot.deferred_repairs.owes_purge(&scope, epoch));
    harness.engine.detach(&harness.id).await.expect("detach");
}

/// A restart declined on capacity records its condemnation under the scope's
/// establishment owner: a deferred walk holding the owner preemptibly is
/// cancelled, and nothing is recorded or parked until it lets go. A walk that
/// installed while it held the owner wins (nothing is parked over a live
/// cursor) but the record stays; one that let go without installing finds the
/// record when it next takes the owner.
#[tokio::test(start_paused = true)]
async fn a_declined_restart_condemns_only_under_the_establishment_owner() {
    let installed = folder("installed");
    let stopped = folder("stopped");
    let mut account = inventory_account(vec![]);
    account.defer_establishment_hook = Some(Arc::new(|_| true));
    let harness = Harness::new(None, vec![Arc::new(account)]).await;
    let shutdown = tokio_util::sync::CancellationToken::new();
    for (scope, install) in [(&installed, true), (&stopped, false)] {
        let epoch = harness.slot.cursors.lifecycle_epoch(scope);
        let owner = harness.slot.coverage.establishment_owner(scope);
        let (walk_guard, walk) = owner.acquire_preemptible(&shutdown).await;
        let writer = harness.slot.writer();
        let ctx = harness.slot.recovery(&writer);
        let _lock = harness.slot.reopen_lock.lock().await;
        let walker = async {
            turns().await;
            assert!(walk.is_cancelled(), "the walk is preempted");
            assert!(
                !ctx.deferred_repairs.owes_purge(scope, epoch),
                "nothing is recorded while the walk still owns the scope"
            );
            if install {
                ctx.cursors.put(common::cursor_for(scope, b"walked"));
            }
            drop(walk_guard);
        };
        let ((), followup) = tokio::join!(walker, establish_if_absent(&ctx, scope.clone(), epoch));
        assert!(matches!(followup, RecoveryFollowUp::None));
        assert!(ctx.deferred_repairs.owes_purge(scope, epoch));
        assert_eq!(
            ctx.deferred_repairs.parked_repair(scope),
            (!install).then_some(ScopeRepair::Restart),
            "a Restart is parked only over a scope still cursorless"
        );
    }
    harness.engine.detach(&harness.id).await.expect("detach");
}

/// A directive restart of a cursorless scope that a capacity miss defers cuts
/// the condemned row durably before it parks: only the walk waits. A detach
/// before the wake then leaves no row for the next attachment to resume.
/// Bites: parking with the record alone leaves the seeded row in the store.
#[tokio::test(start_paused = true)]
async fn a_capacity_declined_restart_retires_the_row_before_it_parks() {
    let inner = Arc::new(InMemoryCheckpointStore::new());
    let store: Arc<DynCheckpointStore> = Arc::<InMemoryCheckpointStore>::clone(&inner);
    let scope = folder("rejected");
    let id = AccountId("obligations".into());
    let fence = inner.claim_attachment(&id).await.expect("claim");
    inner
        .put_change_cursor(&id, fence, common::cursor_for(&scope, b"rejected"))
        .await
        .expect("seed row");
    let mut account = inventory_account(vec![]);
    account.defer_establishment_hook = Some(Arc::new(|_| true));
    let harness = Harness::new(Some(store), vec![Arc::new(account)]).await;
    let epoch = harness.slot.cursors.lifecycle_epoch(&scope);
    {
        let writer = harness.slot.writer();
        let ctx = harness.slot.recovery(&writer);
        let followup = handle_account_error(
            &ctx,
            Some(scope.clone()),
            crate::engine_errors::restart_scope_error(
                scope.clone(),
                bifrost_types::AccountOperation::EstablishCursor,
            ),
        )
        .await;
        assert!(matches!(followup, RecoveryFollowUp::None));
        assert_eq!(
            ctx.deferred_repairs.parked_repair(&scope),
            Some(ScopeRepair::Restart)
        );
        assert!(ctx.deferred_repairs.owes_purge(&scope, epoch));
    }
    turns().await;
    harness.engine.detach(&harness.id).await.expect("detach");
    assert!(
        inner
            .read_change_lane(&id, &scope)
            .await
            .unwrap()
            .checkpoint
            .is_none(),
        "the rejected row is retired before the walk ever ran"
    );
}

/// A pause keeps the rejected row intact until a successor can retire it.
/// Exercise both a direct pause decline and a capacity decline during a pause.
#[tokio::test(start_paused = true)]
async fn a_paused_directive_restart_survives_detach() {
    for capacity_declines in [false, true] {
        let store = Arc::new(InMemoryCheckpointStore::new());
        let scope = folder("rejected");
        let id = AccountId("obligations".into());
        let rejected = common::cursor_for(&scope, b"rejected");
        let fence = store.claim_attachment(&id).await.expect("claim");
        store
            .put_change_cursor(&id, fence, rejected.clone())
            .await
            .expect("seed rejected row");
        let mut account = inventory_account(vec![]);
        account.defer_establishment_hook = Some(Arc::new(move |_| capacity_declines));
        let harness = Harness::new(
            Some(Arc::<InMemoryCheckpointStore>::clone(&store)),
            vec![Arc::new(account)],
        )
        .await;
        crate::Control::pause(&harness.slot.control)
            .await
            .expect("pause");
        {
            let writer = harness.slot.writer();
            let ctx = harness.slot.recovery(&writer);
            let followup = handle_account_error(
                &ctx,
                Some(scope.clone()),
                crate::engine_errors::restart_scope_error(
                    scope.clone(),
                    bifrost_types::AccountOperation::EstablishCursor,
                ),
            )
            .await;
            assert!(matches!(followup, RecoveryFollowUp::None));
            assert_eq!(
                ctx.deferred_repairs.parked_repair(&scope),
                Some(ScopeRepair::Restart)
            );
        }
        let ledger = store.get_ledger(&id).await.expect("paused ledger");
        assert_eq!(ledger.restart_intents, std::slice::from_ref(&scope));
        assert!(ledger.purges_owed(crate::PurgeLane::Change).is_empty());
        assert_eq!(
            store.get_change_cursor(&id, &scope).await.expect("row"),
            Some(rejected),
        );
        assert!(ledger.retirements_owed(crate::PurgeLane::Change).is_empty());
        harness
            .engine
            .detach(&id)
            .await
            .expect("detach while paused");

        let successor = Arc::new(inventory_account(vec![scope.clone()]));
        harness
            .engine
            .attach(
                id.clone(),
                Arc::new(common::StubFactory::queue(vec![successor])),
            )
            .await
            .expect("successor");
        for _ in 0..4 {
            step(30).await;
        }
        let ledger = store.get_ledger(&id).await.expect("successor ledger");
        assert!(ledger.restart_intents.is_empty());
        assert!(ledger.rebaseline_demands().iter().any(|demand| {
            demand.target == crate::RebaselineTarget::Scope(scope.clone())
                && demand.reason == crate::RebaselineReason::RestartScope
        }));
        harness.engine.detach(&id).await.expect("detach successor");
    }
}

/// Serves its accounts in order and requests an engine pause while opening the
/// last one, so the pause lands while a restart holds its activity: the swap
/// completes, and the pause takes effect before anything after it.
struct PausingOnLastOpen {
    accounts: std::sync::Mutex<std::collections::VecDeque<Arc<common::StubAccount>>>,
    control: Arc<std::sync::OnceLock<SyncControl>>,
}

impl bifrost_types::AccountFactory for PausingOnLastOpen {
    fn open(
        &self,
        _account_id: AccountId,
    ) -> bifrost_types::AccountFuture<Result<bifrost_types::OpenedAccount, AccountError>> {
        let mut accounts = self.accounts.lock().expect("accounts");
        let account = accounts.pop_front().expect("an account to open");
        if accounts.is_empty()
            && let Some(control) = self.control.get()
        {
            control.engine_pause(PauseReason::OperatorOverrideRequired);
        }
        Box::pin(async move {
            let account: Arc<dyn Account> = account;
            Ok(bifrost_types::OpenedAccount::complete(account))
        })
    }
}

/// A strategy downgrade whose account restart leaves its scope cursorless,
/// with a pause landing before the trailing scope restart, parks that restart
/// as a `RestartScope` declined on a cursorless scope does: there is no
/// failing cursor to re-raise it. After resume the scope is established.
#[tokio::test(start_paused = true)]
async fn a_downgrade_tail_declined_under_a_pause_parks_a_cursorless_scope() {
    let scope = folder("downgraded");
    let next = Arc::new(inventory_account(vec![]));
    let control = Arc::new(std::sync::OnceLock::new());
    let engine = SyncEngine::builder(Arc::new(InMemoryCheckpointStore::new()))
        .build()
        .expect("engine");
    let id = AccountId("downgrade-tail".into());
    engine
        .attach(
            id.clone(),
            Arc::new(PausingOnLastOpen {
                accounts: std::sync::Mutex::new(
                    [Arc::new(inventory_account(vec![])), Arc::clone(&next)].into(),
                ),
                control: Arc::clone(&control),
            }),
        )
        .await
        .expect("attach");
    let slot = Arc::clone(engine.accounts.get(&id).expect("slot").value());
    control.set(slot.control.clone()).expect("set once");
    let _consumer = engine.account_changes_stream(&id).expect("subscribe");
    let epoch = slot.cursors.lifecycle_epoch(&scope);
    let error = bifrost_types::AccountErrorBuilder::new(bifrost_types::PrimaryCause::State(
        bifrost_types::StateCause::StrategyFailure {
            downgrade: bifrost_types::StrategyDowngrade::CondstoreToBasic,
        },
    ))
    .operation(bifrost_types::AccountOperation::SyncChanges)
    .scope(ErrorScope::Cursor(scope.clone()))
    .try_build()
    .expect("valid downgrade");
    {
        let writer = slot.writer();
        let ctx = slot.recovery(&writer);
        let followup = handle_account_error(&ctx, None, error).await;
        assert!(matches!(followup, RecoveryFollowUp::None));
        assert!(slot.cursors.snapshot(&scope).is_none());
        assert_eq!(
            ctx.deferred_repairs.parked_repair(&scope),
            Some(ScopeRepair::Restart),
            "the declined tail parks the cursorless scope's restart"
        );
        assert!(ctx.deferred_repairs.owes_purge(&scope, epoch));
    }
    assert_eq!(next.inventory_calls.load(Ordering::SeqCst), 0);
    engine.resume_account(&id).expect("resume");
    for _ in 0..4 {
        step(30).await;
    }
    assert!(slot.cursors.snapshot(&scope).is_some());
    assert_eq!(next.inventory_calls.load(Ordering::SeqCst), 1);
    engine.detach(&id).await.expect("detach");
}

/// A replacement whose walk of a discovered scope reaches no reader commits
/// instead of failing the reattach (and spending the account restart budget);
/// the scope fills in once a reader subscribes.
#[tokio::test(start_paused = true)]
async fn a_reattach_stages_a_walk_that_reached_no_reader() {
    let scope = folder("unread");
    let next = Arc::new(inventory_account(vec![scope.clone()]));
    let harness = Harness::new(
        None,
        vec![
            Arc::new(common::StubAccount::new(vec![])),
            Arc::clone(&next),
        ],
    )
    .await;
    harness
        .engine
        .reattach(&harness.id)
        .await
        .expect("an unread walk does not fail the replacement");
    // The walk is deferred behind the cutover and its worker waits for a
    // reader before it walks at all.
    turns().await;
    assert_eq!(next.inventory_calls.load(Ordering::SeqCst), 0);
    assert!(harness.slot.cursors.snapshot(&scope).is_none());
    let _consumer = harness
        .engine
        .account_changes_stream(&harness.id)
        .expect("subscribe");
    turns().await;
    assert_eq!(next.inventory_calls.load(Ordering::SeqCst), 1);
    assert!(harness.slot.cursors.snapshot(&scope).is_some());
    harness.engine.detach(&harness.id).await.expect("detach");
}

#[tokio::test]
async fn classified_restart_ingress_retires_change_before_the_writer_answers() {
    let inner = Arc::new(InMemoryCheckpointStore::new());
    let scope = folder("condemned");
    let account = Arc::new(common::StubAccount::new(vec![scope.clone()]));
    let store: Arc<DynCheckpointStore> = Arc::<InMemoryCheckpointStore>::clone(&inner);
    let harness = Harness::new(Some(store), vec![account]).await;
    let slot = &harness.slot;
    let before = inner.read_change_lane(&harness.id, &scope).await.unwrap();
    assert!(before.checkpoint.is_some());
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let writer = WriterHandle::new(tx);
    let ctx = slot.recovery(&writer);
    let lock = slot.reopen_lock.lock().await;
    let activity = scoped::begin_scope_repair(&ctx, &scope).unwrap();
    let epoch = slot.cursors.lifecycle_epoch(&scope);
    let fence = slot.coverage.scope_fence(&scope);
    {
        let restart = scoped::restart_scope_admitted(&ctx, scope.clone(), epoch, &activity, |_| {});
        tokio::pin!(restart);
        assert!(futures::poll!(restart).is_pending());
        assert!(matches!(
            rx.try_recv().unwrap(),
            // Classified, so a backfill-only refusal can count as settled.
            crate::engine::writer::WriterRequest::GetChangeCursorClassified { .. }
        ));
    }

    // The ingress attempt runs detached; give it its turn.
    tokio::task::yield_now().await;
    let after = inner.read_change_lane(&harness.id, &scope).await.unwrap();
    assert!(
        after.checkpoint.is_none(),
        "retired before the writer replied"
    );
    assert_ne!(after.generation, before.generation);
    assert_eq!(after.backfill_generation, before.backfill_generation);
    assert!(slot.cursors.snapshot(&scope).is_none());
    assert_ne!(slot.coverage.scope_fence(&scope), fence);
    drop(activity);
    drop(lock);
    harness.engine.detach(&harness.id).await.unwrap();
}

#[tokio::test]
async fn classified_restart_ingress_carries_an_outstanding_backfill_loss() {
    let inner = Arc::new(InMemoryCheckpointStore::new());
    let scope = folder("backfill-loss");
    let account = Arc::new(common::StubAccount::new(vec![scope.clone()]));
    let store: Arc<DynCheckpointStore> = Arc::<InMemoryCheckpointStore>::clone(&inner);
    let harness = Harness::new(Some(store), vec![account]).await;
    let slot = &harness.slot;
    slot.coverage.note_undelivered(&scope, 1);
    {
        let _lock = slot.reopen_lock.lock().await;
        let writer = slot.writer();
        let ctx = slot.recovery(&writer);
        let activity = scoped::begin_scope_repair(&ctx, &scope).unwrap();
        let epoch = slot.cursors.lifecycle_epoch(&scope);
        scoped::restart_scope_admitted(&ctx, scope.clone(), epoch, &activity, |_| {}).await;
    }
    let ledger = inner.get_ledger(&harness.id).await.unwrap();
    assert!(ledger.purge_owed(&scope, crate::PurgeLane::Backfill));
    harness.engine.detach(&harness.id).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn oneshot2_merged_restarts_keep_the_lifecycle_binding_in_both_orders() {
    let account = Arc::new(inventory_account(vec![]));
    let harness = Harness::new(None, vec![account]).await;
    let slot = &harness.slot;
    let installed = slot.current.load().generation();
    let replacement = crate::types::AccountGeneration::for_test(100);
    let lock = slot.reopen_lock.lock().await;
    for lifecycle_first in [true, false] {
        let scope = folder(if lifecycle_first {
            "lifecycle-first"
        } else {
            "capacity-first"
        });
        let epoch = slot.cursors.lifecycle_epoch(&scope);
        let lifecycle = || slot.deferred_repairs.park(scope.clone(), epoch, slot);
        let capacity = || {
            slot.deferred_repairs.park_capacity(
                scope.clone(),
                epoch,
                Some(installed),
                if lifecycle_first {
                    ScopeRepair::Resume
                } else {
                    ScopeRepair::Restart
                },
                slot,
            );
        };
        if lifecycle_first {
            lifecycle();
            capacity();
        } else {
            capacity();
            lifecycle();
        }
        assert!(slot.deferred_repairs.owns(&scope, epoch, replacement));
        assert_eq!(
            slot.deferred_repairs.parked_repair(&scope),
            Some(ScopeRepair::Restart)
        );
    }
    drop(lock);
    harness.engine.detach(&harness.id).await.expect("detach");
}

#[tokio::test(start_paused = true)]
async fn oneshot2_created_scope_survives_capacity_then_reader_deferral_and_reattach() {
    let scope = folder("new-folder");
    let mut first = inventory_account(vec![]);
    let capacity = Arc::new(AtomicBool::new(false));
    first.defer_establishment_hook = Some({
        let capacity = Arc::clone(&capacity);
        Arc::new(move |_| !capacity.load(Ordering::SeqCst))
    });
    let first = Arc::new(first);
    let replacement = Arc::new(inventory_account(vec![]));
    let harness = Harness::new(None, vec![Arc::clone(&first), Arc::clone(&replacement)]).await;
    let slot = &harness.slot;
    crate::engine::supervisor::dispatch(
        slot,
        ReopenRequest::ScopeCreated {
            scope: scope.clone(),
        }
        .into(),
        slot.deferred_schema_reset.completed(),
    )
    .await;
    assert_eq!(first.inventory_calls.load(Ordering::SeqCst), 0);
    capacity.store(true, Ordering::SeqCst);
    turns().await;
    step(30).await;
    assert_eq!(first.inventory_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        slot.deferred_repairs.parked_repair(&scope),
        Some(ScopeRepair::Resume)
    );
    // Discovery on the replacement has no proof that the new folder vanished.
    harness
        .engine
        .reattach(&harness.id)
        .await
        .expect("reattach");
    let _reader = harness
        .engine
        .account_changes_stream(&harness.id)
        .expect("subscribe");
    turns().await;
    assert_eq!(replacement.inventory_calls.load(Ordering::SeqCst), 1);
    assert!(slot.cursors.snapshot(&scope).is_some());
    harness.engine.detach(&harness.id).await.expect("detach");
}

#[tokio::test(start_paused = true)]
async fn oneshot2_schema_replay_leaves_the_current_scope_wait_in_place() {
    let scope = folder("parked");
    let account = Arc::new(inventory_account(vec![]));
    let harness = Harness::new(None, vec![Arc::clone(&account)]).await;
    let slot = &harness.slot;
    let epoch = slot.cursors.lifecycle_epoch(&scope);
    let _reader = harness
        .engine
        .account_changes_stream(&harness.id)
        .expect("subscribe");
    let writer = slot.writer();
    let ctx = slot.recovery(&writer);
    {
        let _lock = slot.reopen_lock.lock().await;
        let observed = slot.deferred_schema_reset.completed();
        handle_schema_incompatible(&ctx, HashMap::new()).await;
        slot.deferred_repairs
            .park_capacity(scope.clone(), epoch, None, ScopeRepair::Resume, slot);
        let revision = slot
            .deferred_repairs
            .parked_revision(&scope)
            .expect("parked");
        run_parked_schema_reset(&ctx, HashMap::from([(scope.clone(), epoch)]), observed).await;
        assert_eq!(account.inventory_calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            slot.deferred_repairs.parked_revision(&scope),
            Some(revision)
        );
    }
    drop(writer);
    harness.engine.detach(&harness.id).await.expect("detach");
}

#[tokio::test(start_paused = true)]
async fn oneshot2_queued_restart_can_establish_after_clear_without_resetting_again() {
    let scope = folder("not-in-the-clear");
    let store = Arc::new(RefusingPurgeStore {
        inner: Arc::new(InMemoryCheckpointStore::new()),
        fail: Arc::new(AtomicBool::new(false)),
        ops: Default::default(),
        fail_clear: AtomicBool::new(false),
    });
    let harness = Harness::new(
        Some(Arc::clone(&store) as Arc<DynCheckpointStore>),
        vec![Arc::new(inventory_account(vec![]))],
    )
    .await;
    let slot = &harness.slot;
    let _reader = harness
        .engine
        .account_changes_stream(&harness.id)
        .expect("subscribe");
    let observed_reset = slot.deferred_schema_reset.completed();
    let request = SupervisorRequest::EstablishIfAbsent {
        scope: scope.clone(),
        epoch: slot.cursors.lifecycle_epoch(&scope),
        generation: Some(slot.current.load().generation()),
        repair: ScopeRepair::Restart,
        observed_reset,
    };
    {
        let _lock = slot.reopen_lock.lock().await;
        let writer = slot.writer();
        let ctx = slot.recovery(&writer);
        handle_schema_incompatible(&ctx, HashMap::new()).await;
    }
    let resets = store.ops.lock().unwrap().len();
    crate::engine::supervisor::dispatch(slot, request, observed_reset).await;
    assert!(slot.cursors.snapshot(&scope).is_some());
    assert_eq!(store.ops.lock().unwrap().len(), resets);
    harness.engine.detach(&harness.id).await.expect("detach");
}
