//! The writer's view of the checkpoint store: every mutation under the
//! attachment's fence.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use bifrost_types::{AccountId, BackfillCheckpoint, CursorScope};

use crate::cursor::ledger_envelope::encode_ledger;
use crate::cursor::store::{CheckpointTransition, DynCheckpointStore, LineageBegin};
use crate::cursor::{AttachmentFence, DebtLedger, PurgeLane, ScopeLineage};
use crate::error::Error;

async fn store_call<F: std::future::Future>(call: impl FnOnce() -> F) -> F::Output {
    let _call = super::StoreCall::begin();
    call().await
}

/// The store as one attachment's writer holds it: the fence its attachment
/// claimed rides every mutation, so a write the store lands after a later
/// claim is refused where it takes effect (see `cursor::store`'s "attachment
/// fence").
///
/// A refusal for a stale fence ends this writer's authority for good, and is
/// remembered here because some writer paths deliberately carry on past an
/// intermediate store error (a deletion tries both lanes, a reset continues to
/// its ledger write). Every mutation passes through this type, so recording
/// the loss here catches it wherever it happens; the writer loop reads
/// [`Self::displaced`] after each request and stops. It never claims again: two
/// writers that re-claim on refusal would displace each other indefinitely.
pub(crate) struct FencedStore {
    store: Arc<DynCheckpointStore>,
    fence: AttachmentFence,
    displaced: AtomicBool,
    row_sequence: AtomicU64,
    ledger_writes: Mutex<LedgerWrites>,
    pub(super) retirements: std::sync::OnceLock<Arc<crate::cursor::retirements::LaneRetirements>>,
    /// The control whose pause snapshot this writer's row mutations keep
    /// honest, bound when the writer starts (see [`Self::forget_durable`]).
    /// Erased rather than a `SyncControl` field: the control already points
    /// back at this store, and the concrete cycle overflowed the compiler's
    /// `Send` evaluation of the futures that hold both.
    snapshot: std::sync::OnceLock<SnapshotForget>,
}

type SnapshotForget = Box<dyn for<'a> Fn(Overwrites<'a>) + Send + Sync>;

/// The rows one store mutation may delete or replace, as the pause snapshot
/// must forget them.
enum Overwrites<'a> {
    Checkpoint(&'a bifrost_types::Checkpoint),
    Lanes(&'a [CursorScope], &'a [PurgeLane]),
    Lineage(&'a CursorScope, bool),
    Account,
}

type PurgeMarks = HashSet<(CursorScope, PurgeLane)>;
type RetirementMarks = HashMap<(CursorScope, PurgeLane), crate::RetirementOp>;

fn retirement_marks(ledger: &DebtLedger) -> RetirementMarks {
    PurgeLane::ALL
        .into_iter()
        .flat_map(|lane| {
            ledger
                .retirements_owed(lane)
                .iter()
                .map(move |(scope, op)| ((scope.clone(), lane), *op))
        })
        .collect()
}

#[derive(Default)]
struct LedgerWrites {
    confirmed: PurgeMarks,
    confirmed_ops: RetirementMarks,
    /// The encoding of the ledger last known durable. A pending write whose
    /// ledger equals it proves nothing by reading back equal.
    confirmed_ledger: Option<Vec<u8>>,
    pending: Option<PendingLedgerWrite>,
}

struct PendingLedgerWrite {
    marks: PurgeMarks,
    ops: RetirementMarks,
    effect: LedgerEffect,
    /// The ledger the unanswered write submitted. When the durable ledger
    /// reads back equal to it, it is the account's ledger, committed proof
    /// and discharges included, and replaces the writer's copy.
    submitted: DebtLedger,
    /// Sticky mutations applied to the writer's ledger since the write went
    /// unanswered, replayed in order onto `submitted` when it is adopted.
    journal: Vec<Accrual>,
}

/// One sticky ledger mutation: it can add debt or a purge mark, never
/// discharge, prove or change operator policy.
enum Accrual {
    DebtOnly(
        bifrost_types::InventoryCoverageReport,
        crate::cursor::WalkGeneration,
        i64,
    ),
    ReplayAck(Box<DebtLedger>, i64),
    /// One folded receipt, admitted whole as it was (see
    /// `DebtLedger::admit_folded_debt`).
    Folded(Vec<DebtLedger>, i64),
    OwePurge(CursorScope, PurgeLane),
    RestartIntent(CursorScope),
    Rebaseline(crate::RebaselineDemand),
}

impl Accrual {
    fn apply(&self, ledger: &mut DebtLedger) {
        match self {
            Self::DebtOnly(report, generation, now) => {
                ledger.accrue().ingest_debt_only(report, *generation, *now);
            }
            Self::ReplayAck(report, now) => ledger.accrue().replay_ack_debt(report, *now),
            Self::Folded(reports, now) => ledger.accrue().admit_folded_debt(reports, *now),
            Self::OwePurge(scope, lane) => ledger.owe_purge(scope, *lane),
            Self::RestartIntent(scope) => ledger.record_restart_intent(scope),
            Self::Rebaseline(demand) => ledger.put_rebaseline_demand(demand.clone()),
        }
    }
}

/// The writer's only door for sticky mutations of its live ledger (see
/// [`FencedStore::accrue`]).
pub(crate) struct JournaledLedger<'a> {
    store: &'a FencedStore,
    ledger: &'a mut DebtLedger,
}

impl JournaledLedger<'_> {
    fn record(&mut self, accrual: Accrual) {
        accrual.apply(self.ledger);
        if let Some(pending) = self.store.ledger_state().pending.as_mut() {
            pending.journal.push(accrual);
        }
    }

    pub(crate) fn ingest_debt_only(
        &mut self,
        report: &bifrost_types::InventoryCoverageReport,
        generation: crate::cursor::WalkGeneration,
        now: i64,
    ) {
        self.record(Accrual::DebtOnly(report.clone(), generation, now));
    }

    pub(crate) fn replay_ack_debt(&mut self, report: &DebtLedger, now: i64) {
        self.ledger.accrue().replay_ack_debt(report, now);
        if let Some(pending) = self.store.ledger_state().pending.as_mut() {
            pending
                .journal
                .push(Accrual::ReplayAck(Box::new(report.clone()), now));
        }
    }

    pub(crate) fn admit_folded_debt(&mut self, receipt: &[DebtLedger], now: i64) {
        self.record(Accrual::Folded(receipt.to_vec(), now));
    }

    pub(crate) fn owe_purge(&mut self, scope: &CursorScope, lane: PurgeLane) {
        self.record(Accrual::OwePurge(scope.clone(), lane));
    }

    pub(crate) fn record_restart_intent(&mut self, scope: &CursorScope) {
        self.record(Accrual::RestartIntent(scope.clone()));
    }

    pub(crate) fn put_rebaseline_demand(&mut self, demand: crate::RebaselineDemand) {
        self.record(Accrual::Rebaseline(demand));
    }

    /// Both lanes, as a provider deletion owes them.
    pub(crate) fn owe_deletion_purge(&mut self, scope: &CursorScope) {
        for lane in PurgeLane::ALL {
            self.owe_purge(scope, lane);
        }
    }
}

enum LedgerEffect {
    Marks,
    Change(CursorScope),
    Lineage(CursorScope, crate::LineageId),
    Clear,
}

fn purge_marks(ledger: &DebtLedger) -> PurgeMarks {
    PurgeLane::ALL
        .into_iter()
        .flat_map(|lane| {
            ledger
                .purges_owed(lane)
                .iter()
                .cloned()
                .map(move |scope| (scope, lane))
        })
        .collect()
}

/// Per (store allocation, account) admission for `FencedStore::claim`.
type ClaimKey = (usize, AccountId);
static CLAIM_ADMISSION: std::sync::LazyLock<Mutex<HashMap<ClaimKey, Arc<tokio::sync::Mutex<()>>>>> =
    std::sync::LazyLock::new(Mutex::default);

impl FencedStore {
    pub(crate) fn new(store: Arc<DynCheckpointStore>, fence: AttachmentFence) -> Self {
        Self {
            store,
            fence,
            displaced: AtomicBool::new(false),
            row_sequence: AtomicU64::new(0),
            retirements: Default::default(),
            snapshot: Default::default(),
            ledger_writes: Mutex::default(),
        }
    }

    /// Drop from the pause snapshot every lane `overwrites` may delete or
    /// replace, BEFORE the store call that does it.
    ///
    /// `pause` promises a subset of the rows the store still holds: never a
    /// row that is gone, possibly not every row that survives. An enterprise
    /// user's client handed progress that no longer exists trusts mail it
    /// never got; one handed less resynchronises more. Every row mutation the
    /// writer makes passes this type, so forgetting here covers every writer
    /// path (acknowledgements, purge settles, discards, resets, establishment,
    /// provisional inserts and rollbacks, the deletes made when the ledger
    /// cannot load) instead of each path remembering to. Before the await,
    /// because a pause can find the account quiescent while the write is in
    /// flight. A write that then fails leaves a surviving row omitted until
    /// the lane's next committed acknowledgement, the safe direction.
    ///
    /// Paths that retire publications in memory before their first store
    /// call (resets, the account clear, a discard) forget earlier still, since
    /// that retirement alone can release a pause waiter. A store used before
    /// any writer bound a control (attach's unreadable-ledger clear) has no
    /// snapshot to keep: its control is created afterwards, empty.
    fn forget_durable(&self, overwrites: Overwrites<'_>) {
        if let Some(forget) = self.snapshot.get() {
            forget(overwrites);
        }
    }

    /// Bind the control whose pause snapshot this store's row mutations keep
    /// honest. Once, when the writer starts.
    pub(crate) fn bind_snapshot(&self, control: crate::control::SyncControl) {
        let forget: SnapshotForget =
            Box::new(move |overwrites| Self::forget_in(&control, overwrites));
        assert!(self.snapshot.set(forget).is_ok(), "snapshot bound once");
    }

    fn forget_in(control: &crate::control::SyncControl, overwrites: Overwrites<'_>) {
        match overwrites {
            Overwrites::Checkpoint(checkpoint) => control.forget_overwritten(checkpoint),
            Overwrites::Lanes(scopes, lanes) => {
                let change = lanes.contains(&PurgeLane::Change);
                let backfill = lanes.contains(&PurgeLane::Backfill);
                for scope in scopes {
                    control.forget_lanes_durable(scope, change, backfill);
                }
            }
            Overwrites::Lineage(scope, change) => control.forget_scope_durable(scope, change),
            Overwrites::Account => control.forget_all_durable(),
        }
    }

    /// Forget the backfill lanes of `scope` ahead of a delete that a
    /// preceding in-memory publication retirement could otherwise let a pause
    /// waiter overtake (see [`Self::forget_durable`]).
    pub(super) fn forget_backfill_durable(&self, scope: &CursorScope) {
        self.forget_durable(Overwrites::Lanes(
            std::slice::from_ref(scope),
            &[PurgeLane::Backfill],
        ));
    }

    /// Claim `account` in `store` and hold the fence it returns.
    ///
    /// Claims of one account on one store allocation are admitted one at a
    /// time, in admission order, and an admitted claim runs to the store's
    /// terminal reply even if its caller is dropped: the store call runs in a
    /// detached task that holds the admission until it answers. Without that,
    /// a writer aborted mid-claim (the standalone `WriterHandle::spawn` door
    /// claims inside its own task) could land its `claim_attachment` after a
    /// successor's and advance the epoch past it, fencing the successor out.
    /// A caller dropped while still queued issues no store call at all.
    ///
    /// The guarantee is in claim-admission order, not in the order callers
    /// were spawned. Its limits: identity is the store's `Arc` allocation, so
    /// two handles reaching one backend through distinct allocations are not
    /// ordered against each other; a runtime shut down while a claim is in
    /// flight drops the task with the backend call outstanding; and nothing
    /// here orders claims across processes. Those stay the store contract's
    /// one-active-owner-per-account rule (`reference/sync/checkpoint-store.md`).
    pub(crate) async fn claim(
        store: Arc<DynCheckpointStore>,
        account: &AccountId,
    ) -> Result<Self, Error> {
        let key = (Arc::as_ptr(&store).cast::<()>() as usize, account.clone());
        let admission = Arc::clone(
            CLAIM_ADMISSION
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .entry(key.clone())
                .or_default(),
        );
        let admitted = admission.lock_owned().await;
        let _call = super::StoreCall::begin();
        let task = tokio::spawn({
            let store = Arc::clone(&store);
            let account = account.clone();
            async move {
                let fence = store.claim_attachment(&account).await;
                drop(admitted);
                let mut admissions = CLAIM_ADMISSION
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                // Only the map holds it: no claimant is queued or admitted.
                if admissions
                    .get(&key)
                    .is_some_and(|entry| Arc::strong_count(entry) == 1)
                {
                    admissions.remove(&key);
                }
                fence
            }
        });
        let fence = task.await.map_err(|error| {
            Error::CheckpointStore(format!("the attachment claim task failed: {error}"))
        })??;
        Ok(Self::new(store, fence))
    }

    pub(crate) fn fence(&self) -> AttachmentFence {
        self.fence
    }

    /// Whether a later attachment has claimed the account.
    pub(crate) fn displaced(&self) -> bool {
        self.displaced.load(Ordering::Acquire)
    }

    fn observe<T>(&self, result: Result<T, Error>) -> Result<T, Error> {
        if matches!(result, Err(Error::AttachmentFenced(_))) {
            self.displaced.store(true, Ordering::Release);
        }
        result
    }

    pub(crate) fn mint_row_tag(&self) -> crate::RowTag {
        let previous = self
            .row_sequence
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |sequence| {
                sequence.checked_add(1)
            })
            .expect("checkpoint row sequence exhausted");
        crate::RowTag {
            epoch: self.fence.epoch(),
            sequence: previous + 1,
        }
    }

    pub(crate) async fn read_change_metadata(
        &self,
        account: &AccountId,
        scope: &CursorScope,
    ) -> Result<crate::ChangeRowMetadata, Error> {
        store_call(|| self.store.read_change_metadata(account, scope)).await
    }

    /// All ledger replacements pass this gate, including the second write
    /// inside a single request. The writer must reconcile a terminal error
    /// before a cached ledger can replace the account's durable marks again.
    fn admit_ledger_write(&self) -> Result<(), Error> {
        if self.ledger_uncertain() {
            return Err(Error::CheckpointStore(
                "checkpoint ledger write awaits reconciliation".into(),
            ));
        }
        Ok(())
    }

    fn ledger_state(&self) -> std::sync::MutexGuard<'_, LedgerWrites> {
        self.ledger_writes.lock().expect("poisoned")
    }

    pub(super) fn ledger_uncertain(&self) -> bool {
        self.ledger_state().pending.is_some()
    }

    pub(crate) fn change_retirement_owed(&self, scope: &CursorScope) -> bool {
        let state = self.ledger_state();
        let key = (scope.clone(), PurgeLane::Change);
        state.confirmed_ops.contains_key(&key)
            || state
                .pending
                .as_ref()
                .is_some_and(|pending| pending.ops.contains_key(&key))
    }

    pub(super) fn retirement_is_durable(
        &self,
        scope: &CursorScope,
        lane: PurgeLane,
        op: crate::RetirementOp,
    ) -> bool {
        self.ledger_state()
            .confirmed_ops
            .get(&(scope.clone(), lane))
            .is_some_and(|confirmed| *confirmed >= op)
    }

    /// The door for every sticky mutation of the writer's live ledger (debt
    /// admission and purge marks). While a ledger write is unanswered it also
    /// journals the mutation, so adopting that write's ledger at
    /// reconciliation keeps what the writer accrued meanwhile. A mutation
    /// made to the live ledger any other way while a write is pending would
    /// be lost by that adoption; proof, discharges and policy reach the live
    /// ledger only through `StagedLedger::commit` after a write succeeds,
    /// which the pending write's gate excludes.
    pub(crate) fn accrue<'a>(&'a self, ledger: &'a mut DebtLedger) -> JournaledLedger<'a> {
        JournaledLedger {
            store: self,
            ledger,
        }
    }

    fn observe_ledger<T>(
        &self,
        result: Result<T, Error>,
        submitted: DebtLedger,
        effect: LedgerEffect,
    ) -> Result<T, Error> {
        let mut state = self.ledger_state();
        if result.is_ok() {
            state.confirmed = purge_marks(&submitted);
            state.confirmed_ops = retirement_marks(&submitted);
            state.confirmed_ledger = Some(encode_ledger(&submitted));
        } else if !matches!(result, Err(Error::AttachmentFenced(_))) {
            state.pending = Some(PendingLedgerWrite {
                marks: purge_marks(&submitted),
                ops: retirement_marks(&submitted),
                effect,
                submitted,
                journal: Vec::new(),
            });
        }
        self.observe(result)
    }

    pub(super) fn change_row_uncertain(&self, scope: &CursorScope) -> bool {
        let state = self.ledger_state();
        match state.pending.as_ref().map(|pending| &pending.effect) {
            Some(LedgerEffect::Clear) => true,
            Some(LedgerEffect::Change(written) | LedgerEffect::Lineage(written, _)) => {
                written == scope
            }
            _ => false,
        }
    }

    pub(super) async fn reconcile_ledger(
        &self,
        account: &AccountId,
        ledger: &mut DebtLedger,
    ) -> Result<(), Error> {
        let lineage = {
            let state = self.ledger_state();
            let Some(pending) = &state.pending else {
                return Ok(());
            };
            match &pending.effect {
                LedgerEffect::Lineage(scope, id) => Some((scope.clone(), *id)),
                _ => None,
            }
        };
        let durable = store_call(|| self.store.get_ledger(account)).await?;
        let lineage_committed = match lineage {
            Some((scope, id)) => store_call(|| self.store.get_scope_lineage(account, &scope))
                .await?
                .is_some_and(|lineage| lineage.id == id),
            None => true,
        };
        let marks = purge_marks(&durable);
        let mut state = self.ledger_state();
        let Some(pending) = state.pending.take() else {
            return Ok(());
        };
        // The durable ledger reads back as the one submitted, and that differs
        // from the ledger durable before it: the write committed, so the
        // account's ledger now carries whatever proof and discharges it held.
        // The writer adopts it and replays what it accrued since. Restoring
        // only marks here let the next write put back debt the committed
        // checkpoint had discharged. This writer is the only one under its
        // fence, so the durable ledger is either the one before the write or
        // the one submitted. A submitted ledger equal to the prior one proves
        // nothing (a refused clear that drops marks only on success submits
        // exactly that), so it takes the mark reconciliation below. Row and
        // lineage effects keep their own evidence.
        let durable_bytes = encode_ledger(&durable);
        let submitted_bytes = encode_ledger(&pending.submitted);
        let prior = state.confirmed_ledger.replace(durable_bytes.clone());
        if durable_bytes == submitted_bytes && prior.is_some_and(|prior| prior != submitted_bytes) {
            let PendingLedgerWrite {
                submitted, journal, ..
            } = pending;
            *ledger = submitted;
            for accrual in &journal {
                accrual.apply(ledger);
            }
            state.confirmed = marks;
            state.confirmed_ops = retirement_marks(&durable);
            return Ok(());
        }
        // Not committed. The journal's mutations are already in the live
        // ledger; reconcile the attempted purge changes only. Local intent
        // that had not yet become durable (and local debt and proof) stays in
        // memory.
        if lineage_committed {
            for (scope, lane) in pending.marks.difference(&state.confirmed) {
                if marks.contains(&(scope.clone(), *lane)) {
                    ledger.owe_purge(scope, *lane);
                }
            }
            for (scope, lane) in state.confirmed.difference(&pending.marks) {
                if !marks.contains(&(scope.clone(), *lane)) {
                    ledger.settle_purge(scope, *lane);
                }
            }
        }
        let ops = retirement_marks(&durable);
        for ((scope, lane), op) in &pending.ops {
            let key = (scope.clone(), *lane);
            if state.confirmed_ops.get(&key) != Some(op) && ops.get(&key) == Some(op) {
                ledger.owe_retirement(scope.clone(), *lane, *op);
            }
        }
        for ((scope, lane), op) in &state.confirmed_ops {
            let key = (scope.clone(), *lane);
            if !pending.ops.contains_key(&key) && !ops.contains_key(&key) {
                ledger.settle_retirement(scope, *lane, *op);
            }
        }
        state.confirmed = marks;
        state.confirmed_ops = ops;
        Ok(())
    }

    pub(crate) async fn apply_transition(
        &self,
        account: &AccountId,
        transition: CheckpointTransition,
    ) -> Result<(), Error> {
        self.admit_ledger_write()?;
        let submitted = transition.ledger.clone();
        let effect = match &transition.checkpoint {
            bifrost_types::Checkpoint::Change(cursor) => LedgerEffect::Change(cursor.scope.clone()),
            _ => LedgerEffect::Marks,
        };
        self.forget_durable(Overwrites::Checkpoint(&transition.checkpoint));
        let result =
            store_call(|| self.store.apply_transition(account, self.fence, transition)).await;
        self.observe_ledger(result, submitted, effect)
    }

    pub(crate) async fn clear_account_checkpoints(
        &self,
        account: &AccountId,
        ledger: DebtLedger,
    ) -> Result<(), Error> {
        self.admit_ledger_write()?;
        let submitted = ledger.clone();
        self.forget_durable(Overwrites::Account);
        let result = store_call(|| {
            self.store
                .clear_account_checkpoints(account, self.fence, ledger)
        })
        .await;
        self.observe_ledger(result, submitted, LedgerEffect::Clear)
    }

    pub(crate) async fn put_ledger(
        &self,
        account: &AccountId,
        ledger: DebtLedger,
    ) -> Result<(), Error> {
        self.admit_ledger_write()?;
        let submitted = ledger.clone();
        let result = store_call(|| self.store.put_ledger(account, self.fence, ledger)).await;
        self.observe_ledger(result, submitted, LedgerEffect::Marks)
    }

    pub(crate) async fn invalidate_scope(
        &self,
        account: &AccountId,
        op: crate::RetirementOp,
        scopes: &[CursorScope],
        lanes: &[PurgeLane],
    ) -> Result<(), Error> {
        self.forget_durable(Overwrites::Lanes(scopes, lanes));
        self.observe(
            store_call(|| {
                self.store
                    .invalidate_scope(account, self.fence, op, scopes, lanes)
            })
            .await,
        )
    }

    pub(crate) async fn retire_lane(
        &self,
        account: &AccountId,
        scope: &CursorScope,
        lane: crate::PurgeLane,
        expect: crate::RetireExpect,
    ) -> Result<bool, Error> {
        // Whatever `expect`: a mismatch deletes nothing and leaves an
        // under-report, the safe direction.
        self.forget_durable(Overwrites::Lanes(std::slice::from_ref(scope), &[lane]));
        self.observe(
            store_call(|| {
                self.store
                    .retire_lane(account, self.fence, scope, lane, expect)
            })
            .await,
        )
    }

    pub(crate) async fn retire_current(
        &self,
        account: &AccountId,
        scope: &CursorScope,
        lane: PurgeLane,
    ) -> Result<(), Error> {
        self.retire_lane(account, scope, lane, crate::RetireExpect::Current)
            .await
            .map(|_| ())
    }

    pub(crate) async fn begin_scope_lineage(
        &self,
        account: &AccountId,
        begin: LineageBegin,
        ledger: DebtLedger,
    ) -> Result<crate::ScopeGenerations, Error> {
        self.admit_ledger_write()?;
        let submitted = ledger.clone();
        let effect = LedgerEffect::Lineage(begin.scope.clone(), begin.lineage.id);
        self.forget_durable(Overwrites::Lineage(
            &begin.scope,
            begin.delete_change_cursor,
        ));
        let result = store_call(|| {
            self.store
                .begin_scope_lineage(account, self.fence, begin, ledger)
        })
        .await;
        self.observe_ledger(result, submitted, effect)
    }

    pub(crate) async fn get_ledger(&self, account: &AccountId) -> Result<DebtLedger, Error> {
        let ledger = store_call(|| self.store.get_ledger(account)).await?;
        let mut state = self.ledger_state();
        state.confirmed = purge_marks(&ledger);
        state.confirmed_ops = retirement_marks(&ledger);
        state.confirmed_ledger = Some(encode_ledger(&ledger));
        Ok(ledger)
    }

    pub(crate) async fn read_change_lane(
        &self,
        account: &AccountId,
        scope: &CursorScope,
    ) -> Result<crate::ChangeLaneRead, Error> {
        store_call(|| self.store.read_change_lane(account, scope)).await
    }

    pub(crate) async fn read_backfill_lane(
        &self,
        account: &AccountId,
        scope: &CursorScope,
    ) -> Result<crate::LaneRead<BackfillCheckpoint>, Error> {
        store_call(|| self.store.read_backfill_lane(account, scope)).await
    }

    pub(crate) async fn get_scope_lineage(
        &self,
        account: &AccountId,
        scope: &CursorScope,
    ) -> Result<Option<ScopeLineage>, Error> {
        store_call(|| self.store.get_scope_lineage(account, scope)).await
    }
}

/// What a writer is started with: a store its attachment already claimed (the
/// engine's attach, which claims before seeding proof order), or a bare store
/// the writer claims itself before serving any request (the standalone
/// `WriterHandle::spawn` door and test writers).
pub(crate) enum WriterStore {
    Claimed(Arc<FencedStore>),
    Unclaimed(Arc<DynCheckpointStore>),
}

impl From<FencedStore> for WriterStore {
    fn from(store: FencedStore) -> Self {
        Self::Claimed(Arc::new(store))
    }
}

impl From<Arc<DynCheckpointStore>> for WriterStore {
    fn from(store: Arc<DynCheckpointStore>) -> Self {
        Self::Unclaimed(store)
    }
}
