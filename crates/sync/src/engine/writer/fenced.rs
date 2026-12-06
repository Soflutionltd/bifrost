//! The writer's view of the checkpoint store: every mutation under the
//! attachment's fence.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use bifrost_types::{AccountId, BackfillCheckpoint, CursorScope};

use crate::cursor::store::{CheckpointTransition, DynCheckpointStore, LineageBegin};
use crate::cursor::{AttachmentFence, DebtLedger, PurgeLane, ScopeLineage};
use crate::error::Error;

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
    pending: Option<PendingLedgerWrite>,
}

struct PendingLedgerWrite {
    marks: PurgeMarks,
    ops: RetirementMarks,
    effect: LedgerEffect,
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

impl FencedStore {
    pub(crate) fn new(store: Arc<DynCheckpointStore>, fence: AttachmentFence) -> Self {
        Self {
            store,
            fence,
            displaced: AtomicBool::new(false),
            row_sequence: AtomicU64::new(0),
            ledger_writes: Mutex::default(),
        }
    }

    /// Claim `account` in `store` and hold the fence it returns.
    pub(crate) async fn claim(
        store: Arc<DynCheckpointStore>,
        account: &AccountId,
    ) -> Result<Self, Error> {
        let fence = store.claim_attachment(account).await?;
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
        self.store.read_change_metadata(account, scope).await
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

    fn observe_ledger<T>(
        &self,
        result: Result<T, Error>,
        marks: PurgeMarks,
        ops: RetirementMarks,
        effect: LedgerEffect,
    ) -> Result<T, Error> {
        let mut state = self.ledger_state();
        if result.is_ok() {
            state.confirmed = marks;
            state.confirmed_ops = ops;
        } else if !matches!(result, Err(Error::AttachmentFenced(_))) {
            state.pending = Some(PendingLedgerWrite { marks, ops, effect });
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
        let durable = self.store.get_ledger(account).await?;
        let lineage_committed = match lineage {
            Some((scope, id)) => self
                .store
                .get_scope_lineage(account, &scope)
                .await?
                .is_some_and(|lineage| lineage.id == id),
            None => true,
        };
        let marks = purge_marks(&durable);
        let mut state = self.ledger_state();
        let Some(pending) = state.pending.take() else {
            return Ok(());
        };
        // Reconcile the attempted purge changes only. Local intent that had
        // not yet become durable (and local debt and proof) stays in memory.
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
        let marks = purge_marks(&transition.ledger);
        let ops = retirement_marks(&transition.ledger);
        let effect = match &transition.checkpoint {
            bifrost_types::Checkpoint::Change(cursor) => LedgerEffect::Change(cursor.scope.clone()),
            _ => LedgerEffect::Marks,
        };
        let result = self
            .store
            .apply_transition(account, self.fence, transition)
            .await;
        self.observe_ledger(result, marks, ops, effect)
    }

    pub(crate) async fn clear_account_checkpoints(
        &self,
        account: &AccountId,
        ledger: DebtLedger,
    ) -> Result<(), Error> {
        self.admit_ledger_write()?;
        let marks = purge_marks(&ledger);
        let ops = retirement_marks(&ledger);
        let result = self
            .store
            .clear_account_checkpoints(account, self.fence, ledger)
            .await;
        self.observe_ledger(result, marks, ops, LedgerEffect::Clear)
    }

    pub(crate) async fn put_ledger(
        &self,
        account: &AccountId,
        ledger: DebtLedger,
    ) -> Result<(), Error> {
        self.admit_ledger_write()?;
        let marks = purge_marks(&ledger);
        let ops = retirement_marks(&ledger);
        let result = self.store.put_ledger(account, self.fence, ledger).await;
        self.observe_ledger(result, marks, ops, LedgerEffect::Marks)
    }

    pub(crate) async fn invalidate_scope(
        &self,
        account: &AccountId,
        op: crate::RetirementOp,
        scopes: &[CursorScope],
        lanes: &[PurgeLane],
    ) -> Result<(), Error> {
        self.observe(
            self.store
                .invalidate_scope(account, self.fence, op, scopes, lanes)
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
        self.observe(
            self.store
                .retire_lane(account, self.fence, scope, lane, expect)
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
        let marks = purge_marks(&ledger);
        let ops = retirement_marks(&ledger);
        let effect = LedgerEffect::Lineage(begin.scope.clone(), begin.lineage.id);
        let result = self
            .store
            .begin_scope_lineage(account, self.fence, begin, ledger)
            .await;
        self.observe_ledger(result, marks, ops, effect)
    }

    pub(crate) async fn get_ledger(&self, account: &AccountId) -> Result<DebtLedger, Error> {
        let ledger = self.store.get_ledger(account).await?;
        let mut state = self.ledger_state();
        state.confirmed = purge_marks(&ledger);
        state.confirmed_ops = retirement_marks(&ledger);
        Ok(ledger)
    }

    pub(crate) async fn read_change_lane(
        &self,
        account: &AccountId,
        scope: &CursorScope,
    ) -> Result<crate::ChangeLaneRead, Error> {
        self.store.read_change_lane(account, scope).await
    }

    pub(crate) async fn read_backfill_lane(
        &self,
        account: &AccountId,
        scope: &CursorScope,
    ) -> Result<crate::LaneRead<BackfillCheckpoint>, Error> {
        self.store.read_backfill_lane(account, scope).await
    }

    pub(crate) async fn get_scope_lineage(
        &self,
        account: &AccountId,
        scope: &CursorScope,
    ) -> Result<Option<ScopeLineage>, Error> {
        self.store.get_scope_lineage(account, scope).await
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
