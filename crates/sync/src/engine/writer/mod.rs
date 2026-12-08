//! The account's single durable ack writer and its handle.

use crate::control::{SyncControl, WriterState};
use crate::cursor::store::{CheckpointTransition, DynCheckpointStore};
use crate::cursor::{ClaimLookup, PendingCoverage, PurgeLane};
use crate::error::Error;
use bifrost_types::{AccountId, BackfillCheckpoint, ChangeCursor, Checkpoint, CursorScope};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};

mod acknowledge;
mod adopt;
mod fenced;
mod handle;
mod ledger_ops;
mod lineage;
mod live_exposure;
mod protocol;
mod provisional;
pub(crate) mod rebaseline;
mod repair;
mod reset;
mod retirements;
use crate::{AckOutcome, AckRejection, CompletionRefusal};

pub(crate) use fenced::{FencedStore, WriterStore};
pub(crate) use handle::WeakWriter;
pub use handle::WriterHandle;
pub(crate) use handle::WriterInbox;
pub(crate) use handle::writer_stall_error;
use ledger_ops::persist_ledger_only;
pub(crate) use protocol::{
    AckRequest, BeginFailure, ChangeRead, DiscardReply, EstablishedStamp, LineageAuthority,
    LineageStarted, OperatorDecision, ReattachClaim, ScopeReset, WriterRequest,
};
use provisional::{ProvisionalMap, ProvisionalRows};
use repair::RepairPairing;
use reset::discard_backfill;

/// Reject inconsistent routing before provisional ownership or durable state changes.
pub(crate) fn validate_ack_scope(
    scope: &CursorScope,
    checkpoint: &Checkpoint,
) -> Result<(), Error> {
    let checkpoint_scope = match checkpoint {
        Checkpoint::Change(cursor) => &cursor.scope,
        Checkpoint::Backfill(checkpoint) => &checkpoint.scope,
        _ => {
            return Err(Error::AckRejected(AckRejection::UnsupportedCheckpoint));
        }
    };
    if scope != checkpoint_scope {
        return Err(Error::AckRejected(AckRejection::ScopeMismatch));
    }
    Ok(())
}

/// Bootstrap the writer's proof order before any producer is installed.
/// Keep issuance in PendingCoverage so existing walk producers share one
/// atomic sequence; the durable ledger, rather than attachment age, seeds it.
pub(crate) async fn restore_proof_order(
    account_id: &AccountId,
    store: &DynCheckpointStore,
) -> Result<PendingCoverage, Error> {
    let ledger = store.get_ledger(account_id).await?;
    let mut coverage = PendingCoverage::from_durable_ledger(&ledger);
    coverage.account = Some(account_id.clone());
    Ok(coverage)
}

tokio::task_local! {
    // FencedStore is also used by independent ingress tasks. Scope observation
    // to the serial writer, so their calls cannot hide or impersonate its stall.
    static STORE_PROGRESS: (tokio::sync::watch::Sender<WriterState>, std::cell::Cell<u64>);
}

struct StoreCall {
    state: tokio::sync::watch::Sender<WriterState>,
    sequence: u64,
}

impl StoreCall {
    fn begin() -> Option<Self> {
        STORE_PROGRESS
            .try_with(|(state, sequence)| {
                let next = sequence
                    .get()
                    .checked_add(1)
                    .expect("writer store call sequence");
                sequence.set(next);
                state.send_replace(WriterState::StoreCall {
                    sequence: next,
                    started: tokio::time::Instant::now(),
                });
                Self {
                    state: state.clone(),
                    sequence: next,
                }
            })
            .ok()
    }
}

impl Drop for StoreCall {
    fn drop(&mut self) {
        self.state.send_if_modified(|state| {
            if matches!(*state, WriterState::StoreCall { sequence, .. } if sequence == self.sequence) {
                *state = WriterState::Idle;
                return true;
            }
            false
        });
    }
}

struct SealAttempts(SyncControl);

impl Drop for SealAttempts {
    fn drop(&mut self) {
        self.0.writer_state().send_replace(WriterState::Exited);
        self.0.lane_retirements().seal();
    }
}

/// Ack writer task. One per attached account. Receives `AckRequest`
/// messages on `rx` and durably persists the carried checkpoint via
/// the `CheckpointStore`. Notifies the control's checkpoint watch so
/// `pause()` / `checkpoint_now()` waiters wake on a real persisted
/// boundary. Exits when the channel closes (slot detach).
pub(crate) fn ack_writer(
    account_id: AccountId,
    store: impl Into<WriterStore>,
    control: SyncControl,
    coverage: Arc<PendingCoverage>,
    inbox: impl Into<WriterInbox>,
) -> impl Future<Output = ()> {
    let mut inbox = inbox.into();
    let owns_live_exposure = inbox
        .exposure_writer
        .take()
        .is_some_and(|writer| control.bind_exposure_writer(writer));
    // Arm before polling, so even dropping an unstarted writer seals
    // ingress attempts started through the already-bound control.
    let seal = SealAttempts(control.clone());
    STORE_PROGRESS.scope(
        (control.writer_state(), std::cell::Cell::new(0)),
        run_ack_writer(
            account_id,
            store,
            control,
            coverage,
            inbox,
            seal,
            owns_live_exposure,
        ),
    )
}

async fn run_ack_writer(
    account_id: AccountId,
    store: impl Into<WriterStore>,
    control: SyncControl,
    coverage: Arc<PendingCoverage>,
    inbox: WriterInbox,
    _seal_attempts: SealAttempts,
    owns_live_exposure: bool,
) {
    let WriterInbox {
        mut rx,
        verdicts,
        registry,
        exposure_writer: _,
    } = inbox;
    // Claimed before the first request is served, so nothing this writer does
    // runs without the fence. A store that refuses the claim leaves the writer
    // with no authority; dropping the inbox answers every caller
    // `ShuttingDown`. Aborting this task mid-claim is safe: the claim itself
    // runs detached and holds its account's claim admission until the store
    // answers, so a successor's claim cannot be overtaken by it
    // (`FencedStore::claim`).
    let store = match store.into() {
        WriterStore::Claimed(store) => store,
        WriterStore::Unclaimed(store) => match FencedStore::claim(store, &account_id).await {
            Ok(store) => Arc::new(store),
            Err(error) => {
                tracing::error!(target: "bifrost.sync.changes", account = ?account_id,
                    error = %error, "the checkpoint store refused the writer's attachment claim");
                return;
            }
        },
    };
    let retirement_control = control.clone();
    assert!(
        store
            .retirements
            .set(Arc::clone(control.lane_retirements()))
            .is_ok()
    );
    store.bind_snapshot(control.clone());
    // A recorded loss condemns its scope's backfill rows: out of the pause
    // snapshot under the ledger guard that records it.
    control
        .publication_ledger()
        .bind_backfill_snapshot(control.backfill_snapshot_forgetter());
    let mut writer = Writer {
        account_id,
        store,
        control,
        coverage,
        registry,
        provisional: ProvisionalRows::default(),
        repairs: RepairPairing::default(),
        ledger: None,
        owns_live_exposure,
        exposure_restored: false,
        pending_debt: Vec::new(),
        completed_backfills: HashMap::new(),
        acknowledged_rank: 0,
        backfill_permits: BackfillPermits::default(),
        latched_purges: HashSet::new(),
        latched_restarts: HashSet::new(),
        lineages: HashMap::new(),
        rebaseline: rebaseline::RebaselineState::default(),
    };
    // A posted verdict (see `Verdicts`) is served when the channel has
    // nothing ready, and whatever is left once it closes, so a verdict whose
    // flusher never ran is still applied before this attachment ends.
    //
    // A pending cut or a durable owed mark keeps its lane gated. If
    // nothing else posts or wakes again, the outstanding work arms a
    // timed retry with backoff: a recreated folder must start syncing once the
    // store recovers, not after the next detach. The deadline survives
    // ordinary requests and an expired one is served ahead of them.
    let mut retirement_retry = RetirementRetry::default();
    loop {
        let request = tokio::select! {
            biased;
            () = retirement_control.lane_retirements().posted() => {
                writer.drain_retirements(false).await;
                if writer.store.displaced() {
                    writer.stand_down();
                    return;
                }
                retirement_retry.after_drain(writer.retirements_unresolved());
                continue;
            },
            () = retirement_retry.expired(), if retirement_retry.armed() => {
                retirement_retry.fired();
                writer.drain_retirements(true).await;
                if writer.store.displaced() {
                    writer.stand_down();
                    return;
                }
                retirement_retry.after_drain(writer.retirements_unresolved());
                continue;
            },
            request = rx.recv() => match request {
                Some(request) => request,
                None => break,
            },
            () = verdicts.posted() => {
                // A woken post never starves the runtime: the synchronous
                // take below would otherwise keep serving ready work.
                tokio::task::consume_budget().await;
                match verdicts.next(&mut rx) {
                    Some(request) => request,
                    None => continue,
                }
            }
        };
        writer.dispatch(request).await;
        retirement_retry.after_drain(writer.retirements_unresolved());
        if writer.store.displaced() {
            writer.stand_down();
            return;
        }
    }
    retirement_control.lane_retirements().stop_admission();
    while let Some(request) = verdicts.take() {
        writer.dispatch(request).await;
        if writer.store.displaced() {
            writer.stand_down();
            return;
        }
    }
    if !writer.settle_final_discards().await {
        return;
    }
    writer.drain_retirements(false).await;
    if writer.store.displaced() {
        writer.stand_down();
        return;
    }
    writer.flush_owed_purges().await;
    if let Err(error) = writer.close_live_exposure().await {
        tracing::warn!(target: "bifrost.sync.changes", account = ?writer.account_id,
            error = %error, "detach: could not close the live exposure epoch");
    }
}

/// The timed retry of registered lane retirements a drain could not resolve.
struct RetirementRetry {
    deadline: Option<tokio::time::Instant>,
    delay: std::time::Duration,
}

impl RetirementRetry {
    const FIRST: std::time::Duration = std::time::Duration::from_secs(1);
    const MAX: std::time::Duration = std::time::Duration::from_secs(60);

    const fn armed(&self) -> bool {
        self.deadline.is_some()
    }

    async fn expired(&self) {
        if let Some(deadline) = self.deadline {
            tokio::time::sleep_until(deadline).await;
        } else {
            std::future::pending::<()>().await;
        }
    }

    const fn fired(&mut self) {
        self.deadline = None;
    }

    /// Arm (with the next backoff step) while work stays unresolved; an
    /// earlier deadline is kept, so fresh posts cannot postpone a retry.
    fn after_drain(&mut self, unresolved: bool) {
        if !unresolved {
            *self = Self::default();
        } else if self.deadline.is_none() {
            self.deadline = Some(tokio::time::Instant::now() + self.delay);
            self.delay = (self.delay * 2).min(Self::MAX);
        }
    }
}

impl Default for RetirementRetry {
    fn default() -> Self {
        Self {
            deadline: None,
            delay: Self::FIRST,
        }
    }
}

impl Writer {
    /// A later attachment claimed the account: this writer's authority is
    /// over. It returns without its drain or its purge flush (both would be
    /// refused, and its cached ledger must not be written into the
    /// successor's state). Dropping the inbox with the task answers every
    /// queued and later caller `ShuttingDown`. What it had not made durable is
    /// the successor's to rediscover, exactly as after a crash: the fence
    /// orders owners, it does not hand work over.
    fn stand_down(&self) {
        tracing::error!(target: "bifrost.sync.changes", account = ?self.account_id,
            "a later attachment claimed this account in the checkpoint store; the writer stops");
    }

    /// The writer's own last look at the outstanding discard requests, once
    /// its request channel has closed and the posted verdicts are served.
    /// Answers `false` when the writer stood down.
    ///
    /// `detach` sends copies of the requests it sees after awaiting the
    /// workers, but that one-shot copy misses a loss recorded after it: a
    /// worker aborted at the worker deadline can still be inside the
    /// synchronous send that records a refused publication, and a writer turn
    /// queued behind the copies can import debt that records one
    /// (`reopen_backfill_for_debt`). Rows past such a hole can already be
    /// durable - a scratch walk after a failed pre-retry delete, or a retained
    /// completion marker - so the request must still be acted on. This point
    /// orders both producers: every engine publisher holds a writer sender
    /// through its synchronous send, so the channel cannot have closed while
    /// one could still record, and every queued turn has been served. One
    /// snapshot is enough; the copies stay as the fallback for a writer whose
    /// channel a consumer call holds open until the deadline aborts it.
    ///
    /// Each copy goes through ordinary dispatch, so a request a reset or
    /// settlement already took, or one detach's copy already settled, is
    /// refused by its currency check rather than deleting again.
    async fn settle_final_discards(&mut self) -> bool {
        for request in self.coverage.outstanding_backfill_discards() {
            let scope = request.scope.clone();
            let (done, answer) = oneshot::channel();
            self.dispatch(WriterRequest::DiscardBackfillProgress { request, done })
                .await;
            if self.store.displaced() {
                self.stand_down();
                return false;
            }
            if let Ok(Err(error)) = answer.await {
                tracing::warn!(target: "bifrost.sync.backfill", account = ?self.account_id,
                    scope = ?scope, error = %error,
                    "could not drop the backfill rows of a walk that lost pages before \
                     detaching; a later attach may resume past them");
            }
        }
        true
    }

    /// One last attempt, after the queue drained, to make every purge mark
    /// this writer knows of durable before the attachment ends.
    ///
    /// A mark lives in this writer's ledger (or, before the ledger loaded, in
    /// `latched_purges`) until a ledger write lands. A store that refused
    /// every write of the reset that owed it, and no ledger write since, would
    /// otherwise hand the next attachment the condemned row with no mark: a
    /// provider-deleted folder's rows, or a restarted folder's rejected
    /// position. A store that recovered meanwhile is caught here. It runs
    /// inside the writer task, so teardown's exit witness (and its abort at
    /// the drain deadline) cover it, and it writes the CURRENT ledger, so a
    /// mark a committed clear or settle released is never written back.
    /// Rewriting an already-durable mark is harmless, and costs a write only
    /// at a detach while some purge is still owed.
    async fn flush_owed_purges(&mut self) {
        let first_load = self.ledger.is_none();
        if first_load {
            if self.latched_purges.is_empty() {
                return;
            }
            match self.store.get_ledger(&self.account_id).await {
                Ok(ledger) => self.ledger = Some(ledger),
                Err(error) => {
                    tracing::warn!(target: "bifrost.sync.changes", account = ?self.account_id,
                        error = %error, "detach: the debt ledger still cannot load; owed purges are lost");
                    return;
                }
            }
        }
        if let Err(error) = self.reconcile_checkpoint_write().await {
            tracing::warn!(target: "bifrost.sync.changes", account = ?self.account_id,
                error = %error, "detach: could not reconcile the last checkpoint write");
            return;
        }
        if first_load {
            self.unwind_staged_demands(None).await;
            if self.reconcile_checkpoint_write().await.is_err() {
                return;
            }
        }
        if let Err(error) = self.reconcile_reattach_aborts().await {
            tracing::warn!(target: "bifrost.sync.changes", account = ?self.account_id,
                error = %error, "detach: could not finish reattach rollback");
            return;
        }
        if let Err(error) = self.retry_cutover_confirmations().await {
            tracing::warn!(target: "bifrost.sync.reopen", account = ?self.account_id,
                error = %error, "detach: could not reconcile cutover confirmation");
            return;
        }
        self.merge_deferred_ledger_intent();
        let Some(ledger) = self.ledger.as_ref() else {
            return;
        };
        // An aborted reattach's demand rollback whose write was refused is
        // carried here too (`ProvisionalRows::rollback_unflushed`).
        if !self.provisional.rollback_unflushed
            && ledger.restart_intents.is_empty()
            && PurgeLane::ALL.iter().all(|lane| {
                ledger.purges_owed(*lane).is_empty() && ledger.retirements_owed(*lane).is_empty()
            })
        {
            return;
        }
        if let Err(error) = persist_ledger_only(&self.account_id, &self.store, ledger).await {
            tracing::warn!(target: "bifrost.sync.changes", account = ?self.account_id,
                error = %error, "detach: owed ledger work could not be made durable");
        }
    }
}

/// The error a change-cursor read answers when the deletion-purge gate in
/// front of it failed.
///
/// Attach and scoped recovery read `SchemaIncompatible` from that read as a
/// verdict about the cursor ROW and clear the account on it, and attach's
/// ledger bootstrap discards the ledger on `LedgerUnreadable`. A ledger the
/// writer could not decode, or a purge it could not settle, met here in the
/// middle of an attachment authorizes neither, so it reaches them as a plain
/// store failure. Only the bootstrap read, before any writer state exists,
/// may discard a ledger.
fn purge_read_error(error: Error) -> Error {
    match error {
        Error::SchemaIncompatible | Error::LedgerUnreadable(_) => Error::CheckpointStore(
            "the debt ledger is unreadable, so whether this scope owes a deletion purge is unknown"
                .into(),
        ),
        other => other,
    }
}

fn proves_backfill_completion(checkpoint: &BackfillCheckpoint) -> bool {
    crate::backfill::partitioner::BackfillKey::decode(&checkpoint.partition)
        .proves_completion(checkpoint.progress.items_done)
}

fn validate_backfill_selection(
    scope: &CursorScope,
    known_complete: bool,
    selected: Option<&BackfillCheckpoint>,
) -> Result<(), Error> {
    if selected.is_some_and(|checkpoint| checkpoint.scope != *scope)
        || known_complete && !selected.is_some_and(proves_backfill_completion)
    {
        return Err(Error::CheckpointStore(
            "backfill resume selection contradicts a durable completion; use backfill_checkpoint_is_later".into(),
        ));
    }
    Ok(())
}

/// A writer-issued permit for one consumer backfill attempt on one scope.
///
/// Opaque to consumers; it lives inside the `BackfillCheckpointWriter` that
/// `SyncEngine::backfill_checkpoint_writer` returns. It is bound to the writer
/// that issued it through the channel the helper holds, so a detach ends it
/// (`ShuttingDown`) and no permit outlives its attachment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BackfillPermit {
    /// The issuing writer's account. The helper takes its `account_id` from
    /// here, so a standalone caller cannot label one account's writer with
    /// another account's id.
    pub(crate) account: AccountId,
    scope: CursorScope,
    issued: u64,
    generation: crate::LaneGeneration,
    /// The scope's undelivered-page watermark the resume position was
    /// validated against. A loss recorded after it condemns the rows the
    /// attempt read, so a persist under a permit whose watermark moved is
    /// refused, as a walk whose baseline moved is poisoned.
    loss_baseline: crate::cursor::UndeliveredMark,
}

impl BackfillPermit {
    pub(crate) fn generation(&self) -> crate::LaneGeneration {
        self.generation
    }

    pub(crate) fn loss_baseline(&self) -> crate::cursor::UndeliveredMark {
        self.loss_baseline
    }
}

/// Which consumer backfill permits are still current.
///
/// A permit is revoked by any deletion of its scope's backfill rows admitted
/// after it was issued: a provider-deletion reset, a lost-page discard that
/// actually deletes, or an account clear. Fence readings cannot answer this.
/// They are publication cutoffs, and a bounded discard's two passes can leave
/// `fenced_backfill` where it was across a real delete. A scope restart or
/// disable deletes no backfill rows, so it revokes nothing unless it carries a
/// recorded loss into a purge mark (`carry_backfill_loss`). A loss recorded
/// with no deletion yet is answered by the permit's watermark, not here.
///
/// Revocation is recorded when the destructive operation is ADMITTED, before
/// its first await, whatever the store then answers: a delete that failed
/// halfway has still invalidated what the attempt read.
#[derive(Debug, Default)]
struct BackfillPermits {
    issued: u64,
    deleted: HashMap<CursorScope, u64>,
    account_deleted: u64,
}

impl BackfillPermits {
    fn issue(
        &mut self,
        account: AccountId,
        scope: CursorScope,
        loss_baseline: crate::cursor::UndeliveredMark,
        generation: crate::LaneGeneration,
    ) -> BackfillPermit {
        BackfillPermit {
            account,
            scope,
            issued: self.issued,
            generation,
            loss_baseline,
        }
    }

    fn revoke_scope(&mut self, scope: &CursorScope) {
        self.issued += 1;
        self.deleted.insert(scope.clone(), self.issued);
    }

    fn revoke_account(&mut self) {
        self.issued += 1;
        self.account_deleted = self.issued;
        // Every scope's permit is now judged by the account stamp, which is
        // newer than any entry here, so the map can be emptied.
        self.deleted.clear();
    }

    fn is_current(&self, permit: &BackfillPermit) -> bool {
        let last = self
            .deleted
            .get(&permit.scope)
            .copied()
            .unwrap_or(0)
            .max(self.account_deleted);
        last <= permit.issued
    }
}

/// The sole custodian of an attachment's durable ledger and row ownership.
struct Writer {
    account_id: AccountId,
    store: Arc<FencedStore>,
    control: SyncControl,
    coverage: Arc<PendingCoverage>,
    /// The attachment's live cursor registry, the source of each scope's
    /// current lifecycle epoch. `None` only for a writer built without one (a
    /// bare receiver in tests), which then sees every scope at the initial
    /// epoch.
    registry: Option<Arc<crate::cursor::CursorRegistry>>,
    provisional: ProvisionalRows,
    repairs: RepairPairing,
    ledger: Option<crate::cursor::DebtLedger>,
    owns_live_exposure: bool,
    exposure_restored: bool,
    // Positive evidence for the generation that earned it. A resume read
    // can detect broken ordering without another store read.
    completed_backfills: HashMap<CursorScope, crate::LaneGeneration>,
    /// The highest backfill delivery rank a fresh commit has vouched for
    /// (`PendingCoverage::rank_numbered_send`): the acknowledged-page count's
    /// frontier. One value for the attachment, raised only by the serial ack
    /// path, so it is bounded and needs no reset or discard handling.
    acknowledged_rank: u64,
    backfill_permits: BackfillPermits,
    /// Purges dequeued while the ledger is unavailable, owed into it after
    /// load or reconciliation, one entry per lane still owed. See
    /// `DebtLedger::purges_owed`.
    latched_purges: HashSet<(CursorScope, PurgeLane)>,
    latched_restarts: HashSet<CursorScope>,
    /// In-memory rebaseline settlement state of this incarnation: the
    /// remembered projection verdict, repaired-child anchors and the End
    /// issuances still settleable (`rebaseline`).
    rebaseline: rebaseline::RebaselineState,
    /// Durable scope lineages this writer has read or begun, mirrored into
    /// `coverage`. A scope absent here is not known: the next question about
    /// it reads the store. See `crate::cursor::lineage`.
    lineages: HashMap<CursorScope, Option<crate::cursor::ScopeLineage>>,
    // Retain debt even if loading or writing the authoritative ledger fails.
    // Each report keeps its identity, so the ledger it finally reaches can
    // tell it from a copy another door already admitted.
    pending_debt: Vec<crate::cursor::coverage::StampedReport>,
}

impl Writer {
    /// The scope's current lifecycle epoch (see `Writer::registry`).
    fn lifecycle_epoch(&self, scope: &CursorScope) -> crate::cursor::LifecycleEpoch {
        self.registry
            .as_ref()
            .map_or_else(crate::cursor::LifecycleEpoch::initial, |registry| {
                registry.lifecycle_epoch(scope)
            })
    }

    fn latch_purge(&mut self, request: &WriterRequest) {
        if let WriterRequest::ResetScope { scope, kind, .. } = request {
            if *kind == ScopeReset::Deletion {
                self.backfill_permits.revoke_scope(scope);
                self.latched_purges
                    .insert((scope.clone(), PurgeLane::Backfill));
            }
            if *kind != ScopeReset::Disable {
                self.latched_purges
                    .insert((scope.clone(), PurgeLane::Change));
            }
        }
    }

    fn merge_deferred_ledger_intent(&mut self) {
        let Some(ledger) = self.ledger.as_mut() else {
            return;
        };
        for (scope, lane) in self.latched_purges.drain() {
            self.store.accrue(ledger).owe_purge(&scope, lane);
            if lane == PurgeLane::Change
                && let Some(row) = self.provisional.rows.get_mut(&scope)
            {
                row.refused = true;
                row.reset_condemned = true;
            }
        }
        for scope in self.latched_restarts.drain() {
            self.store
                .accrue(ledger)
                .put_rebaseline_demand(crate::RebaselineDemand::new(
                    crate::RebaselineTarget::Scope(scope),
                    crate::RebaselineReason::RestartScope,
                ));
        }
        if self.pending_debt.is_empty() {
            return;
        }
        let now = jiff::Timestamp::now().as_second();
        for stamped in self.pending_debt.drain(..) {
            self.store.accrue(ledger).ingest_debt_only(&stamped, now);
        }
    }

    async fn refuse_without_ledger(&mut self, request: WriterRequest, error: Error) {
        if let WriterRequest::ResetScope {
            scope,
            kind: ScopeReset::Restart,
            ..
        } = &request
        {
            self.latched_restarts.insert(scope.clone());
            // Condemn the walk before answering the refusal. A late ack must
            // not put its position back when the store recovers.
            self.control.forget_lanes_durable(scope, true, false);
            let debt = self.coverage.invalidate_scope(scope);
            self.pending_debt.extend(debt.reports);
            if reset::take_reset_backfill_loss(
                &self.coverage,
                &self.control,
                &mut self.backfill_permits,
                scope,
            ) {
                self.latched_purges
                    .insert((scope.clone(), PurgeLane::Backfill));
            }
        }
        if let WriterRequest::ReattachAbort { attempt, .. } = &request {
            self.provisional.pending_aborts.insert(*attempt);
        }
        if let WriterRequest::ReattachCommit { attempt, .. } = &request {
            self.provisional.pending_cutovers.insert(*attempt);
        }
        if let WriterRequest::Ack(req) = request {
            // A valid ack releases its boundary even when the ledger cannot
            // be used. Validate before retiring: a sibling token owns no part
            // of this request's boundary.
            let answer = match acknowledge::validate_ack_request(&self.coverage, &req) {
                Err(rejection) => rejection,
                Ok(()) => {
                    self.control.retire_publication(req.publication);
                    Error::AckStore(Box::new(error))
                }
            };
            acknowledge::record_ack_error(&answer);
            if let Some(done) = req.complete {
                let _ = done.send(Err(answer));
            }
        } else {
            request.reject_unloaded(error, &mut self.pending_debt).await;
        }
    }

    /// The schema verdict over the listed scopes' stored change rows (see
    /// `WriterRequest::InspectChangeRows`). A row the store cannot decode, or
    /// whose envelope fails classification, is unreadable; any other read
    /// failure is the answer, as a failed preflight read is.
    async fn inspect_change_rows(&self, scopes: &[CursorScope]) -> Result<bool, Error> {
        for scope in scopes {
            match self.store.read_change_lane(&self.account_id, scope).await {
                Ok(lane) => {
                    if lane.checkpoint.as_ref().is_some_and(|cursor| {
                        crate::engine_errors::classify_envelope(
                            cursor,
                            crate::engine_errors::CursorOrigin::Stored,
                            bifrost_types::AccountOperation::EstablishCursor,
                            scope,
                        )
                        .is_err()
                    }) {
                        return Ok(true);
                    }
                }
                Err(Error::SchemaIncompatible) => return Ok(true),
                Err(error) => return Err(error),
            }
        }
        Ok(false)
    }

    async fn dispatch(&mut self, request: WriterRequest) {
        // Ahead of the ledger load, deliberately: see the request.
        let request = match request {
            WriterRequest::InspectChangeRows { scopes, done } => {
                let _ = done.send(self.inspect_change_rows(&scopes).await);
                return;
            }
            request => request,
        };
        let first_load = self.ledger.is_none();
        if first_load {
            // A deletion or restart still owes a purge when the ledger
            // cannot load. Its intent follows the first successful load.
            self.latch_purge(&request);
            match self.store.get_ledger(&self.account_id).await {
                Ok(ledger) => {
                    self.ledger = Some(ledger);
                    self.merge_deferred_ledger_intent();
                    // Standalone controls start with a fresh allocator. Walks
                    // issued after this load must be able to settle restored debt.
                    if let Some(ledger) = &self.ledger {
                        self.coverage
                            .raise_generation_floor(ledger.latest_generation());
                    }
                }
                Err(error) => {
                    tracing::error!(target: "bifrost.sync.changes", account = ?self.account_id,
                        error = %error, "failed to load debt ledger; refusing ledger-dependent requests");
                    // The latch is memory only and dies with the attachment,
                    // so the deletion's rows are deleted now if the store lets
                    // them be: deleting needs no ledger, and a row that is
                    // gone needs no mark. A lane whose delete lands leaves the
                    // latch; the rest is owed at the first load.
                    if let WriterRequest::ResetScope {
                        scope,
                        kind: ScopeReset::Deletion,
                        ..
                    } = &request
                    {
                        if self
                            .store
                            .retire_current(&self.account_id, scope, PurgeLane::Backfill)
                            .await
                            .is_ok()
                        {
                            self.completed_backfills.remove(scope);
                            self.latched_purges
                                .remove(&(scope.clone(), PurgeLane::Backfill));
                        }
                        if self
                            .store
                            .retire_current(&self.account_id, scope, PurgeLane::Change)
                            .await
                            .is_ok()
                        {
                            self.latched_purges
                                .remove(&(scope.clone(), PurgeLane::Change));
                        }
                    }
                    self.refuse_without_ledger(request, error).await;
                    return;
                }
            }
        }
        if let Err(error) = self.reconcile_checkpoint_write().await {
            self.latch_purge(&request);
            self.refuse_without_ledger(request, error).await;
            return;
        }
        if first_load {
            self.unwind_staged_demands(None).await;
            // Rollback is sticky even if its store write was refused. Resolve
            // that reply before dispatch starts another ledger write.
            if let Err(error) = self.reconcile_checkpoint_write().await {
                self.refuse_without_ledger(request, error).await;
                return;
            }
        }
        if let Err(error) = self.reconcile_reattach_aborts().await {
            self.latch_purge(&request);
            self.refuse_without_ledger(request, error).await;
            return;
        }
        if let Err(error) = self.retry_cutover_confirmations().await {
            self.latch_purge(&request);
            self.refuse_without_ledger(request, error).await;
            return;
        }
        self.merge_deferred_ledger_intent();
        if let Err(error) = self.restore_live_exposure().await {
            self.refuse_without_ledger(request, error).await;
            return;
        }
        self.coverage.retain_rebaseline_cutovers(
            self.ledger.as_ref().expect("ledger loaded before dispatch"),
        );
        match request {
            WriterRequest::Ack(req) => self.ack(req).await,
            WriterRequest::ArmLiveExposure { scope, done } => {
                let _ = done.send(self.arm_live_exposure(scope).await);
            }
            WriterRequest::RecordCheckpoint {
                checkpoint,
                lane_generation,
                done,
            } => {
                let _ = done.send(
                    self.record_value_checkpoint(checkpoint, lane_generation)
                        .await,
                );
            }
            WriterRequest::ReattachInsert {
                generation,
                attempt,
                epoch,
                cursor,
                lineage,
                birth_tag,
                done,
            } => {
                if let Some(refusal) = self.lineage_mismatch(&cursor.scope, lineage).await {
                    let _ = done.send(Err(refusal));
                } else {
                    self.reattach_insert(attempt, epoch, cursor, generation, birth_tag, done)
                        .await;
                }
            }
            WriterRequest::LoadLineage { scope, done } => {
                let _ = done.send(self.lineage_of(&scope).await);
            }
            WriterRequest::BeginLineage {
                scope,
                generation,
                delete_change_cursor,
                expected_fence,
                authority,
                done,
            } => {
                self.begin_lineage(
                    scope,
                    generation,
                    delete_change_cursor,
                    expected_fence,
                    authority,
                    done,
                )
                .await;
            }
            WriterRequest::RecordBarrier {
                incident,
                stamp,
                done,
            } => {
                self.record_barrier(incident, &stamp, done).await;
            }
            WriterRequest::CrossWaivedBarriers {
                report,
                generation,
                stamp,
                done,
            } => {
                self.cross_waived_barriers(report, generation, &stamp, done)
                    .await;
            }
            WriterRequest::ScopeBarrierBlocked { scope, done } => {
                self.scope_barrier_blocked(scope, done).await;
            }
            WriterRequest::ApplyRepair {
                resolutions,
                publication,
                done,
            } => self.apply_repair(resolutions, publication, done).await,
            WriterRequest::AcknowledgePublication { publication, done } => {
                self.acknowledge_publication(publication, done).await;
            }
            WriterRequest::DeliverRebaselineEnd { end, done } => {
                let _ = done.send(self.deliver_rebaseline_end(end).await);
            }
            WriterRequest::ReevaluateRebaseline { done } => {
                let _ = done.send(self.reevaluate_rebaseline().await);
            }
            WriterRequest::RecordDebt { stamped, done } => self.record_debt(stamped, done).await,
            WriterRequest::OperatorDecision {
                key,
                decision,
                done,
            } => self.operator_decision(key, decision, done).await,
            WriterRequest::ReattachAbort { attempt, done } => {
                match self.reattach_abort(attempt).await {
                    Ok(()) => {
                        let _ = done.send(());
                    }
                    Err(_) => {
                        self.provisional.pending_aborts.insert(attempt);
                    }
                }
            }
            WriterRequest::ReattachCommit { attempt, admitted } => {
                self.reattach_commit(attempt, &admitted).await;
            }
            WriterRequest::ReattachConfirm {
                attempt,
                scope,
                done,
            } => {
                self.reattach_confirm(attempt, &scope);
                let _ = done.send(());
            }
            WriterRequest::EnsureRebaselineDemand {
                scope,
                fence,
                reason,
                attempt,
                done,
            } => {
                let _ = done.send(
                    self.ensure_rebaseline_demand(scope, fence, reason, attempt)
                        .await,
                );
            }
            WriterRequest::PrepareSelectionResets {
                attempt,
                scopes,
                done,
            } => {
                let _ = done.send(self.prepare_selection_resets(attempt, scopes).await);
            }
            WriterRequest::PrepareTopology {
                transition,
                listed,
                done,
            } => {
                let _ = done.send(self.prepare_topology(transition, &listed).await);
            }
            WriterRequest::ActivateTopology { done } => {
                let _ = done.send(self.activate_topology().await);
            }
            WriterRequest::AckTopology {
                token,
                verdict,
                done,
            } => {
                let _ = done.send(self.ack_topology(token, verdict).await);
            }
            WriterRequest::RecordRestartIntent { scope, fence, done } => {
                let _ = done.send(self.record_restart_intent(&scope, &fence).await);
            }
            WriterRequest::GetLedger { done } => self.get_ledger(done).await,
            WriterRequest::GetBackfill { scope, done } => self.get_backfill(scope, done).await,
            WriterRequest::GetChangeCursor {
                scope,
                claim_for,
                done,
            } => {
                let read = self.get_change_cursor(scope, claim_for).await;
                let _ = done.send(
                    read.map(|lane| lane.checkpoint)
                        .map_err(ChangeRead::into_error),
                );
            }
            WriterRequest::GetChangeCursorClassified {
                scope,
                claim_for,
                done,
            } => {
                let _ = done.send(self.get_change_cursor(scope, claim_for).await);
            }
            WriterRequest::PersistEstablished {
                cursor,
                stamp,
                generation,
                row_tag,
                done,
            } => {
                self.persist_established(cursor, stamp, generation, row_tag, done)
                    .await;
            }
            WriterRequest::AdoptSaved {
                scope,
                receipts,
                done,
            } => {
                let _ = done.send(self.adopt_saved(&scope, receipts).await);
            }
            WriterRequest::ClassifySaved {
                scope,
                receipts,
                done,
            } => {
                let _ = done.send(self.classify_saved(&scope, receipts).await);
            }
            WriterRequest::InspectChangeRows { scopes, done } => {
                let _ = done.send(self.inspect_change_rows(&scopes).await);
            }
            WriterRequest::IssueBackfillPermit { scope, done } => {
                self.issue_backfill_permit(scope, done).await;
            }
            WriterRequest::PersistBackfill {
                permit,
                checkpoint,
                done,
            } => {
                self.persist_backfill(permit, checkpoint, done).await;
            }
            WriterRequest::DiscardBackfillProgress { request, done } => {
                self.discard_backfill_progress(request, done).await;
            }
            WriterRequest::ResetAccountForSchemaRecovery { done } => {
                self.reset_account_for_schema_recovery(done).await;
            }
            WriterRequest::ResetScope { scope, kind, done } => {
                self.reset_scope(scope, kind, done).await;
            }
        }
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod repair_publication_tests;

#[cfg(test)]
mod permit_loss_tests;

#[cfg(test)]
mod lineage_snapshot_tests;

#[cfg(test)]
mod walk_whole_tests;

#[cfg(test)]
mod establishment_tests;
