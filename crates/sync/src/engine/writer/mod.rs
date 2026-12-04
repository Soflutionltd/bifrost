//! The account's single durable ack writer and its handle.

use crate::control::SyncControl;
use crate::cursor::store::{CheckpointTransition, DynCheckpointStore};
use crate::cursor::{ClaimLookup, PendingCoverage, PurgeLane};
use crate::error::Error;
use bifrost_types::{AccountId, BackfillCheckpoint, ChangeCursor, Checkpoint, CursorScope};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};

mod acknowledge;
mod handle;
mod ledger_ops;
mod lineage;
mod protocol;
mod provisional;
mod repair;
mod reset;
use crate::{AckOutcome, AckRejection, CompletionRefusal};

pub(crate) use handle::WeakWriter;
pub use handle::WriterHandle;
pub(crate) use handle::WriterInbox;
use ledger_ops::persist_ledger_only;
pub(crate) use protocol::{
    AckRequest, BeginFailure, ChangeRead, DiscardReply, EstablishedStamp, OperatorDecision,
    ReattachClaim, ScopeReset, WriterRequest,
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

/// Ack writer task. One per attached account. Receives `AckRequest`
/// messages on `rx` and durably persists the carried checkpoint via
/// the `CheckpointStore`. Notifies the control's checkpoint watch so
/// `pause()` / `checkpoint_now()` waiters wake on a real persisted
/// boundary. Exits when the channel closes (slot detach).
pub(crate) async fn ack_writer(
    account_id: AccountId,
    store: Arc<DynCheckpointStore>,
    control: SyncControl,
    coverage: Arc<PendingCoverage>,
    inbox: impl Into<WriterInbox>,
) {
    let WriterInbox {
        mut rx,
        verdicts,
        registry,
    } = inbox.into();
    let mut writer = Writer {
        account_id,
        store,
        control,
        coverage,
        registry,
        provisional: ProvisionalRows::default(),
        repairs: RepairPairing::default(),
        ledger: None,
        pending_debt: Vec::new(),
        completed_backfills: HashSet::new(),
        backfill_permits: BackfillPermits::default(),
        latched_purges: HashSet::new(),
        lineages: HashMap::new(),
    };
    // A posted verdict (see `Verdicts`) is served when the channel has
    // nothing ready, and whatever is left once it closes, so a verdict whose
    // flusher never ran is still applied before this attachment ends.
    loop {
        let request = tokio::select! {
            biased;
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
    }
    while let Some(request) = verdicts.take() {
        writer.dispatch(request).await;
    }
    writer.flush_owed_purges().await;
}

impl Writer {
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
        if self.ledger.is_none() {
            if self.latched_purges.is_empty() {
                return;
            }
            match self.store.get_ledger(&self.account_id).await {
                Ok(mut ledger) => {
                    // The same union `dispatch` makes at the first load.
                    for (scope, lane) in self.latched_purges.drain() {
                        ledger.owe_purge(&scope, lane);
                    }
                    let now = jiff::Timestamp::now().as_second();
                    for (report, generation) in self.pending_debt.drain(..) {
                        ledger.accrue().ingest_debt_only(&report, generation, now);
                    }
                    self.ledger = Some(ledger);
                }
                Err(error) => {
                    tracing::warn!(target: "bifrost.sync.changes", account = ?self.account_id,
                        error = %error, "detach: the debt ledger still cannot load; owed purges are lost");
                    return;
                }
            }
        }
        let Some(ledger) = self.ledger.as_ref() else {
            return;
        };
        if PurgeLane::ALL
            .iter()
            .all(|lane| ledger.purges_owed(*lane).is_empty())
        {
            return;
        }
        if let Err(error) = persist_ledger_only(&self.account_id, &self.store, ledger).await {
            tracing::warn!(target: "bifrost.sync.changes", account = ?self.account_id,
                error = %error, "detach: owed purge marks could not be made durable");
        }
    }
}

/// The error a change-cursor read answers when the deletion-purge gate in
/// front of it failed.
///
/// Attach and scoped recovery read `SchemaIncompatible` from that read as a
/// verdict about the cursor ROW and clear the account on it. A ledger the
/// writer could not decode, or a purge it could not settle, says nothing
/// about the row, so it must not reach them in that shape.
fn purge_read_error(error: Error) -> Error {
    match error {
        Error::SchemaIncompatible => Error::CheckpointStore(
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
    /// The scope's undelivered-page watermark the resume position was
    /// validated against. A loss recorded after it condemns the rows the
    /// attempt read, so a persist under a permit whose watermark moved is
    /// refused, as a walk whose baseline moved is poisoned.
    loss_baseline: crate::cursor::UndeliveredMark,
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
    ) -> BackfillPermit {
        BackfillPermit {
            account,
            scope,
            issued: self.issued,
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
    store: Arc<DynCheckpointStore>,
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
    // Positive evidence only, forgotten after rows are successfully deleted. Lets a
    // resume read detect a broken store ordering without another store read.
    completed_backfills: HashSet<CursorScope>,
    backfill_permits: BackfillPermits,
    /// Provider deletions dequeued before the ledger loaded, owed into it at
    /// the first successful load, one entry per lane still owed. See
    /// `DebtLedger::purges_owed`.
    latched_purges: HashSet<(CursorScope, PurgeLane)>,
    /// Durable scope lineages this writer has read or begun, mirrored into
    /// `coverage`. A scope absent here is not known: the next question about
    /// it reads the store. See `crate::cursor::lineage`.
    lineages: HashMap<CursorScope, Option<crate::cursor::ScopeLineage>>,
    // Retain debt even if loading or writing the authoritative ledger fails.
    pending_debt: Vec<(
        bifrost_types::InventoryCoverageReport,
        crate::cursor::WalkGeneration,
    )>,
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

    async fn dispatch(&mut self, request: WriterRequest) {
        if self.ledger.is_none() {
            // A provider deletion dequeued while the ledger cannot be read is
            // rejected below, but what it revokes and owes is latched now: the
            // attempts that read the deleted folder's rows are stale whatever
            // the store answers, and the purge is owed from the moment the
            // deletion is known.
            if let WriterRequest::ResetScope {
                scope,
                kind: ScopeReset::Deletion,
                ..
            } = &request
            {
                self.backfill_permits.revoke_scope(scope);
                for lane in PurgeLane::ALL {
                    self.latched_purges.insert((scope.clone(), lane));
                }
            }
            // A restart refused here condemned its change row all the same.
            // Latched so the first load carries the mark: otherwise a later
            // ledger write of this attachment would land without it, and a
            // detach before the restart's retry would hand the next attachment
            // the row to resume.
            if let WriterRequest::ResetScope {
                scope,
                kind: ScopeReset::Restart,
                ..
            } = &request
            {
                self.latched_purges
                    .insert((scope.clone(), PurgeLane::Change));
            }
            match self.store.get_ledger(&self.account_id).await {
                Ok(mut ledger) => {
                    // A union: the latch adds what this attachment owes, and
                    // an absent latch entry is no authority to clear a mark
                    // the loaded ledger already holds durably.
                    for (scope, lane) in self.latched_purges.drain() {
                        ledger.owe_purge(&scope, lane);
                    }
                    for (report, generation) in self.pending_debt.drain(..) {
                        ledger.accrue().ingest_debt_only(
                            &report,
                            generation,
                            jiff::Timestamp::now().as_second(),
                        );
                    }
                    // Standalone controls start with a fresh allocator. Walks
                    // issued after this load must be able to settle restored debt.
                    self.coverage
                        .raise_generation_floor(ledger.latest_generation());
                    self.ledger = Some(ledger);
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
                            .delete_backfill(&self.account_id, scope)
                            .await
                            .is_ok()
                        {
                            self.completed_backfills.remove(scope);
                            self.latched_purges
                                .remove(&(scope.clone(), PurgeLane::Backfill));
                        }
                        if self
                            .store
                            .delete_change_cursor(&self.account_id, scope)
                            .await
                            .is_ok()
                        {
                            self.latched_purges
                                .remove(&(scope.clone(), PurgeLane::Change));
                        }
                    }
                    // An acknowledgement that names its publication is a
                    // valid ack whose write failed, so it retires that
                    // publication exactly as `Writer::ack` does on a store
                    // failure: the consumer took delivery, and leaving it
                    // pending would gate every later pause / checkpoint_now on
                    // a ledger that may never load. Validation comes first, so
                    // a receipt naming a sibling is rejected and retires
                    // nothing; retirement precedes the reply.
                    if let WriterRequest::Ack(req) = request {
                        let answer = match acknowledge::validate_ack_request(&self.coverage, &req) {
                            Err(rejection) => rejection,
                            Ok(()) => {
                                self.control.retire_publication(req.publication);
                                Error::AckStore(Box::new(error))
                            }
                        };
                        if let Some(done) = req.complete {
                            let _ = done.send(Err(answer));
                        }
                        return;
                    }
                    request.reject_unloaded(error, &mut self.pending_debt).await;
                    return;
                }
            }
        }
        match request {
            WriterRequest::Ack(req) => self.ack(req).await,
            WriterRequest::ReattachInsert {
                attempt,
                epoch,
                cursor,
                lineage,
                done,
            } => {
                if let Some(refusal) = self.lineage_mismatch(&cursor.scope, lineage).await {
                    let _ = done.send(Err(refusal));
                } else {
                    self.reattach_insert(attempt, epoch, cursor, done).await;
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
                done,
            } => {
                self.begin_lineage(
                    scope,
                    generation,
                    delete_change_cursor,
                    expected_fence,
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
            WriterRequest::RecordDebt {
                report,
                generation,
                done,
            } => self.record_debt(report, generation, done).await,
            WriterRequest::OperatorDecision {
                key,
                decision,
                done,
            } => self.operator_decision(key, decision, done).await,
            WriterRequest::ReattachAbort { attempt, done } => {
                self.reattach_abort(attempt, done).await;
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
            WriterRequest::GetLedger { done } => self.get_ledger(done).await,
            WriterRequest::GetBackfill { scope, done } => self.get_backfill(scope, done).await,
            WriterRequest::GetChangeCursor {
                scope,
                claim_for,
                done,
            } => {
                let read = self.get_change_cursor(scope, claim_for).await;
                let _ = done.send(read.map_err(ChangeRead::into_error));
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
                done,
            } => {
                self.persist_established(cursor, stamp, done).await;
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
