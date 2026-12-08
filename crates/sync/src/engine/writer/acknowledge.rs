//! Writer operations: acknowledge.

use super::*;

use crate::telemetry::{backfill_pages_acknowledged, checkpoint_decision};

pub(super) fn record_ack_error(error: &Error) {
    checkpoint_decision(if matches!(error, Error::AckRejected(_)) {
        "rejected"
    } else {
        "store_failure"
    });
}

impl Writer {
    /// A change receipt another attachment minted (a consumer's saved token
    /// handed to attach, or one replayed across a detach). Such a receipt
    /// writes no position (see `persist_ack_request`); only its debt lands.
    fn foreign_change_receipt(&self, req: &AckRequest) -> bool {
        matches!(req.checkpoint, Checkpoint::Change(_))
            && !self.coverage.minted_here(&req.publication)
    }

    /// Acknowledge a foreign change receipt while its change lane awaits a
    /// retirement: import its debt and withhold its position, as the
    /// ordinary path does for every foreign change receipt.
    ///
    /// The retirement gate fences positions, not debt: a lane invalidation
    /// leaves the ledger as it is, and a foreign receipt's debt is imported
    /// across reset and discard fences on the ordinary path too. Refusing it
    /// here as a store failure failed the whole attach over one folder whose
    /// history was being retired, and a live acknowledgement lost the only
    /// record of an object a departed attachment could not fetch; an
    /// enterprise user expects the mailbox to open and that message to
    /// arrive. Nothing here reads the gated row or claims coverage: the
    /// receipt's own reports are replayed with no proof, which is what every
    /// foreign arm of the claim lookup imports. A retired lineage is refused
    /// first, as on the ordinary path, since its debt names objects of
    /// another identity epoch.
    async fn ack_foreign_debt(&mut self, req: AckRequest) {
        let refusal = match self
            .lineage_mismatch(&req.scope, req.publication.1.lineage)
            .await
        {
            Some(Error::Superseded) => Some(Error::AckRejected(AckRejection::RetiredLineage)),
            Some(error) => Some(Error::AckStore(Box::new(error))),
            None => None,
        };
        let answer = match refusal {
            Some(error) => Err(error),
            None => {
                let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
                if import_foreign_change_debt(&self.store, &self.coverage, ledger, &req) {
                    self.control.forget_lanes_durable(&req.scope, false, true);
                }
                tracing::warn!(
                    target: "bifrost.sync.changes",
                    account = ?self.account_id,
                    scope = ?req.scope,
                    "a prior attachment's change receipt reached a lane awaiting its \
                     retirement; its debt is kept and its position withheld"
                );
                persist_ledger_only(&self.account_id, &self.store, ledger)
                    .await
                    .map(|()| AckOutcome::Withheld(CompletionRefusal::Unvouchable))
                    .map_err(|error| Error::AckStore(Box::new(error)))
            }
        };
        match &answer {
            Ok(_) => record_withheld(CompletionRefusal::Unvouchable),
            Err(error) => record_ack_error(error),
        }
        // Retired as the ordinary path retires a withheld or failed one; a
        // rejection retires nothing.
        if !matches!(answer, Err(Error::AckRejected(_))) {
            self.control.retire_publication(req.publication);
        }
        if let Some(done) = req.complete {
            let _ = done.send(answer);
        }
    }

    pub(super) async fn ack(&mut self, req: AckRequest) {
        // The request is checked against itself first: scope, envelope, and
        // whether the receipt names exactly this checkpoint of this account.
        // Every refusal from here on retires the publication it names, so it
        // must name the publication being acknowledged; a receipt from one
        // lane presented with another lane's checkpoint names a live SIBLING,
        // and retiring that would free its capacity on the strength of a
        // request the ledger would refuse. Such a request is rejected and
        // retires nothing.
        if let Err(error) = validate_ack_request(&self.coverage, &req) {
            record_ack_error(&error);
            tracing::warn!(
                target: "bifrost.sync.changes",
                account = ?self.account_id,
                scope = ?req.scope,
                error = %error,
                "ack: acknowledgement refused before any durable write"
            );
            if let Some(done) = req.complete {
                let _ = done.send(Err(error));
            }
            return;
        }
        // Capture the window before lane admission. A classified cut can
        // clear it in memory while this turn is still preparing its write.
        let establishment_row = matches!(req.checkpoint, Checkpoint::Change(_))
            && self
                .coverage
                .establishment_covers(&req.scope, &req.publication);
        let control = self.control.clone();
        let retirements = control.lane_retirements();
        let lane = match &req.checkpoint {
            Checkpoint::Change(_) => PurgeLane::Change,
            Checkpoint::Backfill(_) => PurgeLane::Backfill,
            _ => unreachable!("checkpoint kind validated before admission"),
        };
        let admission = match retirements.admit(&req.scope, &[lane]) {
            Ok(admission) => admission,
            Err(Error::LaneRetirementPending) if self.foreign_change_receipt(&req) => {
                self.ack_foreign_debt(req).await;
                return;
            }
            Err(error) => {
                checkpoint_decision("store_failure");
                self.control.retire_publication(req.publication);
                if let Some(done) = req.complete {
                    let _ = done.send(Err(Error::AckStore(Box::new(error))));
                }
                return;
            }
        };
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
        if ledger.owed_retirement(&req.scope, lane).is_some()
            && let Err(error) = super::reset::settle_purge(
                &self.account_id,
                &self.store,
                ledger,
                &mut self.completed_backfills,
                &mut self.provisional.rows,
                &req.scope,
                lane,
            )
            .await
        {
            if matches!(error, Error::LaneRetirementPending) && self.foreign_change_receipt(&req) {
                self.ack_foreign_debt(req).await;
                return;
            }
            checkpoint_decision("store_failure");
            self.control.retire_publication(req.publication);
            if let Some(done) = req.complete {
                let _ = done.send(Err(Error::AckStore(Box::new(error))));
            }
            return;
        }
        // A publication of a retired lineage is refused before anything reads
        // its claim or the ledger, whether it was minted by this attachment or
        // replayed from an earlier one: its position describes rows a lineage
        // begin deleted and the consumer was told to sweep. Nothing is retired
        // either, as for every rejection: the begin already retired what this
        // attachment had outstanding for the scope.
        //
        // Only a scope that can announce can have a lineage (a folder, see
        // `crate::cursor::lineage::announced_membership`); `lineage_mismatch`
        // asks the store about no other scope, so a provider without identity
        // generations gains no new store read on its acknowledgement path.
        let refusal = match self
            .lineage_mismatch(&req.scope, req.publication.1.lineage)
            .await
        {
            Some(Error::Superseded) => Some(Error::AckRejected(AckRejection::RetiredLineage)),
            Some(error) => Some(Error::AckStore(Box::new(error))),
            None => None,
        };
        if let Some(error) = refusal {
            record_ack_error(&error);
            tracing::warn!(
                target: "bifrost.sync.changes",
                account = ?self.account_id,
                scope = ?req.scope,
                error = %error,
                "ack: acknowledgement of another scope lineage refused"
            );
            // A store that could not say which lineage is current is a failed
            // write, not a verdict about the caller: retire the publication as
            // every store failure does, so boundary waiters are not gated on
            // it. The receipt was bound to this checkpoint above, so what is
            // retired is the publication being acknowledged.
            if matches!(error, Error::AckStore(_)) {
                self.control.retire_publication(req.publication);
            }
            if let Some(done) = req.complete {
                let _ = done.send(Err(error));
            }
            return;
        }
        // A live delivery gap of this scope rides the row write that would
        // stand past it (`cursor::delivery_gap`), read in this turn: an
        // acknowledgement submitted after the departure finds the gap here.
        let gap = match &req.checkpoint {
            Checkpoint::Change(_) => self.gap_stage(&req.scope),
            _ => super::rebaseline::GapStage::Clear,
        };
        // The acknowledged-page delta is frozen here, before the write: the
        // writer is serial, so nothing else moves the frontier in between,
        // and it is finalized only if this write commits fresh, whether or
        // not ingress retired the lane before the reply. A rank at or below
        // the frontier was vouched for by an earlier commit and adds nothing.
        let page_delta = self
            .coverage
            .page_rank(&req.publication)
            .map(|rank| (rank, rank.saturating_sub(self.acknowledged_rank)));
        let account_id = self.account_id.clone();
        let store = Arc::clone(&self.store);
        let coverage = Arc::clone(&self.coverage);
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
        let provisional = &mut self.provisional.rows;
        // No lane bookkeeping here, deliberately. Backfill capacity IS the
        // publication's boundary registration, so each arm below frees it by
        // doing what it already does to the ledger: `release_acknowledged`
        // acknowledges, `retire_publication` retires. An unconditional release
        // beside them was a defect rather than a shortcut - it fired on the
        // REJECTED arm too, where the consumer's token named a different lane
        // from its checkpoint, and released a live sibling publication's
        // capacity on the strength of an acknowledgement the ledger had just
        // refused.
        let result = persist_ack_with_gap(
            &account_id,
            &store,
            &coverage,
            ledger,
            &req,
            &mut self.completed_backfills,
            &mut self.backfill_permits,
            provisional,
            &gap,
            establishment_row,
        )
        .await;
        if matches!(req.checkpoint, Checkpoint::Change(_))
            && !coverage.minted_here(&req.publication)
            && ledger.purge_owed(&req.scope, PurgeLane::Backfill)
        {
            control.forget_lanes_durable(&req.scope, false, true);
        }
        match &result {
            Ok(AckPersistOutcome::Committed { .. }) => {
                checkpoint_decision("committed");
                if let Some((rank, delta)) = page_delta {
                    self.acknowledged_rank = self.acknowledged_rank.max(rank);
                    backfill_pages_acknowledged(delta);
                }
            }
            Ok(AckPersistOutcome::AlreadyPersisted) => checkpoint_decision("already_persisted"),
            Ok(AckPersistOutcome::Withheld(reason)) => record_withheld(*reason),
            Err(AckFailure::Store(_)) => checkpoint_decision("store_failure"),
            Err(AckFailure::Rejected(_)) => checkpoint_decision("rejected"),
        }
        match (&gap, &result) {
            (super::rebaseline::GapStage::Covered(revision), _)
            | (
                super::rebaseline::GapStage::Put(_, revision),
                Ok(AckPersistOutcome::Committed { .. }),
            ) => coverage.delivery_gap_recorded(&req.scope, *revision),
            _ => {}
        }
        match result {
            Ok(AckPersistOutcome::Withheld(reason)) => {
                // Only the ledger may have landed. Retire the boundary so
                // waiters can proceed without announcing or settling the position.
                control.retire_publication(req.publication);
                if let Some(done) = req.complete {
                    let _ = done.send(Ok(AckOutcome::Withheld(reason)));
                }
            }
            Ok(
                outcome @ (AckPersistOutcome::Committed { .. }
                | AckPersistOutcome::AlreadyPersisted),
            ) => {
                // A store commit answers the consumer even if ingress retired the
                // lane before the reply. Only current lanes may publish that
                // commit to the boundary or advance their local evidence.
                let mut fused_completion = None;
                let mut clear_restart_guard = false;
                let change_row = matches!(&req.checkpoint, Checkpoint::Change(_));
                let current = if let Ok(_admitted) = retirements.validate(&req.scope, &admission) {
                    let (confirmed, fused_generation) =
                        coverage.settle_checkpoint(req.publication.clone(), &req.checkpoint);
                    if let AckPersistOutcome::Committed {
                        completion,
                        restart_guard,
                    } = outcome
                    {
                        clear_restart_guard = confirmed && restart_guard;
                        // Only a write that landed NOW confirms a fusion
                        // establishment for the marker: a replay answered
                        // `AlreadyPersisted` wrote nothing.
                        if matches!(&req.checkpoint, Checkpoint::Change(_)) {
                            fused_completion = fused_generation;
                        }
                        if let Some(generation) = completion {
                            self.completed_backfills
                                .insert(req.scope.clone(), generation);
                        }
                        // A replay wrote nothing and cannot promote an abort-owned row.
                        if matches!(&req.checkpoint, Checkpoint::Change(_)) {
                            provisional.remove(&req.scope);
                        }
                        control.announce_acknowledged(req.checkpoint, &req.publication);
                    }
                    true
                } else {
                    false
                };
                if clear_restart_guard {
                    let mut confirmed = ledger.stage();
                    confirmed.discharge_restart_intent(&req.scope);
                    match persist_ledger_only(&account_id, &store, &confirmed).await {
                        Ok(()) => confirmed.commit(ledger),
                        Err(error) => tracing::warn!(
                            target: "bifrost.sync.changes",
                            account = ?account_id,
                            scope = ?req.scope,
                            %error,
                            "could not clear the confirmed establishment's restart intent"
                        ),
                    }
                }
                // A fusion marker this turn will write compacts the scope's
                // backfill rows. Those rows are condemned from here, so they
                // leave the pause snapshot before the release below can let a
                // pause return them (the marker's own store door forgets only
                // at the write, after the release). Decided by the same check
                // the write repeats; a write that then declines or fails
                // leaves the surviving rows omitted until the lane's next
                // committed acknowledgement, the safe direction. After the
                // registry guard above is dropped: the check admits through it.
                if fused_completion.is_some()
                    && retirements
                        .admit(&req.scope, &[PurgeLane::Backfill])
                        .is_ok()
                    && fused_completion_permitted(ledger, &coverage, &req.scope)
                {
                    control.forget_overwritten(&fused_completion_marker(&req.scope));
                }
                // A rebaseline End's splice is a change publication whose
                // receipt also names its demand: its acknowledgement is the
                // consumer's certificate that the sweep is committed.
                let splice_token = req.publication.1.settlement.is_some();
                let settling = req
                    .publication
                    .1
                    .settlement
                    .filter(|_| current && change_row)
                    .and_then(|_| self.accept_end_splice(&req.publication));
                // Release after the registry lock, once the snapshot reflects
                // whichever of the commit or the retirement won locally.
                if current {
                    control.release_acknowledged(req.publication);
                } else {
                    control.retire_publication(req.publication);
                }
                // Before the consumer's answer, so an acknowledgement that
                // returned has had its marker attempted: a detach right after
                // it still leaves the scope complete for the next attach.
                if let Some(generation) = fused_completion {
                    self.record_fused_completion(&req.scope, generation).await;
                }
                // The splice's own settlement first, so its answer is the
                // consumer's; then any other accepted End this row may have
                // made durable.
                let outcome = match settling {
                    Some(demand) => match self.settle_end(demand).await {
                        Ok(outcome) => outcome,
                        // The row landed; the ledger write is retried
                        // level-triggered while the End stays accepted.
                        Err(_) => AckOutcome::RebaselinePending,
                    },
                    // A splice token this incarnation cannot vouch for (a
                    // replayed receipt, a superseded attempt, a lapsed
                    // authority) made its row durable and settles nothing.
                    None if splice_token => AckOutcome::RebaselineStale,
                    None => AckOutcome::Durable,
                };
                if change_row {
                    self.settle_durable_ends(&req.scope).await;
                }
                if let Some(done) = req.complete {
                    let _ = done.send(Ok(outcome));
                }
            }
            Err(AckFailure::Store(err)) => {
                tracing::warn!(
                    target: "bifrost.sync.changes",
                    account = ?account_id,
                    scope = ?req.scope,
                    error = %err,
                    "ack: checkpoint persist failed"
                );
                // The batch is no longer in flight - the consumer took
                // delivery and the engine has done all it can - so it
                // must stop gating boundary waiters even though it
                // never became durable. Leaving it outstanding would
                // wedge every later pause / checkpoint_now on this
                // account. The consumer learns about the store failure
                // from `ack`'s own `Result`, below. The
                // watermark deliberately does NOT move: a retry of
                // this acknowledgement replays from its receipt and
                // writes again, never "already persisted" for a write
                // that never landed.
                control.retire_publication(req.publication);
                if let Some(done) = req.complete {
                    let _ = done.send(Err(Error::AckStore(Box::new(err))));
                }
            }
            Err(AckFailure::Rejected(err)) => {
                tracing::warn!(
                    target: "bifrost.sync.changes",
                    account = ?account_id,
                    scope = ?req.scope,
                    error = %err,
                    "ack: acknowledgement refused before any durable write"
                );
                // NOTHING is retired here, and the distinction from a store
                // failure is the point. A store failure is evidence the consumer
                // took delivery and answered; a REJECTION is evidence the
                // acknowledgement did not name what it claimed to - a token from
                // one lane presented with another lane's checkpoint, or an
                // undecodable envelope. Acting on it would retire, and so free
                // the capacity of, a publication that is still perfectly live and
                // still awaiting its own acknowledgement.
                if let Some(done) = req.complete {
                    let _ = done.send(Err(err));
                }
            }
        }
    }
}

impl Writer {
    /// The bound value form of `SyncControl::record_checkpoint`, in one
    /// writer turn (see its documentation for the rule).
    pub(super) async fn record_value_checkpoint(
        &self,
        checkpoint: Checkpoint,
        expected: crate::LaneGeneration,
    ) -> bool {
        let (scope, lane) = match &checkpoint {
            Checkpoint::Change(cursor) => (cursor.scope.clone(), PurgeLane::Change),
            Checkpoint::Backfill(row) => (row.scope.clone(), PurgeLane::Backfill),
            _ => return false,
        };
        let Ok(admission) = self.control.lane_retirements().admit(&scope, &[lane]) else {
            return false;
        };
        let Some(ledger) = self.ledger.as_ref() else {
            return false;
        };
        // A row the engine has condemned to a later delete is withheld from
        // `pause` like one already gone.
        if ledger.purge_owed(&scope, lane)
            || ledger.owed_retirement(&scope, lane).is_some()
            || (lane == PurgeLane::Change && self.provisional.rows.contains_key(&scope))
        {
            return false;
        }
        let exact = match &checkpoint {
            Checkpoint::Change(cursor) => self
                .store
                .read_change_lane(&self.account_id, &scope)
                .await
                .is_ok_and(|read| {
                    read.generation == expected && read.checkpoint.as_ref() == Some(cursor)
                }),
            Checkpoint::Backfill(row) => self
                .store
                .read_backfill_lane(&self.account_id, &scope)
                .await
                .is_ok_and(|read| {
                    read.generation == expected && read.checkpoint.as_ref() == Some(row)
                }),
            _ => false,
        };
        exact
            && self
                .control
                .announce_value_checkpoint(checkpoint, &admission, &scope)
    }

    /// Write `scope`'s backfill completion marker after the change row of an
    /// inventory-fusion establishment that proved the whole scope landed and
    /// confirmed its window (`cursor::establishment`).
    ///
    /// The marker means here what an orchestrator-earned one means: every id
    /// of this incarnation reached the consumer durably. It is a second store
    /// write after the cursor's, deliberately not one transition: the store
    /// contract carries one checkpoint per transition, and every outcome of
    /// the gap is safe. A crash, refusal or `Superseded` between the two writes
    /// leaves no marker, which costs only the next attach's re-walk; an
    /// ambiguous reply leaves the marker or not, and the ledger it carries is
    /// the one the cursor's write just made durable. A change-only restart
    /// landing between them leaves a marker without a cursor, the lifetime an
    /// orchestrator marker already has across restarts; the missing cursor
    /// makes the scope fuse again regardless.
    ///
    /// Withheld, as the orchestrator's marker is, while the scope has open
    /// debt or an unrepaired lost page, and while its backfill lane is being
    /// retired or purged. Local durable state is updated only on a confirmed
    /// write to a still-current lane.
    pub(super) async fn record_fused_completion(
        &mut self,
        scope: &CursorScope,
        generation: crate::LaneGeneration,
    ) {
        let retirements = self.control.lane_retirements();
        let Ok(admission) = retirements.admit(scope, &[PurgeLane::Backfill]) else {
            return;
        };
        let Some(ledger) = self.ledger.as_ref() else {
            return;
        };
        if !fused_completion_permitted(ledger, &self.coverage, scope) {
            tracing::debug!(
                target: "bifrost.sync.backfill",
                account = ?self.account_id,
                scope = ?scope,
                "inventory establishment confirmed without a completion marker; \
                 the scope's backfill lane still owes work"
            );
            return;
        }
        let checkpoint = fused_completion_marker(scope);
        let written = self
            .store
            .apply_transition(
                &self.account_id,
                CheckpointTransition {
                    row_tag: None,
                    expected_generation: Some(generation),
                    checkpoint: checkpoint.clone(),
                    ledger: ledger.clone(),
                },
            )
            .await;
        if let Err(error) = written {
            tracing::warn!(
                target: "bifrost.sync.backfill",
                account = ?self.account_id,
                scope = ?scope,
                error = %error,
                "could not record the completion marker of an inventory establishment; \
                 the next attach walks the scope again"
            );
            return;
        }
        // The admission guard is held through the announcement, as the
        // ordinary acknowledgement holds it: dropped first, an ingress
        // retirement could forget and delete the marker in between, and the
        // announcement would put the deleted row back.
        if let Ok(_admitted) = retirements.validate(scope, &admission) {
            self.completed_backfills.insert(scope.clone(), generation);
            self.control.announce_durable(checkpoint);
        }
    }
}

/// Whether an inventory-fusion completion marker may be written for `scope`
/// now: withheld, as the orchestrator's marker is, while the scope has open
/// debt or an unrepaired lost page, and while its backfill lane is being
/// retired or purged.
fn fused_completion_permitted(
    ledger: &crate::cursor::DebtLedger,
    coverage: &PendingCoverage,
    scope: &CursorScope,
) -> bool {
    ledger.owed_retirement(scope, PurgeLane::Backfill).is_none()
        && !ledger.purge_owed(scope, PurgeLane::Backfill)
        && ledger.completion_permitted(scope)
        && !coverage.backfill_loss_outstanding(scope)
}

/// The completion marker an inventory-fusion establishment writes.
fn fused_completion_marker(scope: &CursorScope) -> Checkpoint {
    Checkpoint::Backfill(bifrost_types::BackfillCheckpoint {
        scope: scope.clone(),
        partition: crate::backfill::marker::BackfillKey::Complete.encode(),
        progress_marker: None,
        // Fusion counts no total across a walk; zero is an ordinary count
        // on a `complete:v2` marker, never a discriminator.
        progress: bifrost_types::BackfillProgress {
            items_done: 0,
            items_estimated: None,
        },
        envelope_version: bifrost_types::TraitEnvelopeVersion::new(crate::cursor::ENGINE_VERSION),
    })
}

/// Import only the receipt's debt, even across a change-lane fence.
/// Returns whether it invalidated the scope's backfill progress.
pub(super) fn import_foreign_change_debt(
    store: &super::FencedStore,
    coverage: &PendingCoverage,
    ledger: &mut crate::cursor::DebtLedger,
    req: &AckRequest,
) -> bool {
    let reports = crate::cursor::coverage::receipt_debt(&req.publication);
    let now = jiff::Timestamp::now().as_second();
    for report in &reports {
        store.accrue(ledger).replay_ack_debt(report, now);
    }
    coverage.raise_generation_floor(ledger.latest_generation());
    let reopen = !ledger.completion_permitted(&req.scope)
        && reports
            .iter()
            .any(|report| !report.completion_permitted(&req.scope));
    if reopen {
        // A returning user expects missing mail to arrive even when the
        // folder previously finished syncing. Reopen the live scan and save
        // the purge with the debt so a restart before the replay must also
        // start from the beginning.
        store
            .accrue(ledger)
            .owe_purge(&req.scope, PurgeLane::Backfill);
        coverage.reopen_backfill_for_debt(&req.scope);
    }
    reopen
}

/// Everything an acknowledgement can be refused for by looking at the request
/// alone, before the store or the ledger is asked anything: the scope matches
/// the checkpoint, a change cursor's envelope is valid, and the receipt names
/// exactly this checkpoint of this writer's account
/// (`PendingCoverage::receipt_binds`). A request that passes
/// names the publication it acknowledges, so retiring that publication on a
/// later store failure retires nothing else.
pub(super) fn validate_ack_request(
    coverage: &PendingCoverage,
    req: &AckRequest,
) -> Result<(), Error> {
    validate_ack_scope(&req.scope, &req.checkpoint)?;
    if let Checkpoint::Change(cursor) = &req.checkpoint {
        cursor
            .validate_envelope()
            .map_err(|_| Error::AckRejected(AckRejection::InvalidEnvelope))?;
    }
    if !coverage.receipt_binds(&req.publication, &req.checkpoint) {
        return Err(Error::AckRejected(AckRejection::UnknownPublication));
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AckPersistOutcome {
    /// This acknowledgement's write committed. A completed backfill carries
    /// the generation compared at commit.
    Committed {
        completion: Option<crate::LaneGeneration>,
        restart_guard: bool,
    },
    /// An earlier acknowledgement of this exact publication already wrote it.
    /// Still durable to the consumer, but nothing was written now, so the lane's
    /// durable snapshot - which may hold a later write - is not replaced.
    AlreadyPersisted,
    Withheld(CompletionRefusal),
}

/// Why an acknowledgement produced nothing durable.
///
/// Two cases that look alike and must not be treated alike. `Store` means the
/// consumer's acknowledgement was valid and the write failed, so the batch is
/// no longer in flight and its registration must be retired. `Rejected` means
/// the acknowledgement never named a publication this ledger would honour - a
/// mismatched lane, an undecodable envelope - so it is evidence about the
/// CALLER, not about delivery, and retiring anything on the strength of it
/// would free a live publication's boundary and its backfill capacity.
#[derive(Debug)]
pub(super) enum AckFailure {
    Rejected(Error),
    Store(Error),
}

/// Why this completion sentinel must not become durable, if it must not.
///
/// Two independent questions, and the second is the one a point-in-time check
/// cannot answer. The ledger knows whether the scope carries open debt. It does
/// NOT know whether every page of the walk that produced this marker reached a
/// consumer: a page that was CLEAN and simply never persisted owes nothing, so
/// the debt check waves it through. The marker therefore carries the walk's
/// undelivered watermark from the moment it was published, and it is compared
/// again here - the same `Withheld` answer the emission gives, one layer later,
/// because with spare capacity the marker is published before the loss happens.
/// The reader that departs and strands a page is not required to do so before
/// the marker goes out; it only has to do so before the replacement acknowledges
/// it, and the retirement warning arrives BEHIND the marker in the same ring.
///
/// A marker whose registration is already gone reports no watermark, and that is
/// refused too: an abandoned or evicted marker is precisely the case where
/// delivery cannot be vouched for.
fn completion_refusal(
    coverage: &PendingCoverage,
    ledger: &crate::cursor::DebtLedger,
    checkpoint: &bifrost_types::BackfillCheckpoint,
    publication: &crate::cursor::AckToken,
) -> Option<CompletionRefusal> {
    // Evaluated FIRST and independently of the debt, because the two answers
    // call for different repairs and the stronger one must not be masked. When
    // both hold, an early `OpenDebt` return withholds the marker and leaves the
    // walk's positional rows - which point past the page nobody received -
    // sitting in the store, so a detach before the in-memory retry hands a fresh
    // attach a resume position beyond the hole. Debt is a property of the scope;
    // this is a property of the walk.
    // The watermark rides the RECEIPT, so "absent" does not mean "the
    // registration is gone": a marker whose store write failed once, or whose
    // entry a later publication superseded, still carries its reading and is
    // still judged here. What is left over is an acknowledgement replayed across
    // a detach, and that one is `Unvouchable` - withheld, with nothing touched.
    match coverage.walk_watermark(publication) {
        Some(recorded) if recorded != coverage.undelivered_watermark(&checkpoint.scope) => {
            return Some(CompletionRefusal::WalkNotWhole);
        }
        None => return Some(CompletionRefusal::Unvouchable),
        Some(_) => {}
    }
    if !ledger.completion_permitted(&checkpoint.scope) {
        return Some(CompletionRefusal::OpenDebt);
    }
    None
}

/// Whether the walk that published this backfill DATA page is still whole: no
/// page of the scope recorded lost since the walk began, the reading its
/// receipt carries. A completion marker answers `true` here; it is judged by
/// [`completion_refusal`]. So does a page whose receipt carries no reading (a
/// caller-built publication, or a prior attachment's receipt, which was
/// withheld before this is asked).
fn walk_whole(coverage: &PendingCoverage, req: &AckRequest) -> bool {
    let Checkpoint::Backfill(checkpoint) = &req.checkpoint else {
        return true;
    };
    if crate::backfill::marker::BackfillKey::decode(&checkpoint.partition).is_completion() {
        return true;
    }
    coverage
        .walk_watermark(&req.publication)
        .is_none_or(|at_start| at_start == coverage.undelivered_watermark(&checkpoint.scope))
}

fn record_withheld(reason: CompletionRefusal) {
    checkpoint_decision(match reason {
        CompletionRefusal::OpenDebt => "withheld_open_debt",
        CompletionRefusal::WalkNotWhole => "withheld_walk_not_whole",
        CompletionRefusal::Unvouchable => "withheld_unvouchable",
        CompletionRefusal::DeliveryGapPending => "withheld_delivery_gap_pending",
    });
}

/// Three reasons, kept apart because they call for different repairs.
///
/// `OpenDebt` is about the scope's obligations and says nothing about the walk:
/// the rows it produced are still a valid resume position, and a later pass may
/// earn the marker once the debt is discharged.
///
/// `WalkNotWhole` says the walk itself is void - its pages did not all reach a
/// consumer - so the rows it left are a resume position PAST a hole and must go,
/// together with the outstanding publications of the attempt that wrote them.
///
/// `Unvouchable` says this ledger cannot answer the question at all: the marker
/// was minted by a PRIOR attachment, so the reading its receipt carries belongs
/// to a per-scope counter that no longer exists. Neither writing it nor
/// discarding on it is defensible. Writing it lets a cross-attachment replay land
/// a completion nothing can vouch for - the interleaving is ordinary: a consumer
/// holds an unacknowledged page, a replacement receives the marker, the detach
/// beats the replacement's acknowledgement, and on reattach that acknowledgement
/// flushes through the receipt fallback before the orchestrator has even read
/// `get_backfill`, so the fresh walk answers `Skip` and the stranded page is
/// never re-offered. Discarding on it is just as wrong in the other direction: it
/// would delete a marker an earlier attachment legitimately earned. So the answer
/// is to WITHHOLD and touch nothing. A marker that is already durable keeps its
/// row; one that never was has to be earned again by the attachment that can
/// actually judge it.
impl CompletionRefusal {
    fn reason(self) -> &'static str {
        match self {
            Self::OpenDebt => "the scope has open, unwaived debt",
            Self::WalkNotWhole => {
                "the walk that produced this publication did not reach a consumer with every page"
            }
            Self::Unvouchable => {
                "the publication does not establish authority for the completion position"
            }
            Self::DeliveryGapPending => {
                "live data of the scope was lost and its repair cannot be recorded yet"
            }
        }
    }
}

/// Persist one acknowledged checkpoint together with everything it proves.
///
/// Three things happen here and they are one indivisible decision:
///
/// 1. The publication's coverage claim is resolved and folded into the ledger.
///    A claim is applied when the CONSUMER acknowledges, never when the account
///    emitted it - an unacknowledged report may describe entries the consumer
///    never persisted, so it cannot be allowed to prove anything.
/// 2. If the checkpoint is a backfill completion sentinel, eligibility is
///    evaluated against the ledger AS IT NOW STANDS. The runner's earlier
///    `complete` flag is not authoritative: a sibling partition's debt may have
///    been accepted since, and writing the sentinel over it makes the next
///    attach skip a scope with open obligations.
/// 3. The checkpoint and the resulting ledger land in ONE store operation.
///
/// The outcome distinguishes "the checkpoint is durable" from "only the ledger
/// was written because the position was withheld". The caller must
/// not settle the watermark or announce a durable boundary for the latter.
// A free function for the reason `discard_backfill` is one: the writer state it
// updates is borrowed piecewise, and each argument is a distinct piece of it.
#[allow(clippy::too_many_arguments)]
#[cfg(test)]
pub(super) async fn persist_ack_request(
    account_id: &AccountId,
    store: &Arc<super::FencedStore>,
    coverage: &PendingCoverage,
    ledger: &mut crate::cursor::DebtLedger,
    req: &AckRequest,
    completed_backfills: &mut HashMap<CursorScope, crate::LaneGeneration>,
    permits: &mut BackfillPermits,
    provisional: &mut ProvisionalMap,
) -> Result<AckPersistOutcome, AckFailure> {
    persist_ack_with_gap(
        account_id,
        store,
        coverage,
        ledger,
        req,
        completed_backfills,
        permits,
        provisional,
        &super::rebaseline::GapStage::Clear,
        matches!(req.checkpoint, Checkpoint::Change(_))
            && coverage.establishment_covers(&req.scope, &req.publication),
    )
    .await
}

/// [`persist_ack_request`], with the scope's live delivery gap as the writer
/// read it in this turn (`Writer::gap_stage`).
#[allow(clippy::too_many_arguments)]
pub(super) async fn persist_ack_with_gap(
    account_id: &AccountId,
    store: &Arc<super::FencedStore>,
    coverage: &PendingCoverage,
    ledger: &mut crate::cursor::DebtLedger,
    req: &AckRequest,
    completed_backfills: &mut HashMap<CursorScope, crate::LaneGeneration>,
    permits: &mut BackfillPermits,
    provisional: &mut ProvisionalMap,
    gap: &super::rebaseline::GapStage,
    establishment_row: bool,
) -> Result<AckPersistOutcome, AckFailure> {
    validate_ack_request(coverage, req).map_err(AckFailure::Rejected)?;
    if !coverage.minted_here(&req.publication) {
        // A foreign backfill receipt has no authority to resume a walk.
        // A foreign change receipt also cannot order its position against
        // the live row. On snapshot-diff providers, rewinding that row can
        // hide deletions. Saved receipts can recover an ordered position
        // during attach (see adopt.rs).
        if matches!(&req.checkpoint, Checkpoint::Change(_)) {
            import_foreign_change_debt(store, coverage, ledger, req);
        }
        tracing::warn!(
            target: "bifrost.sync.changes",
            account = ?account_id,
            scope = ?req.scope,
            "withholding a position acknowledged from a prior attachment"
        );
        persist_ledger_only(account_id, store, ledger)
            .await
            .map_err(AckFailure::Store)?;
        return Ok(AckPersistOutcome::Withheld(CompletionRefusal::Unvouchable));
    }
    // A change publication of an inventory-fusion establishment that a delivery
    // disturbance voided (`cursor::establishment`): a receiver holding part of
    // the walk's checkpoint-free prefix departed, or the acknowledging one
    // lagged over it, so this acknowledgement cannot vouch for the prefix its
    // cursor stands past. No row, no proof. Asked BEFORE the claim lookup, so
    // a later row's watermark can never answer it `AlreadyPersisted`, durable,
    // for a write that never happened, nor promote a provisional row. The
    // registration was retired at the disturbance with its debt carried; the
    // receipt's debt is imported again here (a copy of a sighting the carried
    // claim already admitted is recognised by its identity) so an
    // obligation that only this receipt records is not lost. An Outlook user
    // whose cold-start inventory was cut short expects the folder to be read
    // again, which the refused successors' scope restart does.
    //
    // The verdict and the lookup are one ledger transition
    // (`claim_checkpoint_unless_void`): checked apart, a disturbance landing
    // between them retires the live claim and the lookup answers the void
    // publication from its receipt as an ordinary one.
    //
    // An acknowledgement the consumer SUBMITTED while the window was still
    // whole (`AckRequest::admitted_whole`) is not refused for a disturbance
    // that landed while it waited in this queue. That is the detach case: the
    // sole consumer persists the walk's `Done`, acknowledges it and drops its
    // receiver. That acknowledgement still commits the consumer's position
    // and proof. If the window was disturbed, the commit also keeps the
    // restart recoverable. Only an acknowledgement submitted after the
    // departure can belong to a successor missing the departed reader's prefix.
    let covered = stored_row_covers(account_id, store, ledger, provisional, coverage, req)
        .await
        .map_err(AckFailure::Store)?;
    let Some(lookup) = coverage.claim_checkpoint_unless_void(
        req.publication.clone(),
        &req.checkpoint,
        req.admitted_whole,
    ) else {
        tracing::warn!(
            target: "bifrost.sync.changes",
            account = ?account_id,
            scope = ?req.scope,
            "withholding a position whose establishment walk lost delivery before it \
             was durable; the scope is walked again"
        );
        let now = jiff::Timestamp::now().as_second();
        for report in &crate::cursor::coverage::receipt_debt(&req.publication) {
            store.accrue(ledger).replay_ack_debt(report, now);
        }
        persist_ledger_only(account_id, store, ledger)
            .await
            .map_err(AckFailure::Store)?;
        return Ok(AckPersistOutcome::Withheld(CompletionRefusal::WalkNotWhole));
    };
    let lane_generation = req.publication.1.claim.lane_generation;
    // The stored row IS this position: the atomic row-and-ledger write of an
    // earlier attempt landed and its reply was lost. Settled before any of
    // the receipt's evidence is ingested again, which could reopen debt a
    // repair has discharged since; answered durable, nothing written.
    if covered == Some(StoredCover::Exact) {
        return Ok(AckPersistOutcome::AlreadyPersisted);
    }
    let mut candidate = ledger.stage();
    match lookup {
        ClaimLookup::Apply(claim) => {
            let now = jiff::Timestamp::now().as_second();
            // Each report at its OWN walk generation. A claim that folded or
            // carried other publications' reports holds evidence from several
            // walks, and stamping all of it with the newest one would let an
            // older walk's proof discharge debt a newer walk observed.
            for stamped in &claim.reports {
                // Enterprise users expect a failed save to retry owed work,
                // never to report coverage progress through an unrelated save.
                // Keep debt sticky, but apply proof only to the candidate.
                store.accrue(ledger).ingest_debt_only(stamped, now);
            }
            // In claim order, with identities: a sighting a folded prefix or
            // a replayed receipt already admitted is not admitted again while
            // open or after its repair, and one an earlier proof of this
            // claim closed is re-admitted at its own position.
            for stamped in &claim.reports {
                candidate.ingest_stamped(stamped, now);
            }
        }
        ClaimLookup::Replay(reports) => {
            let now = jiff::Timestamp::now().as_second();
            for report in &reports {
                store.accrue(ledger).replay_ack_debt(report, now);
                candidate.replay_ack_report(report, now, true);
            }
        }
        // The receipt is admitted whole, not report by report: see
        // `DebtLedger::admit_folded_debt`.
        ClaimLookup::Folded(reports) => {
            let now = jiff::Timestamp::now().as_second();
            store.accrue(ledger).admit_folded_debt(&reports, now);
            candidate.admit_folded_debt(&reports, now);
        }
        // Already persisted by an earlier acknowledgement of this exact
        // publication. Re-applying would double-ingest; reporting failure would
        // make a successful ack non-idempotent. Answered durable to the
        // consumer; nothing was written NOW, so the caller promotes no
        // provisional row on this path.
        ClaimLookup::AlreadyPersisted if lane_generation.is_some() => {
            let lane = match &req.checkpoint {
                Checkpoint::Backfill(_) => PurgeLane::Backfill,
                _ => PurgeLane::Change,
            };
            if ledger.owed_retirement(&req.scope, lane).is_some() {
                return Ok(AckPersistOutcome::Withheld(CompletionRefusal::Unvouchable));
            }
            let current = match lane {
                PurgeLane::Backfill => store
                    .read_backfill_lane(account_id, &req.scope)
                    .await
                    .map(|read| read.generation),
                PurgeLane::Change => store
                    .read_change_metadata(account_id, &req.scope)
                    .await
                    .map(|read| read.generation),
            }
            .map_err(AckFailure::Store)?;
            if Some(current) != lane_generation {
                return Ok(AckPersistOutcome::Withheld(CompletionRefusal::Unvouchable));
            }
            return Ok(AckPersistOutcome::AlreadyPersisted);
        }
        ClaimLookup::AlreadyPersisted => {
            store.accrue(ledger).admit_folded_debt(
                &crate::cursor::coverage::receipt_debt(&req.publication),
                jiff::Timestamp::now().as_second(),
            );
        }
        ClaimLookup::Unknown => {
            // Emphatically NOT treated as complete coverage. An unknown
            // publication is a stale or buggy caller, and inventing a
            // completeness claim for it is the lying record this whole
            // mechanism exists to prevent.
            return Err(AckFailure::Rejected(Error::AckRejected(
                AckRejection::UnknownPublication,
            )));
        }
    }

    // An unversioned position cannot identify the lane that issued it.
    // Keep its debt so the user can still receive any missing objects.
    let Some(generation) = lane_generation else {
        persist_ledger_only(account_id, store, ledger)
            .await
            .map_err(AckFailure::Store)?;
        return Ok(AckPersistOutcome::Withheld(CompletionRefusal::Unvouchable));
    };

    // A backfill page of a walk that has lost a page since it began writes no
    // row and proves nothing, whichever lookup arm answered. Every arm above
    // has already put the claim's DEBT into the live ledger; only the staged
    // candidate holds proof, and it is dropped here.
    //
    // An acknowledgement names a position, and the consumer certifies the
    // shared store holds the prefix through it; it cannot prove what another
    // receiver did with a page it was handed. When another consumer was handed an earlier page of the
    // walk and left without persisting it (the departure sweep records that
    // loss), or the page was evicted from the ledger untracked, the consumer
    // acknowledging now may be one that joined behind the lost page. Its row
    // would be a resume position past the hole, and the walk's proof, which
    // rides the last data page, would discharge debt the lost page was the
    // delivery of. Deleting earlier rows stays with the walk's own discard and
    // the completion marker's refusal; this arm only refuses to write a new row
    // over a known hole. The completion marker is judged by
    // `completion_refusal`, against the same reading.
    //
    // A loss recorded during the store write lands after this check, as for
    // the completion marker. The walk's discard removes the row. Its proof
    // stands because the acknowledgement certified the prefix in the shared
    // consumer state when submitted.
    if !walk_whole(coverage, req) {
        tracing::warn!(
            target: "bifrost.sync.backfill",
            account = ?account_id,
            scope = ?req.scope,
            "withholding a backfill row and its proof: a page of the walk that \
             published it was lost since the walk began"
        );
        persist_ledger_only(account_id, store, ledger)
            .await
            .map_err(AckFailure::Store)?;
        return Ok(AckPersistOutcome::Withheld(CompletionRefusal::WalkNotWhole));
    }

    // An owed deletion purge of this acknowledgement's lane is settled before
    // it writes a row of that lane, or a later settle would delete the row the
    // consumer was told is durable. After the claim lookup, so a receipt that
    // names the wrong publication keeps its `Rejected` answer, and after the
    // claim's debt reached the live ledger, so a failed settle (answered as a
    // store failure, which retires the publication) loses no obligation. The
    // candidate was staged with the mark; it drops exactly that lane's mark to
    // match what settling made durable, or its write would put the mark back
    // over a fresh row. The other lane's mark is kept: it is still owed. A
    // provisional row's birth mark is not settled (see `ProvisionalRows`):
    // dropping it from the candidate makes this write replace the row and
    // release the mark atomically, with no delete in between.
    //
    // Only this attachment's own publications reach here: a receipt the
    // deleted folder's consumer retained from an earlier attachment was
    // withheld above, so it cannot write that folder's position back.
    let lane = match &req.checkpoint {
        Checkpoint::Backfill(_) => PurgeLane::Backfill,
        _ => PurgeLane::Change,
    };
    let retirement = ledger.owed_retirement(&req.scope, lane);
    if retirement.is_some() || ledger.purge_owed(&req.scope, lane) {
        super::reset::settle_purge(
            account_id,
            store,
            ledger,
            completed_backfills,
            provisional,
            &req.scope,
            lane,
        )
        .await
        .map_err(AckFailure::Store)?;
        candidate.settle_purge(&req.scope, lane);
        if lane == PurgeLane::Change && !ledger.restart_intents.contains(&req.scope) {
            candidate.discharge_restart_intent(&req.scope);
        }
        if let Some(op) = retirement {
            candidate.settle_retirement(&req.scope, lane, op);
        }
    }

    if let Checkpoint::Backfill(b) = &req.checkpoint
        && crate::backfill::marker::BackfillKey::decode(&b.partition).is_completion()
        && let Some(reason) = completion_refusal(coverage, &candidate, b, &req.publication)
    {
        tracing::warn!(
            target: "bifrost.sync.backfill",
            account = ?account_id,
            scope = ?b.scope,
            reason = reason.reason(),
            "withholding backfill completion sentinel"
        );
        // Not an error for the consumer - its batch was empty and its
        // acknowledgement was honoured. The sentinel simply does not become
        // durable, so the next attach re-walks instead of skipping the scope.
        if reason == CompletionRefusal::WalkNotWhole {
            // Deliberately discard the candidate's proof as well as its resume
            // position. A terminal cumulative report from an unwhole walk cannot
            // certify that the consumer received the ground it claims covered.
            // Retain accrued debt in the live ledger: an Outlook user expects
            // missing pages to be offered again, never healed by an empty marker.
            // The rows this walk left behind are a resume position PAST a hole,
            // so they go, and the attempt that wrote them is fenced with them.
            // Withholding the marker alone would leave an `OpenPages` re-attach
            // resuming beyond the pages nobody received - the marker is the only
            // artefact the withholding touched, and it was never the one that
            // carried the position.
            // Bounded by the refused marker's own id. The marker is the last
            // thing its walk published, so everything of that attempt sits at or
            // below it - and a retry that has already started publishing sits
            // above it and is left alone.
            //
            // The ceiling must be this ledger's own: a foreign number has no
            // order against its ids. The foreign-backfill withhold above
            // already returned for any other receipt, so a refusal here is the
            // same `Unvouchable` answer, never an unbounded discard.
            let Some(ceiling) = coverage.own_publication(&req.publication) else {
                return Ok(AckPersistOutcome::Withheld(CompletionRefusal::Unvouchable));
            };
            discard_backfill(
                account_id,
                store,
                coverage,
                ledger,
                &b.scope,
                Some(ceiling),
                crate::RetireExpect::Generation(generation),
                completed_backfills,
                permits,
            )
            .await
            .map_err(AckFailure::Store)?;
            return Ok(AckPersistOutcome::Withheld(reason));
        }
        persist_ledger_only(account_id, store, &candidate)
            .await
            .map_err(AckFailure::Store)?;
        candidate.commit(ledger);
        return Ok(AckPersistOutcome::Withheld(reason));
    }

    let completion_generation =
        matches!(&req.checkpoint, Checkpoint::Backfill(row) if proves_backfill_completion(row))
            .then_some(generation);

    // A deeper position of the same chain (or of a chain the drive restarted
    // onto after this one) is already the stored row: this is
    // a retry of an older acknowledgement whose reply was lost after a newer
    // one committed. Writing it would rewind the scope, and on a
    // snapshot-diff provider an object created between the two positions and
    // deleted on the server later is then in neither snapshot. Its row
    // already covers this position, so no row is written; the receipt's
    // evidence, which may never have landed, is committed with the ledger
    // alone, and the consumer is told durable, which it is.
    if covered == Some(StoredCover::Deeper) {
        persist_ledger_only(account_id, store, &candidate)
            .await
            .map_err(AckFailure::Store)?;
        candidate.commit(ledger);
        return Ok(AckPersistOutcome::AlreadyPersisted);
    }

    // A live delivery gap of the scope (`cursor::delivery_gap`): the row
    // would stand past live data no consumer committed, so its repair is
    // written in the same store operation, and no row past the gap is ever
    // durable without it. While a replacement being staged owns the scope's
    // demand, the repair cannot be written (the staged demand's abort would
    // take it back), so the row waits: an Outlook user expects the folder to
    // catch up a moment later, not to keep a message deleted elsewhere.
    match gap {
        super::rebaseline::GapStage::Hold => {
            tracing::warn!(
                target: "bifrost.sync.changes",
                account = ?account_id,
                scope = ?req.scope,
                "withholding a live position past lost live data while a replacement \
                 owns the scope's rebaseline demand"
            );
            persist_ledger_only(account_id, store, ledger)
                .await
                .map_err(AckFailure::Store)?;
            return Ok(AckPersistOutcome::Withheld(
                CompletionRefusal::DeliveryGapPending,
            ));
        }
        super::rebaseline::GapStage::Put(demand, _) => {
            candidate.put_rebaseline_demand(demand.clone());
        }
        super::rebaseline::GapStage::Clear | super::rebaseline::GapStage::Covered(_) => {}
    }

    // A receiver can void the establishment while this store call is in
    // flight. Save the restart with the row so a crash cannot skip a folder
    // prefix that Outlook users still expect to receive. Only confirmation
    // of the window can clear this guard, and a pre-existing restart intent
    // belongs to recovery.
    let restart_guard = establishment_row && !candidate.restart_intents.contains(&req.scope);
    if restart_guard {
        candidate.record_restart_intent(&req.scope);
    }

    if matches!(req.checkpoint, Checkpoint::Change(_)) {
        coverage.confirm_rebaseline_row(
            &mut candidate,
            &req.scope,
            crate::cursor::coverage::RebaselineRowEvidence::Receipt(&req.publication),
        );
    }

    // A live position that has a place in its row ancestry is written under
    // it (`cursor::chain`), so a successor's saved receipt can tell after a
    // restart that it descends from this row.
    store
        .apply_transition(
            account_id,
            CheckpointTransition {
                row_tag: matches!(req.checkpoint, Checkpoint::Change(_)).then(|| {
                    req.publication
                        .1
                        .chain
                        .map_or_else(|| store.mint_row_tag(), |chain| chain.tag)
                }),
                expected_generation: Some(generation),
                checkpoint: req.checkpoint.clone(),
                ledger: (*candidate).clone(),
            },
        )
        .await
        .map_err(AckFailure::Store)?;
    candidate.commit(ledger);
    // A committed proven completion of a walk that is still whole is a
    // replay that already compacted the rows an outstanding discard request
    // condemns, so it settles that request (see
    // `PendingCoverage::settle_backfill_discard_by_proof`). Only on this fresh
    // write: an `AlreadyPersisted` answer or a failed write proves nothing now.
    if completion_generation.is_some() {
        coverage.settle_backfill_discard_by_proof(&req.publication);
    }
    Ok(AckPersistOutcome::Committed {
        completion: completion_generation,
        restart_guard,
    })
}

/// How the stored change row stands to an acknowledgement's chain position.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StoredCover {
    /// The stored row is this position.
    Exact,
    /// The stored row is a deeper position of the same chain, or a position
    /// of a chain the drive restarted onto after this one.
    Deeper,
}

/// Whether the stored change row already covers this acknowledgement, read
/// before its claim is looked up.
///
/// Asked for every chain-bearing change acknowledgement this ledger minted,
/// not only for receipt fallbacks: an in-memory token retried after a lost
/// reply can resolve its own claim again (`ClaimLookup::Apply`), so the lookup
/// arm cannot tell a first attempt from a retry. The row tag is evidence only
/// where nothing can still remove the row: no provisional row (an abort can
/// still delete a birth-marked one) and no owed change-lane purge or
/// retirement (that row is condemned, and its settle comes first). A tag of
/// another chain is ordered only by the rootless restarts this attachment's
/// drive recorded (`PendingCoverage::chain_succeeds`): a stored row on a chain
/// restarted after the receipt's covers it, so a retry from before the restart
/// cannot rewind the scope. Any other chain (a prior attachment's row, a seed,
/// an external replacement) orders nothing and is written as before. A store
/// failure fails the acknowledgement, as any failed write does.
async fn stored_row_covers(
    account_id: &AccountId,
    store: &Arc<super::FencedStore>,
    ledger: &crate::cursor::DebtLedger,
    provisional: &ProvisionalMap,
    coverage: &PendingCoverage,
    req: &AckRequest,
) -> Result<Option<StoredCover>, Error> {
    let (Checkpoint::Change(_), Some(chain), Some(generation)) = (
        &req.checkpoint,
        req.publication.1.chain,
        req.publication.1.claim.lane_generation,
    ) else {
        return Ok(None);
    };
    if !coverage.minted_here(&req.publication)
        || provisional.contains_key(&req.scope)
        || ledger
            .owed_retirement(&req.scope, PurgeLane::Change)
            .is_some()
        || ledger.purge_owed(&req.scope, PurgeLane::Change)
    {
        return Ok(None);
    }
    let stored = store.read_change_metadata(account_id, &req.scope).await?;
    let Some(tag) = stored.tag.filter(|_| stored.present) else {
        return Ok(None);
    };
    if stored.generation != generation {
        return Ok(None);
    }
    if tag.epoch != chain.tag.epoch {
        // A row of a chain this attachment's drive restarted onto, directly
        // or through further restarts, after the receipt's chain: the drive
        // published every position of it later, so the row is newer.
        return Ok(coverage
            .chain_succeeds(&req.scope, generation, chain.tag.epoch, tag.epoch)
            .then_some(StoredCover::Deeper));
    }
    Ok(match tag.sequence.cmp(&chain.tag.sequence) {
        std::cmp::Ordering::Equal => Some(StoredCover::Exact),
        std::cmp::Ordering::Greater => Some(StoredCover::Deeper),
        std::cmp::Ordering::Less => None,
    })
}
