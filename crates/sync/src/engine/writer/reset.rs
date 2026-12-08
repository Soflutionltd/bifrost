//! Writer operations: reset.

use super::*;

impl Writer {
    pub(super) async fn get_backfill(
        &mut self,
        scope: CursorScope,
        done: oneshot::Sender<Result<crate::LaneRead<BackfillCheckpoint>, Error>>,
    ) {
        let _ = done.send(self.read_backfill(&scope).await);
    }

    async fn read_backfill(
        &mut self,
        scope: &CursorScope,
    ) -> Result<crate::LaneRead<BackfillCheckpoint>, Error> {
        let retirements = self.control.lane_retirements();
        let admission = retirements.admit(scope, &[PurgeLane::Backfill])?;
        let account_id = self.account_id.clone();
        let store = Arc::clone(&self.store);
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
        settle_purge(
            &account_id,
            &store,
            ledger,
            &mut self.completed_backfills,
            &mut self.provisional.rows,
            scope,
            PurgeLane::Backfill,
        )
        .await?;

        store
            .read_backfill_lane(&account_id, scope)
            .await
            .and_then(|selected| {
                let _admitted = retirements.validate(scope, &admission)?;
                validate_backfill_selection(
                    scope,
                    self.completed_backfills.get(scope) == Some(&selected.generation),
                    selected.checkpoint.as_ref(),
                )?;
                if selected
                    .checkpoint
                    .as_ref()
                    .is_some_and(proves_backfill_completion)
                {
                    self.completed_backfills
                        .insert(scope.clone(), selected.generation);
                }
                Ok(selected)
            })
    }

    /// Issue the permit in the same writer turn as the read. The backend
    /// returns the position and its generation in one snapshot.
    ///
    /// The resume position is validated the way a walk's is
    /// (`BackfillScan::begin_walk`): stored rows are not a valid resume
    /// position while a loss recorded against the scope is unrepaired. A user
    /// whose backfill lost a page expects the missing mail replayed, not
    /// resumed past, so while the scope holds a current discard request the
    /// issue answers `Superseded`: retry once the loss is settled.
    ///
    /// Refused rather than repaired here. Running the orchestrator's unbounded
    /// discard in this turn was weighed and refused: an engine walk publishes
    /// concurrently with the writer, and a page it registers before either of
    /// the discard's fences is retired without being counted lost, so a page a
    /// departing receiver never read leaves no trace and a walk settled on an
    /// unchanged watermark never reruns. Repairing here safely needs a claim
    /// on the scope against engine publication for the whole discard.
    ///
    /// The watermark is sampled FIRST: a loss recorded after it moves the
    /// watermark, so the resume read is refused (`Superseded`, retry) and a
    /// persist under the permit is too.
    ///
    /// A request `detach` has already sent still counts: detach sends copies
    /// and the entry stands until the writer settles it. Not covered: a loss
    /// recorded while a persist's store write is in flight.
    pub(super) async fn issue_backfill_permit(
        &mut self,
        scope: CursorScope,
        done: oneshot::Sender<Result<(BackfillPermit, Option<BackfillCheckpoint>), Error>>,
    ) {
        let baseline = self.coverage.undelivered_watermark(&scope);
        if self.coverage.backfill_loss_outstanding(&scope) {
            let _ = done.send(Err(Error::Superseded));
            return;
        }
        let control = self.control.clone();
        let retirements = control.lane_retirements();
        let admission = match retirements.admit(&scope, &[PurgeLane::Backfill]) {
            Ok(admission) => admission,
            Err(error) => {
                let _ = done.send(Err(error));
                return;
            }
        };
        let result = match self.read_backfill(&scope).await {
            Ok(_) if self.coverage.undelivered_watermark(&scope) != baseline => {
                Err(Error::Superseded)
            }
            read => read.and_then(|lane| {
                let _admitted = retirements.validate(&scope, &admission)?;
                let permit = self.backfill_permits.issue(
                    self.account_id.clone(),
                    scope.clone(),
                    baseline,
                    lane.generation,
                );
                Ok((permit, lane.checkpoint))
            }),
        };
        let _ = done.send(result);
    }

    /// A consumer's own backfill progress. Carries no publication, so it is
    /// judged by the permit (freshness, and the loss watermark its resume
    /// position was validated against) and by the ledger (completion), the
    /// checks an acknowledgement gets from its claim and from
    /// `completion_refusal`. The watermark here guards the rows the attempt
    /// read, not pages it published: the engine published none of them.
    pub(super) async fn persist_backfill(
        &mut self,
        permit: BackfillPermit,
        checkpoint: BackfillCheckpoint,
        done: oneshot::Sender<Result<crate::AckOutcome, Error>>,
    ) {
        if checkpoint.scope != permit.scope {
            let _ = done.send(Err(Error::Other(format!(
                "backfill checkpoint for {:?} offered on a permit for {:?}",
                checkpoint.scope, permit.scope
            ))));
            return;
        }
        // Rows this attempt read were deleted after it started: a provider
        // deletion, a lost-page discard or an account reset. Writing now would
        // put a resume position past ground the replacement walk must re-read.
        // And a loss recorded against the scope since the permit's resume
        // position was validated condemns the rows that position extends,
        // before any discard has deleted them.
        if !self.backfill_permits.is_current(&permit)
            || self.coverage.undelivered_watermark(&permit.scope) != permit.loss_baseline
        {
            let _ = done.send(Err(Error::Superseded));
            return;
        }
        let retirements = self.control.lane_retirements();
        let admission = match retirements.admit(&checkpoint.scope, &[PurgeLane::Backfill]) {
            Ok(admission) => admission,
            Err(error) => {
                let _ = done.send(Err(error));
                return;
            }
        };
        let account_id = self.account_id.clone();
        let store = Arc::clone(&self.store);
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
        // A current permit was issued after any deletion, and issuing it read
        // the rows, which settled the purge. This is the same rule applied once
        // more rather than an argument about who could have reached here.
        if let Err(error) = settle_purge(
            &account_id,
            &store,
            ledger,
            &mut self.completed_backfills,
            &mut self.provisional.rows,
            &checkpoint.scope,
            PurgeLane::Backfill,
        )
        .await
        {
            let _ = done.send(Err(error));
            return;
        }

        let complete_scope =
            proves_backfill_completion(&checkpoint).then(|| checkpoint.scope.clone());
        // A completion marker over open debt makes the next attach skip a scope
        // that still owes objects. The ledger keeps the debt either way, but the
        // marker is what suppresses the walk that would re-read it.
        if crate::backfill::marker::BackfillKey::decode(&checkpoint.partition).is_completion()
            && !ledger.completion_permitted(&checkpoint.scope)
        {
            let _ = done.send(Ok(crate::AckOutcome::Withheld(CompletionRefusal::OpenDebt)));
            return;
        }
        let scope = checkpoint.scope.clone();
        let result = store
            .apply_transition(
                &account_id,
                CheckpointTransition {
                    row_tag: None,
                    expected_generation: Some(permit.generation),
                    checkpoint: Checkpoint::Backfill(checkpoint),
                    ledger: ledger.clone(),
                },
            )
            .await;
        if result.is_ok()
            && let Ok(_admitted) = retirements.validate(&scope, &admission)
        {
            // The write replaced or compacted snapshot rows; the store door
            // dropped them before its await, and this write, carrying no
            // publication, is never announced.
            if let Some(scope) = complete_scope {
                self.completed_backfills.insert(scope, permit.generation);
            }
        }
        let _ = done.send(result.map(|()| crate::AckOutcome::Durable));
    }
    pub(super) async fn discard_backfill_progress(
        &mut self,
        request: crate::cursor::coverage::BackfillDiscard,
        done: oneshot::Sender<Result<super::DiscardReply, Error>>,
    ) {
        // A producer can wait for queue admission while a reset replaces the walk.
        // A user expects that replacement's earned progress to survive an old
        // loss. Refuse stale requests before touching completion state or debt,
        // and say so: the orchestrator must not walk as if it had deleted.
        if !self.coverage.backfill_discard_is_current(&request) {
            let _ = done.send(Ok(super::DiscardReply::Stale(
                self.coverage.backfill_floor(),
            )));
            return;
        }
        let scope = request.scope;
        // A stale request was answered above and leaves the replacement's
        // snapshot alone; `discard_backfill` drops the lanes before it fences.
        let account_id = self.account_id.clone();
        let store = Arc::clone(&self.store);
        let coverage = Arc::clone(&self.coverage);
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
        // No purge settle here, deliberately. A discard deletes rows and writes
        // none, so it cannot put a row under an owed purge mark, and the mark
        // it leaves behind is settled by the next read or write. Settling first
        // would let a settle failure return before the discard raises its
        // fence, so a late barrier from the discarded attempt would pass.

        // The change cursor stays and nothing re-establishes: this is not
        // a reset, the scope is healthy and its walk simply cannot be
        // resumed from where it stopped.
        //
        // But deleting the rows is not enough on its own, because the
        // publications of the discarded attempt are still outstanding. A
        // replacement consumer holding a later page can let this delete
        // finish and acknowledge afterwards, and the writer would honour
        // it and RECREATE exactly the resume position past the hole that
        // the discard existed to remove. So the discarded attempt is
        // fenced by the same machinery a reset uses: `invalidate_scope`
        // retires the scope's publications, raises the acknowledgement
        // fence past every id minted before now, and hands back their
        // debt - which must be ingested here or the obligations vanish
        // with the publications carrying them.
        //
        // Two passes for the reason the reset has two: the delete below
        // is an await, and a still-running walk can register a further
        // publication inside it.
        // Unbounded: the orchestrator sends this BEFORE its retry mints
        // anything, so there is nothing newer to protect.
        let discarded = discard_backfill(
            &account_id,
            &store,
            &coverage,
            ledger,
            &scope,
            None,
            crate::RetireExpect::Current,
            &mut self.completed_backfills,
            &mut self.backfill_permits,
        )
        .await;
        // Sampled after every fence this turn raised, in this writer turn, so
        // the retry it precedes is not fenced by its own discard.
        let _ =
            done.send(discarded.map(|()| super::DiscardReply::Deleted(coverage.backfill_floor())));
    }
    pub(super) async fn reset_account_for_schema_recovery(
        &mut self,
        done: oneshot::Sender<Result<(), Error>>,
    ) {
        let account_id = self.account_id.clone();
        let store = Arc::clone(&self.store);
        let coverage = Arc::clone(&self.coverage);
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
        self.backfill_permits.revoke_account();
        // The clear deletes every row the snapshot names, or may have: out of
        // it before the first invalidation can release a pause waiter.
        self.control.forget_all_durable();

        // The account-wide form of the `ResetScope` arm below, with the
        // same two-pass shape. Pass 1 retires every scoped publication,
        // takes the whole carry-forward slot and raises the account
        // fence BEFORE the first await, so nothing registered so far
        // can be acknowledged after the clear. Its debt rides the
        // clear's own atomic ledger write rather than a separate one.
        // The discard requests are taken in the same cut as the raise (see
        // `invalidate_account_taking_discards`): exactly the ones it outdated.
        let (debt, outdated) = coverage.invalidate_account_taking_discards();
        let now = jiff::Timestamp::now().as_second();
        for stamped in &debt.reports {
            store
                .accrue(ledger)
                .ingest_debt_only(&stamped.report, stamped.generation, now);
        }
        // Pass 1 made every request it took stale, and a stale request is
        // refused wherever it is delivered. If the clear fails, the rows past
        // each lost page survive it, so the replay obligation moves onto the
        // live ledger as a backfill purge mark before the stage below: a
        // committed clear forgets the marks with the rows, a failed one keeps
        // them, and the failure-path write makes them durable.
        for request in outdated {
            store
                .accrue(ledger)
                .owe_purge(&request.scope, PurgeLane::Backfill);
        }
        // What the clear deletes, the ledger written with it stops naming:
        // barrier resume positions and owed backfill purges. Staged, so a
        // failed clear - which deleted nothing - keeps both. Incidents and
        // their operator decisions survive, as debt does (see
        // `DebtLedger::forget_cleared_rows`).
        let mut staged = ledger.stage();
        staged.forget_cleared_rows();
        staged.rebaseline_after_account_clear(crate::RebaselineReason::SchemaReset);
        let cleared = store
            .clear_account_checkpoints(&account_id, (*staged).clone())
            .await;
        if cleared.is_ok() {
            staged.commit(ledger);
            // The new account demand reaches every live receiver as a
            // destructive marker of the current discovery.
            if let Some(delivery) = coverage.bound_delivery() {
                delivery.set_topology_demand(
                    ledger
                        .rebaseline_demands()
                        .iter()
                        .find(|demand| demand.target == crate::RebaselineTarget::Account)
                        .map(|demand| demand.id),
                );
            }
        }
        // The clear deletes every lineage, or may have: nothing the writer
        // remembers about one is authoritative now. Both copies are dropped,
        // so nothing announces until its scope's lineage is read again.
        self.lineages.clear();
        coverage.forget_lineages();
        // A confirmed clear removed the provisional rows. After an error
        // reconciliation preserves any birth rows that survived the call.
        if cleared.is_ok() {
            self.completed_backfills.clear();
            self.provisional.rows.clear();
        }
        // Pass 2 closes the window the clear's await opened: anything
        // registered meanwhile is retired, fenced and its debt carried.
        let (debt, outdated) = coverage.invalidate_account_taking_discards();
        // Reconcile before adding new loss marks so an earlier clear cannot
        // release a mark owed for a publication that raced with it.
        let reconciled = self.reconcile_checkpoint_write().await;
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
        let carried = !debt.reports.is_empty();
        let now = jiff::Timestamp::now().as_second();
        for stamped in &debt.reports {
            store
                .accrue(ledger)
                .ingest_debt_only(&stamped.report, stamped.generation, now);
        }
        // Requests recorded during the clear's await, taken with pass 2's raise
        // and stale. After a committed clear their rows are gone and nothing
        // could have recreated them inside this writer turn; after a failed one
        // they owe a purge, which the failure-path write below persists. A
        // request recorded after pass 2's raise - during the reconcile await
        // above, say - was not taken: it is current, about a walk this clear
        // did not outdate, and stays outstanding for its own settlement.
        for request in outdated {
            if cleared.is_err() {
                store
                    .accrue(ledger)
                    .owe_purge(&request.scope, PurgeLane::Backfill);
            }
        }
        // Written after a FAILED clear too: pass 1 already removed its
        // debt from the coverage ledger, so without this write it would
        // live only in writer memory and be lost if the reset exhausts
        // and the slot detaches. That write cannot change the answer
        // (`cleared` is already `Err`); a pass-2 failure after a
        // committed clear does, so the caller retries.
        let second = if cleared.is_err() || carried {
            match reconciled {
                Ok(()) => persist_ledger_only(&account_id, &store, ledger).await,
                Err(error) => Err(error),
            }
        } else {
            Ok(())
        };
        if let Err(error) = &second {
            tracing::warn!(
                target: "bifrost.sync.changes",
                account = ?account_id,
                error = %error,
                "account reset could not persist the debt of the publications it retired"
            );
        }
        let _ = done.send(cleared.and(second));
    }
    pub(super) async fn reset_scope(
        &mut self,
        scope: CursorScope,
        kind: ScopeReset,
        done: oneshot::Sender<Result<(), Error>>,
    ) {
        let delete_backfill = kind == ScopeReset::Deletion;
        let account_id = self.account_id.clone();
        let store = Arc::clone(&self.store);
        let coverage = Arc::clone(&self.coverage);
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
        let provisional = &mut self.provisional.rows;
        // Before the first await: the ledger write below can fail before the
        // delete is attempted, and the attempt must be revoked regardless.
        // The purge of both lanes is owed from here on, and the marks ride the
        // first ledger write below with the retired debt. A store that then
        // refuses a delete leaves that lane's mark durable, so this attachment
        // and every later one settle it before reading or writing that lane of
        // the scope: a folder recreated under the same id must neither read
        // back its predecessor's completion marker and skip its cold-start
        // walk, nor resume from its predecessor's change cursor and skip its
        // baseline.
        if delete_backfill {
            self.backfill_permits.revoke_scope(&scope);
            store.accrue(ledger).owe_deletion_purge(&scope);
        }
        // A restart condemns the change row. The mark is owed before the first
        // await too, and it stays in this writer's ledger whatever the store
        // answers: a refused first write leaves it for the next ledger write of
        // this attachment to make durable, and every change read meanwhile
        // settles it first. Once durable, a refused delete no longer depends
        // on the slot's in-memory record: the next attachment's first read of
        // the lane purges the row instead of resuming it. A disable owes
        // nothing (see `ScopeReset::Disable`).
        if kind == ScopeReset::Restart {
            let mut accrual = store.accrue(ledger);
            accrual.owe_purge(&scope, PurgeLane::Change);
            accrual.put_rebaseline_demand(crate::RebaselineDemand::new(
                crate::RebaselineTarget::Scope(scope.clone()),
                crate::RebaselineReason::RestartScope,
            ));
        }
        // A restart or deletion owes the scope's change-lane mark on its own
        // account, so a provisional row there is no longer born-only: flagged
        // refused, no commit can pardon the reset's mark and every read
        // purges the row first. A disable owes no mark and leaves the row's
        // birth mark to its verdict.
        if kind != ScopeReset::Disable
            && let Some(row) = provisional.get_mut(&scope)
        {
            row.refused = true;
            row.reset_condemned = true;
        }
        let mut cursor_gone = false;
        // Every kind deletes the change row, and a deletion the backfill rows:
        // out of the pause snapshot before the first invalidation can release
        // a waiter.
        self.control
            .forget_lanes_durable(&scope, true, delete_backfill);

        // Nothing here touches backfill capacity explicitly, and that is
        // the fix rather than an omission. `invalidate_scope` removes the
        // scope's boundary registrations, and those registrations ARE the
        // capacity, so both passes free it atomically with the retirement
        // - including a page the still-running walk published inside the
        // store awaits below, and including pages a later publication had
        // already superseded. The previous shape kept a separate permit
        // map and needed a reset counter, a per-pass id list, and a rule
        // about registrations racing retirements; each of those was a
        // seam, and each seam was a defect.
        // Retiring the scope's publications and extracting their debt
        // is ONE ledger operation, and it happens BEFORE the first
        // await. Snapshotting the debt first and invalidating after the
        // store writes left an await window in which a still-running
        // scope could register a further publication: invalidation
        // would then retire it, but its debt was never in the
        // persisted snapshot, so the obligation vanished.
        let mut debt = if delete_backfill {
            coverage.invalidate_scope_deleting(&scope)
        } else {
            coverage.invalidate_scope(&scope)
        };
        let now = jiff::Timestamp::now().as_second();
        for stamped in &debt.reports {
            store
                .accrue(ledger)
                .ingest_debt_only(&stamped.report, stamped.generation, now);
        }
        if !delete_backfill {
            carry_backfill_loss(
                &coverage,
                &store,
                ledger,
                &self.control,
                &mut self.backfill_permits,
                &scope,
            );
        }
        let result = async {
            if !delete_backfill {
                // A restart or disable: the retired debt (and a restart's
                // mark) is durable before the delete, and a refused ledger
                // write leaves the row for the retry.
                persist_ledger_only(&account_id, &store, ledger).await?;
                let deleted = store
                    .retire_current(&account_id, &scope, PurgeLane::Change)
                    .await;
                cursor_gone = deleted.is_ok();
                deleted?;
                if kind != ScopeReset::Restart && !ledger.restart_intents.contains(&scope) {
                    return Ok(());
                }
                // The row is gone; release the mark durably. A refused
                // release answers `Err` even though the row is gone: the lane
                // is not usable until the mark is released (its next read
                // would fail on the same write), and the restart's retry owner
                // must stay armed until it is.
                let mut settled = ledger.stage();
                settled.settle_deleted_row(&scope, PurgeLane::Change);
                let released = persist_ledger_only(&account_id, &store, &settled).await;
                if released.is_ok() {
                    settled.commit(ledger);
                }
                return released;
            }
            // A deletion. The marks (and the retired debt) are written before
            // any delete, but a refused write does not stop the deletes: the
            // marks are then held only in this writer's memory, and if every
            // later write (the writer's drain flush included) is refused too
            // they are lost with the attachment, so a row actually deleted now
            // is the surest thing that survives a detach. Both deletes are attempted whatever
            // the others answer, for the same reason.
            // Its answer is not needed: the write after the deletes carries
            // everything it would have, and is the one whose failure counts.
            if persist_ledger_only(&account_id, &store, ledger)
                .await
                .is_err()
            {
                let _ = store.reconcile_ledger(&account_id, ledger).await;
            }
            let backfill = store
                .retire_current(&account_id, &scope, PurgeLane::Backfill)
                .await;
            if backfill.is_ok() {
                self.completed_backfills.remove(&scope);
            }
            let cursor = store
                .retire_current(&account_id, &scope, PurgeLane::Change)
                .await;
            cursor_gone = cursor.is_ok();
            // One more ledger write, whatever happened above: it releases the
            // lanes whose rows are confirmed gone and keeps the others owed. It
            // is also the second attempt at a mark the first write could not
            // make durable, rather than leaving that to whatever ledger write
            // this attachment happens to make before it detaches. A lane is
            // released only durably; a failure here leaves its mark, whose
            // settle then finds nothing to delete.
            let mut settled = ledger.stage();
            if backfill.is_ok() {
                settled.settle_purge(&scope, PurgeLane::Backfill);
            }
            if cursor.is_ok() {
                settled.settle_deleted_row(&scope, PurgeLane::Change);
            }
            let recorded = persist_ledger_only(&account_id, &store, &settled).await;
            if recorded.is_ok() {
                settled.commit(ledger);
            }
            recorded.and(backfill).and(cursor)
        }
        .await;
        // Ownership follows the change row, not the reset request. A
        // refused delete leaves that row abort-owned; release the mark only
        // once its deletion has succeeded, whatever else failed around it.
        // Retaining it cannot let the old attempt's abort delete a
        // freshly established cursor: both reset callers
        // (`establish_if_absent`, `restart_scope_admitted`) re-establish
        // through `run_establish`, which reads the row first and reaches
        // `PersistEstablished` only when the read answered ABSENT. A
        // still-provisional row is answered absent to that live read, so
        // it is overwritten rather than resumed, and the persist then
        // releases the mark. A committed row that survived a failed
        // restart is never resumed: its purge mark makes that read
        // delete it first.
        if cursor_gone {
            provisional.remove(&scope);
        }
        // Second pass, closing the window the deletes just opened.
        // Anything the still-draining scope published while they were
        // in flight is retired here, its debt carried, and the fence
        // moved past it - so a late acknowledgement cannot re-create
        // the cursor row this reset deleted. Ids minted after this
        // point (the re-establish) sit above the fence.
        debt = if delete_backfill {
            coverage.invalidate_scope_deleting(&scope)
        } else {
            coverage.invalidate_scope(&scope)
        };
        let owes_loss = !delete_backfill
            && carry_backfill_loss(
                &coverage,
                &store,
                ledger,
                &self.control,
                &mut self.backfill_permits,
                &scope,
            );
        let mut result = result;
        if !debt.reports.is_empty() || owes_loss {
            let now = jiff::Timestamp::now().as_second();
            for stamped in &debt.reports {
                store
                    .accrue(ledger)
                    .ingest_debt_only(&stamped.report, stamped.generation, now);
            }
            if let Err(error) = persist_ledger_only(&account_id, &store, ledger).await {
                tracing::warn!(
                    target: "bifrost.sync.changes",
                    account = ?account_id,
                    scope = ?scope,
                    error = %error,
                    "scope reset could not persist debt published during its deletes"
                );
                // A replay obligation taken in this pass lives only in this
                // writer's ledger until some later write lands: the reset
                // must not answer success over it. Quarantine and vanished-
                // scope cleanup log and move on, so for a disable the mark
                // then rides this attachment's next ledger write, a purge
                // settle, or the drain flush.
                if owes_loss {
                    result = result.and(Err(error));
                }
            }
        }
        let _ = done.send(result);
    }
}

/// Move a recorded backfill loss across a row-preserving scope reset, called
/// right after each of the reset's invalidation passes. Answers whether there
/// was one.
///
/// A restart or disable keeps the scope's backfill rows (re-walking a
/// completed scope on every cursor invalidation would re-hydrate it for
/// nothing) but raises the scope fence, and that makes an outstanding discard
/// request stale: the writer refuses it by its stamp, `begin_walk` ignores it,
/// and the walk on the next incarnation resumes from the rows that point past
/// the lost page, or a `Fixed` plan skips on its completion marker. A user
/// whose folder restarted after a page was lost expects the missing mail
/// replayed, so a request taken here becomes a durable backfill purge mark:
/// every read, consumer persist and acknowledgement of the lane settles it
/// first, deleting the suspect rows before anything resumes from them. A
/// consumer permit that read those rows is revoked, so it cannot rewrite one.
///
/// Taken after the pass's fence raise, never before it: a loss recorded
/// before the raise is in the map with the old stamp, so none falls between a
/// check and the raise. A current request recorded after the raise is taken
/// too; the mark is the stronger form of what it asks, so nothing is lost.
///
/// A request `detach` already sent stays in the map until the writer acts on
/// it (detach sends copies), so a reset queued ahead of that copy still takes
/// it here, and the copy is refused when it arrives.
pub(super) fn carry_backfill_loss(
    coverage: &PendingCoverage,
    store: &super::FencedStore,
    ledger: &mut crate::cursor::DebtLedger,
    control: &crate::control::SyncControl,
    permits: &mut super::BackfillPermits,
    scope: &CursorScope,
) -> bool {
    if !take_reset_backfill_loss(coverage, control, permits, scope) {
        return false;
    }
    store.accrue(ledger).owe_purge(scope, PurgeLane::Backfill);
    true
}

pub(super) fn take_reset_backfill_loss(
    coverage: &PendingCoverage,
    control: &crate::control::SyncControl,
    permits: &mut super::BackfillPermits,
    scope: &CursorScope,
) -> bool {
    if !coverage.take_backfill_discard(scope) {
        return false;
    }
    control.forget_lanes_durable(scope, false, true);
    permits.revoke_scope(scope);
    true
}

/// Complete an owed purge of one lane of `scope` - a provider deletion's
/// (either lane) or a restart's (the change lane) - if it is still owed; a
/// no-op otherwise.
///
/// Every writer path that reads or writes a lane's rows calls this for that
/// lane first. The backfill lane: the backfill read and permit issue, consumer
/// backfill `persist`, and a backfill acknowledgement. The change lane: the
/// change-cursor read, `PersistEstablished`, `ReattachInsert` and a change
/// acknowledgement. So while a lane's mark stands nothing reads the deleted
/// folder's row of that lane, and nothing writes a row a later settle would
/// then delete. The lanes are settled apart so that one lane's refused delete
/// cannot make the other lane unreadable: the change read gates attach.
///
/// An op-ordered mark joins or starts an invalidation and refuses transiently
/// until confirmation. The writer can settle the mark on a wake or retry,
/// independently of a reader.
///
/// For a legacy bare purge, the ledger with the mark (and any retired debt) is made durable,
/// the lane's rows are deleted, and only then is a ledger without the lane's
/// mark written and committed. A failure anywhere leaves the mark, and the
/// caller fails its request with the store error: a resume read answers an
/// error (the orchestrator then walks or establishes from scratch), an
/// acknowledgement fails as a store failure. A confirmed delete releases the
/// in-memory state that names the row at once - a cached completion, or the
/// change row's provisional ownership, which has no row left to roll back.
pub(super) async fn settle_purge(
    account_id: &AccountId,
    store: &Arc<super::FencedStore>,
    ledger: &mut crate::cursor::DebtLedger,
    completed_backfills: &mut HashMap<CursorScope, crate::LaneGeneration>,
    provisional: &mut ProvisionalMap,
    scope: &CursorScope,
    lane: PurgeLane,
) -> Result<(), Error> {
    if let Some(op) = ledger.owed_retirement(scope, lane) {
        let registry = store.retirements.get().expect("writer retirement owner");
        if !registry.confirmed_pair(op, scope, lane) {
            registry.attempt(
                store,
                account_id,
                op,
                &crate::cursor::retirements::Retirement::single(scope, lane),
            );
            return Err(Error::LaneRetirementPending);
        }
        match lane {
            PurgeLane::Backfill => {
                completed_backfills.remove(scope);
            }
            PurgeLane::Change => {
                provisional.remove(scope);
            }
        }
        let mut settled = ledger.stage();
        settled.settle_retirement(scope, lane, op);
        settled.settle_deleted_row(scope, lane);
        persist_ledger_only(account_id, store, &settled).await?;
        settled.commit(ledger);
    }
    if !ledger.purge_owed(scope, lane) {
        return Ok(());
    }
    // A provisional row's birth mark waits for its reattach verdict (see
    // `ProvisionalRows`): purging here would delete a row a cutover may still
    // install and that a same-lifecycle claim may adopt. The mark stays owed;
    // a writer of the row releases it in its own atomic write.
    if lane == PurgeLane::Change && super::provisional::born_only(provisional, scope) {
        return Ok(());
    }
    persist_ledger_only(account_id, store, ledger).await?;
    match lane {
        PurgeLane::Backfill => {
            store
                .retire_current(account_id, scope, PurgeLane::Backfill)
                .await?;
            completed_backfills.remove(scope);
        }
        PurgeLane::Change => {
            store
                .retire_current(account_id, scope, PurgeLane::Change)
                .await?;
            provisional.remove(scope);
        }
    }
    let mut settled = ledger.stage();
    settled.settle_deleted_row(scope, lane);
    persist_ledger_only(account_id, store, &settled).await?;
    settled.commit(ledger);
    Ok(())
}

/// Drop a scope's durable backfill rows AND fence the attempt that produced
/// them, as one writer-ordered operation.
///
/// Called both for the orchestrator's explicit discard and from the ack path
/// when a completion marker turns out to belong to a walk that lost pages: in
/// both cases every publication of that attempt is void, and leaving them
/// acknowledgeable is what lets a late ack rebuild the resume position the
/// discard just removed.
// Free function rather than a `Writer` method because the ack path calls it
// while holding a borrow of the writer's ledger; each argument is a distinct
// piece of writer state it must update.
#[allow(clippy::too_many_arguments)]
pub(super) async fn discard_backfill(
    account_id: &AccountId,
    store: &Arc<super::FencedStore>,
    coverage: &PendingCoverage,
    ledger: &mut crate::cursor::DebtLedger,
    scope: &CursorScope,
    through: Option<crate::cursor::coverage::OwnPublication>,
    expect: crate::RetireExpect,
    completed_backfills: &mut HashMap<CursorScope, crate::LaneGeneration>,
    permits: &mut super::BackfillPermits,
) -> Result<(), Error> {
    // The BACKFILL half only. Fencing the whole scope refused a replacement
    // consumer's acknowledgement of live batches it had really received, with an
    // `Unknown` no retry could ever satisfy and no instruction to reconcile -
    // after which the live cursor advances past changes nothing replayed. The
    // discard is about this scope's backfill rows and about nothing else.
    // The ceiling bounds publication retirement within one lane generation.
    // The store comparison protects replacement rows across generations.
    // A newer walk that has READ the rows but not yet minted is invisible to
    // this check. Sparing rows read after the ceiling's mint (a floor stamped
    // at `get_backfill`) was considered and refused: a read carries no
    // ownership, and a walk that read this old walk's row past the hole would
    // be protected and continue past it. Resume validity is answered at the
    // walk instead, so a delete here never removes rows a walk depends on: a
    // walk whose baseline already counts this loss finds its request still
    // outstanding (`backfill_loss_outstanding`) and restarts from scratch
    // without reading the rows, and a walk whose baseline predates the loss
    // is poisoned by the per-scope watermark, so it writes no row or proof and
    // replays. Deleting under either costs re-work, never a hole.
    let rows_belong_to_a_newer_attempt =
        through.is_some_and(|ceiling| coverage.backfill_minted_after(scope, ceiling));
    // `through` is proven minted by `coverage` (an `OwnPublication`), so the
    // number comparisons below stay inside one ledger's order.
    // Decided before the first await, so a consumer attempt that read the rows
    // this discard deletes is revoked even if the delete then fails. The branch
    // that protects a newer attempt deletes nothing and revokes nothing.
    if expect == crate::RetireExpect::Current && !rows_belong_to_a_newer_attempt {
        permits.revoke_scope(scope);
    }
    // Out of the pause snapshot before the invalidation below, which can
    // release a pause waiter ahead of the delete's await. The branch that
    // protects a newer attempt deletes nothing, so it keeps the snapshot.
    if !rows_belong_to_a_newer_attempt {
        store.forget_backfill_durable(scope);
    }
    let mut debt = coverage.invalidate_scope_backfill(scope, through);
    let now = jiff::Timestamp::now().as_second();
    for stamped in &debt.reports {
        store
            .accrue(ledger)
            .ingest_debt_only(&stamped.report, stamped.generation, now);
    }
    let result = async {
        persist_ledger_only(account_id, store, ledger).await?;
        if rows_belong_to_a_newer_attempt {
            tracing::warn!(
                target: "bifrost.sync.backfill",
                account = ?account_id,
                scope = ?scope,
                "a later backfill attempt has published on this scope; fencing the refused \
                 attempt without deleting rows that are not its own"
            );
            return Ok(());
        }
        let retired = store
            .retire_lane(account_id, scope, PurgeLane::Backfill, expect)
            .await?;
        if !retired {
            return Ok(());
        }
        permits.revoke_scope(scope);
        // Only a successful delete invalidates observed completion. A refused
        // receipt or a bounded discard protecting a newer walk must preserve it:
        // users still expect a bad resume selection to fail rather than lose mail.
        completed_backfills.remove(scope);
        Ok(())
    }
    .await;
    // Retire and settle atomically before the final ledger await. Loss recording
    // takes the same coverage lock, so a new loss after this retirement retains
    // its replay request even on another executor thread. Failed deletes and
    // bounded discards must keep their requests for a later unbounded retry.
    debt = coverage.finish_backfill_discard(scope, through, result.is_ok());
    if !debt.reports.is_empty() {
        let now = jiff::Timestamp::now().as_second();
        for stamped in &debt.reports {
            store
                .accrue(ledger)
                .ingest_debt_only(&stamped.report, stamped.generation, now);
        }
        if let Err(error) = persist_ledger_only(account_id, store, ledger).await {
            tracing::warn!(
                target: "bifrost.sync.backfill",
                account = ?account_id,
                scope = ?scope,
                error = %error,
                "could not persist debt published while a backfill discard was in flight"
            );
        }
    }
    result
}
