//! Writer operations: scope lineage. See `crate::cursor::lineage`.

use super::*;
use crate::cursor::ScopeLineage;
use crate::cursor::lineage::LineageGate;

impl Writer {
    /// The scope's durable lineage, read from the store the first time and
    /// mirrored into the coverage ledger, which is what admits publications.
    pub(super) async fn lineage_of(
        &mut self,
        scope: &CursorScope,
    ) -> Result<Option<ScopeLineage>, Error> {
        if let Some(known) = self.lineages.get(scope) {
            return Ok(known.clone());
        }
        let read = self
            .store
            .get_scope_lineage(&self.account_id, scope)
            .await?;
        self.lineages.insert(scope.clone(), read.clone());
        self.coverage.set_lineage(
            scope,
            read.clone()
                .map_or(LineageGate::Absent, LineageGate::Present),
        );
        Ok(read)
    }

    /// Refuse a write carrying `lineage` when the scope's current lineage is
    /// another one (or none, or the store cannot say). `None` refuses nothing.
    pub(super) async fn lineage_mismatch(
        &mut self,
        scope: &CursorScope,
        lineage: Option<crate::cursor::LineageId>,
    ) -> Option<Error> {
        // A scope that never announces never has a lineage: nothing to read.
        if lineage.is_none() && crate::cursor::lineage::announced_membership(scope).is_none() {
            return None;
        }
        match self.lineage_of(scope).await {
            Ok(current) if current.as_ref().map(|current| current.id) == lineage => None,
            Ok(_) => Some(Error::Superseded),
            Err(error) => Some(error),
        }
    }

    /// Begin a new lineage of `scope` at `generation`.
    ///
    /// Before the first await, in one coverage critical section: refuse a
    /// stale owner (fence moved), mark the lineage unknown, retire the scope's
    /// publications and raise its fence. Every backfill permit of the scope is
    /// revoked, since the begin deletes the rows they read, and the control's
    /// durable snapshot forgets the lanes the begin deletes. The debt the
    /// retired publications carried rides the begin's own atomic store write.
    ///
    /// A failed store write leaves the mirror unknown and forgets the writer's
    /// copy, so the next question rereads the store (the write may have
    /// committed); its debt is persisted on its own, as an account reset does,
    /// and the failure carries the fence the begin minted (see
    /// `BeginFailure`).
    /// Provisional ownership of a deleted change row is released only after
    /// the delete committed.
    pub(super) async fn begin_lineage(
        &mut self,
        scope: CursorScope,
        generation: bifrost_types::IdentityGeneration,
        delete_change_cursor: bool,
        expected_fence: crate::cursor::ScopeFence,
        authority: Option<LineageAuthority>,
        done: oneshot::Sender<Result<LineageStarted, BeginFailure>>,
    ) {
        let retirements = self.control.lane_retirements();
        let admission = match retirements.admit(&scope, &PurgeLane::ALL) {
            Ok(admission) => admission,
            // A retirement pending since the caller's classified read: its
            // authority is stale, not its ownership (see `BeginFailure`).
            Err(error) => {
                let _ = done.send(Err(BeginFailure::stale(error, None)));
                return;
            }
        };
        for lane in PurgeLane::ALL {
            let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
            if ledger.owed_retirement(&scope, lane).is_some() {
                let settled = super::reset::settle_purge(
                    &self.account_id,
                    &self.store,
                    ledger,
                    &mut self.completed_backfills,
                    &mut self.provisional.rows,
                    &scope,
                    lane,
                )
                .await;
                // Settled: the caller's read predates it and rereads. An op
                // still awaiting confirmation is the same stale authority (the
                // writer finishes it on its own), so it rereads too. A failed
                // settle keeps its own error and the owed mark.
                let _ = done.send(Err(stale_settle(settled)));
                return;
            }
        }
        // A begin that keeps the change row adopts it into the new lane
        // generation. A change-lane mark other than a provisional row's own
        // birth mark condemns that row (a restart's, a deletion's, a refused
        // verdict's), and the row the caller classified was read before the
        // mark: adopting it would carry a condemned cursor into an authority
        // nothing condemns. Settle the mark first and answer `Superseded`, so
        // the establishment rereads the lane and finds it absent.
        if !delete_change_cursor {
            let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
            if ledger.purge_owed(&scope, PurgeLane::Change)
                && !super::provisional::born_only(&self.provisional.rows, &scope)
            {
                let settled = super::reset::settle_purge(
                    &self.account_id,
                    &self.store,
                    ledger,
                    &mut self.completed_backfills,
                    &mut self.provisional.rows,
                    &scope,
                    PurgeLane::Change,
                )
                .await;
                let _ = done.send(Err(stale_settle(settled)));
                return;
            }
        }
        let (expected_generations, expected_change_row) = authority
            .map_or((None, None), |authority| {
                (Some(authority.generations), authority.change_row)
            });
        // Before opening the begin, which retires the scope's publications in
        // memory and so can release a pause waiter before any store await (see
        // `SyncControl::forget_scope_durable`). A begin refused as superseded
        // then leaves the lanes omitted: an under-report, the safe direction.
        self.control
            .forget_scope_durable(&scope, delete_change_cursor);
        let Some((debt, minted)) = self.coverage.open_lineage_begin(&scope, expected_fence) else {
            let _ = done.send(Err(Error::Superseded.into()));
            return;
        };
        self.lineages.remove(&scope);
        self.backfill_permits.revoke_scope(&scope);
        let account_id = self.account_id.clone();
        let store = Arc::clone(&self.store);
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
        let now = jiff::Timestamp::now().as_second();
        for stamped in &debt.reports {
            store.accrue(ledger).ingest_debt_only(stamped, now);
        }
        let lineage = ScopeLineage {
            id: crate::cursor::LineageId::mint(),
            generation,
        };
        // Every begin retires the backfill lane. Release its mark in that
        // transaction so the next resume read keeps the generation this begin
        // returned. Apply the same rule to a deleted change row; keeping that
        // row keeps its birth mark and its ownership.
        let mut staged = ledger.stage();
        staged.settle_purge(&scope, PurgeLane::Backfill);
        if delete_change_cursor {
            staged.settle_deleted_row(&scope, PurgeLane::Change);
        }
        let written = store
            .begin_scope_lineage(
                &account_id,
                crate::cursor::LineageBegin {
                    expected_change_row,
                    expected_generations,
                    scope: scope.clone(),
                    lineage: lineage.clone(),
                    delete_change_cursor,
                },
                (*staged).clone(),
            )
            .await;
        match written {
            Ok(generations) => {
                staged.commit(ledger);
                // The store retired the backfill rows a pre-begin loss
                // condemned; its request must not outlive them and later
                // delete the new lineage's progress.
                self.coverage
                    .settle_backfill_discard_by_lineage(&scope, minted);
                self.lineages.insert(scope.clone(), Some(lineage.clone()));
                self.completed_backfills.remove(&scope);
                if delete_change_cursor {
                    self.provisional.rows.remove(&scope);
                } else if let Some(row) = self.provisional.rows.get_mut(&scope) {
                    row.generation = generations.change;
                }
                let admitted = retirements.validate(&scope, &admission);
                let current = self.coverage.close_lineage_begin(
                    &scope,
                    LineageGate::Present(lineage.clone()),
                    minted,
                );
                // A moved fence (another owner) outranks a retirement that
                // registered during the write; that one leaves the begin
                // committed under the minted fence the owner keeps, with only
                // its read stale.
                let _ = done.send(match admitted {
                    _ if !current => Err(Error::Superseded.into()),
                    Err(error) => Err(BeginFailure::stale(error, Some(minted))),
                    Ok(_guard) => Ok((lineage, minted, generations)),
                });
            }
            Err(error) => {
                tracing::warn!(
                    target: "bifrost.sync.changes",
                    account = ?account_id,
                    scope = ?scope,
                    error = %error,
                    "scope lineage begin failed; the scope announces nothing until its \
                     lineage is read again"
                );
                // The write may have committed and purged the rows; positive
                // completion evidence must not outlive rows that may be gone,
                // or the next resume read reports the honest empty answer as a
                // hidden completion. Forgetting it is the safe direction.
                self.completed_backfills.remove(&scope);
                if let Err(ledger_error) = async {
                    self.reconcile_checkpoint_write().await?;
                    if let Some(ledger) = &self.ledger {
                        persist_ledger_only(&account_id, &store, ledger).await?;
                    }
                    Ok::<(), Error>(())
                }
                .await
                {
                    tracing::warn!(
                        target: "bifrost.sync.changes",
                        account = ?account_id,
                        scope = ?scope,
                        error = %ledger_error,
                        "could not persist the debt a failed lineage begin retired"
                    );
                }
                // The fence moved all the same. Hand it to the owner unless
                // something else has moved it since, so its retry is not
                // mistaken for a walk a reset superseded.
                let minted = (self.coverage.scope_fence(&scope) == minted).then_some(minted);
                // The store's `Superseded` is its refusal of the generations
                // or row identity the caller classified; while the owner's
                // minted fence still stands that is a stale read, not a lost
                // scope.
                let reread = minted.is_some() && matches!(error, Error::Superseded);
                let _ = done.send(Err(BeginFailure {
                    error,
                    minted,
                    reread,
                }));
            }
        }
    }
}

/// A begin's own settle of an owed purge or retirement, as its refusal: a
/// settled one, or an op-ordered one still awaiting confirmation
/// (`LaneRetirementPending`), leaves the caller's read stale; any other
/// failure is the store's.
fn stale_settle(settled: Result<(), Error>) -> BeginFailure {
    match settled {
        Ok(()) => BeginFailure::stale(Error::Superseded, None),
        Err(Error::LaneRetirementPending) => {
            BeginFailure::stale(Error::LaneRetirementPending, None)
        }
        Err(error) => error.into(),
    }
}
