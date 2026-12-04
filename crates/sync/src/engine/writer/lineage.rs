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
        done: oneshot::Sender<Result<(ScopeLineage, crate::cursor::ScopeFence), BeginFailure>>,
    ) {
        let Some((debt, minted)) = self.coverage.open_lineage_begin(&scope, expected_fence) else {
            let _ = done.send(Err(Error::Superseded.into()));
            return;
        };
        self.lineages.remove(&scope);
        self.backfill_permits.revoke_scope(&scope);
        // Before the store await: see `SyncControl::forget_scope_durable`.
        self.control
            .forget_scope_durable(&scope, delete_change_cursor);
        let account_id = self.account_id.clone();
        let store = Arc::clone(&self.store);
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
        let now = jiff::Timestamp::now().as_second();
        for stamped in &debt.reports {
            ledger
                .accrue()
                .ingest_debt_only(&stamped.report, stamped.generation, now);
        }
        let lineage = ScopeLineage {
            id: crate::cursor::LineageId::mint(),
            generation,
        };
        // A begin that deletes the change row releases the lane's mark in the
        // same atomic write: the mark asks for exactly that delete, and a
        // provisional row's birth mark (see `ProvisionalRows`) would otherwise
        // outlive its row and gate the new lineage's first write. A begin that
        // keeps the row keeps its mark and its ownership.
        let mut staged = ledger.stage();
        if delete_change_cursor {
            staged.settle_purge(&scope, PurgeLane::Change);
        }
        let written = store
            .begin_scope_lineage(
                &account_id,
                crate::cursor::LineageBegin {
                    scope: scope.clone(),
                    lineage: lineage.clone(),
                    delete_change_cursor,
                },
                (*staged).clone(),
            )
            .await;
        match written {
            Ok(()) => {
                staged.commit(ledger);
                self.lineages.insert(scope.clone(), Some(lineage.clone()));
                self.completed_backfills.remove(&scope);
                if delete_change_cursor {
                    self.provisional.rows.remove(&scope);
                }
                let current = self.coverage.close_lineage_begin(
                    &scope,
                    LineageGate::Present(lineage.clone()),
                    minted,
                );
                let _ = done.send(if current {
                    Ok((lineage, minted))
                } else {
                    Err(Error::Superseded.into())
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
                if let Err(ledger_error) = persist_ledger_only(&account_id, &store, ledger).await {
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
                let _ = done.send(Err(BeginFailure { error, minted }));
            }
        }
    }
}
