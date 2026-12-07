//! Resolve registered lane retirements independently of supervisor delivery.

use super::*;
use crate::cursor::retirements::Retirement;

impl Writer {
    pub(super) async fn drain_retirements(&mut self, retry: bool) {
        let control = self.control.clone();
        let registry = control.lane_retirements();
        if self.store.displaced() {
            return;
        }
        for (op, retirement) in registry.pending() {
            let result = self.resolve_retirement(op, &retirement).await;
            if self.store.displaced() {
                return;
            }
            match result {
                Ok(()) => registry.finish(op),
                Err(error) => tracing::warn!(target: "bifrost.sync.changes",
                    account = ?self.account_id, error = %error,
                    "lane retirement remains pending"),
            }
        }
        if self.has_owed_retirements()
            && let Err(error) = self.settle_owed_retirements(retry).await
        {
            tracing::warn!(target: "bifrost.sync.changes", account = ?self.account_id,
                error = %error, "could not settle confirmed lane retirements");
        }
        if retry && !self.store.displaced() {
            for (op, retirement) in registry.pending() {
                registry.retry(&self.store, &self.account_id, op, &retirement);
            }
        }
    }

    fn owed_retirements(&self) -> Vec<(CursorScope, PurgeLane, crate::RetirementOp)> {
        self.ledger.as_ref().map_or_else(Vec::new, |ledger| {
            PurgeLane::ALL
                .into_iter()
                .flat_map(|lane| {
                    ledger
                        .retirements_owed(lane)
                        .iter()
                        .map(move |(scope, op)| (scope.clone(), lane, *op))
                })
                .collect()
        })
    }

    pub(super) fn retirements_unresolved(&self) -> bool {
        self.control.lane_retirements().has_work() || self.has_owed_retirements()
    }

    fn has_owed_retirements(&self) -> bool {
        self.ledger.as_ref().is_some_and(|ledger| {
            PurgeLane::ALL
                .into_iter()
                .any(|lane| !ledger.retirements_owed(lane).is_empty())
        })
    }

    async fn settle_owed_retirements(&mut self, retry: bool) -> Result<(), Error> {
        self.reconcile_checkpoint_write().await?;
        let registry = self.control.lane_retirements();
        let mut settled = Vec::new();
        for (scope, lane, op) in self.owed_retirements() {
            if registry.confirmed_pair(op, &scope, lane) {
                settled.push((scope, lane, op));
            } else if retry {
                let footprint = Retirement::single(&scope, lane);
                registry.retry(&self.store, &self.account_id, op, &footprint);
            }
        }
        if settled.is_empty() {
            return Ok(());
        }
        let ledger = self.ledger.as_mut().expect("loaded retirement ledger");
        let mut staged = ledger.stage();
        for (scope, lane, op) in settled {
            staged.settle_retirement(&scope, lane, op);
            staged.settle_deleted_row(&scope, lane);
        }
        persist_ledger_only(&self.account_id, &self.store, &staged).await?;
        staged.commit(ledger);
        Ok(())
    }

    async fn resolve_retirement(
        &mut self,
        op: crate::RetirementOp,
        retirement: &Retirement,
    ) -> Result<(), Error> {
        let control = self.control.clone();
        let registry = control.lane_retirements();
        let confirmed = registry.confirmed_pairs(op, retirement);
        let all_confirmed = retirement
            .pairs()
            .all(|(scope, lane)| confirmed.contains(&(scope.clone(), lane)));
        // The gate stays closed throughout this turn. No replacement permit
        // or provisional row could have been issued on these lanes since
        // registration, and the writer has no other turn in flight.
        for scope in &retirement.scopes {
            for &lane in &retirement.lanes {
                let claim = self.coverage.retire_lane_publications(scope, lane);
                self.pending_debt.extend(
                    claim
                        .reports
                        .into_iter()
                        .map(|report| (report.report, report.generation)),
                );
                if lane == PurgeLane::Backfill {
                    self.backfill_permits.revoke_scope(scope);
                    self.completed_backfills.remove(scope);
                }
            }
        }
        self.control.publish_boundary_progress();
        // An op is its own pre-load latch. A failed ledger read leaves it
        // registered for the next wake, timed retry or close; the emergency bare deletes
        // in dispatch never discharge this work.
        if self.ledger.is_none() {
            let ledger = self.store.get_ledger(&self.account_id).await?;
            self.coverage
                .raise_generation_floor(ledger.latest_generation());
            self.ledger = Some(ledger);
        }
        self.reconcile_checkpoint_write().await?;
        if retirement.lanes.contains(&PurgeLane::Change) {
            for scope in &retirement.scopes {
                self.provisional.rows.remove(scope);
            }
        }
        self.merge_deferred_ledger_intent();
        let ledger = self.ledger.as_mut().expect("loaded retirement ledger");
        if retirement.lanes == [PurgeLane::Change] {
            for scope in &retirement.scopes {
                // Restart preserves backfill rows, so carry any loss whose
                // queued discard the restart's scope fence made stale.
                super::reset::carry_backfill_loss(
                    &self.coverage,
                    &self.store,
                    ledger,
                    &control,
                    &mut self.backfill_permits,
                    scope,
                );
            }
        }
        let restart = retirement.lanes == [PurgeLane::Change];
        let mut staged = ledger.stage();
        for scope in &retirement.scopes {
            if restart {
                staged.put_rebaseline_demand(crate::RebaselineDemand::new(
                    crate::RebaselineTarget::Scope(scope.clone()),
                    crate::RebaselineReason::RestartScope,
                ));
            }
            for &lane in &retirement.lanes {
                if confirmed.contains(&(scope.clone(), lane)) {
                    staged.settle_retirement(scope, lane, op);
                    staged.settle_deleted_row(scope, lane);
                } else {
                    staged.owe_retirement(scope.clone(), lane, op);
                }
            }
        }
        match persist_ledger_only(&self.account_id, &self.store, &staged).await {
            Ok(()) => {
                staged.commit(ledger);
                Ok(())
            }
            Err(error) if all_confirmed || self.store.displaced() => Err(error),
            Err(error) => {
                // An error can be a lost reply to a durable mark. Reconcile
                // before opening the gate or attempting any ledger replacement.
                self.reconcile_checkpoint_write().await?;
                // A restart needs confirmation of the demand as well as the
                // mark. The fresh id distinguishes this write from an older
                // demand for the same scope.
                let demand_confirmed = !restart
                    || self.ledger.as_ref().is_some_and(|current| {
                        current.rebaseline_demands() == staged.rebaseline_demands()
                    });
                if demand_confirmed
                    && retirement.scopes.iter().all(|scope| {
                        retirement.lanes.iter().all(|&lane| {
                            confirmed.contains(&(scope.clone(), lane))
                                || self.store.retirement_is_durable(scope, lane, op)
                        })
                    })
                {
                    Ok(())
                } else {
                    Err(error)
                }
            }
        }
    }
}
