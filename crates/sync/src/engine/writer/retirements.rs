//! Resolve registered lane retirements independently of supervisor delivery.

use super::*;

impl Writer {
    pub(super) async fn drain_retirements(&mut self) {
        let control = self.control.clone();
        let registry = control.lane_retirements();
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
    }

    async fn resolve_retirement(
        &mut self,
        op: crate::RetirementOp,
        retirement: &crate::cursor::retirements::Retirement,
    ) -> Result<(), Error> {
        let control = self.control.clone();
        let registry = control.lane_retirements();
        let landed = registry.confirmed(op, retirement)
            || self
                .store
                .invalidate_scope(&self.account_id, op, &retirement.scopes, &retirement.lanes)
                .await
                .is_ok();
        if self.store.displaced() {
            return Err(Error::ShuttingDown);
        }
        if landed {
            registry.confirm(op, retirement);
        }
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
                if landed {
                    staged.settle_retirement(scope, lane, op);
                    staged.settle_purge(scope, lane);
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
            Err(error) if landed || self.store.displaced() => Err(error),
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
                        retirement
                            .lanes
                            .iter()
                            .all(|&lane| self.store.retirement_is_durable(scope, lane, op))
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
