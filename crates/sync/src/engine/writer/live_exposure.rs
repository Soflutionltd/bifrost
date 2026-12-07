//! Durable live delivery exposure across attachment epochs.

use super::*;

impl Writer {
    pub(super) async fn restore_live_exposure(&mut self) -> Result<(), Error> {
        if !self.owns_live_exposure || self.exposure_restored {
            return Ok(());
        }
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
        if !ledger.live_exposure.is_empty() {
            let mut staged = ledger.stage();
            staged.rollback_staged_rebaselines(None);
            // A snapshot-diff provider may never repeat the lost deletion.
            // Replace the marker and demand in one write so another crash
            // cannot lose both. A fresh id fences any older enumeration.
            for scope in std::mem::take(&mut staged.live_exposure) {
                staged.put_rebaseline_demand(crate::RebaselineDemand::new(
                    crate::RebaselineTarget::Scope(scope),
                    crate::RebaselineReason::DeliveryGap,
                ));
            }
            persist_ledger_only(&self.account_id, &self.store, &staged).await?;
            staged.commit(ledger);
        }
        self.exposure_restored = true;
        Ok(())
    }

    pub(super) async fn arm_live_exposure(&mut self, scope: CursorScope) -> Result<(), Error> {
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
        if !ledger.live_exposure.contains(&scope) {
            let mut staged = ledger.stage();
            staged.live_exposure.push(scope.clone());
            persist_ledger_only(&self.account_id, &self.store, &staged).await?;
            staged.commit(ledger);
        }
        // Only a confirmed or reconciled durable marker grants the hot path.
        self.coverage.mark_live_exposure_armed(scope);
        Ok(())
    }

    pub(super) async fn close_live_exposure(&mut self) -> Result<(), Error> {
        if !self.exposure_restored
            || !self
                .coverage
                .bound_delivery()
                .is_some_and(|delivery| delivery.is_closed())
        {
            return Ok(());
        }
        self.reconcile_checkpoint_write().await?;
        let ledger = self.ledger.as_mut().expect("restored exposure ledger");
        // Delivery is closed and writer requests have drained. Uncommitted
        // data still in a receiver, including one dropped during teardown,
        // can outlive the installed cursor. Keep its restart obligation.
        let unresolved: Vec<_> = ledger
            .live_exposure
            .iter()
            .filter(|scope| self.coverage.live_exposure_unresolved(scope))
            .cloned()
            .collect();
        if unresolved.len() != ledger.live_exposure.len() {
            let mut staged = ledger.stage();
            staged.live_exposure = unresolved;
            persist_ledger_only(&self.account_id, &self.store, &staged).await?;
            staged.commit(ledger);
        }
        Ok(())
    }
}
