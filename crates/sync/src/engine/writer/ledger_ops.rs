//! Writer operations: ledger_ops.

use super::*;

/// Drop, in a staging write's candidate, the undo records of every attempt
/// whose cutover committed in this attachment, BEFORE the new attempt's undo
/// is built. A cut attempt's staged demand is the installed view's
/// obligation; if its own confirming write was refused, a later attempt
/// would otherwise inherit its undo and an abort would restore the
/// pre-cutover prior, dropping the live demand. The confirmation becomes
/// durable with the staging write.
fn confirm_cut_attempts(
    coverage: &crate::cursor::PendingCoverage,
    staged: &mut crate::cursor::DebtLedger,
) {
    for attempt in coverage.rebaseline_cut_attempts() {
        staged.confirm_staged_rebaselines(attempt);
    }
}

impl Writer {
    /// Admission for the ledger-only requests a walk sends. They ride no
    /// publication, so this is the only fence they pass.
    ///
    /// A report about another scope than the walk's is a producer contract
    /// breach, not staleness, and is answered as one: `Superseded` would tell
    /// the walk to stand down quietly and let it retry the same breach.
    ///
    /// A backfill walk is also refused once a lost-page discard has replaced
    /// its attempt (the stamp's backfill floor; see `WalkStamp`).
    ///
    /// An incident admitted BEFORE an account schema reset stays in the ledger
    /// the reset keeps, as debt does, and that is a decision rather than a gap:
    /// writer order cannot tell "admitted just before the reset" from "recorded
    /// by a current walk long before it", and the operator's block or waiver
    /// on it is a decision about the account's mail that an engine-internal
    /// recovery does not revoke. A retained `OperatorBlocked` incident keeps
    /// parking the scope's backfill or deferred fusion until the operator
    /// releases or waives it, or a covering proof clears it. The reset drops
    /// the incident's `resume_from`, so the observation does not survive a checkpoint clear.
    fn admit_walk_request(
        &self,
        stamp: &crate::cursor::coverage::WalkStamp,
        reported: &CursorScope,
    ) -> Result<(), Error> {
        if *reported != stamp.scope {
            return Err(Error::Other(format!(
                "inventory walk on {:?} reported a barrier for {reported:?}",
                stamp.scope
            )));
        }
        if !self.coverage.walk_is_current(stamp) {
            return Err(Error::Superseded);
        }
        Ok(())
    }

    pub(super) async fn record_barrier(
        &mut self,
        incident: crate::cursor::BarrierIncident,
        stamp: &crate::cursor::coverage::WalkStamp,
        done: oneshot::Sender<Result<(), Error>>,
    ) {
        if let Err(error) = self.admit_walk_request(stamp, &incident.domain.scope) {
            let _ = done.send(Err(error));
            return;
        }
        let account_id = self.account_id.clone();
        let store = Arc::clone(&self.store);
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");

        // A refused write must leave the walk free to retry the incident.
        let mut recorded = ledger.stage();
        recorded.record_barrier(incident);
        // No checkpoint advanced, so there is nothing to write
        // alongside it. The ledger still has to reach disk, or the
        // barrier is forgotten on restart and no operator can act on
        // it. Persisted against the scope's existing durable position.
        let result = persist_ledger_only(&account_id, &store, &recorded).await;
        if result.is_ok() {
            recorded.commit(ledger);
        }
        let _ = done.send(result);
    }
    pub(super) async fn cross_waived_barriers(
        &mut self,
        report: bifrost_types::InventoryCoverageReport,
        generation: crate::cursor::WalkGeneration,
        stamp: &crate::cursor::coverage::WalkStamp,
        done: oneshot::Sender<Result<bool, Error>>,
    ) {
        if let Err(error) = self.admit_walk_request(stamp, &report.domain.scope) {
            let _ = done.send(Err(error));
            return;
        }
        let account_id = self.account_id.clone();
        let store = Arc::clone(&self.store);
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");

        let mut crossed = ledger.stage();
        if !crossed.cross_waived_barriers(&report, generation, jiff::Timestamp::now().as_second()) {
            let _ = done.send(Ok(false));
            return;
        }
        let result = persist_ledger_only(&account_id, &store, &crossed).await;
        if result.is_ok() {
            crossed.commit(ledger);
        }
        let _ = done.send(result.map(|()| true));
    }
    pub(super) async fn scope_barrier_blocked(
        &mut self,
        scope: CursorScope,
        done: oneshot::Sender<Result<bool, Error>>,
    ) {
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");

        let _ = done.send(Ok(ledger.scope_has_blocked_barrier(&scope)));
    }
    pub(super) async fn record_debt(
        &mut self,
        stamped: crate::cursor::coverage::StampedReport,
        done: oneshot::Sender<Result<(), Error>>,
    ) {
        let account_id = self.account_id.clone();
        let store = Arc::clone(&self.store);
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");

        store
            .accrue(ledger)
            .ingest_debt_only(&stamped, jiff::Timestamp::now().as_second());
        let result = persist_ledger_only(&account_id, &store, ledger).await;
        let _ = done.send(result);
    }
    pub(super) async fn operator_decision(
        &mut self,
        key: bifrost_types::ObligationKey,
        decision: OperatorDecision,
        done: oneshot::Sender<Result<bool, Error>>,
    ) {
        let account_id = self.account_id.clone();
        let store = Arc::clone(&self.store);
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");

        // Operator policy takes effect only after persistence succeeds.
        // In particular, a failed waiver must not become accepted loss
        // through a later unrelated checkpoint write.
        let mut decided = ledger.stage();
        let changed = match decision {
            OperatorDecision::Waive {
                by,
                at_unix_seconds,
            } => decided.waive(&key, by, at_unix_seconds),
            OperatorDecision::Block => decided.block(&key),
            OperatorDecision::Release => decided.release_barrier(&key),
        };
        let result = if changed {
            let result = persist_ledger_only(&account_id, &store, &decided).await;
            if result.is_ok() {
                decided.commit(ledger);
            }
            result.map(|()| true)
        } else {
            Ok(false)
        };
        let _ = done.send(result);
    }
    pub(super) async fn ensure_rebaseline_demand(
        &mut self,
        scope: CursorScope,
        fence: crate::cursor::ScopeFence,
        reason: crate::RebaselineReason,
        attempt: Option<crate::engine::ReattachAttempt>,
    ) -> Result<(), Error> {
        let sighting = reason == crate::RebaselineReason::InventorySighting;
        if self.coverage.scope_fence(&scope) != fence
            || (sighting && !self.coverage.observation_is_current(&scope, fence))
        {
            return Err(Error::Superseded);
        }
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
        let target = crate::RebaselineTarget::Scope(scope.clone());
        let existing = ledger
            .rebaseline_demands()
            .iter()
            .find(|demand| demand.target == target);
        // A backfill sighting can arrive after the previous End was sent.
        // That End cannot settle newly exposed inventory. A staged demand
        // could be undone by an abort, so it cannot authorize a sighting.
        if sighting
            && existing
                .is_some_and(|demand| !self.coverage.staged_demand_sweepable(ledger, demand.id))
        {
            return Err(Error::Superseded);
        }
        if existing.is_none_or(|demand| sighting && self.rebaseline.has_issued_end(demand.id)) {
            let demand = crate::RebaselineDemand::new(target, reason);
            let mut staged = ledger.stage();
            if let Some(attempt) = attempt {
                confirm_cut_attempts(&self.coverage, &mut staged);
                staged.stage_rebaseline_demand(attempt.durable_id(), scope.clone(), demand);
            } else {
                staged.put_rebaseline_demand(demand);
            }
            persist_ledger_only(&self.account_id, &self.store, &staged).await?;
            staged.commit(ledger);
            if let Some(attempt) = attempt {
                self.coverage
                    .track_staged_rebaseline(attempt.durable_id(), scope);
            }
        }
        Ok(())
    }

    /// Replace the demands for retargeted slots in one durable write. The
    /// caller holds their establishment owners until it fences the old
    /// selections, so an old repair cannot start with one of these new ids.
    /// The demands are `attempt`'s staged state: its abort puts back what
    /// they replaced (`Writer::unwind_staged_demands`).
    pub(super) async fn prepare_selection_resets(
        &mut self,
        attempt: crate::engine::ReattachAttempt,
        scopes: Vec<(CursorScope, crate::cursor::ScopeFence)>,
    ) -> Result<(), Error> {
        if scopes
            .iter()
            .any(|(scope, fence)| self.coverage.scope_fence(scope) != *fence)
        {
            return Err(Error::Superseded);
        }
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
        let mut staged = ledger.stage();
        confirm_cut_attempts(&self.coverage, &mut staged);
        for (scope, _) in &scopes {
            let demand = crate::RebaselineDemand::new(
                crate::RebaselineTarget::Scope(scope.clone()),
                crate::RebaselineReason::RestartScope,
            );
            staged.stage_rebaseline_demand(attempt.durable_id(), scope.clone(), demand);
        }
        persist_ledger_only(&self.account_id, &self.store, &staged).await?;
        staged.commit(ledger);
        for (scope, _) in scopes {
            self.coverage
                .track_staged_rebaseline(attempt.durable_id(), scope);
        }
        Ok(())
    }

    /// Remember listings before the marker can expose them. A consumer may
    /// commit a removal and exit before its verdict reaches the writer. An
    /// enterprise user still expects that folder to stay gone until it is
    /// listed again, so a fresh attach treats an omitted historical key as
    /// barred even when there is no recorded verdict.
    pub(super) async fn prepare_topology(
        &mut self,
        transition: Option<u64>,
        listed: &[CursorScope],
    ) -> Result<Vec<CursorScope>, Error> {
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
        let mut known: std::collections::HashSet<_> = ledger.topology_listed.iter().collect();
        let newly_listed: Vec<_> = listed
            .iter()
            .filter(|scope| known.insert(*scope))
            .cloned()
            .collect();
        if !newly_listed.is_empty() {
            let mut staged = ledger.stage();
            staged.topology_listed.extend(newly_listed);
            persist_ledger_only(&self.account_id, &self.store, &staged).await?;
            staged.commit(ledger);
        }
        if let Some(transition) = transition {
            if let Some(delivery) = self.coverage.bound_delivery() {
                delivery.begin_topology_transition(transition);
            }
            return Ok(Vec::new());
        }
        let listed: std::collections::HashSet<_> = listed.iter().collect();
        Ok(ledger
            .topology_listed
            .iter()
            .filter(|scope| !listed.contains(scope))
            .cloned()
            .collect())
    }

    /// Make the current discovery's children durable: a scope demand, bound
    /// to its namespace, for every discovered scope neither outstanding nor
    /// repaired. A no-op without an account demand or a bound gate.
    pub(super) async fn activate_topology(&mut self) -> Result<(), Error> {
        let Some(delivery) = self.coverage.bound_delivery() else {
            return Ok(());
        };
        let evidence = delivery.topology_evidence();
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
        let mut staged = ledger.stage();
        staged.activate_topology_evidence(&evidence);
        if staged.rebaseline_demands() == ledger.rebaseline_demands() {
            return Ok(());
        }
        persist_ledger_only(&self.account_id, &self.store, &staged).await?;
        staged.commit(ledger);
        Ok(())
    }

    /// A consumer's verdict on a destructive Topology marker. Refused as
    /// stale unless it names the current issuance of the current discovery
    /// and the outstanding account demand, with no replacement being staged
    /// (the transition opens in a writer turn, so a write admitted here lands
    /// before a reattach reads any lane). In ONE ledger write: the discovery's
    /// children, the absence resolution of every child the evidence makes
    /// Absent with both purge lanes owed for each (a returning key then
    /// establishes fresh), and the account demand's clear when every proof
    /// holds.
    ///
    /// A `Reconciled` verdict is remembered once its write lands, bound to the
    /// demand and the installed evidence, so an End or a continuation
    /// certificate that completes the children proof later clears the parent
    /// in its own write (`Writer::parent_settles`).
    pub(super) async fn ack_topology(
        &mut self,
        token: crate::delivery::TopologyToken,
        verdict: bifrost_types::TopologyVerdict,
    ) -> Result<crate::TopologyAckOutcome, Error> {
        let Some(delivery) = self.coverage.bound_delivery() else {
            return Ok(crate::TopologyAckOutcome::Stale);
        };
        let Some(crate::delivery::AcceptedTopologyAck {
            demand,
            evidence,
            proofs,
        }) = delivery.accept_topology_ack(token)
        else {
            return Ok(crate::TopologyAckOutcome::Stale);
        };
        let store = Arc::clone(&self.store);
        let pins = self.rebaseline_pins_snapshot();
        let mut staged = self
            .ledger
            .as_ref()
            .expect("ledger loaded before dispatch")
            .stage();
        staged.activate_topology_evidence(&evidence);
        let reconciled = verdict == bifrost_types::TopologyVerdict::Reconciled;
        // The verdict itself is not remembered yet: the parent decision below
        // reads it only through `parent_settles`, which needs the remembered
        // value, so it is staged here and kept only if the write lands.
        let previous = self.swap_reconciled(reconciled.then(|| (demand, Arc::clone(&evidence))));
        let outcome = staged.apply_topology_ack(demand, &evidence);
        // The parent is the writer's one decision, which also refuses while a
        // live delivery gap is pending, except one this verdict's own landing
        // retires: a gap below the absence stamp of a scope the marker proves
        // removed (`cursor::delivery_gap`, "Absence proofs").
        let parent = self.parent_settles(&staged, &pins, &proofs);
        if let Some(parent) = parent {
            staged.clear_account_rebaseline(parent);
        }
        let parent_cleared = parent.is_some();
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
        // Purge marks are sticky accruals on the live ledger, as a provider
        // deletion's are: owing them for a scope with no installed cursor
        // (an absent scope has none) is safe whether or not the settlement
        // below lands.
        for scope in &outcome.absent {
            // The mark condemns both lanes' rows to a later delete: out of the
            // pause snapshot before the await below, as every condemning path.
            self.control.forget_lanes_durable(scope, true, true);
            store.accrue(ledger).owe_deletion_purge(scope);
            store.accrue(&mut staged).owe_deletion_purge(scope);
        }
        if let Err(error) = persist_ledger_only(&self.account_id, &self.store, &staged).await {
            self.swap_reconciled(previous);
            delivery.topology_verdict_resolved(token, crate::delivery::VerdictWrite::Failed);
            return Err(error);
        }
        staged.commit(ledger);
        // Any verdict certifies the consumer committed the removals: the
        // proven scopes' pre-marker live data has nothing left to land in.
        self.coverage.absence_proved(&proofs);
        // The gate follows the verdict just recorded: a Reconciled one stops
        // reissues, an Unresolved one (even after a Reconciled on the same
        // issuance, whose proof the swap above just forgot) leaves the
        // issuance reissuable, so a later Reconciled can still settle the
        // demand once its holders depart.
        delivery
            .topology_verdict_resolved(token, crate::delivery::VerdictWrite::Landed { reconciled });
        self.after_parent_cleared(parent_cleared);
        Ok(crate::TopologyAckOutcome::Recorded {
            account_settled: parent_cleared,
        })
    }

    pub(super) async fn record_restart_intent(
        &mut self,
        scope: &CursorScope,
        fence: &crate::cursor::ScopeFence,
    ) -> Result<(), Error> {
        if self.coverage.scope_fence(scope) != *fence {
            return Err(Error::Superseded);
        }
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
        self.store.accrue(ledger).record_restart_intent(scope);
        persist_ledger_only(&self.account_id, &self.store, ledger).await
    }

    pub(super) async fn get_ledger(
        &mut self,
        done: oneshot::Sender<Result<crate::cursor::DebtLedger, Error>>,
    ) {
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");

        let _ = done.send(Ok(ledger.clone()));
    }
}

/// Write the ledger with no checkpoint advance.
pub(super) async fn persist_ledger_only(
    account_id: &AccountId,
    store: &Arc<super::FencedStore>,
    ledger: &crate::cursor::DebtLedger,
) -> Result<(), Error> {
    store.put_ledger(account_id, ledger.clone()).await
}
