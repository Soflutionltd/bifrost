//! Writer operations: rebaseline End settlement and account-demand
//! re-evaluation (link 4c of the consumer rebaseline design; contract in
//! `reference/sync/rebaseline.md`, "Rebaseline sweeps").
//!
//! The End is a splice (ruling 13): in one registry cut, under the drive
//! lease the attempt holds, it carries the provider's rebased cursor R at
//! the installed entry's next chain position to the cohort members still
//! live, installs R there, and drops the scope's pre-splice certificates.
//! Its token is that change publication with the settlement attached, so
//! acknowledging it writes row R (durability: the stored row at or past the
//! End's position) and then settles the demand. The account demand's
//! children proof still reads continuation certificates
//! (`cursor::continuation`), now of the R chain.
//!
//! The End's acknowledgement settles only against the issuance recorded for
//! that exact token in this incarnation. One issuance per outstanding scope
//! demand: a newer attempt's End replaces the older one's authority.

use super::*;

use bifrost_types::{Change, Rebaseline, RebaselineDomain, SyncEvent, TopologyEvidence};

use crate::cursor::RowTag;
use crate::cursor::continuation::{ContinuationAnchor, ContinuationKey};
use crate::delivery::{EventScope, MultiplexerEvent, ReceiverSequence};

/// The local domain classifier of the incarnation an attempt ran against,
/// asked again at every cut: the installed view must still describe the
/// domain the Begin announced.
pub(crate) type DomainProbe =
    Arc<dyn Fn(&ChangeCursor) -> Option<RebaselineDomain> + Send + Sync + 'static>;

/// A finished attempt asking for its complete End.
pub(crate) struct EndRequest {
    pub(crate) scope: CursorScope,
    pub(crate) demand: uuid::Uuid,
    pub(crate) attempt: uuid::Uuid,
    pub(crate) key: ContinuationKey,
    pub(crate) domain: RebaselineDomain,
    pub(crate) domain_of: DomainProbe,
    /// The entry the attempt's drive lease captured: the splice is refused
    /// unless it is still the installed one, whole.
    pub(crate) leased: crate::cursor::RegisteredCursor,
    /// The provider's rebased cursor (the complete `Done`'s checkpoint).
    pub(crate) rebased: ChangeCursor,
    /// Receivers that took the attempt's Begin.
    pub(crate) cohort: Vec<ReceiverSequence>,
}

/// What [`Writer::deliver_rebaseline_end`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum EndDelivery {
    /// Enqueued, with its token, to these cohort members.
    Delivered(Vec<ReceiverSequence>),
    /// The demand, the continuation or the domain moved, or no cohort member
    /// is live: nothing was sent.
    Stale,
}

struct EndIssuance {
    token: crate::cursor::AckToken,
    scope: CursorScope,
    key: ContinuationKey,
    domain: RebaselineDomain,
    domain_of: DomainProbe,
    position: RowTag,
}

#[derive(Default)]
pub(crate) struct RebaselineState {
    /// A `Reconciled` verdict, recorded after its write landed, for the
    /// account demand and the installed evidence (by identity) it answered.
    reconciled: Option<(uuid::Uuid, Arc<TopologyEvidence>)>,
    /// The continuation each child was settled on in this incarnation.
    pins: HashMap<CursorScope, ContinuationAnchor>,
    /// The settleable End per outstanding scope demand.
    issued: HashMap<uuid::Uuid, EndIssuance>,
    /// Issuances whose acknowledgement arrived before their position was
    /// durable, by demand.
    accepted: HashSet<uuid::Uuid>,
}

/// How a pending live delivery gap of a scope (`cursor::delivery_gap`)
/// becomes durable in the write the writer is about to make.
#[derive(Debug)]
pub(crate) enum GapStage {
    /// No gap pending.
    Clear,
    /// The scope's outstanding demand already covers it: its sweep has not
    /// issued a complete End, so the enumeration will postdate the lost data.
    /// The gap is consumed without a write.
    Covered(u64),
    /// Put this demand in the write; the gap is consumed once it lands.
    Put(crate::RebaselineDemand, u64),
    /// A replacement being staged owns the scope's demand and its abort would
    /// take back anything written over it: nothing can be made durable yet.
    Hold,
}

impl RebaselineState {
    pub(super) fn has_issued_end(&self, demand: uuid::Uuid) -> bool {
        self.issued.contains_key(&demand)
    }
}

impl Writer {
    /// How `scope`'s pending live delivery gap rides the next write.
    ///
    /// A fresh `DeliveryGap` demand when the scope owes none, or when the
    /// writer already issued a complete End for the one it owes: that End's
    /// enumeration may predate the lost data (live sends resume once the
    /// attempt releases its lease), so settling it must not discharge the
    /// gap, and the fresh id makes it stale. Conservative: a late departure
    /// revealing data sent before the End costs one more sweep.
    pub(super) fn gap_stage(&self, scope: &CursorScope) -> GapStage {
        let Some(revision) = self.coverage.delivery_gap(scope) else {
            return GapStage::Clear;
        };
        let ledger = self.ledger.as_ref().expect("ledger loaded before dispatch");
        let target = crate::RebaselineTarget::Scope(scope.clone());
        let fresh = || {
            GapStage::Put(
                crate::RebaselineDemand::new(target.clone(), crate::RebaselineReason::DeliveryGap),
                revision,
            )
        };
        match ledger
            .rebaseline_demands()
            .iter()
            .find(|demand| demand.target == target)
        {
            None => fresh(),
            Some(owed) if !self.coverage.staged_demand_sweepable(ledger, owed.id) => GapStage::Hold,
            Some(owed)
                if owed.reason == crate::RebaselineReason::InventorySighting
                    || self.rebaseline.issued.contains_key(&owed.id) =>
            {
                fresh()
            }
            Some(_) => GapStage::Covered(revision),
        }
    }

    /// Make every pending live delivery gap durable as a scope demand, in one
    /// ledger write (`cursor::delivery_gap`). Level-triggered from the repair
    /// worker and the detach drain; a failed write consumes nothing, and a
    /// gap whose scope demand a staged replacement owns waits for its cut or
    /// abort.
    pub(super) async fn record_delivery_gaps(&mut self) -> Result<(), Error> {
        let pending = self.coverage.delivery_gaps();
        if pending.is_empty() {
            return Ok(());
        }
        let mut written = Vec::new();
        let ledger = self.ledger.as_ref().expect("ledger loaded before dispatch");
        let mut staged = ledger.stage();
        for (scope, _) in pending {
            match self.gap_stage(&scope) {
                GapStage::Covered(revision) => {
                    self.coverage.delivery_gap_recorded(&scope, revision);
                }
                GapStage::Put(demand, revision) => {
                    staged.put_rebaseline_demand(demand);
                    written.push((scope, revision));
                }
                GapStage::Clear | GapStage::Hold => {}
            }
        }
        if written.is_empty() {
            return Ok(());
        }
        persist_ledger_only(&self.account_id, &self.store, &staged).await?;
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
        staged.commit(ledger);
        for (scope, revision) in written {
            self.coverage.delivery_gap_recorded(&scope, revision);
        }
        Ok(())
    }

    /// Whether `demand` is `scope`'s outstanding demand and may be swept now:
    /// one a reattach attempt staged is not, until that attempt's cutover
    /// commits (`PendingCoverage::staged_demand_sweepable`). This one test
    /// gates issuance, settlement and lapse alike, so an End swept on the
    /// retiring view while the attempt is in flight is never issued, and its
    /// abort always finds its staged id to undo.
    fn outstanding_scope_demand(&self, scope: &CursorScope, demand: uuid::Uuid) -> bool {
        self.ledger.as_ref().is_some_and(|ledger| {
            ledger.rebaseline_demands().iter().any(|current| {
                current.id == demand
                    && current.target == crate::RebaselineTarget::Scope(scope.clone())
            }) && self.coverage.staged_demand_sweepable(ledger, demand)
        })
    }

    /// Whether the installed view still is the one `key` and `domain` name.
    fn view_holds(
        &self,
        scope: &CursorScope,
        key: ContinuationKey,
        domain: &RebaselineDomain,
        domain_of: &DomainProbe,
    ) -> bool {
        let Some(registry) = &self.registry else {
            return false;
        };
        registry
            .continuation_key(scope, &self.coverage)
            .is_some_and(|(current, entry)| {
                current == key && domain_of(&entry.cursor).as_ref() == Some(domain)
            })
    }

    pub(super) async fn deliver_rebaseline_end(
        &mut self,
        end: EndRequest,
    ) -> Result<EndDelivery, Error> {
        if !self.outstanding_scope_demand(&end.scope, end.demand) {
            return Ok(EndDelivery::Stale);
        }
        let (Some(registry), Some(delivery)) =
            (self.registry.clone(), self.coverage.bound_delivery())
        else {
            return Ok(EndDelivery::Stale);
        };
        // The rebased cursor must describe the very domain the Begin announced,
        // under the same selection: anything else is not the sweep's baseline.
        if (end.domain_of)(&end.rebased).as_ref() != Some(&end.domain)
            || end.rebased.validate_envelope().is_err()
        {
            return Ok(EndDelivery::Stale);
        }
        let coverage = Arc::clone(&self.coverage);
        let mut minted = None;
        let settlement = crate::cursor::coverage::EndSettlement {
            demand: *end.demand.as_bytes(),
            attempt: *end.attempt.as_bytes(),
        };
        let checkpoint = bifrost_types::Checkpoint::Change(end.rebased.clone());
        let spliced = registry.splice_rebaseline(
            &end.scope,
            &coverage,
            end.rebased.clone(),
            |key, entry| {
                key == end.key
                    && *entry == end.leased
                    && (end.domain_of)(&entry.cursor).as_ref() == Some(&end.domain)
            },
            |position, lane_generation| {
                // The token is registered inside the send, after the
                // attempt's terminal is checked under the delivery lock: an
                // End the attempt already abandoned must not register a
                // successor that supersedes the scope's pending boundary.
                let (_, reached) = delivery.send_rebaseline_unit(
                    || {
                        let token = coverage
                            .register_end_splice(
                                checkpoint.clone(),
                                crate::cursor::CoverageClaim {
                                    lane_generation,
                                    reports: Default::default(),
                                    generation: coverage.next_generation(),
                                },
                                end.key.fence,
                                &crate::cursor::coverage::LineageClaim::Current,
                                position,
                                settlement,
                            )
                            .ok()?;
                        minted = Some(token.clone());
                        Some(end_event(
                            &end.scope,
                            end.demand,
                            end.attempt,
                            true,
                            Some(token),
                            Some(checkpoint.clone()),
                        ))
                    },
                    Some(&end.cohort),
                    false,
                    &coverage,
                    &end.scope,
                    Some(end.key.fence),
                    crate::cursor::coverage::RebaselineUnit::End {
                        attempt: *end.attempt.as_bytes(),
                        complete: true,
                    },
                )?;
                (!reached.is_empty()).then_some(reached)
            },
        );
        let (position, reached) = match spliced {
            Some((position, Some(reached))) => (position, reached),
            _ => {
                if let Some(token) = minted {
                    coverage.retire(token);
                }
                return Ok(EndDelivery::Stale);
            }
        };
        // R is installed: the splice is over, so the attempt's terminal
        // closes and its gate reopens here, not on the attempt's side, which
        // may already be gone (cancelled or panicked after the End went out).
        coverage.finish_rebaseline_complete(&end.scope, *end.attempt.as_bytes());
        let token = minted.expect("a delivered End was minted");
        let issuance = EndIssuance {
            token,
            scope: end.scope,
            key: end.key,
            domain: end.domain,
            domain_of: end.domain_of,
            position: position.tag,
        };
        self.rebaseline.accepted.remove(&end.demand);
        // A newer End supersedes the older issuance's settlement authority;
        // the older token stays an ordinary change publication.
        self.rebaseline.issued.insert(end.demand, issuance);
        Ok(EndDelivery::Delivered(reached))
    }

    /// Drop an issuance. Its token is the change publication of the
    /// installed rebased position and stays acknowledgeable as one: only its
    /// settlement authority lapses.
    fn retire_issuance(&mut self, demand: uuid::Uuid) {
        self.rebaseline.accepted.remove(&demand);
        self.rebaseline.issued.remove(&demand);
    }

    /// The acknowledgement of an End splice's token, which the ordinary
    /// change acknowledgement has just made durable or found durable: accept
    /// it for settlement when it is the issuance this incarnation recorded.
    /// Answers its demand.
    pub(super) fn accept_end_splice(
        &mut self,
        token: &crate::cursor::AckToken,
    ) -> Option<uuid::Uuid> {
        let settlement = token.1.settlement?;
        let demand = uuid::Uuid::from_bytes(settlement.demand);
        let current = self
            .rebaseline
            .issued
            .get(&demand)
            .is_some_and(|issuance| issuance.token == *token);
        current.then(|| {
            self.rebaseline.accepted.insert(demand);
            demand
        })
    }

    /// Settle an accepted End if its authority holds and its position is
    /// durable: in one ledger write, the scope demand, the child's anchor,
    /// and the account demand when every proof now holds.
    pub(super) async fn settle_end(&mut self, demand: uuid::Uuid) -> Result<AckOutcome, Error> {
        let Some(issuance) = self.rebaseline.issued.get(&demand) else {
            return Ok(AckOutcome::RebaselineStale);
        };
        let scope = issuance.scope.clone();
        let (key, position) = (issuance.key, issuance.position);
        if !self.outstanding_scope_demand(&scope, demand)
            || !self.view_holds(&scope, key, &issuance.domain, &issuance.domain_of)
        {
            self.retire_issuance(demand);
            return Ok(AckOutcome::RebaselineStale);
        }
        let stored = self
            .store
            .read_change_metadata(&self.account_id, &scope)
            .await
            .map_err(|error| Error::AckStore(Box::new(error)))?;
        let durable = stored.present
            && stored.generation == key.anchor.lane_generation
            && stored.tag.is_some_and(|tag| {
                tag.epoch == position.epoch && tag.sequence >= position.sequence
            });
        // The read awaited the store: ask again.
        let Some(issuance) = self.rebaseline.issued.get(&demand) else {
            return Ok(AckOutcome::RebaselineStale);
        };
        if !self.outstanding_scope_demand(&scope, demand)
            || !self.view_holds(&scope, key, &issuance.domain, &issuance.domain_of)
        {
            self.retire_issuance(demand);
            return Ok(AckOutcome::RebaselineStale);
        }
        if !durable {
            return Ok(AckOutcome::RebaselinePending);
        }
        let mut pins = self.rebaseline.pins.clone();
        pins.insert(scope.clone(), key.anchor);
        let ledger = self.ledger.as_ref().expect("ledger loaded before dispatch");
        let mut staged = ledger.stage();
        staged.settle_scope_rebaseline(demand);
        // Settled on the installed view of a cut attempt: its undo record is
        // spent, so no later abort or inheritance can resurrect its prior.
        staged
            .staged_rebaselines
            .retain(|entry| entry.staged != demand);
        let parent = self.parent_settles(&staged, &pins, &[]);
        if let Some(parent) = parent {
            staged.clear_account_rebaseline(parent);
        }
        persist_ledger_only(&self.account_id, &self.store, &staged)
            .await
            .map_err(|error| Error::AckStore(Box::new(error)))?;
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
        staged.commit(ledger);
        self.rebaseline.pins = pins;
        // The token is the splice's change publication, released by the
        // change acknowledgement that made its position durable.
        self.rebaseline.accepted.remove(&demand);
        self.rebaseline.issued.remove(&demand);
        self.after_parent_cleared(parent.is_some());
        Ok(AckOutcome::RebaselineSettled {
            account_settled: parent.is_some(),
        })
    }

    pub(super) fn after_parent_cleared(&mut self, cleared: bool) {
        if !cleared {
            return;
        }
        self.rebaseline.reconciled = None;
        self.rebaseline.pins.clear();
        if let Some(delivery) = self.coverage.bound_delivery() {
            delivery.set_topology_demand(None);
        }
    }

    /// The account demand `ledger` may clear now, if every proof holds on
    /// one coherent cut: no topology transition open, a remembered
    /// `Reconciled` for this demand and the installed evidence, complete
    /// discovery, and every discovered child repaired on a validated,
    /// pinned continuation.
    ///
    /// The registry read below is the proof's cut. Every caller then awaits
    /// its ledger write, and a drive may install a continuity loss on a child
    /// meanwhile; the clear still lands. The certificates current at the cut
    /// proved coverage through their own frontiers, and a loss does not date
    /// a missed change at or before one: it says later polls can no longer
    /// see deletions or updates. A loss installed during the write is the
    /// same as one installed just after it, which no ordering could prevent;
    /// re-checking after the write cannot unland it, and re-checking before
    /// it is this same read. A loss before the cut has already dropped the
    /// child's certificate in its install cut, so the parent stays owed.
    pub(super) fn parent_settles(
        &self,
        ledger: &crate::cursor::DebtLedger,
        pins: &HashMap<CursorScope, ContinuationAnchor>,
        proofs: &[(CursorScope, u64)],
    ) -> Option<uuid::Uuid> {
        let delivery = self.coverage.bound_delivery()?;
        if delivery.topology_in_transition() {
            return None;
        }
        let parent = ledger
            .rebaseline_demands()
            .iter()
            .find(|demand| demand.target == crate::RebaselineTarget::Account)?
            .id;
        let (reconciled, evidence) = self.rebaseline.reconciled.as_ref()?;
        if *reconciled != parent || !Arc::ptr_eq(evidence, &delivery.topology_evidence()) {
            return None;
        }
        // Every child judged at one registry cut.
        let current = self.registry.as_ref()?.current_validations(&self.coverage);
        // Read after the cut: a live delivery gap raised before it (and not
        // yet a demand in `ledger`) holds the parent, so it cannot clear over
        // a child projection that just lost data. One raised after the cut
        // is a loss after the proof, an independent scope demand. A gap
        // `proofs` retires when the caller's write lands is not one.
        if self.coverage.has_delivery_gaps_beyond(proofs) {
            return None;
        }
        ledger
            .account_rebaseline_settles(evidence, |scope| {
                matches!((current.get(scope), pins.get(scope)),
                    (Some(validation), Some(pin)) if validation.key.anchor == *pin)
            })
            .then_some(parent)
    }

    /// Replace the remembered verdict (the latest one wins; an `Unresolved`
    /// forgets an earlier `Reconciled`), answering the previous one so a
    /// failed write can put it back.
    pub(super) fn swap_reconciled(
        &mut self,
        verdict: Option<(uuid::Uuid, Arc<TopologyEvidence>)>,
    ) -> Option<(uuid::Uuid, Arc<TopologyEvidence>)> {
        std::mem::replace(&mut self.rebaseline.reconciled, verdict)
    }

    pub(super) fn rebaseline_pins_snapshot(&self) -> HashMap<CursorScope, ContinuationAnchor> {
        self.rebaseline.pins.clone()
    }

    /// Level-triggered: settle every End accepted but not yet durable, reopen
    /// repaired children whose continuation is unproven, and clear the
    /// account demand if every proof now holds.
    pub(super) async fn reevaluate_rebaseline(&mut self) -> Result<(), Error> {
        // First, so a child that just lost live data owes its sweep before
        // the parent is judged.
        self.record_delivery_gaps().await?;
        let accepted: Vec<uuid::Uuid> = self.rebaseline.accepted.iter().copied().collect();
        for demand in accepted {
            let _settled = self.settle_end(demand).await?;
        }
        // Issuances whose authority lapsed hold nothing settleable.
        let lapsed: Vec<uuid::Uuid> = self
            .rebaseline
            .issued
            .iter()
            .filter(|(demand, issuance)| {
                !self.outstanding_scope_demand(&issuance.scope, **demand)
                    || !self.view_holds(
                        &issuance.scope,
                        issuance.key,
                        &issuance.domain,
                        &issuance.domain_of,
                    )
            })
            .map(|(demand, _)| *demand)
            .collect();
        for demand in lapsed {
            self.retire_issuance(demand);
        }
        let ledger = self.ledger.as_ref().expect("ledger loaded before dispatch");
        let mut staged = ledger.stage();
        // A repaired child whose continuation cannot be shown to descend from
        // the one its sweep settled on is swept again: one repaired before a
        // restart (no anchor in this incarnation), or one whose installed
        // anchor moved (a chain restart after changes reached no receiver).
        // So is one whose installed entry lost continuity (a public folder
        // that degraded or lost a ChangeKey): no certificate can ever prove
        // it, so only a fresh sweep can, and a held parent with nothing
        // scheduled is what an Outlook user would see as a sync stuck for
        // good. A folder that cannot be repaired (over the cap) keeps its
        // scope demand owed and retried, which stays visible.
        // Reopening moves it off the repaired list, so this fires once.
        let mut pins = self.rebaseline.pins.clone();
        for (scope, _) in ledger.rebaseline_repaired() {
            let installed = self
                .registry
                .as_ref()
                .and_then(|registry| registry.continuation_key(scope, &self.coverage));
            let unproven = match (pins.get(scope), installed) {
                (None, _) => true,
                (Some(_), Some((_, entry))) if entry.continuity_lost => true,
                (Some(pin), Some((key, _))) => *pin != key.anchor,
                // No installed continuation: nothing to prove against yet.
                (Some(_), None) => false,
            };
            if unproven {
                pins.remove(scope);
                staged.put_rebaseline_demand(crate::RebaselineDemand::new(
                    crate::RebaselineTarget::Scope(scope.clone()),
                    crate::RebaselineReason::UnprovenContinuation,
                ));
            }
        }
        // A continuity loss owes a folder repair even after the account
        // sweep has cleared. Outlook users expect deletions to disappear
        // regardless of when the parent ledger write returned.
        if let Some(registry) = &self.registry {
            for scope in registry.scopes_with_lost_continuity() {
                let target = crate::RebaselineTarget::Scope(scope);
                if !staged.rebaseline_demands().iter().any(|demand| {
                    demand.target == target
                        && demand.reason != crate::RebaselineReason::InventorySighting
                }) {
                    staged.put_rebaseline_demand(crate::RebaselineDemand::new(
                        target,
                        crate::RebaselineReason::UnprovenContinuation,
                    ));
                }
            }
        }
        let parent = self.parent_settles(&staged, &pins, &[]);
        if let Some(parent) = parent {
            staged.clear_account_rebaseline(parent);
        }
        if staged.rebaseline_demands() == ledger.rebaseline_demands()
            && staged.rebaseline_repaired() == ledger.rebaseline_repaired()
        {
            return Ok(());
        }
        persist_ledger_only(&self.account_id, &self.store, &staged).await?;
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
        staged.commit(ledger);
        self.rebaseline.pins = pins;
        self.after_parent_cleared(parent.is_some());
        Ok(())
    }

    /// A committed change acknowledgement of `scope` may have made an
    /// accepted End's position durable.
    pub(super) async fn settle_durable_ends(&mut self, scope: &CursorScope) {
        let waiting: Vec<uuid::Uuid> = self
            .rebaseline
            .accepted
            .iter()
            .copied()
            .filter(|demand| {
                self.rebaseline
                    .issued
                    .get(demand)
                    .is_some_and(|issuance| &issuance.scope == scope)
            })
            .collect();
        for demand in waiting {
            if let Err(error) = self.settle_end(demand).await {
                tracing::warn!(target: "bifrost.sync.changes", account = ?self.account_id,
                    scope = ?scope, error = %error,
                    "an accepted rebaseline End could not settle; it is retried");
            }
        }
    }
}

/// The End marker event. Only a complete End carries a token and the
/// rebased checkpoint.
pub(crate) fn end_event(
    scope: &CursorScope,
    demand: uuid::Uuid,
    attempt: uuid::Uuid,
    complete: bool,
    token: Option<crate::cursor::AckToken>,
    checkpoint: Option<bifrost_types::Checkpoint>,
) -> MultiplexerEvent {
    MultiplexerEvent {
        scope: EventScope::Cursor(scope.clone()),
        event: Arc::new(SyncEvent::Batch(bifrost_types::Batch {
            items: vec![Change::Rebaseline(Rebaseline::End {
                demand: *demand.as_bytes(),
                attempt: *attempt.as_bytes(),
                complete,
            })],
            page_boundary: bifrost_types::PageBoundary::Final,
            server_latency: std::time::Duration::ZERO,
            bytes_in: 0,
            checkpoint: checkpoint.clone(),
        })),
        checkpoint,
        publication: token,
    }
}
