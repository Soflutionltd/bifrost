//! Safety-critical state shared by both inventory walk front ends.
//!
//! Backfill and inventory fusion used to carry two independent copies of the
//! barrier rules, and their DIVERGENCE was the defect: one front end stopped
//! the walk at a barrier while the other kept accepting checkpoints past it.
//! Both now hold an `InventoryWalk` and route every barrier decision through
//! this module, so a rule can only be changed for both at once.
//!
//! Crossing waived barriers, recording blocked progress and warning cadence
//! belong to the walk. Checkpoint minting and completion stay with each front
//! end: fusion accepts provider cursors; backfill uses partition coordinates.
//! Repair is not another walk: it resolves named obligations without advancing
//! an enumeration checkpoint, and publishes ids only (`created`).

use bifrost_types::{Checkpoint, InventoryCoverageReport};

use crate::error::Error;

/// A walk page hands each listed entry to the consumer whole, as an
/// observation (see `Change::Inventory`). The engine adds no freshness claim:
/// it cannot order the walk's read against reads the consumer issues itself.
pub(crate) fn listed<'a>(
    entries: impl IntoIterator<Item = &'a bifrost_types::InventoryEntry>,
) -> impl Iterator<Item = bifrost_types::Change> {
    entries
        .into_iter()
        .map(|entry| bifrost_types::Change::Inventory(entry.clone()))
}

/// Repair announces existence only, leaving hydration to the consumer.
pub(crate) fn created<'a>(
    ids: impl IntoIterator<Item = &'a bifrost_types::ObjectId>,
) -> impl Iterator<Item = bifrost_types::Change> {
    ids.into_iter().map(|id| {
        bifrost_types::Change::ObjectChange(bifrost_types::ObjectChange {
            id: id.clone(),
            kind: bifrost_types::ObjectChangeKind::Created,
        })
    })
}

/// Project inventory tombstones into the same removal vocabulary as changes.
/// Keep these in the page's synthetic batch so its checkpoint cannot be
/// acknowledged independently of the removals it covers.
pub(crate) fn removals<'a>(
    scope: &bifrost_types::CursorScope,
    removed: impl IntoIterator<Item = &'a bifrost_types::ObjectId>,
) -> Result<Vec<bifrost_types::Change>, bifrost_types::AccountError> {
    use bifrost_types::{
        Change, ObjectChange, ObjectChangeKind, RemovalProjection, ScopeChange, ScopeChangeKind,
    };
    let mut removed = removed.into_iter().peekable();
    if removed.peek().is_none() {
        return Ok(Vec::new());
    }
    let membership = match scope.removal_projection() {
        RemovalProjection::Membership(membership) => Some(membership),
        RemovalProjection::Destroy => None,
        _ => {
            return Err(crate::engine_errors::inventory_removal_scope_contract_failure(scope));
        }
    };
    Ok(removed
        .map(|id| match &membership {
            Some(membership) => Change::ScopeChange(ScopeChange {
                id: id.clone(),
                membership: membership.clone(),
                kind: ScopeChangeKind::Removed,
            }),
            None => Change::ObjectChange(ObjectChange {
                id: id.clone(),
                kind: ObjectChangeKind::Destroyed,
            }),
        })
        .collect())
}

pub(crate) enum WalkDecision {
    Advance,
    StopAtBarrier { resume_from: Option<Checkpoint> },
}

#[derive(Default)]
pub(crate) struct InventoryWalk {
    // Observed position for barrier diagnostics. Acceptance precedes consumer
    // acknowledgement, and resume reads use durable checkpoint rows.
    last_accepted: Option<Checkpoint>,
    degraded: bool,
    warned_incomplete: bool,
}

/// The writer has settled the barrier decision before this verdict is returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PageVerdict {
    Advance,
    CrossedWaived,
    Stop,
}

impl PageVerdict {
    pub(crate) fn crossed(self) -> bool {
        self == Self::CrossedWaived
    }
}

impl InventoryWalk {
    /// A walk that continues from an acknowledged position: a barrier met
    /// before it accepts a page of its own records that position, not
    /// nothing. A fresh walk passes `None` and certifies no prefix.
    pub(crate) fn resuming_from(resumed: Option<Checkpoint>) -> Self {
        Self {
            last_accepted: resumed,
            ..Self::default()
        }
    }

    /// Crossing is ordered by the writer against operator decisions. A refused
    /// barrier write fails the walk before any barrier page or warning goes out.
    /// A walk a reset has replaced gets `Error::Superseded` from either writer
    /// request, with nothing recorded and nothing crossed.
    pub(crate) async fn judge(
        &mut self,
        coverage: &InventoryCoverageReport,
        publisher: &crate::delivery::PagePublisher,
        generation: crate::cursor::WalkGeneration,
        stamp: &crate::cursor::coverage::WalkStamp,
    ) -> Result<PageVerdict, Error> {
        if coverage.has_barrier()
            && cross_waived_barriers(Some(&publisher.writer), coverage, generation, stamp).await?
        {
            self.degraded |= coverage
                .obligations()
                .iter()
                .any(|obligation| !obligation.is_barrier());
            return Ok(PageVerdict::CrossedWaived);
        }
        if !coverage.is_complete() {
            self.degraded = true;
        }
        if let WalkDecision::StopAtBarrier { resume_from } = self.inspect(coverage) {
            let result = record_barriers(
                Some(&publisher.writer),
                coverage,
                generation,
                resume_from,
                stamp,
            )
            .await;
            if let Err(error) = &result
                && !matches!(error, Error::Superseded)
            {
                tracing::error!(
                    target: "bifrost.sync.inventory",
                    account = ?publisher.control.account(),
                    scope = ?coverage.domain.scope,
                    %error,
                    "failed to persist inventory barrier incident; failing the walk"
                );
            }
            result?;
            Ok(PageVerdict::Stop)
        } else {
            Ok(PageVerdict::Advance)
        }
    }

    pub(crate) fn degraded(&self) -> bool {
        self.degraded
    }

    /// Users need the first incomplete page even if the provider never sends
    /// Done, plus a terminal summary. Repeated page warnings would hide useful
    /// notices in a large folder. A waived barrier does not announce a stop.
    pub(crate) fn warn_coverage(
        &mut self,
        delivery: &crate::delivery::ChangeDelivery,
        scope: &bifrost_types::CursorScope,
        coverage: &InventoryCoverageReport,
        verdict: PageVerdict,
        terminal: bool,
    ) {
        if coverage.is_complete() {
            return;
        }
        if verdict != PageVerdict::Stop && !terminal && self.warned_incomplete {
            return;
        }
        // Waiving an unreplayable region does not waive the other losses.
        // Users still need to know which coverage remains incomplete.
        let count = coverage
            .obligations()
            .iter()
            .filter(|obligation| !verdict.crossed() || !obligation.is_barrier())
            .count();
        if count == 0 {
            return;
        }
        self.warned_incomplete = true;
        let barriers = coverage
            .obligations()
            .iter()
            .filter(|o| o.is_barrier())
            .count();
        let (notice, message) = if verdict == PageVerdict::Stop {
            (
                bifrost_types::EngineNotice::BarrierStop { regions: barriers },
                format!(
                    "inventory stopped at {barriers} region(s) it cannot represent and cannot replay; \
                     the scope cannot advance past them until an operator waives them"
                ),
            )
        } else {
            (
                bifrost_types::EngineNotice::DegradedCoverage { obligations: count },
                format!(
                    "inventory reported {count} object(s) or region(s) it could not represent; \
                     the scope is live but incomplete"
                ),
            )
        };
        delivery.publish_warning(
            crate::delivery::EventScope::Cursor(scope.clone()),
            bifrost_types::Warning::user_safe(bifrost_types::WarningKind::Engine(notice), message),
        );
    }

    pub(crate) fn inspect(&self, coverage: &InventoryCoverageReport) -> WalkDecision {
        if coverage.has_barrier() {
            WalkDecision::StopAtBarrier {
                resume_from: self.last_accepted.clone(),
            }
        } else {
            WalkDecision::Advance
        }
    }

    pub(crate) fn accept(&mut self, checkpoint: Option<Checkpoint>) {
        if checkpoint.is_some() {
            self.last_accepted = checkpoint;
        }
    }
}

/// The warning both front ends emit when an inventory stream ends with neither
/// `Done` nor `Terminated`.
///
/// Every walk must end in one of the two, so a silent end is a producer
/// breaking its stream contract, and nothing says how far the enumeration got.
/// Neither front end treats the walk as complete: backfill leaves the scope
/// pending instead of writing its completion marker, and fusion establishes no
/// cursor. Pages acknowledged earlier in the walk still stand; it is the walk
/// as a whole that proved nothing. The user sees a scope that never finishes,
/// so the reason travels on
/// the change stream as a typed warning rather than a log line (ruled
/// 2026-10-04).
pub(crate) fn unannounced_end_warning() -> bifrost_types::Warning {
    bifrost_types::Warning::user_safe(
        bifrost_types::WarningKind::InventoryEndedUnannounced,
        "inventory for this scope ended without reporting completion, so the scope is \
         not treated as fully synced",
    )
}

pub(crate) fn barrier_incidents(
    coverage: &InventoryCoverageReport,
    generation: crate::cursor::WalkGeneration,
    resume_from: Option<Checkpoint>,
) -> Vec<crate::cursor::BarrierIncident> {
    coverage
        .obligations()
        .iter()
        .filter_map(|obligation| {
            let bifrost_types::InventoryObligation::Region {
                key,
                failure_label,
                error,
                recovery,
            } = obligation
            else {
                return None;
            };
            recovery
                .is_barrier()
                .then(|| crate::cursor::BarrierIncident {
                    key: key.clone(),
                    domain: coverage.domain.clone(),
                    generation,
                    failure_label: failure_label.clone(),
                    evidence: error.clone().into(),
                    policy: crate::cursor::BarrierPolicy::Undecided,
                    resume_from: resume_from.clone(),
                })
        })
        .collect()
}

/// Persist every barrier incident in `coverage` through the account writer.
///
/// The inner `Result` is the whole point. A dropped sender means the writer
/// task is gone (detach or shutdown), and there is nothing left to persist to
/// or to retry against; but a writer that ran the request and answered
/// `Err(store_error)` has left the incident NOWHERE DURABLE. Treating that as
/// success used to let a walk announce a barrier that a restart would forget
/// entirely, so no operator ever had an object to block or waive - which
/// silently defeats the operator-block path as well. The caller must refuse to
/// announce the barrier when this returns `Err`.
pub(crate) async fn record_barriers(
    writer: Option<&crate::engine::writer::WriterHandle>,
    coverage: &InventoryCoverageReport,
    generation: crate::cursor::WalkGeneration,
    resume_from: Option<Checkpoint>,
    stamp: &crate::cursor::coverage::WalkStamp,
) -> Result<(), Error> {
    let Some(writer) = writer else {
        return Ok(());
    };
    for incident in barrier_incidents(coverage, generation, resume_from.clone()) {
        match writer.record_barrier(incident, stamp.clone()).await {
            Ok(result) => result?,
            Err(_) => return Ok(()),
        }
    }
    Ok(())
}

/// Ask the account writer whether every barrier in `coverage` is waived now.
///
/// The writer both decides and persists the conversion to unresolved waived
/// debt before answering `true`. This deliberately happens at the barrier hit,
/// not from a walk-start snapshot: an operator decision racing an in-flight
/// walk is ordered against this request by the single writer.
pub(crate) async fn cross_waived_barriers(
    writer: Option<&crate::engine::writer::WriterHandle>,
    coverage: &InventoryCoverageReport,
    generation: crate::cursor::WalkGeneration,
    stamp: &crate::cursor::coverage::WalkStamp,
) -> Result<bool, Error> {
    let Some(writer) = writer else {
        return Ok(false);
    };
    match writer
        .cross_waived_barriers(coverage.clone(), generation, stamp.clone())
        .await
    {
        Ok(result) => result,
        Err(_) => Ok(false),
    }
}

/// Persist the debt of a claim whose publication was refused by a fence.
/// Debt only: never proof, never a checkpoint.
///
/// One `RecordDebt` per degraded report, each awaited before the next. A
/// writer that answers `Err` has RETAINED the report - ingested into its
/// in-memory ledger before a failed persist, or queued while its ledger is
/// unloaded - so that is logged and the next report sent. A closed channel or
/// a dropped reply means the writer is gone and the slot is detaching: the
/// debt is dropped exactly as every outstanding publication's is at detach
/// (the next attach re-walks), and `Err` is returned.
///
/// Awaited by the producer inside its walk, like `record_barriers`: the writer
/// takes no admission, activity or reopen lock, so this cannot deadlock against
/// whatever the producer holds.
pub(crate) async fn record_refused_debt(
    writer_tx: Option<&crate::engine::writer::WriterHandle>,
    claim: crate::cursor::CoverageClaim,
) -> Result<(), Error> {
    let claim = claim.debt_only();
    for stamped in claim.reports {
        let tx = writer_tx.ok_or(Error::ShuttingDown)?;
        match tx.record_debt(stamped.report, stamped.generation).await? {
            Ok(()) => {}
            Err(error) => {
                tracing::warn!(
                    target: "bifrost.sync.changes",
                    %error,
                    "the writer could not persist a refused publication's debt yet; \
                     it retains the debt for its next ledger write"
                );
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use bifrost_types::{
        AccountErrorBuilder, BackfillCheckpoint, BackfillProgress, CoverageDomain,
        InventoryCoverageReport, InventoryObligation, ObjectType, ObligationKey, PrimaryCause,
        RegionRecovery, RequestCause,
    };

    fn checkpoint(position: u64) -> Checkpoint {
        Checkpoint::Backfill(BackfillCheckpoint {
            scope: bifrost_types::CursorScope::Type(ObjectType::Email),
            partition: bifrost_types::Partition(
                format!("page:{position}:{}", position + 10).into_bytes(),
            ),
            progress_marker: None,
            progress: BackfillProgress {
                items_done: position,
                items_estimated: None,
            },
            envelope_version: bifrost_types::TraitEnvelopeVersion::new(1),
        })
    }

    fn barrier() -> InventoryCoverageReport {
        let error = AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::Malformed {
            detail: bifrost_types::DiagnosticText::support_only("barrier"),
        }))
        .try_build()
        .expect("valid error");
        InventoryCoverageReport::degraded(
            CoverageDomain::full(bifrost_types::CursorScope::Type(ObjectType::Email)),
            vec![InventoryObligation::Region {
                key: ObligationKey(b"blocked-page".to_vec()),
                failure_label: "unidentifiable-value".into(),
                error,
                recovery: RegionRecovery::barrier(),
            }],
        )
    }

    #[test]
    fn waived_barriers_still_warn_about_other_obligations() {
        let report = barrier();
        let mut obligations = report.obligations().to_vec();
        obligations.push(bifrost_types::InventoryObligation::Object {
            key: bifrost_types::ObligationKey(b"missing".to_vec()),
            id: bifrost_types::ObjectId("missing".into()),
            error: crate::test_common::close_refused(),
            repair: Vec::new(),
        });
        let mixed = InventoryCoverageReport::degraded(report.domain.clone(), obligations);
        let (tx, mut rx) = tokio::sync::broadcast::channel(4);
        let delivery = crate::delivery::ChangeDelivery::new(tx);
        let mut walk = InventoryWalk::default();
        // A barrier-only waiver must not consume the first-loss warning.
        walk.warn_coverage(
            &delivery,
            &report.domain.scope,
            &report,
            PageVerdict::CrossedWaived,
            false,
        );
        assert!(rx.try_recv().is_err());
        walk.warn_coverage(
            &delivery,
            &mixed.domain.scope,
            &mixed,
            PageVerdict::CrossedWaived,
            false,
        );
        let event = rx.try_recv().expect("non-barrier loss warning");
        let bifrost_types::SyncEvent::Warning(warning) = event.event.as_ref() else {
            panic!("expected warning");
        };
        assert_eq!(
            warning.kind,
            bifrost_types::WarningKind::Engine(bifrost_types::EngineNotice::DegradedCoverage {
                obligations: 1
            },)
        );
    }

    #[test]
    fn a_refused_checkpoint_stops_at_the_previous_resume_position() {
        let mut walk = InventoryWalk::default();
        let accepted = checkpoint(40);
        walk.accept(Some(accepted.clone()));

        let WalkDecision::StopAtBarrier { resume_from } = walk.inspect(&barrier()) else {
            panic!("a barrier must stop the walk");
        };
        assert_eq!(resume_from, Some(accepted));

        let WalkDecision::StopAtBarrier { resume_from } = walk.inspect(&barrier()) else {
            panic!("the refused page must not become accepted");
        };
        assert_eq!(
            resume_from,
            Some(checkpoint(40)),
            "the next resume cannot leap to the barrier page"
        );
    }

    /// A barrier on the FIRST page has no earlier prefix to resume from. A
    /// resume position invented here would certify ground nothing walked.
    #[test]
    fn a_barrier_before_any_accepted_page_resumes_from_nothing() {
        let walk = InventoryWalk::default();
        let WalkDecision::StopAtBarrier { resume_from } = walk.inspect(&barrier()) else {
            panic!("a barrier must stop the walk");
        };
        assert_eq!(resume_from, None);
    }

    /// Both front ends run the same accept/inspect sequence, and the property
    /// that matters is identical for both: a clean page advances the resume
    /// position, a barrier freezes it. Backfill and fusion used to carry
    /// independent copies of this and their DIVERGENCE was the defect, so the
    /// sequence is pinned once, here, on the shared unit they both hold.
    #[test]
    fn a_clean_page_advances_the_resume_position_and_a_barrier_freezes_it() {
        let mut walk = InventoryWalk::default();
        for position in [10, 20, 30] {
            assert!(
                matches!(
                    walk.inspect(&InventoryCoverageReport::complete(CoverageDomain::full(
                        bifrost_types::CursorScope::Type(ObjectType::Email)
                    ))),
                    WalkDecision::Advance
                ),
                "a complete page must never stop the walk"
            );
            walk.accept(Some(checkpoint(position)));
        }
        let WalkDecision::StopAtBarrier { resume_from } = walk.inspect(&barrier()) else {
            panic!("a barrier must stop the walk whatever preceded it");
        };
        assert_eq!(resume_from, Some(checkpoint(30)));
    }

    /// A checkpoint-free page must not erase the resume position. A page that
    /// carries no checkpoint proves nothing about what a prior page certified,
    /// and clearing on it would make the whole walk restart from zero.
    #[test]
    fn a_page_without_a_checkpoint_does_not_erase_the_resume_position() {
        let mut walk = InventoryWalk::default();
        walk.accept(Some(checkpoint(10)));
        walk.accept(None);
        let WalkDecision::StopAtBarrier { resume_from } = walk.inspect(&barrier()) else {
            panic!("a barrier must stop the walk");
        };
        assert_eq!(resume_from, Some(checkpoint(10)));
    }

    #[test]
    fn inventory_removals_follow_the_scope_removal_contract() {
        use bifrost_types::{
            Change, CursorScope, FolderId, MembershipScope, ObjectChangeKind, ObjectId,
            ScopeChangeKind,
        };

        let removed = [ObjectId("gone".into())];
        let folder = removals(
            &CursorScope::Folder(FolderId("inbox".into())),
            removed.iter(),
        )
        .expect("folder removal projects");
        assert_eq!(folder.len(), 1);
        let Change::ScopeChange(scope_change) = &folder[0] else {
            panic!("folder removal must be a ScopeChange");
        };
        assert_eq!(scope_change.id, removed[0]);
        assert_eq!(
            scope_change.membership,
            MembershipScope::Folder(FolderId("inbox".into()))
        );
        assert_eq!(scope_change.kind, ScopeChangeKind::Removed);

        let account =
            removals(&CursorScope::Account, removed.iter()).expect("account removal projects");
        assert_eq!(account.len(), 1);
        let Change::ObjectChange(object_change) = &account[0] else {
            panic!("account removal must be an ObjectChange");
        };
        assert_eq!(object_change.id, removed[0]);
        assert_eq!(object_change.kind, ObjectChangeKind::Destroyed);
        let no_removals: [ObjectId; 0] = [];
        assert!(
            removals(&CursorScope::Account, no_removals.iter())
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn unsupported_inventory_removal_scope_has_a_scoped_internal_error() {
        use bifrost_types::{
            AccountErrorKind, AccountOperation, CursorScope, ErrorScope, InternalErrorKind,
            ObjectType, RecoveryClass,
        };

        let scope = CursorScope::Type(ObjectType::Email);
        let error = crate::engine_errors::inventory_removal_scope_contract_failure(&scope);
        assert_eq!(
            error.kind(),
            &AccountErrorKind::Internal(InternalErrorKind::AccountContract)
        );
        assert_eq!(error.operation(), Some(AccountOperation::SyncInventory));
        assert_eq!(error.scope(), Some(&ErrorScope::Cursor(scope)));
        assert_eq!(error.recovery(), &RecoveryClass::InternalFailure);
    }

    fn stamp() -> crate::cursor::coverage::WalkStamp {
        crate::cursor::coverage::WalkStamp {
            scope: barrier().domain.scope,
            fence: crate::cursor::ScopeFence::for_test(0),
            backfill_floor: None,
            lane_generation: None,
        }
    }

    fn incident_writer(
        answer: Option<Result<(), Error>>,
    ) -> (
        crate::engine::writer::WriterHandle,
        tokio::task::JoinHandle<usize>,
    ) {
        let (tx, mut rx) = tokio::sync::mpsc::channel(4);
        let worker = tokio::spawn(async move {
            let mut served = 0_usize;
            while let Some(request) = rx.recv().await {
                let crate::engine::writer::WriterRequest::RecordBarrier { done, .. } = request
                else {
                    continue;
                };
                served += 1;
                match &answer {
                    // Ran the request and failed it: the incident is NOWHERE
                    // durable.
                    Some(Err(_)) => {
                        let _ = done.send(Err(Error::Other("store write failed".into())));
                    }
                    Some(Ok(())) => {
                        let _ = done.send(Ok(()));
                    }
                    // The writer went away mid-request.
                    None => drop(done),
                }
            }
            served
        });
        (crate::engine::writer::WriterHandle::new(tx), worker)
    }

    /// The failure the round-3 code accepted as success: the writer ANSWERS,
    /// and its answer is an error. Treating that as a persisted barrier lets a
    /// walk announce an incident a restart forgets, leaving nothing durable for
    /// an operator to block or waive.
    #[tokio::test]
    async fn a_store_error_while_recording_a_barrier_is_not_success() {
        let (tx, worker) = incident_writer(Some(Err(Error::Other("boom".into()))));
        let result = record_barriers(
            Some(&tx),
            &barrier(),
            crate::cursor::WalkGeneration::for_test(7),
            None,
            &stamp(),
        )
        .await;
        assert!(
            result.is_err(),
            "a barrier the store refused must not be reported as recorded"
        );
        drop(tx);
        assert_eq!(worker.await.expect("writer task"), 1);
    }

    #[tokio::test]
    async fn a_recorded_barrier_reports_success() {
        let (tx, worker) = incident_writer(Some(Ok(())));
        record_barriers(
            Some(&tx),
            &barrier(),
            crate::cursor::WalkGeneration::for_test(7),
            Some(checkpoint(10)),
            &stamp(),
        )
        .await
        .expect("the writer accepted the incident");
        drop(tx);
        assert_eq!(worker.await.expect("writer task"), 1);
    }

    /// The distinction that keeps the strictness honest: a writer that is GONE
    /// (detach, shutdown) is not a failed write. There is nothing to persist to
    /// and nothing to retry against, so the walk is not failed over it.
    #[tokio::test]
    async fn a_departed_writer_is_not_a_persistence_failure() {
        let (tx, worker) = incident_writer(None);
        record_barriers(
            Some(&tx),
            &barrier(),
            crate::cursor::WalkGeneration::for_test(7),
            None,
            &stamp(),
        )
        .await
        .expect("a departed writer is not a store failure");
        drop(tx);
        worker.await.expect("writer task");

        // And a channel already closed before the send even lands.
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        drop(rx);
        let tx = crate::engine::writer::WriterHandle::new(tx);
        record_barriers(
            Some(&tx),
            &barrier(),
            crate::cursor::WalkGeneration::for_test(7),
            None,
            &stamp(),
        )
        .await
        .expect("a closed writer channel is not a store failure");
    }

    #[tokio::test]
    async fn no_writer_at_all_records_nothing_and_succeeds() {
        record_barriers(
            None,
            &barrier(),
            crate::cursor::WalkGeneration::for_test(7),
            None,
            &stamp(),
        )
        .await
        .expect("nothing to record against");
    }

    /// A barrier request from a walk a reset has replaced lands nothing.
    ///
    /// Accepting it would park the replacement walk at an incident about rows
    /// the reset deleted and ask an operator to rule on it. The same request
    /// under the live stamp does land, which is what makes the refusal bite.
    #[tokio::test]
    async fn barrier_requests_from_a_replaced_walk_are_refused_before_the_ledger() {
        let account = bifrost_types::AccountId("acct".into());
        let store: std::sync::Arc<crate::cursor::store::DynCheckpointStore> =
            std::sync::Arc::new(crate::cursor::InMemoryCheckpointStore::new());
        let coverage = std::sync::Arc::new(crate::cursor::PendingCoverage::new());
        let (boundary, _view) = crate::cancel::Boundary::new();
        let (priority, _priority) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
        let (bandwidth, _bandwidth) = tokio::sync::watch::channel(None);
        let control = crate::control::SyncControl::new_with_publications(
            account.clone(),
            boundary,
            priority,
            bandwidth,
            std::sync::Arc::clone(&coverage),
        );
        let (writer, task) = crate::engine::writer::WriterHandle::spawn(account, store, control, 8);
        let report = barrier();
        let scope = report.domain.scope.clone();
        let generation = crate::cursor::WalkGeneration::for_test(7);

        let stale = crate::cursor::coverage::WalkStamp {
            scope: scope.clone(),
            fence: coverage.scope_fence(&scope),
            backfill_floor: None,
            lane_generation: None,
        };
        coverage.raise_scope_fence(&scope);
        assert!(matches!(
            record_barriers(Some(&writer), &report, generation, None, &stale).await,
            Err(Error::Superseded)
        ));
        assert!(matches!(
            cross_waived_barriers(Some(&writer), &report, generation, &stale).await,
            Err(Error::Superseded)
        ));
        assert!(
            writer
                .get_ledger()
                .await
                .expect("ledger")
                .completion_permitted(&scope),
            "a refused barrier must not reach the ledger"
        );

        // A report about another scope than the walk's is a contract breach.
        let foreign = crate::cursor::coverage::WalkStamp {
            scope: bifrost_types::CursorScope::Account,
            fence: coverage.scope_fence(&bifrost_types::CursorScope::Account),
            backfill_floor: None,
            lane_generation: None,
        };
        assert!(matches!(
            record_barriers(Some(&writer), &report, generation, None, &foreign).await,
            Err(Error::Other(_))
        ));

        let live = crate::cursor::coverage::WalkStamp {
            fence: coverage.scope_fence(&scope),
            scope: scope.clone(),
            backfill_floor: None,
            lane_generation: None,
        };
        record_barriers(Some(&writer), &report, generation, None, &live)
            .await
            .expect("a current walk records its barrier");
        assert!(
            !writer
                .get_ledger()
                .await
                .expect("ledger")
                .completion_permitted(&scope)
        );

        drop(writer);
        task.await.expect("writer drained");
    }

    /// A barrier from a backfill attempt a lost-page discard replaced lands
    /// nothing, while the retry that follows the discard records its own, and
    /// a ceilinged discard of an OLDER walk's marker does not refuse a walk
    /// that began after that marker.
    #[tokio::test]
    async fn barrier_requests_from_a_discarded_backfill_attempt_are_refused() {
        let account = bifrost_types::AccountId("acct".into());
        let store: std::sync::Arc<crate::cursor::store::DynCheckpointStore> =
            std::sync::Arc::new(crate::cursor::InMemoryCheckpointStore::new());
        let coverage = std::sync::Arc::new(crate::cursor::PendingCoverage::new());
        let (boundary, _view) = crate::cancel::Boundary::new();
        let (priority, _priority) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
        let (bandwidth, _bandwidth) = tokio::sync::watch::channel(None);
        let control = crate::control::SyncControl::new_with_publications(
            account.clone(),
            boundary,
            priority,
            bandwidth,
            std::sync::Arc::clone(&coverage),
        );
        let (writer, task) =
            crate::engine::writer::WriterHandle::spawn(account, store, control.clone(), 8);
        let report = barrier();
        let scope = report.domain.scope.clone();
        let generation = crate::cursor::WalkGeneration::for_test(7);
        let old_marker = control.publish_checkpoint_without_report(Checkpoint::Backfill(
            bifrost_types::BackfillCheckpoint {
                scope: scope.clone(),
                partition: bifrost_types::Partition(b"page:0:1".to_vec()),
                progress_marker: None,
                progress: bifrost_types::BackfillProgress::default(),
                envelope_version: bifrost_types::TraitEnvelopeVersion::new(1),
            },
        ));

        let (fence, floor) = coverage.backfill_walk_start(&scope);
        let walk = |backfill_floor| crate::cursor::coverage::WalkStamp {
            scope: scope.clone(),
            fence,
            backfill_floor: Some(backfill_floor),
            lane_generation: None,
        };
        // A ceilinged discard bounded by a marker minted before this walk
        // began leaves the walk current.
        let ceiling = coverage.own_publication(&old_marker).expect("minted here");
        let _ = coverage.invalidate_scope_backfill(&scope, Some(ceiling));
        assert!(coverage.walk_is_current(&walk(floor)));

        let retry_floor = writer
            .discard_backfill_progress(coverage.backfill_discard_for_walk(&scope, fence))
            .await
            .expect("writer alive")
            .expect("discard")
            .floor();
        assert!(matches!(
            record_barriers(Some(&writer), &report, generation, None, &walk(floor)).await,
            Err(Error::Superseded)
        ));
        assert!(matches!(
            cross_waived_barriers(Some(&writer), &report, generation, &walk(floor)).await,
            Err(Error::Superseded)
        ));
        assert!(
            writer
                .get_ledger()
                .await
                .expect("ledger")
                .completion_permitted(&scope)
        );
        record_barriers(Some(&writer), &report, generation, None, &walk(retry_floor))
            .await
            .expect("the retry is not fenced by its own discard");
        assert!(
            !writer
                .get_ledger()
                .await
                .expect("ledger")
                .completion_permitted(&scope)
        );

        drop(writer);
        task.await.expect("writer drained");
    }
}
