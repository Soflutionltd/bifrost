//! Partition planning and durable resume decisions.
use super::partitioner::{default_time_boundaries, page_windows, time_windows, uid_windows};
use crate::types::BackfillConfig;
use bifrost_types::{BackfillCheckpoint, CursorScope, InventoryPartition, InventoryPartitioning};

/// Resume decision for an open-ended page scope, derived purely from the
/// durably-persisted (consumer-acked) backfill checkpoint.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum OpenPagesResume {
    /// Inventory was exhausted on a prior run; do not walk at all.
    Skip,
    /// Begin (or resume) the page walk at this position.
    ResumeFrom(u32),
}

/// True if the persisted checkpoint is the durable completion marker: a
/// prior run walked the whole scope to exhaustion and the consumer acked
/// it. The single skip-on-complete signal shared by fixed and open-ended
/// plans; `get_backfill` only ever returns consumer-acked checkpoints, so
/// a marker means every page the consumer needed was durably persisted.
pub(crate) fn backfill_complete_recorded(checkpoint: Option<&BackfillCheckpoint>) -> bool {
    checkpoint.is_some_and(|ck| {
        // Empty plans used to emit the legacy marker with zero seen + one.
        // Larger legacy markers prove a nonempty walk and remain valid. An
        // enterprise mail user expects a possibly skipped empty folder to be
        // checked once; new empty inventories earn the versioned marker.
        crate::backfill::marker::BackfillKey::decode(&ck.partition)
            .proves_completion(ck.progress.items_done)
    })
}

/// Map the persisted backfill checkpoint to a resume decision.
///
/// - The completion sentinel means a prior run reached exhaustion and the
///   consumer acked it: skip entirely.
/// - A `page:F:T` row whose batch CLOSED its window (see
///   [`WindowMark`](crate::backfill::partitioner::WindowMark)) resumes at
///   `T`. A SHORT page (`items_done < T - F`) is deliberately NOT read as
///   exhaustion: only a partition's declared `PartitionEnd::Exhausted` ends a
///   walk, and a partition may legitimately emit fewer entries than its
///   window width while the scope still has results - ids that vanished
///   between listing and hydration, or objects dropped for arriving without
///   an id. Only the completion marker proves exhaustion; a final page
///   without one costs a single probe window on re-attach, whereas skipping
///   on it would silently drop every message past the window.
/// - A `page:F:T` row of a batch that did NOT close its window resumes at
///   `F`: a provider may answer one window in several batches, and the rest
///   of `[F,T)` was never sent.
/// - A `page:F:T` row with no window mark predates the distinction, when any
///   batch resumed past its window, so the position may already sit past a
///   hole: it starts fresh at 0. An enterprise user would rather the client
///   re-read a folder once than never show the mail behind the hole.
/// - No checkpoint, or an unrecognised partition kind, starts fresh at 0.
///
/// Resume never skips a window the consumer has not durably persisted:
/// `get_backfill` only ever returns consumer-acked checkpoints, the consumer
/// persists in order before it acknowledges, and the ack writer refuses to
/// write a runner row whose walk has recorded a lost page since it began.
pub(crate) fn open_pages_resume(checkpoint: Option<&BackfillCheckpoint>) -> OpenPagesResume {
    use crate::backfill::partitioner::WindowMark;
    if backfill_complete_recorded(checkpoint) {
        return OpenPagesResume::Skip;
    }
    let Some(checkpoint) = checkpoint else {
        return OpenPagesResume::ResumeFrom(0);
    };
    if let Some((from, to)) =
        crate::backfill::partitioner::parse_page_partition(&checkpoint.partition)
    {
        return OpenPagesResume::ResumeFrom(
            match WindowMark::of(checkpoint.progress_marker.as_ref()) {
                WindowMark::Closed => to,
                WindowMark::Open => from,
                WindowMark::Unmarked => 0,
            },
        );
    }
    OpenPagesResume::ResumeFrom(0)
}

pub(crate) enum BackfillPlan {
    Fixed(Vec<InventoryPartition>),
    OpenPages { chunk: u32 },
}

/// What the orchestrator does with a scope incarnation once its durable
/// checkpoint has been read back.
///
/// The two plan shapes differ ONLY here. Both drive the same
/// `ScopeWalkDriver` afterwards, so folding their resume decisions into
/// one enum is what lets the walk itself be written once - barrier
/// handling, completion-marker withholding and registry bookkeeping
/// included.
pub(crate) enum ScopeResume {
    /// Durable evidence that a prior run finished this scope. Do not walk.
    Skip,
    /// Walk, starting from wherever the plan says to start.
    Walk(crate::backfill::ScopeWalkDriver),
}

/// Log wording for a walk, so collapsing the two plan arms into one loop
/// does not collapse their operator-facing messages into one another.
pub(crate) struct WalkLabels {
    pub(crate) resume_read_failed: &'static str,
    pub(crate) unresolved_coverage: &'static str,
    pub(crate) barrier_stop: &'static str,
    pub(crate) partition_failed: &'static str,
}

const FIXED_LABELS: WalkLabels = WalkLabels {
    resume_read_failed: "backfill resume read failed; re-walking all partitions",
    unresolved_coverage: "backfill partition completed with unresolved coverage; withholding the \
                          completion marker",
    barrier_stop: "backfill stopped at a barrier; refusing to walk any further partition of this \
                   scope",
    partition_failed: "backfill partition failed; leaving scope Pending",
};

const OPEN_PAGES_LABELS: WalkLabels = WalkLabels {
    resume_read_failed: "backfill resume read failed; re-walking from page 0",
    unresolved_coverage: "backfill page completed with unresolved coverage; withholding the \
                          completion marker",
    barrier_stop: "backfill stopped at a barrier; refusing to walk any further page window of \
                   this scope",
    partition_failed: "backfill page partition failed; leaving scope Pending",
};

impl BackfillPlan {
    pub(crate) fn labels(&self) -> &'static WalkLabels {
        match self {
            BackfillPlan::Fixed(_) => &FIXED_LABELS,
            BackfillPlan::OpenPages { .. } => &OPEN_PAGES_LABELS,
        }
    }

    /// Turn the durably-persisted (consumer-acked) checkpoint into a
    /// resume decision.
    ///
    /// A fixed plan's partitions are a known finite set with no positional
    /// "resume from here", so its durable signal is binary: the completion
    /// marker is present (skip the whole plan) or it is not (walk every
    /// partition; re-emitting acked pages is idempotent, so a crash
    /// mid-plan simply re-walks). An open-ended page walk resumes after the
    /// furthest durably-checkpointed window instead of re-paginating from
    /// page 0 on every re-attach.
    pub(crate) fn resume(self, stored: Option<&BackfillCheckpoint>) -> ScopeResume {
        match self {
            BackfillPlan::Fixed(partitions) => {
                if backfill_complete_recorded(stored) {
                    ScopeResume::Skip
                } else {
                    ScopeResume::Walk(crate::backfill::ScopeWalkDriver::fixed(partitions))
                }
            }
            BackfillPlan::OpenPages { chunk } => match open_pages_resume(stored) {
                OpenPagesResume::Skip => ScopeResume::Skip,
                OpenPagesResume::ResumeFrom(from) => {
                    ScopeResume::Walk(crate::backfill::ScopeWalkDriver::open_pages(from, chunk))
                }
            },
        }
    }

    /// The resume decision to use when the checkpoint READ failed, as
    /// opposed to came back empty. Deliberately the same answer as an
    /// absent checkpoint: a store error proves nothing about coverage, and
    /// skipping on it would silently drop everything a prior run had not
    /// finished.
    pub(crate) fn walk_from_scratch(self) -> ScopeResume {
        self.resume(None)
    }
}

/// A reminted region has no meaningful numeric overlap with its successor.
/// Ask for a fresh whole-scope inventory when the regular partition plan
/// cannot prove the old identity. A complete acknowledgement then proves
/// that even the old region was either seen again or is gone, as a user
/// expects after a mailbox is recreated. A partial walk proves nothing
/// outside its reported extent.
pub(crate) fn needs_whole_scope_retry(
    ledger: &crate::cursor::DebtLedger,
    scope: &CursorScope,
    partitioning: &InventoryPartitioning,
) -> bool {
    use bifrost_types::CoverageCoordinate;

    // Open debt recorded before the IMAP message view was part of a UID
    // coordinate is of unknown view: no partition proves it, only a full walk
    // (`CoverageDomain::covers`). Without this a folder whose upgrade carried
    // such an obligation would partition forever and never complete, though
    // every message arrived. One full walk discharges it, after which the
    // ordinary plan resumes. The full walk costs no wider requests than the
    // windows would: IMAP walks `Full` in the same bounded descending FETCH
    // bands (`run_inventory`), so a server that serves the windows serves it.
    // Waived debt does not block completion, so it must not force the walk
    // either: an operator's accepted loss would otherwise override a durable
    // completion marker on every attach.
    let legacy_debt = ledger.entries().any(|entry| {
        entry.blocks_completion()
            && entry.observations().iter().any(|observation| {
                observation.domain.scope == *scope
                    && matches!(
                        observation.domain.coordinate,
                        CoverageCoordinate::LegacyUidRange(_)
                    )
            })
    });
    legacy_debt || ledger.barriers().any(|barrier| {
        barrier.domain.scope == *scope
            && matches!(barrier.policy, crate::cursor::BarrierPolicy::Undecided)
            && match &barrier.domain.coordinate {
                // A partition retry clears a UID barrier only inside its own
                // (view, UIDVALIDITY) epoch, so the plan must name the
                // barrier's view as well as its UIDVALIDITY.
                CoverageCoordinate::UidRange(window) => !matches!(
                    partitioning,
                    InventoryPartitioning::UidRange { view, uid_validity, max_uid: Some(max_uid) }
                        if *view == window.view()
                            && *uid_validity == window.uid_validity()
                            && u64::from(*max_uid) + 1 >= window.to()
                ),
                // A barrier of unknown view is covered by nothing but a whole
                // scope walk.
                CoverageCoordinate::LegacyUidRange(_)
                | CoverageCoordinate::PageRange(_)
                | CoverageCoordinate::ProviderRegion { .. } => true,
                _ => false,
            }
    })
}

pub(crate) fn backfill_plan_for(
    partitioning: InventoryPartitioning,
    scope: &CursorScope,
    config: BackfillConfig,
    now: jiff::Timestamp,
) -> BackfillPlan {
    match partitioning {
        InventoryPartitioning::Full => BackfillPlan::Fixed(vec![InventoryPartition::Full]),
        InventoryPartitioning::TimeWindowed => {
            BackfillPlan::Fixed(time_windows(&default_time_boundaries(), now))
        }
        InventoryPartitioning::UidRange {
            max_uid: Some(max_uid),
            view,
            uid_validity,
        } => BackfillPlan::Fixed(uid_windows(
            config.uid_range_chunk,
            max_uid,
            view,
            uid_validity,
        )),
        InventoryPartitioning::UidRange { max_uid: None, .. } => {
            tracing::warn!(
                target: "bifrost.sync.backfill",
                scope = ?scope,
                "uid-range partitioning requested without max_uid; using full inventory pass"
            );
            BackfillPlan::Fixed(vec![InventoryPartition::Full])
        }
        InventoryPartitioning::PageCount {
            total: Some(total),
            page_size,
        } => BackfillPlan::Fixed(page_windows(
            page_size.unwrap_or(config.page_count_chunk).max(1),
            total,
        )),
        InventoryPartitioning::PageCount {
            total: None,
            page_size,
        } => BackfillPlan::OpenPages {
            chunk: page_size.unwrap_or(config.page_count_chunk).max(1),
        },
        _ => BackfillPlan::Fixed(vec![InventoryPartition::Full]),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bifrost_types::ObjectType;
    /// Build a backfill checkpoint on a given partition key + progress for
    /// the open-pages resume tests.
    #[cfg(test)]
    fn checkpoint_on(
        partition: bifrost_types::Partition,
        items_done: u64,
    ) -> bifrost_types::BackfillCheckpoint {
        bifrost_types::BackfillCheckpoint {
            scope: CursorScope::Type(ObjectType::Email),
            partition,
            progress_marker: None,
            progress: bifrost_types::BackfillProgress {
                items_done,
                items_estimated: None,
            },
            envelope_version: bifrost_types::TraitEnvelopeVersion::new(1),
        }
    }

    /// A runner row whose batch closed (`true`) or did not close its window.
    fn page_row(from: u32, to: u32, items_done: u64, closed: bool) -> BackfillCheckpoint {
        let mut row = checkpoint_on(
            crate::backfill::partitioner::partition_key(&InventoryPartition::Page(
                bifrost_types::PageWindow::new(from, to).expect("ordered window"),
            )),
            items_done,
        );
        row.progress_marker = Some(crate::backfill::partitioner::WindowMark::marker(closed));
        row
    }

    /// A provider may answer one window in several batches, all minted under
    /// the window's key. Acknowledging the first and crashing before the
    /// window's completion must re-read the window, not resume past it.
    #[test]
    fn a_window_resumes_past_its_end_only_on_the_batch_that_closed_it() {
        assert_eq!(
            open_pages_resume(Some(&page_row(500, 1000, 120, false))),
            OpenPagesResume::ResumeFrom(500),
            "a batch that did not close its window resumes at the window's start"
        );
        assert_eq!(
            open_pages_resume(Some(&page_row(500, 1000, 500, true))),
            OpenPagesResume::ResumeFrom(1000)
        );
        // Written before window closure was recorded, when any batch resumed
        // past its window: its position may sit past a hole already.
        let mut legacy = page_row(500, 1000, 500, true);
        legacy.progress_marker = None;
        assert_eq!(
            open_pages_resume(Some(&legacy)),
            OpenPagesResume::ResumeFrom(0)
        );
    }

    #[test]
    fn backfill_complete_recorded_detects_sentinel() {
        use super::backfill_complete_recorded;
        assert!(!backfill_complete_recorded(None));

        let marker = checkpoint_on(crate::backfill::partitioner::completion_partition(), 99);
        assert!(backfill_complete_recorded(Some(&marker)));

        // A real partition checkpoint (e.g. a fully-walked Full plan) is
        // not the completion signal.
        let full = checkpoint_on(
            crate::backfill::partitioner::partition_key(&bifrost_types::InventoryPartition::Full),
            99,
        );
        assert!(!backfill_complete_recorded(Some(&full)));
    }

    #[test]
    fn open_pages_resume_no_checkpoint_starts_fresh() {
        use super::{OpenPagesResume, open_pages_resume};
        assert_eq!(open_pages_resume(None), OpenPagesResume::ResumeFrom(0));
    }

    #[test]
    fn open_pages_resume_completion_marker_skips() {
        use super::{OpenPagesResume, open_pages_resume};
        let ck = checkpoint_on(crate::backfill::partitioner::completion_partition(), 1234);
        assert_eq!(open_pages_resume(Some(&ck)), OpenPagesResume::Skip);
    }

    #[test]
    fn open_pages_resume_short_final_page_resumes_rather_than_skipping() {
        use super::{OpenPagesResume, open_pages_resume};
        // A 256-of-500 page is NOT proof the inventory ran out inside the
        // window: a partition may emit fewer entries than its width while
        // the scope still has results (ids deleted between listing and
        // hydration, id-less objects dropped). Only the completion marker
        // proves exhaustion. Skipping here would silently drop every
        // message past the window on re-attach.
        let ck = page_row(0, 500, 256, true);
        assert_eq!(
            open_pages_resume(Some(&ck)),
            OpenPagesResume::ResumeFrom(500)
        );
    }

    #[test]
    fn open_pages_resume_full_page_resumes_after_it() {
        use super::{OpenPagesResume, open_pages_resume};
        let ck = page_row(500, 1000, 500, true);
        assert_eq!(
            open_pages_resume(Some(&ck)),
            OpenPagesResume::ResumeFrom(1000)
        );
    }

    #[test]
    fn open_pages_resume_unrecognised_partition_starts_fresh() {
        use super::{OpenPagesResume, open_pages_resume};
        let key =
            crate::backfill::partitioner::partition_key(&bifrost_types::InventoryPartition::Full);
        let ck = checkpoint_on(key, 7);
        assert_eq!(open_pages_resume(Some(&ck)), OpenPagesResume::ResumeFrom(0));
    }

    /// The orchestrator drives both plan shapes through one shared walk, so
    /// `BackfillPlan::resume` is now the ONLY place the two differ. These pin
    /// each arm on both sides of the skip/walk choice: a wired-up-backwards
    /// resume would either re-walk a finished scope every attach or, far
    /// worse, skip a scope that never finished.
    #[test]
    fn a_fixed_plan_skips_only_on_its_completion_marker() {
        use super::{BackfillPlan, ScopeResume};

        let marker = checkpoint_on(crate::backfill::partitioner::completion_partition(), 99);
        let plan = BackfillPlan::Fixed(vec![bifrost_types::InventoryPartition::Full]);
        assert!(matches!(plan.resume(Some(&marker)), ScopeResume::Skip));

        // No marker: walk every partition. A fixed plan has no positional
        // resume, so re-walking is the only correct answer.
        let plan = BackfillPlan::Fixed(vec![bifrost_types::InventoryPartition::Full]);
        let ScopeResume::Walk(mut driver) = plan.resume(None) else {
            panic!("a fixed plan without a completion marker must walk");
        };
        assert_eq!(
            driver.next_partition(),
            Some(bifrost_types::InventoryPartition::Full)
        );

        // A checkpoint that is merely a walked partition is NOT the
        // completion signal. Treating any stored row as "done" would strand
        // a plan that crashed after its first partition acked.
        let partial = checkpoint_on(
            crate::backfill::partitioner::partition_key(&bifrost_types::InventoryPartition::Full),
            42,
        );
        let plan = BackfillPlan::Fixed(vec![bifrost_types::InventoryPartition::Full]);
        let ScopeResume::Walk(mut driver) = plan.resume(Some(&partial)) else {
            panic!("only the completion marker may skip a fixed plan");
        };
        assert_eq!(
            driver.next_partition(),
            Some(bifrost_types::InventoryPartition::Full)
        );
    }

    #[test]
    fn an_open_pages_plan_resumes_at_the_acked_window() {
        use super::{BackfillPlan, ScopeResume};

        let marker = checkpoint_on(crate::backfill::partitioner::completion_partition(), 99);
        let plan = BackfillPlan::OpenPages { chunk: 500 };
        assert!(matches!(plan.resume(Some(&marker)), ScopeResume::Skip));

        let acked = page_row(0, 500, 500, true);
        let plan = BackfillPlan::OpenPages { chunk: 500 };
        let ScopeResume::Walk(mut driver) = plan.resume(Some(&acked)) else {
            panic!("an unfinished page walk must resume, not skip");
        };
        assert_eq!(
            driver.next_partition(),
            Some(bifrost_types::InventoryPartition::Page(
                bifrost_types::PageWindow::new(500, 1000).expect("ordered window")
            )),
            "the walk resumes after the furthest durably-acked window"
        );
    }

    /// A checkpoint READ failure is not evidence of coverage. Both shapes
    /// must fall back to a full walk rather than a skip, or one flaky store
    /// call silently drops everything a prior run had not finished.
    #[test]
    fn a_failed_resume_read_walks_from_scratch_on_both_plan_shapes() {
        use super::{BackfillPlan, ScopeResume};

        let plan = BackfillPlan::Fixed(vec![bifrost_types::InventoryPartition::Full]);
        let ScopeResume::Walk(mut driver) = plan.walk_from_scratch() else {
            panic!("a failed read must not skip a fixed plan");
        };
        assert_eq!(
            driver.next_partition(),
            Some(bifrost_types::InventoryPartition::Full)
        );

        let plan = BackfillPlan::OpenPages { chunk: 250 };
        let ScopeResume::Walk(mut driver) = plan.walk_from_scratch() else {
            panic!("a failed read must not skip a page walk");
        };
        assert_eq!(
            driver.next_partition(),
            Some(bifrost_types::InventoryPartition::Page(
                bifrost_types::PageWindow::new(0, 250).expect("ordered window")
            )),
            "a failed read restarts at page 0, never at a guessed offset"
        );
    }

    /// A partition retry can clear an undecided UID barrier only inside the
    /// barrier's own (view, UIDVALIDITY) epoch. A barrier of another view, or
    /// of unknown view, asks for a whole-scope walk even when UIDVALIDITY and
    /// the ceiling match.
    #[test]
    fn a_uid_barrier_of_another_view_needs_a_whole_scope_retry() {
        use bifrost_types::{
            AccountErrorBuilder, CoverageCoordinate, CoverageDomain, ImapMessageView, PrimaryCause,
            RequestCause, SnapshotIdentity,
        };
        let scope = CursorScope::Type(ObjectType::Email);
        let ledger_with = |coordinate| {
            let mut ledger = crate::cursor::DebtLedger::new();
            ledger.record_barrier(crate::cursor::BarrierIncident {
                key: bifrost_types::ObligationKey(b"wall".to_vec()),
                domain: CoverageDomain {
                    scope: scope.clone(),
                    coordinate,
                    snapshot: SnapshotIdentity::unstable(),
                },
                generation: crate::cursor::WalkGeneration::for_test(1),
                failure_label: "wall".into(),
                evidence: AccountErrorBuilder::new(PrimaryCause::Request(
                    RequestCause::Malformed {
                        detail: bifrost_types::DiagnosticText::support_only("wall"),
                    },
                ))
                .try_build()
                .expect("valid account error classification")
                .into(),
                policy: crate::cursor::BarrierPolicy::Undecided,
                resume_from: None,
            });
            ledger
        };
        let viewed = |view| {
            CoverageCoordinate::UidRange(bifrost_types::UidWindow::new(view, 7, 1, 11).unwrap())
        };
        let plan = InventoryPartitioning::UidRange {
            max_uid: Some(10),
            view: ImapMessageView::Accept,
            uid_validity: 7,
        };
        assert!(!needs_whole_scope_retry(
            &ledger_with(viewed(ImapMessageView::Accept)),
            &scope,
            &plan
        ));
        assert!(needs_whole_scope_retry(
            &ledger_with(viewed(ImapMessageView::Legacy)),
            &scope,
            &plan
        ));
        assert!(needs_whole_scope_retry(
            &ledger_with(CoverageCoordinate::LegacyUidRange(
                bifrost_types::LegacyUidWindow::new(7, 1, 11).expect("window")
            )),
            &scope,
            &plan
        ));
    }

    /// Open object debt of unknown view, as an upgraded ledger carries it, is
    /// provable only by a full walk, so the scope asks for one; debt of the
    /// plan's own view does not.
    #[test]
    fn open_legacy_uid_debt_needs_a_whole_scope_retry() {
        use bifrost_types::{
            AccountErrorBuilder, CoverageCoordinate, CoverageDomain, ImapMessageView,
            InventoryCoverageReport, InventoryObligation, ObjectId, ObligationKey, PrimaryCause,
            RequestCause, SnapshotIdentity,
        };
        let scope = CursorScope::Type(ObjectType::Email);
        let ledger_with = |coordinate| {
            let mut ledger = crate::cursor::DebtLedger::new();
            ledger.ingest(
                &InventoryCoverageReport::degraded(
                    CoverageDomain {
                        scope: scope.clone(),
                        coordinate,
                        snapshot: SnapshotIdentity::unstable(),
                    },
                    vec![InventoryObligation::Object {
                        key: ObligationKey(b"m42".to_vec()),
                        id: ObjectId("m42".into()),
                        error: AccountErrorBuilder::new(PrimaryCause::Request(
                            RequestCause::Malformed {
                                detail: bifrost_types::DiagnosticText::support_only("flags"),
                            },
                        ))
                        .try_build()
                        .expect("valid account error classification"),
                        repair: Vec::new(),
                    }],
                ),
                crate::cursor::WalkGeneration::for_test(1),
                1_000,
            );
            ledger
        };
        let plan = InventoryPartitioning::UidRange {
            max_uid: Some(10),
            view: ImapMessageView::Accept,
            uid_validity: 7,
        };
        assert!(needs_whole_scope_retry(
            &ledger_with(CoverageCoordinate::LegacyUidRange(
                bifrost_types::LegacyUidWindow::new(7, 1, 11).unwrap()
            )),
            &scope,
            &plan
        ));
        assert!(!needs_whole_scope_retry(
            &ledger_with(CoverageCoordinate::UidRange(
                bifrost_types::UidWindow::new(ImapMessageView::Accept, 7, 1, 11).unwrap()
            )),
            &scope,
            &plan
        ));
        // A waived loss does not block completion, so it forces no full walk.
        let mut waived = ledger_with(CoverageCoordinate::LegacyUidRange(
            bifrost_types::LegacyUidWindow::new(7, 1, 11).unwrap(),
        ));
        assert!(waived.waive(&ObligationKey(b"m42".to_vec()), "operator".into(), 2_000));
        assert!(!needs_whole_scope_retry(&waived, &scope, &plan));
    }

    /// Every advertised partitioning reaches its planner with the engine's
    /// chunk sizes; no test went through `backfill_plan_for` before the
    /// planner chain was collapsed into it.
    #[test]
    fn advertised_partitioning_maps_to_its_windows() {
        let scope = CursorScope::Type(ObjectType::Email);
        let config = BackfillConfig {
            uid_range_chunk: 10,
            page_count_chunk: 4,
            ..BackfillConfig::default()
        };
        let now = jiff::Timestamp::from_second(1_800_000_000).unwrap();
        let fixed = |partitioning| match backfill_plan_for(partitioning, &scope, config, now) {
            BackfillPlan::Fixed(partitions) => partitions,
            BackfillPlan::OpenPages { .. } => panic!("expected a fixed plan"),
        };
        const VIEW: bifrost_types::ImapMessageView = bifrost_types::ImapMessageView::Rev2;
        let uid = |from, to| {
            InventoryPartition::Uid(bifrost_types::UidWindow::new(VIEW, 7, from, to).unwrap())
        };
        let page =
            |from, to| InventoryPartition::Page(bifrost_types::PageWindow::new(from, to).unwrap());

        assert_eq!(
            fixed(InventoryPartitioning::Full),
            vec![InventoryPartition::Full]
        );
        assert_eq!(
            fixed(InventoryPartitioning::UidRange {
                max_uid: Some(25),
                view: VIEW,
                uid_validity: 7
            }),
            vec![uid(16, 26), uid(6, 16), uid(1, 6)]
        );
        assert_eq!(
            fixed(InventoryPartitioning::UidRange {
                max_uid: None,
                view: VIEW,
                uid_validity: 7
            }),
            vec![InventoryPartition::Full]
        );
        assert_eq!(
            fixed(InventoryPartitioning::PageCount {
                total: Some(6),
                page_size: None
            }),
            vec![page(0, 4), page(4, 6)]
        );
        assert_eq!(
            fixed(InventoryPartitioning::PageCount {
                total: Some(6),
                page_size: Some(3)
            }),
            vec![page(0, 3), page(3, 6)]
        );
        // Literal edges, not `time_windows` itself: comparing against the
        // planner would pass a broken planner. Days back from `now`, then an
        // open tail below five years.
        const DAY: i64 = 86_400;
        let now_s = 1_800_000_000;
        let mut expected = Vec::new();
        let mut to = now_s;
        for days in [7, 30, 90, 180, 365, 730, 1095, 1460, 1825] {
            let from = now_s - days * DAY;
            expected.push(InventoryPartition::Time(
                bifrost_types::TimeWindow::new(Some(from), Some(to)).unwrap(),
            ));
            to = from;
        }
        expected.push(InventoryPartition::Time(
            bifrost_types::TimeWindow::new(None, Some(to)).unwrap(),
        ));
        assert_eq!(fixed(InventoryPartitioning::TimeWindowed), expected);
        assert!(matches!(
            backfill_plan_for(
                InventoryPartitioning::PageCount {
                    total: None,
                    page_size: Some(0)
                },
                &scope,
                config,
                now
            ),
            BackfillPlan::OpenPages { chunk: 1 }
        ));
    }

    #[test]
    fn legacy_empty_completion_rechecks_but_nonempty_completion_remains_valid() {
        use super::{BackfillPlan, OpenPagesResume, ScopeResume, open_pages_resume};
        for items_done in [0, 1] {
            let legacy = checkpoint_on(bifrost_types::Partition(b"complete".to_vec()), items_done);
            let ScopeResume::Walk(mut driver) =
                BackfillPlan::Fixed(Vec::new()).resume(Some(&legacy))
            else {
                panic!("legacy empty marker must not skip inventory");
            };
            assert_eq!(
                driver.next_partition(),
                Some(bifrost_types::InventoryPartition::Full)
            );
            assert_eq!(
                open_pages_resume(Some(&legacy)),
                OpenPagesResume::ResumeFrom(0)
            );
        }
        let legacy = checkpoint_on(bifrost_types::Partition(b"complete".to_vec()), 2);
        assert!(matches!(
            BackfillPlan::Fixed(Vec::new()).resume(Some(&legacy)),
            ScopeResume::Skip
        ));
        assert_eq!(open_pages_resume(Some(&legacy)), OpenPagesResume::Skip);
        let checked_empty = checkpoint_on(crate::backfill::partitioner::completion_partition(), 1);
        assert!(matches!(
            BackfillPlan::Fixed(Vec::new()).resume(Some(&checked_empty)),
            ScopeResume::Skip
        ));
        assert_eq!(
            open_pages_resume(Some(&checked_empty)),
            OpenPagesResume::Skip
        );
    }
}
