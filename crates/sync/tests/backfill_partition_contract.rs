//! The backfill runner's account-boundary checks on what a partition stream
//! hands it.
//!
//! The runner mints its own positional checkpoints and never takes the
//! account's, but a page or completion whose `PageCheckpoint` contradicts its
//! coverage is an `Account` implementation breaking its stream contract, and
//! nothing else it says - its entries, its `PartitionEnd` - is trustworthy. The
//! partition is terminated as a classified `Internal(AccountContract)` rather
//! than read as an ordinary barrier stop or a clean page.

mod common;

use std::sync::Arc;
use std::time::Duration;

use bifrost_sync::Error;
use bifrost_sync::backfill::partitioner::WindowMark;
use bifrost_sync::backfill::{BackfillRunner, LiveSupersedes};
use bifrost_sync::delivery::{ChangeDelivery, PagePublisher};
use bifrost_types::{
    Account, AccountErrorBuilder, AccountErrorKind, Checkpoint, CoverageDomain, CursorScope,
    DiagnosticText, InternalErrorKind, InventoryBatch, InventoryCompletion,
    InventoryCoverageReport, InventoryEvent, InventoryObligation, InventoryPartition,
    ObligationKey, PageBoundary, PageCheckpoint, PartitionEnd, PrimaryCause, RegionRecovery,
    RequestCause,
};

use common::{StubAccount, cursor_for};

fn barrier(scope: &CursorScope) -> InventoryCoverageReport {
    let error = AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::Malformed {
        detail: DiagnosticText::support_only("unidentifiable value"),
    }))
    .try_build()
    .expect("valid account error classification");
    InventoryCoverageReport::degraded(
        CoverageDomain::full(scope.clone()),
        vec![InventoryObligation::Region {
            key: ObligationKey(b"blocked-page".to_vec()),
            failure_label: "unidentifiable-value".into(),
            error,
            recovery: RegionRecovery::barrier(),
        }],
    )
}

fn publisher(delivery: ChangeDelivery) -> PagePublisher {
    let (boundary, _view) = bifrost_sync::Boundary::new();
    let (priority, _p) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, _b) = tokio::sync::watch::channel(None);
    let control = bifrost_sync::SyncControl::new(
        bifrost_types::AccountId("partition-contract".into()),
        boundary,
        priority,
        bandwidth,
    );
    let (writer_tx, writer_task) = bifrost_sync::engine::writer::WriterHandle::spawn(
        bifrost_types::AccountId("partition-contract".into()),
        Arc::new(bifrost_sync::InMemoryCheckpointStore::new()),
        control.clone(),
        4,
    );
    writer_task.abort();
    PagePublisher::new(
        Arc::new(delivery),
        control,
        writer_tx,
        tokio_util::sync::CancellationToken::new(),
    )
}

/// Run one partition against a stub whose partition stream yields `events`.
async fn run(
    partition: InventoryPartition,
    events: Vec<InventoryEvent>,
) -> Result<bifrost_sync::backfill::BackfillPartitionOutcome, Error> {
    let scope = CursorScope::Account;
    let mut stub = StubAccount::new(vec![scope.clone()]);
    let events = Arc::new(std::sync::Mutex::new(Some(events)));
    stub.partition_hook = Some(Arc::new(move |_, _| {
        events
            .lock()
            .expect("events lock")
            .take()
            .expect("one partition")
    }));
    let account: Arc<dyn Account> = Arc::new(stub);
    let delivery = ChangeDelivery::with_ring_capacity(16);
    let _rx = delivery.observe();
    let publisher = publisher(delivery);
    let live = LiveSupersedes::new();
    BackfillRunner::run_partition(
        account.as_ref(),
        scope,
        partition,
        &live,
        bifrost_types::TraitEnvelopeVersion::new(1),
        &publisher,
        walk_generation(0),
        None,
        bifrost_sync::cursor::PendingCoverage::initial_fence(),
        None,
        bifrost_sync::cursor::PendingCoverage::initial_undelivered_mark(),
    )
    .await
}

/// Run one `Full` partition with a change stream attached, returning the
/// outcome and every warning the runner published.
async fn run_observed(
    events: Vec<InventoryEvent>,
) -> (
    bifrost_sync::backfill::BackfillPartitionOutcome,
    Vec<bifrost_types::Warning>,
) {
    let scope = CursorScope::Account;
    let mut stub = StubAccount::new(vec![scope.clone()]);
    let events = Arc::new(std::sync::Mutex::new(Some(events)));
    stub.partition_hook = Some(Arc::new(move |_, _| {
        events
            .lock()
            .expect("events lock")
            .take()
            .expect("one partition")
    }));
    let account: Arc<dyn Account> = Arc::new(stub);
    let delivery = ChangeDelivery::with_ring_capacity(16);
    let mut rx = delivery.observe();
    let publisher = publisher(delivery);
    let live = LiveSupersedes::new();
    let outcome = BackfillRunner::run_partition(
        account.as_ref(),
        scope,
        InventoryPartition::Full,
        &live,
        bifrost_types::TraitEnvelopeVersion::new(1),
        &publisher,
        walk_generation(0),
        None,
        bifrost_sync::cursor::PendingCoverage::initial_fence(),
        None,
        bifrost_sync::cursor::PendingCoverage::initial_undelivered_mark(),
    )
    .await
    .expect("the partition runs");
    let mut warnings = Vec::new();
    while let Ok(event) = rx.try_recv() {
        if let bifrost_types::SyncEvent::Warning(warning) = event.event.as_ref() {
            warnings.push(warning.clone());
        }
    }
    (outcome, warnings)
}

/// A fixed-plan partition whose stream ends with neither `Done` nor
/// `Terminated` proved nothing about how far the enumeration got. It must not
/// read as complete - that wrote the scope's completion marker over ground
/// nothing covered, and the next attach skipped the walk for good - and the
/// reason is surfaced as a typed warning.
#[tokio::test]
async fn a_fixed_partition_that_ends_silently_is_incomplete_and_says_so() {
    let (outcome, warnings) = run_observed(Vec::new()).await;
    assert!(
        !outcome.verdict.complete(),
        "a silent end must not complete the partition"
    );
    assert_eq!(
        outcome.verdict,
        bifrost_sync::backfill::PartitionVerdict::EndedUnannounced
    );
    assert!(
        warnings
            .iter()
            .any(|w| w.kind == bifrost_types::WarningKind::InventoryEndedUnannounced),
        "{warnings:?}"
    );
}

/// The control: a partition that ends in `Done` completes, and says nothing.
#[tokio::test]
async fn a_fixed_partition_that_ends_in_done_completes_without_the_warning() {
    let scope = CursorScope::Account;
    let done = InventoryEvent::Done(InventoryCompletion::complete(
        CoverageDomain::full(scope),
        None,
        PartitionEnd::Exhausted,
    ));
    let (outcome, warnings) = run_observed(vec![done]).await;
    assert!(outcome.verdict.complete());
    assert!(
        warnings
            .iter()
            .all(|w| w.kind != bifrost_types::WarningKind::InventoryEndedUnannounced),
        "{warnings:?}"
    );
}

fn assert_contract_violation(
    outcome: Result<bifrost_sync::backfill::BackfillPartitionOutcome, Error>,
    what: &str,
) {
    match outcome {
        Err(Error::Account(error)) => assert_eq!(
            error.kind(),
            &AccountErrorKind::Internal(InternalErrorKind::AccountContract),
            "{what}"
        ),
        other => panic!("{what}: expected a classified contract violation, got {other:?}"),
    }
}

/// A page labelled `Advance` over coverage holding a barrier.
#[tokio::test]
async fn a_page_whose_checkpoint_disagrees_with_its_coverage_fails_the_partition() {
    let scope = CursorScope::Account;
    let page = InventoryEvent::Batch(InventoryBatch {
        removed: Vec::new(),
        items: Vec::new(),
        page_boundary: PageBoundary::Page,
        server_latency: Duration::ZERO,
        bytes_in: 0,
        checkpoint: PageCheckpoint::Advance(Checkpoint::Change(cursor_for(&scope, b"page"))),
        coverage: barrier(&scope),
        identity: None,
    });
    assert_contract_violation(
        run(InventoryPartition::Full, vec![page]).await,
        "a mislabelled page",
    );
}

#[tokio::test]
async fn a_barrier_batch_outside_the_requested_partition_fails_before_judgment() {
    use bifrost_types::{ImapMessageView, UidWindow};

    let scope = CursorScope::Account;
    let request =
        InventoryPartition::Uid(UidWindow::new(ImapMessageView::Accept, 7, 1, 10).unwrap());
    let other_view =
        InventoryPartition::Uid(UidWindow::new(ImapMessageView::Legacy, 7, 1, 10).unwrap());
    for domain in [
        CoverageDomain::for_partition(scope.clone(), &other_view),
        CoverageDomain::full(scope.clone()),
    ] {
        let mut report = barrier(&scope);
        report.domain = domain;
        let page = InventoryEvent::Batch(InventoryBatch {
            removed: Vec::new(),
            items: Vec::new(),
            page_boundary: PageBoundary::Page,
            server_latency: Duration::ZERO,
            bytes_in: 0,
            checkpoint: PageCheckpoint::Withheld(None),
            coverage: report,
            identity: None,
        });
        assert_contract_violation(
            run(request.clone(), vec![page]).await,
            "out-of-partition barrier",
        );
    }
}

#[tokio::test]
async fn a_partition_completion_rejects_an_over_wide_barrier_before_judgment() {
    use bifrost_types::{ImapMessageView, UidWindow};

    let request =
        InventoryPartition::Uid(UidWindow::new(ImapMessageView::Accept, 7, 1, 10).unwrap());
    let done = InventoryEvent::Done(InventoryCompletion::new(
        None,
        barrier(&CursorScope::Account),
        PartitionEnd::Exhausted,
    ));
    assert_contract_violation(
        run(request, vec![done]).await,
        "over-wide completion barrier",
    );
}

#[tokio::test]
async fn a_partition_batch_rejects_unrelated_repair_debt() {
    use bifrost_types::{ImapMessageView, ObjectType, UidWindow};

    let scope = CursorScope::Account;
    let request =
        InventoryPartition::Uid(UidWindow::new(ImapMessageView::Accept, 7, 1, 10).unwrap());
    let other_epoch =
        InventoryPartition::Uid(UidWindow::new(ImapMessageView::Accept, 8, 1, 10).unwrap());
    let other_view =
        InventoryPartition::Uid(UidWindow::new(ImapMessageView::Legacy, 7, 1, 10).unwrap());
    let error = AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::Malformed {
        detail: DiagnosticText::support_only("unreadable"),
    }))
    .try_build()
    .expect("valid account error classification");
    for domain in [
        CoverageDomain::full(CursorScope::Type(ObjectType::Email)),
        CoverageDomain::for_partition(scope.clone(), &other_epoch),
        CoverageDomain::for_partition(scope.clone(), &other_view),
    ] {
        let page = InventoryEvent::Batch(InventoryBatch {
            removed: Vec::new(),
            items: Vec::new(),
            page_boundary: PageBoundary::Page,
            server_latency: Duration::ZERO,
            bytes_in: 0,
            checkpoint: PageCheckpoint::None,
            coverage: InventoryCoverageReport::degraded(
                domain,
                vec![InventoryObligation::Object {
                    key: ObligationKey(b"lost".to_vec()),
                    id: bifrost_types::ObjectId("lost".into()),
                    error: error.clone(),
                    repair: Vec::new(),
                }],
            ),
            identity: None,
        });
        assert_contract_violation(
            run(request.clone(), vec![page]).await,
            "unrelated batch repair debt",
        );
    }
}

/// A completion labelled `Withheld` over clean coverage. Its `end`
/// declaration is not read: a completion that contradicts itself has said
/// nothing the walk can act on.
#[tokio::test]
async fn a_completion_whose_checkpoint_disagrees_with_its_coverage_fails_the_partition() {
    let scope = CursorScope::Account;
    let done = InventoryEvent::Done(InventoryCompletion {
        checkpoint: PageCheckpoint::Withheld(None),
        coverage: InventoryCoverageReport::complete(CoverageDomain::full(scope)),
        end: PartitionEnd::Exhausted,
        identity: None,
    });
    assert_contract_violation(
        run(InventoryPartition::Full, vec![done]).await,
        "a mislabelled completion",
    );
}

/// Run a partition of clean pages ending in `done`, and return whether the
/// outstanding claim of the last page the consumer can acknowledge proves
/// anything.
async fn last_claim_proves(done: InventoryCompletion) -> bool {
    let scope = CursorScope::Account;
    let page = || {
        InventoryEvent::Batch(InventoryBatch {
            removed: Vec::new(),
            items: Vec::new(),
            page_boundary: PageBoundary::Page,
            server_latency: Duration::ZERO,
            bytes_in: 0,
            checkpoint: PageCheckpoint::None,
            coverage: InventoryCoverageReport::complete(CoverageDomain::full(scope.clone())),
            identity: None,
        })
    };
    let events = vec![page(), page(), InventoryEvent::Done(done)];
    let mut stub = StubAccount::new(vec![scope.clone()]);
    let events = Arc::new(std::sync::Mutex::new(Some(events)));
    stub.partition_hook = Some(Arc::new(move |_, _| {
        events
            .lock()
            .expect("events lock")
            .take()
            .expect("one partition")
    }));
    let account: Arc<dyn Account> = Arc::new(stub);
    let delivery = Arc::new(ChangeDelivery::with_ring_capacity(16));
    let _rx = delivery.observe();
    let (boundary, _view) = bifrost_sync::Boundary::new();
    let (priority, _p) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, _b) = tokio::sync::watch::channel(None);
    let control = bifrost_sync::SyncControl::new(
        bifrost_types::AccountId("partition-proof".into()),
        boundary,
        priority,
        bandwidth,
    );
    let (writer_tx, writer_task) = bifrost_sync::engine::writer::WriterHandle::spawn(
        bifrost_types::AccountId("partition-proof".into()),
        Arc::new(bifrost_sync::InMemoryCheckpointStore::new()),
        control.clone(),
        4,
    );
    writer_task.abort();
    let publisher = PagePublisher::new(
        Arc::clone(&delivery),
        control.clone(),
        writer_tx,
        tokio_util::sync::CancellationToken::new(),
    );
    let mut receiver = delivery.subscribe(control);
    let live = LiveSupersedes::new();
    BackfillRunner::run_partition(
        account.as_ref(),
        scope,
        InventoryPartition::Full,
        &live,
        bifrost_types::TraitEnvelopeVersion::new(1),
        &publisher,
        walk_generation(0),
        None,
        bifrost_sync::cursor::PendingCoverage::initial_fence(),
        None,
        bifrost_sync::cursor::PendingCoverage::initial_undelivered_mark(),
    )
    .await
    .expect("the partition runs");
    let mut last = None;
    let mut marks = Vec::new();
    while let Ok(event) = receiver.try_recv() {
        if let Some(token) = event.ack_token() {
            last = Some(token.clone());
        }
        if let Some(bifrost_types::Checkpoint::Backfill(row)) = &event.checkpoint {
            marks.push(WindowMark::of(row.progress_marker.as_ref()));
        }
    }
    // Both batches share the partition's key, so only the batch that carries
    // the completion may resume a positional walk past the window. Without
    // that, acknowledging the first batch and crashing before the second
    // skips the rest of the window on the next attach.
    assert_eq!(
        marks,
        vec![WindowMark::Open, WindowMark::Closed],
        "only the batch published at the completion closes its window"
    );
    match publisher
        .coverage()
        .claim(last.expect("the pages carried tokens"))
    {
        bifrost_sync::cursor::ClaimLookup::Apply(claim) => claim.proves(),
        other => panic!("the newest page is applied, got {other:?}"),
    }
}

/// Every page of a backfill walk reports `Complete` over the whole partition,
/// though each has walked only a prefix of it. Only the completion describes
/// the whole walk, so only the completion decides whether the walk proves: it
/// rides the last data page. A clean page proves nothing by itself, so a walk
/// whose completion is degraded publishes no proof at all.
///
/// Ablation: publishing pages with their own report as the claim makes the
/// degraded walk's last claim prove.
#[tokio::test]
async fn only_the_completion_decides_whether_a_backfill_walk_proves() {
    let scope = CursorScope::Account;
    assert!(
        last_claim_proves(InventoryCompletion::complete(
            CoverageDomain::full(scope.clone()),
            None,
            PartitionEnd::Exhausted,
        ))
        .await,
        "a clean completion proves on the last page"
    );
    let degraded = InventoryCoverageReport::degraded(
        CoverageDomain::full(scope.clone()),
        vec![InventoryObligation::Object {
            key: ObligationKey(b"lost".to_vec()),
            id: bifrost_types::ObjectId("lost".into()),
            error: AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::Malformed {
                detail: DiagnosticText::support_only("unreadable"),
            }))
            .try_build()
            .expect("valid account error classification"),
            repair: Vec::new(),
        }],
    );
    assert!(
        !last_claim_proves(InventoryCompletion {
            checkpoint: PageCheckpoint::None,
            coverage: degraded,
            end: PartitionEnd::Exhausted,
            identity: None,
        })
        .await,
        "clean pages under a degraded completion prove nothing"
    );
}

// Mint test proof orders through the same owner as production walks.
fn walk_generation(value: u64) -> bifrost_sync::cursor::WalkGeneration {
    let coverage = bifrost_sync::cursor::PendingCoverage::new();
    for _ in 0..value {
        let _ = coverage.next_generation();
    }
    coverage.next_generation()
}
