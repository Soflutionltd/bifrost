//! A backfill walk's pages are acknowledged as a whole walk only while no page
//! of it has been recorded lost: the acknowledging consumer may be one that
//! joined behind the lost page.

use super::acknowledge::{AckPersistOutcome, persist_ack_request};
use super::*;
use crate::cursor::{CoverageClaim, DebtLedger, WalkGeneration};
use bifrost_types::{CoverageDomain, InventoryCoverageReport, ObligationKey};

fn scope() -> CursorScope {
    CursorScope::Type(bifrost_types::ObjectType::Email)
}

fn page(closed: bool) -> Checkpoint {
    Checkpoint::Backfill(BackfillCheckpoint {
        scope: scope(),
        partition: crate::backfill::partitioner::partition_key(
            &bifrost_types::InventoryPartition::Page(
                bifrost_types::PageWindow::new(0, 10).expect("ordered window"),
            ),
        ),
        progress_marker: Some(crate::backfill::partitioner::WindowMark::marker(closed)),
        progress: bifrost_types::BackfillProgress {
            items_done: 10,
            items_estimated: None,
        },
        envelope_version: bifrost_types::TraitEnvelopeVersion::new(crate::cursor::ENGINE_VERSION),
    })
}

fn owed(key: &str) -> bifrost_types::InventoryObligation {
    let error = bifrost_types::AccountErrorBuilder::new(bifrost_types::PrimaryCause::Request(
        bifrost_types::RequestCause::Malformed {
            detail: bifrost_types::DiagnosticText::support_only("owed"),
        },
    ))
    .try_build()
    .expect("valid account error classification");
    bifrost_types::InventoryObligation::Object {
        key: ObligationKey(key.as_bytes().to_vec()),
        id: bifrost_types::ObjectId(key.into()),
        error,
        repair: Vec::new(),
    }
}

/// Receiver A was handed an earlier page and left without persisting it (the
/// departure sweep records the loss); B, which joined behind that page,
/// acknowledges the walk's last data page carrying its proof. The row would be
/// a resume position past the hole and the proof would discharge debt the lost
/// page was the delivery of: neither lands. The debt stays open and no row is
/// written.
///
/// Ablation: removing the `walk_whole` arm from `persist_ack_request` commits
/// the row and discharges the debt.
#[tokio::test]
async fn a_walk_that_lost_a_page_neither_writes_its_row_nor_proves() {
    let account = AccountId("acct".into());
    let store = Arc::new(
        FencedStore::claim(
            Arc::new(crate::cursor::InMemoryCheckpointStore::new()),
            &account,
        )
        .await
        .expect("claim"),
    );
    let domain = CoverageDomain::full(scope());
    let mut ledger = DebtLedger::default();
    ledger.accrue().ingest_debt_only(
        &InventoryCoverageReport::degraded(domain.clone(), vec![owed("owed")]),
        WalkGeneration::for_test(1),
        1,
    );
    let coverage = PendingCoverage::new();
    let at_start = coverage.undelivered_watermark(&scope());
    let checkpoint = page(true);
    let generation = store
        .read_backfill_lane(&account, &scope())
        .await
        .expect("read authority")
        .generation;
    let publication = coverage.register_walk_marker(
        checkpoint.clone(),
        CoverageClaim::new(
            InventoryCoverageReport::complete(domain),
            WalkGeneration::for_test(2),
        )
        .with_test_generation(generation),
        at_start,
    );
    coverage.note_undelivered(&scope(), 1);

    let outcome = persist_ack_request(
        &account,
        &store,
        &coverage,
        &mut ledger,
        &AckRequest {
            scope: scope(),
            checkpoint,
            publication,
            admitted_whole: false,
            complete: None,
        },
        &mut HashMap::new(),
        &mut BackfillPermits::default(),
        &mut HashMap::new(),
    )
    .await
    .expect("the acknowledgement is honoured");
    assert_eq!(
        outcome,
        AckPersistOutcome::Withheld(CompletionRefusal::WalkNotWhole)
    );
    assert_eq!(
        store
            .read_backfill_lane(&account, &scope())
            .await
            .expect("read")
            .checkpoint,
        None,
        "no resume position is written past the lost page"
    );
    let durable = store.get_ledger(&account).await.expect("read ledger");
    assert!(
        durable
            .entry(&ObligationKey(b"owed".to_vec()))
            .is_some_and(crate::cursor::LedgerEntry::is_open),
        "the walk's proof must not discharge debt over the lost page"
    );
}

/// The same acknowledgement with no loss recorded commits both, so the test
/// above refuses for the loss and not for its setup.
#[tokio::test]
async fn a_whole_walk_writes_its_row_and_proves() {
    let account = AccountId("acct".into());
    let store = Arc::new(
        FencedStore::claim(
            Arc::new(crate::cursor::InMemoryCheckpointStore::new()),
            &account,
        )
        .await
        .expect("claim"),
    );
    let domain = CoverageDomain::full(scope());
    let mut ledger = DebtLedger::default();
    ledger.accrue().ingest_debt_only(
        &InventoryCoverageReport::degraded(domain.clone(), vec![owed("owed")]),
        WalkGeneration::for_test(1),
        1,
    );
    let coverage = PendingCoverage::new();
    let checkpoint = page(true);
    let generation = store
        .read_backfill_lane(&account, &scope())
        .await
        .expect("read authority")
        .generation;
    let publication = coverage.register_walk_marker(
        checkpoint.clone(),
        CoverageClaim::new(
            InventoryCoverageReport::complete(domain),
            WalkGeneration::for_test(2),
        )
        .with_test_generation(generation),
        coverage.undelivered_watermark(&scope()),
    );
    let outcome = persist_ack_request(
        &account,
        &store,
        &coverage,
        &mut ledger,
        &AckRequest {
            scope: scope(),
            checkpoint: checkpoint.clone(),
            publication,
            admitted_whole: false,
            complete: None,
        },
        &mut HashMap::new(),
        &mut BackfillPermits::default(),
        &mut HashMap::new(),
    )
    .await
    .expect("the acknowledgement is honoured");
    assert_eq!(
        outcome,
        AckPersistOutcome::Committed {
            completion: None,
            restart_guard: false
        }
    );
    let Checkpoint::Backfill(row) = checkpoint else {
        unreachable!()
    };
    assert_eq!(
        store
            .read_backfill_lane(&account, &scope())
            .await
            .expect("read")
            .checkpoint,
        Some(row)
    );
    let durable = store.get_ledger(&account).await.expect("read ledger");
    assert!(
        !durable
            .entry(&ObligationKey(b"owed".to_vec()))
            .is_some_and(crate::cursor::LedgerEntry::is_open),
        "a whole walk's proof discharges the debt"
    );
}

/// A backfill page evicted at the registration cap leaves the ledger before
/// anyone can say whether a consumer persisted it, so the departure sweep can
/// no longer count it lost. The eviction counts it instead, or the walk's later
/// pages would be acknowledged as a whole walk over it.
///
/// Ablation: removing the loss record from the eviction leaves the watermark
/// unchanged.
#[test]
fn an_evicted_backfill_page_counts_as_lost() {
    let coverage = PendingCoverage::new();
    let before = coverage.undelivered_watermark(&scope());
    coverage.register(
        page(false),
        CoverageClaim::new(
            InventoryCoverageReport::complete(CoverageDomain::full(scope())),
            WalkGeneration::for_test(1),
        )
        .debt_only(),
    );
    for index in 0..crate::cursor::coverage::PENDING_BOUNDARY_CAP {
        let folder = CursorScope::Folder(bifrost_types::FolderId(format!("f{index}")));
        coverage.register(
            Checkpoint::Change(ChangeCursor {
                scope: folder,
                server_state: bifrost_types::OpaqueChangeState {
                    protocol: bifrost_types::ProtocolKind::Imap,
                    envelope_version: bifrost_types::PayloadVersion::new(
                        crate::cursor::ENGINE_VERSION,
                    ),
                    bytes: b"s".to_vec(),
                },
                advanced_through: None,
                envelope_version: bifrost_types::TraitEnvelopeVersion::new(
                    crate::cursor::ENGINE_VERSION,
                ),
            }),
            CoverageClaim {
                lane_generation: None,
                reports: Vec::new(),
                generation: WalkGeneration::for_test(1),
            },
        );
    }
    assert_ne!(
        coverage.undelivered_watermark(&scope()),
        before,
        "the evicted page is counted as lost"
    );
}

/// Registration folds a superseded page's claim into the survivor, and the
/// survivor's receipt is what the writer judges. A predecessor minted under a
/// different walk watermark belongs to a walk with a different loss history, so
/// its proof is not carried: otherwise a later walk would vouch for pages an
/// earlier one lost.
///
/// Ablation: absorbing the predecessor's claim whole leaves the survivor
/// proving.
#[test]
fn a_fold_across_walk_watermarks_keeps_debt_and_drops_proof() {
    let coverage = PendingCoverage::new();
    let domain = CoverageDomain::full(scope());
    let before = coverage.undelivered_watermark(&scope());
    coverage.register_walk_marker(
        page(true),
        CoverageClaim::new(
            InventoryCoverageReport::complete(domain.clone()),
            WalkGeneration::for_test(1),
        ),
        before,
    );
    coverage.note_undelivered(&scope(), 1);
    let survivor = coverage.register_walk_marker(
        page(false),
        CoverageClaim::new(
            InventoryCoverageReport::degraded(domain, vec![owed("later")]),
            WalkGeneration::for_test(2),
        )
        .debt_only(),
        coverage.undelivered_watermark(&scope()),
    );
    let ClaimLookup::Apply(claim) = coverage.claim(survivor) else {
        panic!("a live survivor is applied");
    };
    assert!(
        !claim.proves(),
        "the earlier walk's proof must not ride a later walk's receipt"
    );
    assert!(!claim.reports.is_empty(), "both claims' debt is kept");
}

/// An attachment can still own the account after a lane retires. A saved
/// receipt must keep its walk's generation across encode/decode and refuse
/// the old position even though the writer's attachment fence is current.
#[tokio::test]
async fn saved_backfill_ack_cannot_restore_a_retired_generation() {
    let account = AccountId("acct".into());
    let backend = Arc::new(crate::InMemoryCheckpointStore::new());
    let store = Arc::new(FencedStore::claim(backend, &account).await.unwrap());
    let before = store.read_backfill_lane(&account, &scope()).await.unwrap();

    let coverage = PendingCoverage::new();
    let checkpoint = page(true);
    let mut claim = CoverageClaim::new(
        InventoryCoverageReport::complete(CoverageDomain::full(scope())),
        WalkGeneration::for_test(1),
    );
    claim.lane_generation = Some(before.generation);
    let publication = coverage.register_walk_marker(
        checkpoint.clone(),
        claim,
        coverage.undelivered_watermark(&scope()),
    );
    let keys = crate::AckKeyring::single(crate::AckKey::new(1, [7; 32]));
    let saved = crate::encode_ack_token(&publication, &keys);
    let publication = crate::decode_ack_token(&saved, &keys).unwrap();

    store
        .retire_current(&account, &scope(), PurgeLane::Backfill)
        .await
        .unwrap();
    let outcome = persist_ack_request(
        &account,
        &store,
        &coverage,
        &mut DebtLedger::default(),
        &AckRequest {
            scope: scope(),
            checkpoint,
            publication,
            admitted_whole: false,
            complete: None,
        },
        &mut HashMap::new(),
        &mut BackfillPermits::default(),
        &mut HashMap::new(),
    )
    .await;
    assert!(matches!(
        outcome,
        Err(super::acknowledge::AckFailure::Store(Error::Superseded))
    ));
    assert_eq!(
        store
            .read_backfill_lane(&account, &scope())
            .await
            .unwrap()
            .checkpoint,
        None
    );
}

#[tokio::test]
async fn ckpt_l2b_stale_walk_not_whole_keeps_replacement_authority() {
    use crate::CheckpointStore;

    let account = AccountId("acct".into());
    let backend = Arc::new(crate::InMemoryCheckpointStore::new());
    let fence = backend.claim_attachment(&account).await.unwrap();
    let store = Arc::new(FencedStore::new(
        Arc::clone(&backend) as Arc<crate::DynCheckpointStore>,
        fence,
    ));
    let before = store.read_backfill_lane(&account, &scope()).await.unwrap();

    let coverage = PendingCoverage::new();
    let mut marker = page(true);
    let Checkpoint::Backfill(completion) = &mut marker else {
        unreachable!()
    };
    completion.partition = crate::backfill::partitioner::completion_partition();
    let mut claim = CoverageClaim::new(
        InventoryCoverageReport::complete(CoverageDomain::full(scope())),
        WalkGeneration::for_test(1),
    );
    claim.lane_generation = Some(before.generation);
    let publication = coverage.register_walk_marker(
        marker.clone(),
        claim,
        coverage.undelivered_watermark(&scope()),
    );
    coverage.note_undelivered(&scope(), 1);

    store
        .retire_current(&account, &scope(), PurgeLane::Backfill)
        .await
        .unwrap();
    let replacement = page(true);
    backend
        .apply_transition(
            &account,
            fence,
            crate::CheckpointTransition {
                row_tag: None,
                expected_generation: None,
                checkpoint: replacement.clone(),
                ledger: DebtLedger::default(),
            },
        )
        .await
        .unwrap();
    let fresh = store.read_backfill_lane(&account, &scope()).await.unwrap();
    let mut completed = HashMap::from([(scope(), fresh.generation)]);
    let mut permits = BackfillPermits::default();
    let permit = permits.issue(
        account.clone(),
        scope(),
        coverage.undelivered_watermark(&scope()),
        fresh.generation,
    );

    let outcome = persist_ack_request(
        &account,
        &store,
        &coverage,
        &mut DebtLedger::default(),
        &AckRequest {
            scope: scope(),
            checkpoint: marker,
            publication,
            admitted_whole: false,
            complete: None,
        },
        &mut completed,
        &mut permits,
        &mut HashMap::new(),
    )
    .await
    .unwrap();
    assert_eq!(
        outcome,
        AckPersistOutcome::Withheld(CompletionRefusal::WalkNotWhole)
    );
    assert_eq!(
        store.read_backfill_lane(&account, &scope()).await.unwrap(),
        fresh
    );
    assert!(completed.get(&scope()) == Some(&fresh.generation));
    assert!(permits.is_current(&permit));
}
