//! An inventory-fusion walk's change positions are durable only when no
//! numbered receiver departed and no controlled receiver lagged while the walk's
//! prefix was in flight (`cursor::establishment`).

use super::acknowledge::{AckPersistOutcome, persist_ack_request};
use super::*;
use crate::cursor::{CoverageClaim, DebtLedger, WalkGeneration};
use bifrost_types::{CoverageDomain, InventoryCoverageReport, ObligationKey};

fn scope() -> CursorScope {
    CursorScope::Type(bifrost_types::ObjectType::Email)
}

fn done() -> Checkpoint {
    Checkpoint::Change(crate::test_common::cursor_for(&scope(), b"done"))
}

fn owed_ledger() -> DebtLedger {
    let error = bifrost_types::AccountErrorBuilder::new(bifrost_types::PrimaryCause::Request(
        bifrost_types::RequestCause::Malformed {
            detail: bifrost_types::DiagnosticText::support_only("owed"),
        },
    ))
    .try_build()
    .expect("valid account error classification");
    let mut ledger = DebtLedger::default();
    ledger.accrue().ingest_debt_only(
        &InventoryCoverageReport::degraded(
            CoverageDomain::full(scope()),
            vec![bifrost_types::InventoryObligation::Object {
                key: ObligationKey(b"owed".to_vec()),
                id: bifrost_types::ObjectId("owed".into()),
                error,
                repair: Vec::new(),
            }],
        ),
        WalkGeneration::for_test(1),
        1,
    );
    ledger
}

/// The walk's terminal `Done`, registered inside an open window, carrying a
/// complete report over the scope.
fn terminal(
    coverage: &PendingCoverage,
    generation: crate::LaneGeneration,
) -> crate::cursor::AckToken {
    coverage.open_establishment(&scope());
    coverage.arm_establishment_terminal(&scope());
    coverage.register(
        done(),
        CoverageClaim::new(
            InventoryCoverageReport::complete(CoverageDomain::full(scope())),
            WalkGeneration::for_test(2),
        )
        .with_test_generation(generation),
    )
}

async fn acknowledge(
    store: &Arc<FencedStore>,
    coverage: &PendingCoverage,
    ledger: &mut DebtLedger,
    publication: crate::cursor::AckToken,
) -> AckPersistOutcome {
    persist_ack_request(
        &AccountId("acct".into()),
        store,
        coverage,
        ledger,
        &AckRequest {
            scope: scope(),
            checkpoint: done(),
            publication,
            admitted_whole: false,
            complete: None,
        },
        &mut HashMap::new(),
        &mut BackfillPermits::default(),
        &mut HashMap::new(),
    )
    .await
    .expect("the acknowledgement is honoured")
}

/// The acknowledging receiver lagged over a checkpoint-free page of the walk
/// after `Done` was sent, then read the retained `Done`. The lag abandoned the
/// registration, but its receipt would still resolve, commit the cursor past
/// the lost page and discharge the debt with the walk's proof. Neither lands.
///
/// Ablation: removing the `establishment_void` arm from `persist_ack_request`
/// commits the row and discharges the debt.
#[tokio::test]
async fn a_lag_after_done_voids_its_acknowledgement() {
    let account = AccountId("acct".into());
    let store = Arc::new(
        FencedStore::claim(
            Arc::new(crate::cursor::InMemoryCheckpointStore::new()),
            &account,
        )
        .await
        .expect("claim"),
    );
    let coverage = PendingCoverage::new();
    let mut ledger = owed_ledger();
    let generation = store
        .read_change_lane(&account, &scope())
        .await
        .expect("read authority")
        .generation;
    let publication = terminal(&coverage, generation);
    coverage.abandon_checkpoints();

    let outcome = acknowledge(&store, &coverage, &mut ledger, publication).await;
    assert_eq!(
        outcome,
        AckPersistOutcome::Withheld(CompletionRefusal::WalkNotWhole)
    );
    assert_eq!(
        store
            .read_change_lane(&account, &scope())
            .await
            .expect("read")
            .checkpoint,
        None,
        "no cursor is made durable past the lost page"
    );
    assert!(
        store
            .get_ledger(&account)
            .await
            .expect("read ledger")
            .entry(&ObligationKey(b"owed".to_vec()))
            .is_some_and(crate::cursor::LedgerEntry::is_open),
        "the walk's proof must not discharge debt over the lost page"
    );
    // And the installed drive's successor is refused, which restarts the
    // scope rather than letting a later cursor become durable past the hole.
    assert!(
        coverage
            .register_if_fence(
                Checkpoint::Change(crate::test_common::cursor_for(&scope(), b"next")),
                CoverageClaim {
                    lane_generation: None,
                    reports: Vec::new(),
                    generation: WalkGeneration::for_test(3),
                },
                PendingCoverage::initial_fence(),
                None,
                &crate::cursor::coverage::LineageClaim::Announcing(None),
            )
            .is_err()
    );
}

/// A numbered receiver that held part of the prefix departs before `Done` is
/// acknowledged: same answer.
#[tokio::test]
async fn a_departure_before_the_terminal_row_voids_it() {
    let account = AccountId("acct".into());
    let store = Arc::new(
        FencedStore::claim(
            Arc::new(crate::cursor::InMemoryCheckpointStore::new()),
            &account,
        )
        .await
        .expect("claim"),
    );
    let coverage = PendingCoverage::new();
    coverage.receiver_joined(crate::delivery::ReceiverSequence::for_test(0));
    coverage.receiver_joined(crate::delivery::ReceiverSequence::for_test(1));
    let mut ledger = owed_ledger();
    let generation = store
        .read_change_lane(&account, &scope())
        .await
        .expect("read authority")
        .generation;
    let publication = terminal(&coverage, generation);
    coverage.receiver_departed(crate::delivery::ReceiverSequence::for_test(0));

    let outcome = acknowledge(&store, &coverage, &mut ledger, publication).await;
    assert_eq!(
        outcome,
        AckPersistOutcome::Withheld(CompletionRefusal::WalkNotWhole)
    );
}

/// Undisturbed, the same acknowledgement commits and proves, and once the
/// terminal row is durable a later disturbance voids nothing: the consumer
/// persisted the whole prefix.
#[tokio::test]
async fn an_undisturbed_walk_commits_and_is_then_confirmed() {
    let account = AccountId("acct".into());
    let store = Arc::new(
        FencedStore::claim(
            Arc::new(crate::cursor::InMemoryCheckpointStore::new()),
            &account,
        )
        .await
        .expect("claim"),
    );
    let coverage = PendingCoverage::new();
    let mut ledger = owed_ledger();
    let generation = store
        .read_change_lane(&account, &scope())
        .await
        .expect("read authority")
        .generation;
    let publication = terminal(&coverage, generation);

    let outcome = acknowledge(&store, &coverage, &mut ledger, publication.clone()).await;
    assert_eq!(outcome, AckPersistOutcome::Committed(None));
    coverage.settle_checkpoint(publication.clone(), &done());
    coverage.abandon_checkpoints();
    assert!(!coverage.establishment_void(&publication));
    assert!(!coverage.establishment_disturbed(&scope()));
}

/// Submit `publication` through a coverage-bearing handle and return the
/// request the writer would dispatch, as the handle built it.
async fn submitted(
    coverage: &Arc<PendingCoverage>,
    publication: crate::cursor::AckToken,
) -> AckRequest {
    let (tx, mut rx) = mpsc::channel(1);
    let handle = WriterHandle::new(tx).with_coverage(Arc::clone(coverage));
    // The reply is never sent: only the queued request matters here.
    let pending = tokio::spawn(async move { handle.ack(publication).await });
    let Some(WriterRequest::Ack(request)) = rx.recv().await else {
        panic!("the handle queues an acknowledgement");
    };
    pending.abort();
    request
}

fn departing_receivers() -> Arc<PendingCoverage> {
    let coverage = Arc::new(PendingCoverage::new());
    coverage.receiver_joined(crate::delivery::ReceiverSequence::for_test(0));
    coverage.receiver_joined(crate::delivery::ReceiverSequence::for_test(1));
    coverage
}

async fn dispatch(
    store: &Arc<FencedStore>,
    coverage: &PendingCoverage,
    ledger: &mut DebtLedger,
    request: &AckRequest,
) -> AckPersistOutcome {
    persist_ack_request(
        &AccountId("acct".into()),
        store,
        coverage,
        ledger,
        request,
        &mut HashMap::new(),
        &mut BackfillPermits::default(),
        &mut HashMap::new(),
    )
    .await
    .expect("the acknowledgement is honoured")
}

/// The detach case: the sole consumer persists the walk's `Done`, submits its
/// acknowledgement and drops its receiver before the writer reaches the
/// request. The departure voids the window, but the acknowledgement was
/// submitted whole, so it commits and proves; the next attachment resumes
/// instead of re-walking the folder.
///
/// Ablation: judging only at dispatch (`admitted_whole` ignored in
/// `claim_checkpoint_unless_void`) answers `Withheld(WalkNotWhole)`.
#[tokio::test]
async fn an_acknowledgement_submitted_before_a_departure_commits() {
    let account = AccountId("acct".into());
    let store = Arc::new(
        FencedStore::claim(
            Arc::new(crate::cursor::InMemoryCheckpointStore::new()),
            &account,
        )
        .await
        .expect("claim"),
    );
    let coverage = departing_receivers();
    let mut ledger = owed_ledger();
    let generation = store
        .read_change_lane(&account, &scope())
        .await
        .expect("read authority")
        .generation;
    let publication = terminal(&coverage, generation);

    let request = submitted(&coverage, publication.clone()).await;
    assert!(request.admitted_whole);
    coverage.receiver_departed(crate::delivery::ReceiverSequence::for_test(0));
    assert!(coverage.establishment_void(&publication));

    let outcome = dispatch(&store, &coverage, &mut ledger, &request).await;
    assert_eq!(outcome, AckPersistOutcome::Committed(None));
    assert!(
        store
            .read_change_lane(&account, &scope())
            .await
            .expect("read")
            .checkpoint
            .is_some(),
        "the acknowledged cursor is durable"
    );
    assert!(
        !store
            .get_ledger(&account)
            .await
            .expect("read ledger")
            .entry(&ObligationKey(b"owed".to_vec()))
            .is_some_and(crate::cursor::LedgerEntry::is_open),
        "the whole walk's proof, recovered from the receipt, discharges the debt"
    );
    // A retry submitted after the departure finds the landed write.
    coverage.settle_checkpoint(publication.clone(), &done());
    let retry = submitted(&coverage, publication).await;
    assert!(retry.admitted_whole);
}

/// A successor submitting after the departure may stand past pages only the
/// departed receiver held: still refused.
#[tokio::test]
async fn an_acknowledgement_submitted_after_a_departure_is_still_void() {
    let account = AccountId("acct".into());
    let store = Arc::new(
        FencedStore::claim(
            Arc::new(crate::cursor::InMemoryCheckpointStore::new()),
            &account,
        )
        .await
        .expect("claim"),
    );
    let coverage = departing_receivers();
    let mut ledger = owed_ledger();
    let generation = store
        .read_change_lane(&account, &scope())
        .await
        .expect("read authority")
        .generation;
    let publication = terminal(&coverage, generation);
    coverage.receiver_departed(crate::delivery::ReceiverSequence::for_test(0));

    let request = submitted(&coverage, publication).await;
    assert!(!request.admitted_whole);
    assert_eq!(
        dispatch(&store, &coverage, &mut ledger, &request).await,
        AckPersistOutcome::Withheld(CompletionRefusal::WalkNotWhole)
    );
}

/// `Done` and a successor both submitted before the departure, the successor
/// written first: `Done` is answered `AlreadyPersisted` (durable) with no
/// write of its own, so its number is remembered as landed and an exact retry
/// submitted after the departure gets the same answer, not `WalkNotWhole`.
///
/// The writer records this replay only after validating retirement admission.
#[tokio::test]
async fn an_admitted_replay_answered_durable_stays_durable_on_retry() {
    let account = AccountId("acct".into());
    let store = Arc::new(
        FencedStore::claim(
            Arc::new(crate::cursor::InMemoryCheckpointStore::new()),
            &account,
        )
        .await
        .expect("claim"),
    );
    let coverage = departing_receivers();
    let mut ledger = owed_ledger();
    let generation = store
        .read_change_lane(&account, &scope())
        .await
        .expect("read authority")
        .generation;
    let first = terminal(&coverage, generation);
    let next = Checkpoint::Change(crate::test_common::cursor_for(&scope(), b"next"));
    let successor = coverage.register(
        next.clone(),
        CoverageClaim {
            lane_generation: Some(generation),
            reports: Vec::new(),
            generation: WalkGeneration::for_test(3),
        },
    );

    let successor_request = submitted(&coverage, successor.clone()).await;
    let first_request = submitted(&coverage, first.clone()).await;
    coverage.receiver_departed(crate::delivery::ReceiverSequence::for_test(0));

    assert_eq!(
        dispatch(&store, &coverage, &mut ledger, &successor_request).await,
        AckPersistOutcome::Committed(None)
    );
    coverage.settle_checkpoint(successor, &next);
    assert_eq!(
        dispatch(&store, &coverage, &mut ledger, &first_request).await,
        AckPersistOutcome::AlreadyPersisted
    );
    coverage.settle_checkpoint(first.clone(), &done());
    let retry = submitted(&coverage, first).await;
    assert_eq!(
        dispatch(&store, &coverage, &mut ledger, &retry).await,
        AckPersistOutcome::AlreadyPersisted
    );
}

/// A void acknowledgement whose write landed (the disturbance closed while the
/// store write was pending) is answered durable when retried, as it first was.
#[test]
fn a_void_write_that_landed_is_not_void_on_retry() {
    let coverage = PendingCoverage::new();
    let publication = terminal(&coverage, crate::LaneGeneration::default());
    coverage.abandon_checkpoints();
    assert!(coverage.establishment_void(&publication));
    coverage.settle_checkpoint(publication.clone(), &done());
    assert!(!coverage.establishment_void(&publication));
}

#[tokio::test]
async fn an_unversioned_admitted_replay_cannot_confirm_an_establishment() {
    let account = AccountId("acct".into());
    let store = Arc::new(
        FencedStore::claim(
            Arc::new(crate::cursor::InMemoryCheckpointStore::new()),
            &account,
        )
        .await
        .expect("claim"),
    );
    let coverage = departing_receivers();
    let mut ledger = owed_ledger();
    let generation = store
        .read_change_lane(&account, &scope())
        .await
        .expect("read authority")
        .generation;
    coverage.open_establishment(&scope());
    coverage.arm_establishment_terminal(&scope());
    let first = coverage.register(
        done(),
        CoverageClaim::new(
            InventoryCoverageReport::complete(CoverageDomain::full(scope())),
            WalkGeneration::for_test(2),
        ),
    );
    let next = Checkpoint::Change(crate::test_common::cursor_for(&scope(), b"next"));
    let successor = coverage.register(
        next.clone(),
        CoverageClaim {
            lane_generation: Some(generation),
            reports: Vec::new(),
            generation: WalkGeneration::for_test(3),
        },
    );

    let successor_request = submitted(&coverage, successor.clone()).await;
    let first_request = submitted(&coverage, first.clone()).await;
    coverage.receiver_departed(crate::delivery::ReceiverSequence::for_test(0));
    assert_eq!(
        dispatch(&store, &coverage, &mut ledger, &successor_request).await,
        AckPersistOutcome::Committed(None)
    );
    coverage.settle_checkpoint(successor, &next);
    assert!(
        coverage.establishment_void(&first),
        "only the successor committed"
    );
    assert_eq!(
        dispatch(&store, &coverage, &mut ledger, &first_request).await,
        AckPersistOutcome::Withheld(crate::CompletionRefusal::Unvouchable)
    );
    assert!(
        coverage.establishment_void(&first),
        "an unversioned replay must leave the lost establishment void"
    );
}
