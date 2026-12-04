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
fn terminal(coverage: &PendingCoverage) -> crate::cursor::AckToken {
    coverage.open_establishment(&scope());
    coverage.arm_establishment_terminal(&scope());
    coverage.register(
        done(),
        CoverageClaim::new(
            InventoryCoverageReport::complete(CoverageDomain::full(scope())),
            WalkGeneration::for_test(2),
        ),
    )
}

async fn acknowledge(
    store: &Arc<DynCheckpointStore>,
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
            complete: None,
        },
        &mut HashSet::new(),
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
    let store: Arc<DynCheckpointStore> = Arc::new(crate::cursor::InMemoryCheckpointStore::new());
    let coverage = PendingCoverage::new();
    let mut ledger = owed_ledger();
    let publication = terminal(&coverage);
    coverage.abandon_checkpoints();

    let outcome = acknowledge(&store, &coverage, &mut ledger, publication).await;
    assert_eq!(
        outcome,
        AckPersistOutcome::Withheld(CompletionRefusal::WalkNotWhole)
    );
    let account = AccountId("acct".into());
    assert_eq!(
        store
            .get_change_cursor(&account, &scope())
            .await
            .expect("read"),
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
    let store: Arc<DynCheckpointStore> = Arc::new(crate::cursor::InMemoryCheckpointStore::new());
    let coverage = PendingCoverage::new();
    coverage.receiver_joined(crate::delivery::ReceiverSequence::for_test(0));
    coverage.receiver_joined(crate::delivery::ReceiverSequence::for_test(1));
    let mut ledger = owed_ledger();
    let publication = terminal(&coverage);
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
    let store: Arc<DynCheckpointStore> = Arc::new(crate::cursor::InMemoryCheckpointStore::new());
    let coverage = PendingCoverage::new();
    let mut ledger = owed_ledger();
    let publication = terminal(&coverage);

    let outcome = acknowledge(&store, &coverage, &mut ledger, publication.clone()).await;
    assert_eq!(outcome, AckPersistOutcome::Committed);
    coverage.settle_checkpoint(publication.clone(), &done());
    coverage.abandon_checkpoints();
    assert!(!coverage.establishment_void(&publication));
    assert!(!coverage.establishment_disturbed(&scope()));
}

/// A void acknowledgement whose write landed (the disturbance closed while the
/// store write was pending) is answered durable when retried, as it first was.
#[test]
fn a_void_write_that_landed_is_not_void_on_retry() {
    let coverage = PendingCoverage::new();
    let publication = terminal(&coverage);
    coverage.abandon_checkpoints();
    assert!(coverage.establishment_void(&publication));
    coverage.settle_checkpoint(publication.clone(), &done());
    assert!(!coverage.establishment_void(&publication));
}
