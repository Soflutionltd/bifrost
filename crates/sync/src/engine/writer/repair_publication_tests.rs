//! A repair pass that recovers ids in more than one scope must attribute each
//! id to the scope it came from.
//!
//! `MultiplexerEvent::scope` is the routing key of the broadcast: a consumer
//! that files events by it, or filters on it, is doing exactly what the type is
//! for. A single batch stamped with whichever scope happened to be recovered
//! first therefore delivers one scope's ids as another's, or drops them.

use crate::test_common as common;

use std::sync::Arc;

use super::{WriterHandle, WriterRequest};
use crate::MultiplexerEvent;
use crate::cursor::{DebtLedger, PendingCoverage};
use crate::repair::run_repair_pass_observed;
use bifrost_types::{
    AccountErrorBuilder, CoverageDomain, CursorScope, DiagnosticText, FolderId,
    InventoryCoverageReport, InventoryEntry, InventoryObligation, InventoryRepairEvent,
    InventoryRepairOutcome, ObjectId, ObligationKey, PrimaryCause, RequestCause, SyncEvent,
};
use tokio::sync::{broadcast, mpsc};

use common::StubAccount;

fn scope(name: &str) -> CursorScope {
    CursorScope::Folder(FolderId(name.into()))
}

fn obligation(key: &str) -> InventoryObligation {
    let error = AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::Malformed {
        detail: DiagnosticText::support_only("unrepresentable"),
    }))
    .try_build()
    .expect("valid account error classification");
    InventoryObligation::Object {
        key: ObligationKey(key.as_bytes().to_vec()),
        id: ObjectId(key.into()),
        error,
        repair: Vec::new(),
    }
}

/// One degraded object obligation per scope, both repairable.
fn two_scope_ledger() -> DebtLedger {
    let mut ledger = DebtLedger::default();
    for name in ["scope-a", "scope-b"] {
        let report = InventoryCoverageReport::degraded(
            CoverageDomain::full(scope(name)),
            vec![obligation(name)],
        );
        ledger.ingest(&report, walk_generation(1), 1_700_000_000);
    }
    ledger
}

fn entry(id: ObjectId) -> InventoryEntry {
    InventoryEntry {
        id,
        memberships: Vec::new(),
        blob_id: None,
        fingerprint: bifrost_types::Fingerprint {
            server_version: bifrost_types::ServerVersion::Unavailable,
            size: None,
            flags_hash: bifrost_types::canonical_flags_hash(std::iter::empty::<&str>()),
        },
        thread_id: None,
        message_id: None,
        references: Vec::new(),
        in_reply_to: None,
    }
}

#[tokio::test]
async fn recovered_ids_are_published_under_their_own_scope() {
    let account = StubAccount {
        repair_hook: Some(Arc::new(|request| {
            let ObligationKey(key) = &request.key;
            let id = ObjectId(String::from_utf8(key.clone()).expect("ascii key"));
            InventoryRepairEvent::Outcome(InventoryRepairOutcome::ObjectRecovered {
                attempt: request.attempt,
                entry: Box::new(entry(id)),
            })
        })),
        ..StubAccount::new(vec![scope("scope-a"), scope("scope-b")])
    };

    let coverage = Arc::new(PendingCoverage::new());
    let (changes_tx, mut sentinel) = broadcast::channel::<MultiplexerEvent>(16);
    let delivery = Arc::new(crate::delivery::ChangeDelivery::new(changes_tx));
    // A publication only counts as delivered once a NUMBERED receiver - one
    // handed out by the delivery gate, as `account_changes_stream` does - has
    // taken it; the slot's sentinel and any observer do not count.
    let mut consumer = delivery.subscribe(None, Arc::clone(&coverage));

    let (writer_tx, mut writer_rx) = mpsc::channel::<WriterRequest>(16);
    let writer_coverage = Arc::clone(&coverage);
    let writer = tokio::spawn(async move {
        let mut applied = Vec::new();
        while let Some(request) = writer_rx.recv().await {
            if let WriterRequest::ApplyRepair {
                resolutions,
                publication,
                done,
            } = request
            {
                // Publish exactly as the real writer's turn does.
                let published = publication.is_some_and(|publication| {
                    publication
                        .reservation
                        .admit(|admission| {
                            crate::repair::publish_recovered(
                                admission,
                                &writer_coverage,
                                &publication.scope,
                                &publication.ids,
                                publication.fence,
                            )
                        })
                        .expect("open delivery")
                        .expect("one ledger")
                        .is_some()
                });
                let count = resolutions.len();
                applied.push((count, published));
                // A published turn parks and closes nothing yet, as the
                // real writer answers.
                let _ = done.send(Ok(if published { 0 } else { count }));
            }
        }
        applied
    });

    // Planned from a ledger this stub writer never answers for, which the
    // public door no longer accepts (it reads the writer's own); the stub
    // records requests rather than applying them, so no binding is checked.
    let resolved = run_repair_pass_observed(
        &account,
        &bifrost_types::AccountId("acct".into()),
        &two_scope_ledger(),
        Some(&delivery),
        &WriterHandle::new(writer_tx.clone()),
        8,
        None,
        None,
    )
    .await
    .expect("repair pass runs");
    assert_eq!(
        resolved, 0,
        "both scopes parked for acknowledgement, so nothing closed during the pass"
    );

    drop(writer_tx);
    let applied = writer.await.expect("writer task");
    assert_eq!(
        applied.len(),
        2,
        "one writer request per scope, each carrying its own publication"
    );
    assert!(
        applied
            .iter()
            .all(|(count, published)| *count == 1 && *published),
        "each scope's resolutions ride the publication that carried its own ids"
    );

    let mut seen: Vec<(CursorScope, Vec<ObjectId>)> = Vec::new();
    while let Ok(event) = consumer.try_recv() {
        let SyncEvent::Batch(batch) = event.event.as_ref() else {
            panic!("repair publishes batches");
        };
        let ids = batch
            .items
            .iter()
            .map(|change| match change {
                bifrost_types::Change::ObjectChange(object) => object.id.clone(),
                other => panic!("repair publishes object changes, got {other:?}"),
            })
            .collect();
        seen.push((event.scope.cursor().expect("cursor event").clone(), ids));
    }
    let _ = sentinel.try_recv();

    seen.sort_by_key(|(scope, _)| format!("{scope:?}"));
    assert_eq!(
        seen,
        vec![
            (scope("scope-a"), vec![ObjectId("scope-a".into())]),
            (scope("scope-b"), vec![ObjectId("scope-b".into())]),
        ],
        "every recovered id must be announced under the scope it was recovered from"
    );
}

/// An answer whose shape the pass can refuse before publishing - here a
/// non-empty region recovery for an object request, carrying real ids - reaches
/// no consumer and hands the writer exactly one `Refused` for the planned
/// sighting. Publishing first and refusing at apply time would announce ids
/// no obligation accounts for.
#[tokio::test]
async fn an_outcome_refused_before_publication_publishes_nothing() {
    let account = StubAccount {
        repair_hook: Some(Arc::new(|request| {
            InventoryRepairEvent::Outcome(InventoryRepairOutcome::RegionRecovered {
                attempt: request.attempt,
                entries: vec![entry(ObjectId("smuggled".into()))],
                proof: bifrost_types::RegionRepairProof::ExactReplay,
            })
        })),
        ..StubAccount::new(vec![scope("scope-a")])
    };
    let mut ledger = DebtLedger::default();
    ledger.ingest(
        &InventoryCoverageReport::degraded(
            CoverageDomain::full(scope("scope-a")),
            vec![obligation("scope-a")],
        ),
        walk_generation(1),
        1_700_000_000,
    );
    let key = ObligationKey(b"scope-a".to_vec());
    let planned = ledger.entry(&key).expect("owed").observations()[0].repair_binding();

    let coverage = Arc::new(PendingCoverage::new());
    let (changes_tx, _sentinel) = broadcast::channel::<MultiplexerEvent>(16);
    let delivery = Arc::new(crate::delivery::ChangeDelivery::new(changes_tx));
    let mut consumer = delivery.subscribe(None, Arc::clone(&coverage));

    let (writer_tx, mut writer_rx) = mpsc::channel::<WriterRequest>(16);
    let writer = tokio::spawn(async move {
        let mut applied = Vec::new();
        while let Some(request) = writer_rx.recv().await {
            if let WriterRequest::ApplyRepair {
                resolutions,
                publication,
                done,
            } = request
            {
                let offered = publication.map_or(0, |publication| publication.ids.len());
                applied.push((resolutions, offered));
                let _ = done.send(Ok(0));
            }
        }
        applied
    });

    run_repair_pass_observed(
        &account,
        &bifrost_types::AccountId("acct".into()),
        &ledger,
        Some(&delivery),
        &WriterHandle::new(writer_tx.clone()),
        8,
        None,
        None,
    )
    .await
    .expect("repair pass runs");
    drop(writer_tx);
    let applied = writer.await.expect("writer task");

    assert_eq!(applied.len(), 1, "one writer request for the one scope");
    let (resolutions, offered) = &applied[0];
    assert_eq!(*offered, 0, "no id is offered for publication");
    assert_eq!(resolutions.len(), 1);
    assert!(
        matches!(
            &resolutions[0],
            crate::repair::RepairResolution::Refused { key: refused, binding }
                if *refused == key && *binding == planned
        ),
        "the planned sighting is refused, not deferred or recovered"
    );
    assert!(
        consumer.try_recv().is_err(),
        "the refused answer's ids reach no consumer"
    );
}

/// A repair token minted on one ledger must not be counted as delivered by a
/// gate that numbers its receivers against another: lag and departure would
/// act on the gate's ledger while the claim lived on the writer's.
#[tokio::test]
async fn a_repair_publication_is_refused_by_a_gate_bound_to_another_ledger() {
    let gate_ledger = Arc::new(PendingCoverage::new());
    let writer_ledger = PendingCoverage::new();
    let (changes_tx, _sentinel) = broadcast::channel::<MultiplexerEvent>(16);
    let delivery = Arc::new(crate::delivery::ChangeDelivery::new(changes_tx));
    let mut consumer = delivery.subscribe(None, Arc::clone(&gate_ledger));

    let refused = delivery
        .try_reserve()
        .unwrap()
        .admit(|admission| {
            crate::repair::publish_recovered(
                admission,
                &writer_ledger,
                &scope("scope-a"),
                &[ObjectId("scope-a".into())],
                None,
            )
        })
        .unwrap();
    assert!(matches!(refused, Err(crate::Error::DeliveryLedgerMismatch)));
    assert!(
        consumer.try_recv().is_err(),
        "nothing is sent through the mismatched gate"
    );

    // The gate's own ledger still publishes through it.
    let delivered = delivery
        .try_reserve()
        .unwrap()
        .admit(|admission| {
            crate::repair::publish_recovered(
                admission,
                &gate_ledger,
                &scope("scope-a"),
                &[ObjectId("scope-a".into())],
                None,
            )
        })
        .unwrap()
        .expect("same ledger");
    assert!(delivered.is_some());
}

// Mint test proof orders through the same owner as production walks.
fn walk_generation(value: u64) -> crate::cursor::WalkGeneration {
    let coverage = crate::cursor::PendingCoverage::new();
    for _ in 0..value {
        let _ = coverage.next_generation();
    }
    coverage.next_generation()
}

#[tokio::test]
async fn a_repair_waiting_for_delivery_does_not_hold_the_writer() {
    let account_id = bifrost_types::AccountId("acct".into());
    let account = StubAccount {
        repair_hook: Some(Arc::new(|request| {
            InventoryRepairEvent::Outcome(InventoryRepairOutcome::ObjectRecovered {
                attempt: request.attempt,
                entry: Box::new(entry(ObjectId(
                    String::from_utf8(request.key.0.clone()).unwrap(),
                ))),
            })
        })),
        ..StubAccount::new(vec![scope("scope-a")])
    };
    let coverage = Arc::new(PendingCoverage::new());
    let (boundary, _) = crate::cancel::Boundary::new();
    let (priority, _) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, _) = tokio::sync::watch::channel(None);
    let control = crate::SyncControl::new_with_publications(
        account_id.clone(),
        boundary,
        priority,
        bandwidth,
        Arc::clone(&coverage),
    );
    let (writer, writer_task) = WriterHandle::spawn(
        account_id.clone(),
        Arc::new(crate::InMemoryCheckpointStore::default()),
        control,
        1,
    );
    let (changes_tx, _) = broadcast::channel(1);
    let delivery = Arc::new(crate::delivery::ChangeDelivery::with_numbered_capacity(
        changes_tx, 1,
    ));
    let mut consumer = delivery.subscribe(None, Arc::clone(&coverage));
    assert!(delivery.publish_acknowledgeable(MultiplexerEvent {
        scope: crate::EventScope::Cursor(scope("scope-a")),
        event: Arc::new(SyncEvent::Done(None)),
        checkpoint: None,
        publication: None,
    }));

    let ledger = two_scope_ledger();
    {
        let repair = run_repair_pass_observed(
            &account,
            &account_id,
            &ledger,
            Some(&delivery),
            &writer,
            1,
            None,
            None,
        );
        tokio::pin!(repair);
        assert!(futures::poll!(&mut repair).is_pending());
        assert_eq!(
            coverage.outstanding(),
            0,
            "waiting repair has issued no token"
        );
        writer
            .get_ledger()
            .await
            .expect("writer serves requests while repair is parked");
        assert!(consumer.try_recv().unwrap().ack_token().is_none());
        assert_eq!(repair.await.expect("repair publishes"), 0);
        assert!(consumer.try_recv().unwrap().ack_token().is_some());
    }
    drop(writer);
    writer_task.await.expect("writer exits");
}
