//! End-to-end pin for A2's final shape: a barrier stops the SCOPE walk
//! through the REAL orchestrator, not just inside `ScopeWalkDriver`.
//!
//! Round 3 unit-tested the driver because no reusable `Account` double
//! existed; this file drives the whole pipeline - attach, cursor
//! establishment, the backfill orchestrator's fixed-plan loop, the partition
//! runner, the broadcast channel - against `common::StubAccount`, and pins
//! the properties that were each separately gotten wrong during the arc:
//!
//! - the partition after a barrier is never even REQUESTED from the account;
//! - the barrier page's items are delivered with its checkpoint STRIPPED;
//! - no completion sentinel is broadcast for the stopped scope;
//! - nothing becomes durable without a consumer ack.

mod common;

use std::sync::Arc;
use std::time::Duration;

use bifrost_sync::{CheckpointStore, InMemoryCheckpointStore, SyncEngine};
use bifrost_types::{
    AccountErrorBuilder, AccountFactory, AccountId, Checkpoint, CoverageDomain, CursorScope,
    DiagnosticText, Fingerprint, InventoryBatch, InventoryCompletion, InventoryCoverageReport,
    InventoryEntry, InventoryEvent, InventoryObligation, InventoryPartition, InventoryPartitioning,
    ObjectId, ObligationKey, PageBoundary, PartitionEnd, PrimaryCause, RegionRecovery,
    RequestCause, ServerVersion, SyncEvent,
};

fn entry(id: &str) -> InventoryEntry {
    InventoryEntry {
        id: ObjectId(id.into()),
        memberships: Vec::new(),
        blob_id: None,
        fingerprint: Fingerprint {
            server_version: ServerVersion::Unavailable,
            size: None,
            flags_hash: bifrost_types::canonical_flags_hash(std::iter::empty::<&str>()),
        },
        thread_id: None,
        message_id: None,
        references: Vec::new(),
        in_reply_to: None,
    }
}

fn entries(prefix: &str, count: usize) -> Vec<InventoryEntry> {
    (0..count)
        .map(|n| entry(&format!("{prefix}-{n}")))
        .collect()
}

fn barrier_report(scope: &CursorScope) -> InventoryCoverageReport {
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

fn batch(items: Vec<InventoryEntry>, coverage: InventoryCoverageReport) -> InventoryEvent {
    InventoryEvent::Batch(
        InventoryBatch::try_new(
            items,
            PageBoundary::Final,
            Duration::ZERO,
            0,
            None,
            coverage,
        )
        .expect("a Final page with no checkpoint is boundary-valid"),
    )
}

// Paused time: the waived retry below waits out the engine's real retry
// backoff, which is otherwise five seconds of wall clock per sweep.
#[tokio::test(start_paused = true)]
async fn a_barrier_stops_the_whole_scope_walk_through_the_real_orchestrator() {
    let account_id = AccountId("barrier-scope".to_owned());
    let scope = CursorScope::Account;

    let mut stub = common::StubAccount::new(vec![scope.clone()]);
    // Three fixed page partitions of ten: 0..10, 10..20, 20..30.
    stub.partitioning = InventoryPartitioning::PageCount {
        total: Some(30),
        page_size: Some(10),
    };
    let hook_scope = scope.clone();
    stub.partition_hook = Some(Arc::new(move |scope, partition| {
        assert_eq!(scope, &hook_scope, "one scope in this plan");
        match partition {
            InventoryPartition::Page(window) if window.from() == 0 => vec![
                batch(
                    entries("clean", 10),
                    InventoryCoverageReport::complete(CoverageDomain::full(scope.clone())),
                ),
                InventoryEvent::Done(InventoryCompletion::complete(
                    CoverageDomain::full(scope.clone()),
                    None,
                    PartitionEnd::MoreBeyond,
                )),
            ],
            // The second partition delivers three real entries and then
            // reports ground it cannot represent and cannot replay. It ends in
            // a `Done` carrying the same coverage, as every walk must: a
            // stream that just stops is now read as incomplete, so the waived
            // retry below would never reach the completion sentinel.
            InventoryPartition::Page(window) if window.from() == 10 => {
                let mut report = barrier_report(scope);
                report.domain = CoverageDomain::for_partition(scope.clone(), partition);
                vec![
                    batch(entries("torn", 3), report.clone()),
                    InventoryEvent::Done(InventoryCompletion::new(
                        None,
                        report,
                        PartitionEnd::MoreBeyond,
                    )),
                ]
            }
            // The third partition must never be requested; answering
            // emptily keeps the failure observable in `walked` below
            // rather than crashing a detached engine task.
            _ => vec![InventoryEvent::Done(InventoryCompletion::complete(
                CoverageDomain::full(scope.clone()),
                None,
                PartitionEnd::Exhausted,
            ))],
        }
    }));
    let stub = Arc::new(stub);

    let store = Arc::new(InMemoryCheckpointStore::default());
    let engine = SyncEngine::builder(Arc::clone(&store) as Arc<dyn CheckpointStore>)
        .build()
        .expect("default engine config is valid");
    let factory: Arc<dyn AccountFactory> =
        Arc::new(common::StubFactory::queue(vec![Arc::clone(&stub)]));

    engine
        .attach(account_id.clone(), factory)
        .await
        .expect("attach succeeds");
    let mut events = engine
        .account_changes_stream(&account_id)
        .expect("attached account has a change stream");

    // Drain the broadcast until the barrier warning lands, recording every
    // checkpoint-bearing batch on the way. The orchestrator parks until this
    // subscriber exists, so nothing was raced away before the subscribe.
    let mut checkpointed_batches = 0_usize;
    let mut stripped_batch_items = None;
    let warning = loop {
        let event = tokio::time::timeout(Duration::from_secs(10), events.recv())
            .await
            .expect("the barrier warning must arrive")
            .expect("the broadcast stays open");
        match event.event.as_ref() {
            SyncEvent::Batch(b) => {
                assert!(
                    !matches!(&event.checkpoint, Some(Checkpoint::Backfill(bf))
                        if bf.progress.items_done > 10),
                    "no checkpoint may certify ground past the barrier page"
                );
                if event.checkpoint.is_some() {
                    checkpointed_batches += 1;
                    assert!(
                        event.ack_token().cloned().is_some(),
                        "every checkpoint-bearing broadcast carries its publication id"
                    );
                } else if !b.items.is_empty() {
                    stripped_batch_items = Some(b.items.len());
                }
            }
            // The stub cannot rebaseline the scope demand a fresh attach owes.
            SyncEvent::Warning(warning)
                if warning.kind
                    == bifrost_types::WarningKind::Engine(
                        bifrost_types::EngineNotice::RebaselineUnsupported,
                    ) => {}
            SyncEvent::Warning(warning) => break warning.clone(),
            other => panic!("unexpected event on the cold-start stream: {other:?}"),
        }
    };
    assert!(
        warning.message.value.contains("cannot represent"),
        "the barrier warning names the blocked region count: {}",
        warning.message.value
    );

    // The barrier page's items were genuinely observed and must be delivered,
    // but its checkpoint is stripped.
    assert_eq!(
        stripped_batch_items,
        Some(3),
        "the refused page's items are delivered without a checkpoint"
    );
    assert_eq!(
        checkpointed_batches, 1,
        "only the clean page before the barrier carries a checkpoint"
    );

    // The load-bearing assertion, one layer above the driver unit tests: the
    // partition PAST the barrier was never requested from the account.
    let walked: Vec<InventoryPartition> = stub
        .walked_partitions()
        .into_iter()
        .map(|(_, partition)| partition)
        .collect();
    assert_eq!(
        walked,
        vec![
            InventoryPartition::Page(
                bifrost_types::PageWindow::new(0, 10).expect("ordered window")
            ),
            InventoryPartition::Page(
                bifrost_types::PageWindow::new(10, 20).expect("ordered window")
            ),
        ],
        "a stopped scope walk hands out no further partition"
    );

    let registry = engine.backfill_registry();
    for _ in 0..100 {
        if registry.snapshot(&account_id, &scope)
            != Some(bifrost_sync::backfill::BackfillState::Running)
        {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(
        registry.snapshot(&account_id, &scope),
        Some(bifrost_sync::backfill::BackfillState::Retrying)
    );

    // Nothing was acknowledged, so nothing is durable - and in particular no
    // completion sentinel exists for the next attach to skip the re-walk on.
    assert!(
        store
            .get_backfill(&account_id, &scope)
            .await
            .expect("store read succeeds")
            .is_none(),
        "no backfill checkpoint may become durable without a consumer ack"
    );

    assert!(
        engine
            .waive_obligation(
                &account_id,
                ObligationKey(b"blocked-page".to_vec()),
                "test operator".to_owned(),
            )
            .await
            .expect("waiver persists"),
        "the recorded barrier is addressable by its obligation key"
    );

    // The next retry re-checks the waiver at the barrier hit, converts it to
    // unresolved waived debt, crosses it, requests the later partition, and
    // emits the completion sentinel. This is the end-to-end escape hatch A8
    // was missing.
    let released = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let event = events.recv().await.expect("broadcast stays open");
            if matches!(
                &event.checkpoint,
                Some(Checkpoint::Backfill(checkpoint)) if checkpoint.partition.0 == b"complete:v2"
            ) {
                break;
            }
        }
    })
    .await;
    assert!(
        released.is_ok(),
        "a waived barrier must release the scope on its next retry; walked: {:?}",
        stub.walked_partitions()
    );

    assert!(
        stub.walked_partitions().iter().any(|(_, partition)| {
            *partition
                == InventoryPartition::Page(
                    bifrost_types::PageWindow::new(20, 30).expect("ordered window"),
                )
        }),
        "crossing a waived barrier reaches the partition beyond it"
    );

    engine.detach(&account_id).await.expect("detach succeeds");
}

#[tokio::test(start_paused = true)]
async fn releasing_a_barrier_retries_deferred_fusion() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let id = AccountId("fusion-barrier".into());
    let scope = CursorScope::Type(bifrost_types::ObjectType::Email);
    let key = ObligationKey(b"blocked-page".to_vec());
    let healed = Arc::new(AtomicBool::new(false));
    let mut account = common::StubAccount::new(vec![scope.clone()]);
    account.establishment = |_| bifrost_types::CursorEstablishment::EstablishViaInventory;
    account.inventory_hook = Some(Arc::new({
        let healed = Arc::clone(&healed);
        move |scope| {
            let completion = if healed.load(Ordering::SeqCst) {
                InventoryCompletion::complete(
                    CoverageDomain::full(scope.clone()),
                    Some(Checkpoint::Change(common::cursor_for(
                        scope,
                        b"after-barrier",
                    ))),
                    PartitionEnd::Exhausted,
                )
            } else {
                InventoryCompletion::new(None, barrier_report(scope), PartitionEnd::Exhausted)
            };
            vec![InventoryEvent::Done(completion)]
        }
    }));
    let calls = Arc::clone(&account.inventory_calls);
    let store = Arc::new(InMemoryCheckpointStore::default());
    let engine = SyncEngine::builder(Arc::clone(&store) as Arc<dyn CheckpointStore>)
        .build()
        .expect("engine");
    engine
        .attach(
            id.clone(),
            Arc::new(common::StubFactory::queue(vec![Arc::new(account)])),
        )
        .await
        .expect("attach");
    let mut events = engine.account_changes_stream(&id).expect("subscribe");
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let event = events.recv().await.expect("publication");
            if matches!(event.event.as_ref(), SyncEvent::Warning(warning)
                if warning.message.value.contains("cannot represent"))
            {
                break;
            }
        }
    })
    .await
    .expect("fusion reports the barrier");
    assert!(
        engine
            .block_obligation(&id, key.clone())
            .await
            .expect("block")
    );
    healed.store(true, Ordering::SeqCst);
    for _ in 0..2 {
        tokio::time::advance(Duration::from_secs(10)).await;
        tokio::task::yield_now().await;
    }
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "a block parks provider work"
    );

    assert!(engine.release_barrier(&id, key).await.expect("release"));
    let token = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let event = events.recv().await.expect("publication");
            if matches!(event.checkpoint, Some(Checkpoint::Change(_))) {
                break event.ack_token().cloned().expect("ack token");
            }
        }
    })
    .await
    .expect("release lets fusion establish the cursor");
    assert_eq!(
        engine.ack(&id, token).await.expect("ack"),
        bifrost_sync::AckOutcome::Durable
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        store
            .get_ledger(&id)
            .await
            .expect("ledger")
            .barriers()
            .count(),
        0
    );
    engine.detach(&id).await.expect("detach");
}

#[tokio::test(start_paused = true)]
async fn sync_policy_an_empty_partition_proves_its_barrier_extent() {
    retry_barrier_with_clean_inventory(false).await;
}

#[tokio::test(start_paused = true)]
async fn sync_policy_a_fresh_complete_walk_supersedes_a_reminted_barrier_region() {
    retry_barrier_with_clean_inventory(true).await;
}

async fn retry_barrier_with_clean_inventory(reminted: bool) {
    use std::sync::atomic::{AtomicBool, Ordering};

    let id = AccountId("retry-region".into());
    let scope = CursorScope::Account;
    let key = ObligationKey(b"blocked-page".to_vec());
    let clean = Arc::new(AtomicBool::new(false));
    let mut stub = common::StubAccount::new(vec![scope.clone()]);
    stub.partitioning = if reminted {
        InventoryPartitioning::PageCount {
            total: Some(1),
            page_size: Some(1),
        }
    } else {
        InventoryPartitioning::UidRange {
            view: bifrost_types::ImapMessageView::Accept,
            uid_validity: 7,
            max_uid: Some(1),
        }
    };
    let replay_clean = Arc::clone(&clean);
    stub.partition_hook = Some(Arc::new(move |scope, partition| {
        let domain = CoverageDomain::for_partition(scope.clone(), partition);
        if replay_clean.load(Ordering::SeqCst) {
            let mut events = Vec::new();
            if reminted {
                events.push(batch(
                    vec![entry("survivor")],
                    InventoryCoverageReport::complete(domain.clone()),
                ));
            }
            events.push(InventoryEvent::Done(InventoryCompletion::complete(
                domain,
                None,
                PartitionEnd::Exhausted,
            )));
            return events;
        }
        let mut report = barrier_report(scope);
        report.domain = if reminted {
            domain.with_snapshot(bifrost_types::SnapshotIdentity(Some(b"retired".to_vec())))
        } else {
            domain
        };
        vec![InventoryEvent::Done(InventoryCompletion::new(
            None,
            report,
            PartitionEnd::Exhausted,
        ))]
    }));
    let stub = Arc::new(stub);
    let store = Arc::new(InMemoryCheckpointStore::new());
    let engine = SyncEngine::builder(Arc::clone(&store) as Arc<dyn CheckpointStore>)
        .build()
        .expect("engine");
    engine
        .attach(
            id.clone(),
            Arc::new(common::StubFactory::queue(vec![Arc::clone(&stub)])),
        )
        .await
        .expect("attach");
    let mut events = engine.account_changes_stream(&id).expect("stream");

    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let event = events.recv().await.expect("stream open");
            if matches!(event.event.as_ref(), SyncEvent::Warning(warning)
                if warning.message.value.contains("cannot represent"))
            {
                break;
            }
        }
    })
    .await
    .expect("recorded barrier warning");
    assert_eq!(
        store
            .get_ledger(&id)
            .await
            .expect("ledger")
            .barriers()
            .count(),
        1
    );

    assert!(
        engine
            .block_obligation(&id, key.clone())
            .await
            .expect("block")
    );
    clean.store(true, Ordering::SeqCst);
    assert!(engine.release_barrier(&id, key).await.expect("release"));
    let token = tokio::time::timeout(Duration::from_secs(120), async {
        loop {
            let event = events.recv().await.expect("stream open");
            if let Some(Checkpoint::Backfill(checkpoint)) = &event.checkpoint {
                let partition = if reminted {
                    InventoryPartition::Full
                } else {
                    InventoryPartition::Uid(
                        bifrost_types::UidWindow::new(
                            bifrost_types::ImapMessageView::Accept,
                            7,
                            1,
                            2,
                        )
                        .expect("UID window"),
                    )
                };
                assert_eq!(checkpoint.partition, partition.durable_key());
                break event.ack_token().cloned().expect("proof token");
            }
        }
    })
    .await
    .expect("clean retry publishes proof");
    assert_eq!(
        store
            .get_ledger(&id)
            .await
            .expect("ledger")
            .barriers()
            .count(),
        1,
        "an unacknowledged observation does not clear a barrier"
    );
    assert_eq!(
        engine.ack(&id, token).await.expect("ack"),
        bifrost_sync::AckOutcome::Durable
    );
    assert_eq!(
        store
            .get_ledger(&id)
            .await
            .expect("ledger")
            .barriers()
            .count(),
        0
    );
    let sentinel = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let event = events.recv().await.expect("stream open");
            if matches!(&event.checkpoint, Some(Checkpoint::Backfill(checkpoint))
                if checkpoint.partition.0 == b"complete:v2")
            {
                break event.ack_token().cloned().expect("sentinel token");
            }
        }
    })
    .await
    .expect("completion sentinel");
    assert_eq!(
        engine.ack(&id, sentinel).await.expect("ack"),
        bifrost_sync::AckOutcome::Durable
    );
    engine.detach(&id).await.expect("detach");
}
