//! A scope established by inventory fusion is not inventoried a second time
//! by the backfill orchestrator on the next attach.
//!
//! Fusion's walk IS the scope's inventory: every id it found reached the
//! consumer as `Created` before the establishing change cursor became durable.
//! The next attach finds that cursor, so the scope is `Ready` rather than
//! deferred, and the backfill orchestrator decides whether to walk it from the
//! backfill lane alone. Without a durable completion record for the fused walk,
//! the scope is walked again in full and every id is announced a second time.

mod common;

use std::sync::Arc;
use std::time::Duration;

use bifrost_sync::{CheckpointStore, InMemoryCheckpointStore, SyncEngine};
use bifrost_types::{
    AccountFactory, AccountId, Checkpoint, CoverageDomain, CursorEstablishment, CursorScope,
    Fingerprint, InventoryBatch, InventoryCompletion, InventoryCoverageReport, InventoryEntry,
    InventoryEvent, ObjectId, PageBoundary, PartitionEnd, ServerVersion, SyncEvent,
};
use common::cursor_for;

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

fn fused_account(scope: &CursorScope, end: PartitionEnd) -> common::StubAccount {
    let mut account = common::StubAccount::new(vec![scope.clone()]);
    account.establishment = |_| CursorEstablishment::EstablishViaInventory;
    account.inventory_hook = Some(Arc::new(move |scope| {
        vec![
            InventoryEvent::Batch(
                InventoryBatch::try_new(
                    vec![entry("m-1"), entry("m-2")],
                    PageBoundary::Final,
                    Duration::ZERO,
                    0,
                    None,
                    InventoryCoverageReport::complete(CoverageDomain::full(scope.clone())),
                )
                .expect("a Final page with no checkpoint is boundary-valid"),
            ),
            InventoryEvent::Done(InventoryCompletion::complete(
                CoverageDomain::full(scope.clone()),
                Some(Checkpoint::Change(cursor_for(scope, b"fused"))),
                end,
            )),
        ]
    }));
    // The backfill walk, if one happens, sees the same two ids.
    account.partition_hook = Some(Arc::new(|scope, _partition| {
        vec![
            InventoryEvent::Batch(
                InventoryBatch::try_new(
                    vec![entry("m-1"), entry("m-2")],
                    PageBoundary::Final,
                    Duration::ZERO,
                    0,
                    None,
                    InventoryCoverageReport::complete(CoverageDomain::full(scope.clone())),
                )
                .expect("a Final page with no checkpoint is boundary-valid"),
            ),
            InventoryEvent::Done(InventoryCompletion::complete(
                CoverageDomain::full(scope.clone()),
                None,
                PartitionEnd::Exhausted,
            )),
        ]
    }));
    account
}

/// Drain the stream until it goes idle, acknowledging every checkpoint, and
/// return the number of item-bearing batches seen.
async fn drain_and_ack(
    engine: &SyncEngine,
    id: &AccountId,
    receiver: &mut bifrost_sync::delivery::ChangesReceiver,
) -> usize {
    let mut item_batches = 0;
    while let Ok(event) = tokio::time::timeout(Duration::from_secs(60), receiver.recv()).await {
        let event = event.expect("stream stays open");
        // The topology marker is engine bookkeeping, not an announced id.
        if let SyncEvent::Batch(batch) = event.event.as_ref()
            && !batch.items.is_empty()
            && !batch
                .items
                .iter()
                .all(|item| matches!(item, bifrost_types::Change::Rebaseline(_)))
        {
            item_batches += 1;
        }
        if event.checkpoint.is_some() {
            assert_eq!(
                engine
                    .ack(id, event.ack_token().cloned().expect("ack token"))
                    .await
                    .expect("ack"),
                bifrost_sync::AckOutcome::Durable,
            );
        }
    }
    item_batches
}

/// Attach once, let fusion establish the scope and acknowledge everything,
/// detach, attach again over the same store; answer the second account and the
/// number of item-bearing batches the second attach announced.
async fn reattach_after_fusion(end: PartitionEnd) -> (Arc<common::StubAccount>, usize) {
    let scope = CursorScope::Type(bifrost_types::ObjectType::Email);
    let id = AccountId("fused-reattach".into());
    let store = Arc::new(InMemoryCheckpointStore::default());
    let engine = SyncEngine::builder(Arc::clone(&store) as Arc<dyn CheckpointStore>)
        .build()
        .expect("engine");
    for (round, account) in [fused_account(&scope, end), fused_account(&scope, end)]
        .into_iter()
        .enumerate()
    {
        let account = Arc::new(account);
        let factory: Arc<dyn AccountFactory> =
            Arc::new(common::StubFactory::queue(vec![Arc::clone(&account)]));
        engine.attach(id.clone(), factory).await.expect("attach");
        let mut receiver = engine.account_changes_stream(&id).expect("subscribe");
        let announced = drain_and_ack(&engine, &id, &mut receiver).await;
        drop(receiver);
        engine.detach(&id).await.expect("detach");
        if round == 1 {
            return (account, announced);
        }
    }
    unreachable!("two rounds")
}

/// A fusion walk that does not declare the scope exhausted proves nothing a
/// backfill walk would, so the next attach still walks it.
#[tokio::test(start_paused = true)]
async fn a_fused_scope_not_proved_exhausted_is_still_walked_on_the_next_attach() {
    let (second, announced) = reattach_after_fusion(PartitionEnd::MoreBeyond).await;
    assert_eq!(second.walked_partitions().len(), 1, "the scope is walked");
    assert_eq!(announced, 1);
}

#[tokio::test(start_paused = true)]
async fn a_fused_scope_is_not_walked_again_on_the_next_attach() {
    let scope = CursorScope::Type(bifrost_types::ObjectType::Email);
    let id = AccountId("fused-reattach".into());
    let store = Arc::new(InMemoryCheckpointStore::default());
    let engine = SyncEngine::builder(Arc::clone(&store) as Arc<dyn CheckpointStore>)
        .build()
        .expect("engine");

    let first = Arc::new(fused_account(&scope, PartitionEnd::Exhausted));
    let factory: Arc<dyn AccountFactory> =
        Arc::new(common::StubFactory::queue(vec![Arc::clone(&first)]));
    engine.attach(id.clone(), factory).await.expect("attach");
    let mut receiver = engine.account_changes_stream(&id).expect("subscribe");
    let announced = drain_and_ack(&engine, &id, &mut receiver).await;
    assert_eq!(announced, 1, "fusion announces the inventory once");
    assert_eq!(
        store.get_change_cursor(&id, &scope).await.expect("read"),
        Some(cursor_for(&scope, b"fused")),
        "fusion established the scope durably"
    );
    assert!(
        first.walked_partitions().is_empty(),
        "the attach whose fusion walked the scope does not backfill it"
    );
    drop(receiver);
    engine.detach(&id).await.expect("detach");

    let second = Arc::new(fused_account(&scope, PartitionEnd::Exhausted));
    let factory: Arc<dyn AccountFactory> =
        Arc::new(common::StubFactory::queue(vec![Arc::clone(&second)]));
    engine.attach(id.clone(), factory).await.expect("reattach");
    let mut receiver = engine.account_changes_stream(&id).expect("resubscribe");
    let announced = drain_and_ack(&engine, &id, &mut receiver).await;
    assert_eq!(
        second.walked_partitions(),
        Vec::new(),
        "the fused scope's inventory is not walked again on the next attach"
    );
    assert_eq!(announced, 0, "no id is announced a second time");
    assert_eq!(
        second
            .inventory_calls
            .load(std::sync::atomic::Ordering::SeqCst),
        0,
        "the scope is not re-established either"
    );
    drop(receiver);
    engine.detach(&id).await.expect("detach");
}
