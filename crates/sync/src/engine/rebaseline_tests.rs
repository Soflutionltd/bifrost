//! The rebaseline repair drive end to end: Begin, tagged enumeration, the
//! live certificate, the cohort End, and its settlement through `ack`.

use std::sync::Arc;
use std::time::Duration;

use bifrost_types::{
    AccountId, Change, Checkpoint, CursorScope, FolderId, InventoryEvent, LiveFrontier,
    NamespaceDisposition, NamespaceFamily, NamespaceId, Rebaseline, RebaselineNamespace, SyncEvent,
    TopologyDiscovery, TopologyVerdict,
};

use crate::cursor::CheckpointStore;
use crate::delivery::{ChangesReceiver, MultiplexerEvent};
use crate::test_common as common;
use crate::{
    AckOutcome, DebtLedger, InMemoryCheckpointStore, RebaselineReason, RebaselineTarget,
    SyncEngine, TopologyAckOutcome,
};

fn inbox() -> CursorScope {
    CursorScope::Folder(FolderId("inbox".into()))
}

fn ns(family: &str, key: &str) -> NamespaceId {
    NamespaceId {
        family: NamespaceFamily(family.into()),
        key: key.into(),
    }
}

/// A primary namespace listing only the inbox; with `shared_fails`, a shared
/// namespace whose enumeration failed.
fn discovery(shared_fails: bool) -> Vec<TopologyDiscovery> {
    let mut parts = vec![TopologyDiscovery::Namespace(RebaselineNamespace {
        namespace: ns("primary", "me"),
        discovered: vec![inbox()],
        disposition: NamespaceDisposition::Complete,
    })];
    let mut families = vec![NamespaceFamily("primary".into())];
    if shared_fails {
        parts.push(TopologyDiscovery::Namespace(RebaselineNamespace {
            namespace: ns("shared", "team"),
            discovered: Vec::new(),
            disposition: NamespaceDisposition::Incomplete(Vec::new()),
        }));
        families.push(NamespaceFamily("shared".into()));
    }
    parts.push(TopologyDiscovery::Families {
        authoritative: families,
        complete: true,
    });
    parts
}

const REBASED: &[u8] = b"rebased";

/// An account that rebaselines the inbox with an empty, complete enumeration
/// rebased at `REBASED` (with `rebases` false, a complete enumeration that
/// names no rebased cursor), and certifies every live poll with a
/// checkpoint-bearing frontier.
fn account_with(shared_fails: bool, rebases: bool) -> common::StubAccount {
    let mut account = common::StubAccount::new(vec![inbox()]);
    account.topology = Some(discovery(shared_fails));
    account.rebaseline_hook = Some(Arc::new(move |cursor| {
        vec![InventoryEvent::Done(
            bifrost_types::InventoryCompletion::complete(
                bifrost_types::CoverageDomain::full(cursor.scope.clone()),
                rebases.then(|| Checkpoint::Change(common::cursor_for(&cursor.scope, REBASED))),
                bifrost_types::PartitionEnd::Exhausted,
            ),
        )]
    }));
    account.changes_hook = Some(Arc::new(|cursor| {
        vec![SyncEvent::CaughtUp {
            checkpoint: Some(Checkpoint::Change(common::cursor_for(
                &cursor.scope,
                b"live",
            ))),
            frontier: LiveFrontier::new(tokio::time::Instant::now()),
        }]
    }));
    account
}

fn account(shared_fails: bool) -> common::StubAccount {
    account_with(shared_fails, true)
}

/// A store holding the account demand an account clear leaves.
async fn seeded(id: &AccountId) -> Arc<InMemoryCheckpointStore> {
    let store = Arc::new(InMemoryCheckpointStore::new());
    let mut ledger = DebtLedger::new();
    ledger.rebaseline_after_account_clear(RebaselineReason::SchemaReset);
    let fence = store.claim_attachment(id).await.expect("claim");
    store.put_ledger(id, fence, ledger).await.expect("seed");
    store
}

async fn attach(
    id: &AccountId,
    store: &Arc<InMemoryCheckpointStore>,
    account: common::StubAccount,
) -> SyncEngine {
    let engine = SyncEngine::builder(Arc::clone(store) as Arc<crate::DynCheckpointStore>)
        .build()
        .expect("engine");
    engine
        .attach(
            id.clone(),
            Arc::new(common::StubFactory::queue(vec![Arc::new(account)])),
        )
        .await
        .expect("attach");
    engine
}

fn end_of(event: &MultiplexerEvent) -> Option<bool> {
    let SyncEvent::Batch(batch) = event.event.as_ref() else {
        return None;
    };
    batch.items.iter().find_map(|item| match item {
        Change::Rebaseline(Rebaseline::End { complete, .. }) => Some(*complete),
        _ => None,
    })
}

fn begins(event: &MultiplexerEvent) -> bool {
    let SyncEvent::Batch(batch) = event.event.as_ref() else {
        return false;
    };
    batch
        .items
        .iter()
        .any(|item| matches!(item, Change::Rebaseline(Rebaseline::Begin { .. })))
}

/// Read the stream as a FIFO consumer would, acknowledging every checkpoint
/// as it commits it, until a complete End arrives. Answers the End event
/// and whether a Begin preceded it.
async fn until_complete_end(
    engine: &SyncEngine,
    id: &AccountId,
    receiver: &mut ChangesReceiver,
    ack_checkpoints: bool,
) -> (MultiplexerEvent, bool) {
    let mut began = false;
    loop {
        let event = tokio::time::timeout(Duration::from_secs(600), receiver.recv())
            .await
            .expect("a complete End within the catch-up window")
            .expect("stream open");
        began |= begins(&event);
        if end_of(&event) == Some(true) {
            return (event, began);
        }
        if ack_checkpoints
            && event.checkpoint.is_some()
            && let Some(token) = event.ack_token().cloned()
        {
            let _ = engine.ack(id, token).await;
        }
    }
}

async fn demands(store: &InMemoryCheckpointStore, id: &AccountId) -> Vec<RebaselineTarget> {
    store
        .get_ledger(id)
        .await
        .expect("ledger")
        .rebaseline_demands()
        .iter()
        .map(|demand| demand.target.clone())
        .collect()
}

/// A `Reconciled` verdict that lands before the last child's End is
/// remembered; the End settles the child, and the account demand clears once
/// a live drive of the spliced (rebased) chain certifies its continuation -
/// never on a certificate from before the splice.
#[tokio::test(start_paused = true)]
async fn reconciled_before_the_last_end_clears_the_parent_after_the_rebased_chain_certifies() {
    let id = AccountId("rebaseline-reconciled-first".into());
    let store = seeded(&id).await;
    let engine = attach(&id, &store, account(false)).await;
    let mut receiver = engine.account_changes_stream(&id).expect("subscribe");
    let marker = receiver.try_recv().expect("topology marker");
    let topology = marker.topology_token().expect("destructive marker");
    assert_eq!(
        engine
            .ack_topology(&id, topology, TopologyVerdict::Reconciled)
            .await
            .expect("ack"),
        TopologyAckOutcome::Recorded {
            account_settled: false
        },
        "the inbox child has no settled sweep yet"
    );
    let (end, began) = until_complete_end(&engine, &id, &mut receiver, true).await;
    assert!(began, "the End's receiver took its Begin");
    let token = end
        .ack_token()
        .cloned()
        .expect("a complete End carries a token");
    assert!(matches!(
        engine.ack(&id, token).await.expect("ack"),
        AckOutcome::RebaselineSettled { .. }
    ));
    // Keep consuming: the next live poll runs from R and certifies it; the
    // worker's level-triggered re-evaluation then clears the parent.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(600);
    while !demands(&store, &id).await.is_empty() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the parent clears once the rebased chain is certified"
        );
        if let Ok(Ok(event)) = tokio::time::timeout(Duration::from_secs(5), receiver.recv()).await
            && event.checkpoint.is_some()
            && let Some(token) = event.ack_token().cloned()
        {
            let _ = engine.ack(&id, token).await;
        }
    }
    drop(receiver);
    engine.detach(&id).await.expect("detach");
}

/// The acceptance case through the drive: the inbox's sweep settles its
/// child while the failed shared namespace keeps the account demand.
#[tokio::test(start_paused = true)]
async fn a_failed_namespace_keeps_the_parent_after_its_sibling_settles() {
    let id = AccountId("rebaseline-failed-namespace".into());
    let store = seeded(&id).await;
    let engine = attach(&id, &store, account(true)).await;
    let mut receiver = engine.account_changes_stream(&id).expect("subscribe");
    let topology = receiver
        .try_recv()
        .expect("marker")
        .topology_token()
        .expect("destructive");
    let _ = engine
        .ack_topology(&id, topology, TopologyVerdict::Reconciled)
        .await
        .expect("ack");
    let (end, _) = until_complete_end(&engine, &id, &mut receiver, true).await;
    let token = end.ack_token().cloned().expect("token");
    assert_eq!(
        engine.ack(&id, token).await.expect("ack"),
        AckOutcome::RebaselineSettled {
            account_settled: false
        }
    );
    // Keep consuming through the live polls of the rebased chain: its
    // certificate is what would clear the parent were the discovery complete,
    // so the parent must still be owed after it.
    let window = tokio::time::Instant::now() + Duration::from_secs(120);
    while tokio::time::Instant::now() < window {
        if let Ok(Ok(event)) = tokio::time::timeout(Duration::from_secs(5), receiver.recv()).await
            && event.checkpoint.is_some()
            && let Some(token) = event.ack_token().cloned()
        {
            let _ = engine.ack(&id, token).await;
        }
    }
    assert_eq!(demands(&store, &id).await, vec![RebaselineTarget::Account]);
    drop(receiver);
    engine.detach(&id).await.expect("detach");
}

/// The complete End is a splice: it carries the provider's rebased cursor,
/// and acknowledging it - with no earlier position acknowledged - makes that
/// cursor the durable change row and settles the scope demand in the same
/// acknowledgement. A second acknowledgement of the same End is stale.
#[tokio::test(start_paused = true)]
async fn the_end_splices_the_rebased_cursor_and_its_ack_makes_it_durable() {
    let id = AccountId("rebaseline-splice".into());
    let store = seeded(&id).await;
    let engine = attach(&id, &store, account(true)).await;
    let mut receiver = engine.account_changes_stream(&id).expect("subscribe");
    let _ = receiver.try_recv().expect("marker");
    let (end, began) = until_complete_end(&engine, &id, &mut receiver, false).await;
    assert!(began);
    let rebased = common::cursor_for(&inbox(), REBASED);
    assert_eq!(
        end.checkpoint,
        Some(Checkpoint::Change(rebased.clone())),
        "the End carries the rebased cursor"
    );
    let token = end.ack_token().cloned().expect("token");
    assert!(matches!(
        engine.ack(&id, token.clone()).await.expect("ack"),
        AckOutcome::RebaselineSettled { .. }
    ));
    assert!(
        !demands(&store, &id)
            .await
            .contains(&RebaselineTarget::Scope(inbox())),
        "the End's own acknowledgement settled the scope demand"
    );
    let row = store
        .read_change_lane(&id, &inbox())
        .await
        .expect("lane")
        .checkpoint
        .expect("row");
    assert_eq!(row.server_state, rebased.server_state, "row R is durable");
    assert_eq!(
        engine.ack(&id, token).await.expect("ack"),
        AckOutcome::RebaselineStale
    );
    drop(receiver);
    engine.detach(&id).await.expect("detach");
}

/// A complete enumeration that names no rebased cursor cannot splice: the
/// attempt ends with an incomplete End and the demand stays owed.
#[tokio::test(start_paused = true)]
async fn an_enumeration_without_a_rebased_cursor_ends_incomplete() {
    let id = AccountId("rebaseline-no-rebase".into());
    let store = seeded(&id).await;
    let engine = attach(&id, &store, account_with(false, false)).await;
    let mut receiver = engine.account_changes_stream(&id).expect("subscribe");
    let _ = receiver.try_recv().expect("marker");
    let mut began = false;
    let complete = loop {
        let event = tokio::time::timeout(Duration::from_secs(600), receiver.recv())
            .await
            .expect("an End")
            .expect("open");
        began |= begins(&event);
        if let Some(complete) = end_of(&event) {
            break complete;
        }
    };
    assert!(began);
    assert!(!complete, "no rebased cursor, no complete End");
    assert!(
        demands(&store, &id)
            .await
            .contains(&RebaselineTarget::Scope(inbox()))
    );
    drop(receiver);
    engine.detach(&id).await.expect("detach");
}

fn entry(id: &str) -> bifrost_types::InventoryEntry {
    bifrost_types::InventoryEntry {
        id: bifrost_types::ObjectId(id.into()),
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

/// A complete page holding the single entry `id`.
fn page_of(scope: &CursorScope, id: &str, boundary: bifrost_types::PageBoundary) -> InventoryEvent {
    InventoryEvent::Batch(
        bifrost_types::InventoryBatch::try_new(
            vec![entry(id)],
            boundary,
            Duration::ZERO,
            0,
            None,
            bifrost_types::InventoryCoverageReport::complete(bifrost_types::CoverageDomain::full(
                scope.clone(),
            )),
        )
        .expect("a page without a checkpoint is boundary-valid"),
    )
}

/// Whether the event carries `Change::Inventory` for `id`, and whether the
/// same batch opens with the tagged-entries marker of a repair attempt.
fn lists(event: &MultiplexerEvent, id: &str) -> (bool, bool) {
    let SyncEvent::Batch(batch) = event.event.as_ref() else {
        return (false, false);
    };
    let listed = batch
        .items
        .iter()
        .any(|item| matches!(item, Change::Inventory(entry) if entry.id.0 == id));
    let tagged = batch
        .items
        .iter()
        .any(|item| matches!(item, Change::Rebaseline(Rebaseline::Entries { .. })));
    (listed, tagged)
}

/// A backfill walk whose request began before the attempt, or that kept
/// polling through it, publishes nothing into the scope for the attempt's
/// duration: its observation predates the sweep and would be counted as a
/// sighting. Once the attempt's End splices, the walk observes again under
/// the reopened gate and its page is delivered.
#[tokio::test(start_paused = true)]
async fn a_backfill_page_is_refused_for_the_duration_of_a_repair_attempt() {
    let id = AccountId("rebaseline-backfill-refused".into());
    let store = seeded(&id).await;
    let (repair_open, repair_hold) = tokio::sync::watch::channel(false);
    let (walk_open, walk_hold) = tokio::sync::watch::channel(false);
    let mut stub = account(false);
    stub.memberships = vec![bifrost_types::MembershipScope::Folder(FolderId(
        "inbox".into(),
    ))];
    stub.partitioning = bifrost_types::InventoryPartitioning::PageCount {
        total: None,
        page_size: Some(2),
    };
    stub.partition_hook = Some(Arc::new(|scope, _partition| {
        vec![
            page_of(scope, "late", bifrost_types::PageBoundary::Final),
            InventoryEvent::Done(bifrost_types::InventoryCompletion::complete(
                bifrost_types::CoverageDomain::full(scope.clone()),
                None,
                bifrost_types::PartitionEnd::Exhausted,
            )),
        ]
    }));
    stub.rebaseline_hold = Some(repair_hold);
    stub.partition_hold = Some(walk_hold);
    let engine = attach(&id, &store, stub).await;
    let mut receiver = engine.account_changes_stream(&id).expect("subscribe");
    let _ = receiver.try_recv().expect("marker");

    // The attempt is open once its Begin is out; its enumeration is held.
    loop {
        let event = tokio::time::timeout(Duration::from_secs(600), receiver.recv())
            .await
            .expect("a Begin")
            .expect("open");
        if begins(&event) {
            break;
        }
    }
    // Release the walk's page into the open attempt, then let the runtime run
    // for a long while: the page must never reach the consumer.
    walk_open.send(true).expect("walk hold");
    let window = tokio::time::Instant::now() + Duration::from_secs(120);
    while tokio::time::Instant::now() < window {
        if let Ok(Ok(event)) = tokio::time::timeout(Duration::from_secs(5), receiver.recv()).await {
            assert!(
                !lists(&event, "late").0,
                "a backfill observation crossed an open rebaseline attempt"
            );
        }
    }

    // The attempt completes; the reopened gate admits a fresh observation.
    repair_open.send(true).expect("repair hold");
    let mut delivered_after = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(600);
    let mut ended = false;
    while !delivered_after {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the walk re-observes once the attempt ends"
        );
        let Ok(Ok(event)) = tokio::time::timeout(Duration::from_secs(5), receiver.recv()).await
        else {
            continue;
        };
        ended |= end_of(&event).is_some();
        delivered_after = ended && lists(&event, "late").0;
        if event.checkpoint.is_some()
            && let Some(token) = event.ack_token().cloned()
        {
            let _ = engine.ack(&id, token).await;
        }
    }
    drop(receiver);
    engine.detach(&id).await.expect("detach");
}

/// An attempt a pause abandons has already published tagged pages. The
/// consumer stages those under the attempt id, so the abandonment must reach
/// it as an incomplete End that carries no token and settles nothing: the
/// stage is discarded, never applied, and the demand stays owed.
#[tokio::test(start_paused = true)]
async fn an_abandoned_attempt_ends_incomplete_after_its_staged_pages() {
    use crate::Control as _;
    let id = AccountId("rebaseline-abandoned".into());
    let store = seeded(&id).await;
    let (_never, tail) = tokio::sync::watch::channel(false);
    let mut stub = account(false);
    stub.rebaseline_hook = Some(Arc::new(|cursor| {
        vec![page_of(
            &cursor.scope,
            "ghost",
            bifrost_types::PageBoundary::Page,
        )]
    }));
    stub.rebaseline_tail_hold = Some(tail);
    let engine = SyncEngine::builder(Arc::clone(&store) as Arc<crate::DynCheckpointStore>)
        .build()
        .expect("engine");
    let control = engine
        .attach(
            id.clone(),
            Arc::new(common::StubFactory::queue(vec![Arc::new(stub)])),
        )
        .await
        .expect("attach");
    let mut receiver = engine.account_changes_stream(&id).expect("subscribe");
    let _ = receiver.try_recv().expect("marker");

    let mut began = false;
    let mut staged = false;
    while !staged {
        let event = tokio::time::timeout(Duration::from_secs(600), receiver.recv())
            .await
            .expect("the staged page")
            .expect("open");
        began |= begins(&event);
        assert_eq!(end_of(&event), None, "no End before the abandonment");
        staged = lists(&event, "ghost") == (true, true);
    }
    assert!(began, "the staged page followed its Begin");

    let pausing = tokio::spawn(async move { control.pause().await });
    let end = loop {
        let event = tokio::time::timeout(Duration::from_secs(600), receiver.recv())
            .await
            .expect("an End after the abandonment")
            .expect("open");
        if let Some(complete) = end_of(&event) {
            break (complete, event.ack_token().is_some());
        }
    };
    assert_eq!(end, (false, false), "an incomplete, tokenless End");
    assert!(
        demands(&store, &id)
            .await
            .contains(&RebaselineTarget::Scope(inbox())),
        "an abandoned sweep settles nothing"
    );
    pausing.abort();
    drop(receiver);
    engine.detach(&id).await.expect("detach");
}
