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

/// A reattach attempt's staged demand belongs to its replacement until the
/// cutover commits. While the attempt is in flight the retiring view's
/// cursor is not swept under the staged id, so an abort finds it and puts
/// the prior demand back verbatim. Once the attempt is marked cut, the same
/// staged demand is swept and settles.
#[tokio::test(start_paused = true)]
async fn a_staged_demand_is_not_swept_before_its_cutover() {
    let id = AccountId("rebaseline-staged-before-cut".into());
    let store = Arc::new(InMemoryCheckpointStore::new());
    let mut seed = DebtLedger::new();
    seed.put_rebaseline_demand(crate::RebaselineDemand::new(
        RebaselineTarget::Scope(inbox()),
        RebaselineReason::RestartScope,
    ));
    let prior = seed.rebaseline_demands()[0].clone();
    let fence = store.claim_attachment(&id).await.expect("claim");
    store.put_ledger(&id, fence, seed).await.expect("seed");
    let engine = attach(&id, &store, account(false)).await;
    let slot = engine.slot(&id).expect("slot");
    let writer = slot.writer();
    // Staged before any receiver subscribes, so the prior is never swept.
    let attempt = crate::engine::ReattachAttempt::for_test(7);
    writer
        .prepare_selection_resets(
            attempt,
            vec![(inbox(), slot.coverage.scope_fence(&inbox()))],
        )
        .await
        .expect("staged");
    let staged = store
        .get_ledger(&id)
        .await
        .expect("ledger")
        .rebaseline_demands()[0]
        .id;
    assert_ne!(staged, prior.id);

    let mut receiver = engine.account_changes_stream(&id).expect("subscribe");
    // A consumer acknowledges everything, complete Ends included: the
    // writer, not the consumer, must keep the staged id unsettled.
    let (mut began, mut completed) = (false, false);
    let window = tokio::time::Instant::now() + Duration::from_secs(120);
    while tokio::time::Instant::now() < window {
        if let Ok(Ok(event)) = tokio::time::timeout(Duration::from_secs(5), receiver.recv()).await {
            began |= begins(&event);
            completed |= end_of(&event) == Some(true);
            if event.checkpoint.is_some()
                && let Some(token) = event.ack_token().cloned()
            {
                let _ = engine.ack(&id, token).await;
            }
        }
    }
    assert!(writer.reattach_abort(attempt).await);
    let restored = store.get_ledger(&id).await.expect("ledger");
    assert_eq!(restored.rebaseline_demands().len(), 1);
    assert_eq!(
        restored.rebaseline_demands()[0].id,
        prior.id,
        "the prior is back"
    );
    assert!(!completed, "no complete End was issued for the staged id");
    assert!(!began, "the worker spent no enumeration on the staged id");

    // A second attempt stages again and cuts: now the sweep runs and settles.
    let attempt = crate::engine::ReattachAttempt::for_test(8);
    writer
        .prepare_selection_resets(
            attempt,
            vec![(inbox(), slot.coverage.scope_fence(&inbox()))],
        )
        .await
        .expect("staged");
    slot.coverage.mark_rebaseline_cut(attempt.durable_id());
    // A sweep of the restored prior may already be in flight; its End is
    // stale against the new staged id. The staged demand's own End settles.
    let mut settled = false;
    for _ in 0..3 {
        let (end, _) = until_complete_end(&engine, &id, &mut receiver, true).await;
        let token = end.ack_token().cloned().expect("token");
        if matches!(
            engine.ack(&id, token).await.expect("ack"),
            AckOutcome::RebaselineSettled { .. }
        ) {
            settled = true;
            break;
        }
    }
    assert!(
        settled,
        "the cut attempt's staged demand is swept and settles"
    );
    let settled = store.get_ledger(&id).await.expect("ledger");
    assert!(settled.rebaseline_demands().is_empty());
    assert!(
        settled.staged_rebaselines.is_empty(),
        "settlement spends the cut attempt's undo record"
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

/// A provider whose enumeration panics after the Begin went out unwinds the
/// attempt task. The cohort holds a stage under that attempt, so the unwind
/// must still close it with a tokenless incomplete End; the demand stays.
#[tokio::test(start_paused = true)]
async fn an_attempt_that_panics_after_its_begin_ends_incomplete() {
    let id = AccountId("rebaseline-panicked".into());
    let store = seeded(&id).await;
    let mut stub = account(false);
    stub.rebaseline_hook = Some(Arc::new(|_| -> Vec<InventoryEvent> {
        panic!("provider enumeration panicked")
    }));
    let engine = attach(&id, &store, stub).await;
    let mut receiver = engine.account_changes_stream(&id).expect("subscribe");
    let _ = receiver.try_recv().expect("marker");
    let mut began = false;
    let end = loop {
        let event = tokio::time::timeout(Duration::from_secs(600), receiver.recv())
            .await
            .expect("an End after the panic")
            .expect("open");
        began |= begins(&event);
        if let Some(complete) = end_of(&event) {
            break (complete, event.ack_token().is_some());
        }
    };
    assert!(began, "the End closes a Begin the receiver took");
    assert_eq!(end, (false, false), "an incomplete, tokenless End");
    assert!(
        demands(&store, &id)
            .await
            .contains(&RebaselineTarget::Scope(inbox())),
        "a panicked sweep settles nothing"
    );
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

const LOST: &[u8] = b"lost";

/// The stub's continuity classifier: a cursor whose state is `LOST` lost it
/// (a public folder that degraded or lost a ChangeKey).
fn lost_continuity(cursor: &bifrost_types::ChangeCursor) -> bool {
    cursor.server_state.bytes == LOST
}

/// Ack every checkpoint-bearing event that arrives within `window`.
async fn consume_for(
    engine: &SyncEngine,
    id: &AccountId,
    receiver: &mut ChangesReceiver,
    window: Duration,
) {
    let until = tokio::time::Instant::now() + window;
    while tokio::time::Instant::now() < until {
        if let Ok(Ok(event)) = tokio::time::timeout(Duration::from_secs(5), receiver.recv()).await
            && event.checkpoint.is_some()
            && let Some(token) = event.ack_token().cloned()
        {
            let _ = engine.ack(id, token).await;
        }
    }
}

/// A repaired child whose live polls of the rebased chain lose continuity
/// (the provider still claiming `CaughtUp`) never certifies, so its anchor
/// never moves and its pin still matches. It must be swept again, reason
/// `UnprovenContinuation`, with the account demand still owed - not held
/// with nothing scheduled.
#[tokio::test(start_paused = true)]
async fn a_repaired_child_whose_cursor_loses_continuity_is_swept_again() {
    let id = AccountId("rebaseline-continuity-lost".into());
    let store = seeded(&id).await;
    let mut stub = account(false);
    stub.cursor_continuity_lost = lost_continuity;
    stub.changes_hook = Some(Arc::new(|cursor| {
        vec![SyncEvent::CaughtUp {
            checkpoint: Some(Checkpoint::Change(common::cursor_for(&cursor.scope, LOST))),
            frontier: LiveFrontier::new(tokio::time::Instant::now()),
        }]
    }));
    let engine = attach(&id, &store, stub).await;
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
    // The loss can now wake repair immediately. Observe the second End
    // before acknowledging it so a fast sweep cannot hide the owed child.
    let (_, began) = tokio::time::timeout(
        Duration::from_secs(600),
        until_complete_end(&engine, &id, &mut receiver, true),
    )
    .await
    .expect("a repaired child that lost continuity is swept again");
    assert!(began);
    let owed = demands(&store, &id).await;
    assert!(
        owed.contains(&RebaselineTarget::Account)
            && owed.contains(&RebaselineTarget::Scope(inbox())),
        "the account demand stays owed while its child is swept again"
    );
    let reason = store
        .get_ledger(&id)
        .await
        .expect("ledger")
        .rebaseline_demands()
        .iter()
        .find(|demand| demand.target == RebaselineTarget::Scope(inbox()))
        .map(|demand| demand.reason);
    assert_eq!(reason, Some(RebaselineReason::UnprovenContinuation));
    drop(receiver);
    engine.detach(&id).await.expect("detach");
}

/// A sweep whose rebased cursor already lost continuity is no repair: it
/// ends incomplete, so the consumer discards the stage, and the scope demand
/// stays owed.
#[tokio::test(start_paused = true)]
async fn a_rebased_cursor_that_lost_continuity_ends_incomplete() {
    let id = AccountId("rebaseline-rebased-lost".into());
    let store = seeded(&id).await;
    let mut stub = account(false);
    stub.cursor_continuity_lost = |cursor| cursor.server_state.bytes == REBASED;
    let engine = attach(&id, &store, stub).await;
    let mut receiver = engine.account_changes_stream(&id).expect("subscribe");
    let _ = receiver.try_recv().expect("marker");
    let complete = loop {
        let event = tokio::time::timeout(Duration::from_secs(600), receiver.recv())
            .await
            .expect("an End")
            .expect("open");
        if let Some(complete) = end_of(&event) {
            break complete;
        }
    };
    assert!(
        !complete,
        "a rebased cursor that lost continuity splices nothing"
    );
    assert!(
        demands(&store, &id)
            .await
            .contains(&RebaselineTarget::Scope(inbox()))
    );
    drop(receiver);
    engine.detach(&id).await.expect("detach");
}

/// The account demand's clear is decided on the registry cut its proof was
/// read at (`Writer::parent_settles`). A later loss gets a fresh scope
/// repair while the account demand stays settled.
#[tokio::test(start_paused = true)]
async fn sync_policy_a_loss_after_the_parent_cleared_repairs_only_the_scope() {
    let id = AccountId("rebaseline-loss-after-clear".into());
    let store = seeded(&id).await;
    let degrade = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut stub = account(false);
    stub.cursor_continuity_lost = lost_continuity;
    let degrading = Arc::clone(&degrade);
    stub.changes_hook = Some(Arc::new(move |cursor| {
        let state: &[u8] = if degrading.load(std::sync::atomic::Ordering::SeqCst) {
            LOST
        } else {
            b"live"
        };
        vec![SyncEvent::CaughtUp {
            checkpoint: Some(Checkpoint::Change(common::cursor_for(&cursor.scope, state))),
            frontier: LiveFrontier::new(tokio::time::Instant::now()),
        }]
    }));
    let engine = attach(&id, &store, stub).await;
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
    let _ = engine.ack(&id, token).await.expect("ack");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(600);
    while !demands(&store, &id).await.is_empty() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the parent clears on the rebased chain's certificate"
        );
        consume_for(&engine, &id, &mut receiver, Duration::from_secs(5)).await;
    }
    degrade.store(true, std::sync::atomic::Ordering::SeqCst);
    let (_, began) = tokio::time::timeout(
        Duration::from_secs(600),
        until_complete_end(&engine, &id, &mut receiver, true),
    )
    .await
    .expect("the post-clear loss schedules a repair");
    assert!(began, "the folder gets a new sweep");
    assert_eq!(
        demands(&store, &id).await,
        [RebaselineTarget::Scope(inbox())],
        "a later loss is a folder repair while the account stays settled"
    );
    drop(receiver);
    engine.detach(&id).await.expect("detach");
}

/// The live feed is a snapshot diff from an empty baseline. The object
/// exists only at the inventory observation, so no live batch destroys it.
#[tokio::test(start_paused = true)]
async fn sync_policy_a_backfill_only_sighting_is_removed_by_a_scope_sweep() {
    let id = AccountId("backfill-only-sighting".into());
    let store = Arc::new(InMemoryCheckpointStore::new());
    let fence = store.claim_attachment(&id).await.expect("claim");
    store
        .put_change_cursor(&id, fence, common::cursor_for(&inbox(), b"baseline"))
        .await
        .expect("seed baseline");
    let mut stub = account(false);
    stub.partition_hook = Some(Arc::new(|scope, _| {
        vec![
            page_of(scope, "vanished", bifrost_types::PageBoundary::Final),
            InventoryEvent::Done(bifrost_types::InventoryCompletion::complete(
                bifrost_types::CoverageDomain::full(scope.clone()),
                None,
                bifrost_types::PartitionEnd::Exhausted,
            )),
        ]
    }));
    let engine = attach(&id, &store, stub).await;
    let mut receiver = engine.account_changes_stream(&id).expect("subscribe");
    let mut holding_sighting = false;
    tokio::time::timeout(Duration::from_secs(600), async {
        loop {
            let event = receiver.recv().await.expect("stream open");
            if lists(&event, "vanished") == (true, false) {
                holding_sighting = true;
                let ledger = store.get_ledger(&id).await.expect("ledger");
                assert!(matches!(
                    ledger.rebaseline_demands(),
                    [demand] if demand.target == RebaselineTarget::Scope(inbox())
                        && demand.reason == RebaselineReason::InventorySighting
                ));
            }
            if end_of(&event) == Some(true) {
                assert!(holding_sighting, "the sweep follows the backfill sighting");
                // A complete End commits absence for the sighting the sweep
                // never listed, even though the live diff emitted no removal.
                let token = event.ack_token().cloned().expect("End token");
                assert!(matches!(
                    engine.ack(&id, token).await.expect("ack"),
                    AckOutcome::RebaselineSettled { .. }
                ));
                break;
            }
            if let Some(token) = event.ack_token().cloned() {
                let _ = engine.ack(&id, token).await.expect("ack");
            }
        }
    })
    .await
    .expect("a sweep covers the backfill-only sighting");
    drop(receiver);
    engine.detach(&id).await.expect("detach");
}

/// A stored cursor whose outer envelope attach accepts, but whose payload the
/// provider refuses at the changes door (JMAP's retired id encoding, or a
/// cursor bound to a former primary), is met only after a Ready
/// establishment. The runtime clear must still repair the consumer in the
/// same attachment, not at the next attach: the clear writes the account
/// demand, a destructive marker reaches the stream, and the scope's sweep
/// re-enumerates an object nothing else in the session would publish - the
/// unchanged mail whose id the clear re-minted - with the completed backfill
/// marker that would have hidden a re-walk gone.
#[tokio::test(start_paused = true)]
async fn a_runtime_schema_refusal_re_enumerates_the_scope_in_the_same_session() {
    const STALE: &[u8] = b"retired-payload";
    let id = AccountId("rebaseline-runtime-schema".into());
    let store = Arc::new(InMemoryCheckpointStore::new());
    let fence = store.claim_attachment(&id).await.expect("claim");
    store
        .put_change_cursor(&id, fence, common::cursor_for(&inbox(), STALE))
        .await
        .expect("seed cursor");
    store
        .put_backfill(
            &id,
            fence,
            bifrost_types::BackfillCheckpoint {
                scope: inbox(),
                partition: crate::backfill::partitioner::completion_partition(),
                progress_marker: None,
                progress: bifrost_types::BackfillProgress {
                    items_done: 1,
                    items_estimated: None,
                },
                envelope_version: bifrost_types::TraitEnvelopeVersion::new(
                    crate::cursor::ENGINE_VERSION,
                ),
            },
        )
        .await
        .expect("seed completion marker");
    let mut stub = account(false);
    stub.rebaseline_hook = Some(Arc::new(|cursor| {
        vec![
            page_of(
                &cursor.scope,
                "unchanged",
                bifrost_types::PageBoundary::Page,
            ),
            InventoryEvent::Done(bifrost_types::InventoryCompletion::complete(
                bifrost_types::CoverageDomain::full(cursor.scope.clone()),
                Some(Checkpoint::Change(common::cursor_for(
                    &cursor.scope,
                    REBASED,
                ))),
                bifrost_types::PartitionEnd::Exhausted,
            )),
        ]
    }));
    stub.changes_hook = Some(Arc::new(|cursor| {
        if cursor.server_state.bytes == STALE {
            return vec![SyncEvent::Terminated(
                bifrost_types::AccountErrorBuilder::new(bifrost_types::PrimaryCause::State(
                    bifrost_types::StateCause::SchemaIncompatible,
                ))
                .operation(bifrost_types::AccountOperation::SyncChanges)
                .try_build()
                .expect("valid classification"),
            )];
        }
        vec![SyncEvent::CaughtUp {
            checkpoint: Some(Checkpoint::Change(common::cursor_for(
                &cursor.scope,
                b"live",
            ))),
            frontier: LiveFrontier::new(tokio::time::Instant::now()),
        }]
    }));
    let engine = attach(&id, &store, stub).await;
    let mut receiver = engine.account_changes_stream(&id).expect("subscribe");
    let mut destructive = false;
    let mut swept = false;
    loop {
        let event = tokio::time::timeout(Duration::from_secs(600), receiver.recv())
            .await
            .expect("the sweep completes within the session")
            .expect("stream open");
        destructive |= event.topology_token().is_some();
        swept |= lists(&event, "unchanged") == (true, true);
        if end_of(&event) == Some(true) {
            break;
        }
        if event.checkpoint.is_some()
            && let Some(token) = event.ack_token().cloned()
        {
            let _ = engine.ack(&id, token).await;
        }
    }
    assert!(destructive, "the clear's account demand reached the stream");
    assert!(swept, "the sweep enumerated the unchanged object, tagged");
    assert!(
        store
            .get_backfill(&id, &inbox())
            .await
            .expect("read")
            .is_none(),
        "the clear removed the completion marker"
    );
    let ledger = store.get_ledger(&id).await.expect("ledger");
    assert!(
        ledger.rebaseline_demands().iter().any(|demand| {
            demand.target == RebaselineTarget::Account
                && demand.reason == RebaselineReason::SchemaReset
        }),
        "the clear wrote the account demand"
    );
    drop(receiver);
    engine.detach(&id).await.expect("detach");
}
