//! Topology markers end to end: delivery at attach, subscription and
//! cutover, the reissue rule, and settlement through `ack_topology`.

use std::sync::Arc;

use bifrost_types::{
    AccountId, Change, CursorScope, FolderId, NamespaceDisposition, NamespaceFamily, NamespaceId,
    Rebaseline, RebaselineNamespace, SyncEvent, TopologyDiscovery, TopologyVerdict,
};

use crate::cursor::CheckpointStore;
use crate::delivery::{ChangesReceiver, MultiplexerEvent};
use crate::test_common as common;
use crate::{
    DebtLedger, InMemoryCheckpointStore, PurgeLane, RebaselineDemand, RebaselineReason,
    RebaselineTarget, SyncEngine, TopologyAckOutcome,
};

fn folder(name: &str) -> CursorScope {
    CursorScope::Folder(FolderId(name.into()))
}

fn ns(family: &str, key: &str) -> NamespaceId {
    NamespaceId {
        family: NamespaceFamily(family.into()),
        key: key.into(),
    }
}

/// The acceptance shape: a complete primary namespace listing only the
/// inbox, and a shared namespace whose enumeration failed.
fn discovery() -> Vec<TopologyDiscovery> {
    vec![
        TopologyDiscovery::Namespace(RebaselineNamespace {
            namespace: ns("primary", "me"),
            discovered: vec![folder("inbox")],
            disposition: NamespaceDisposition::Complete,
        }),
        TopologyDiscovery::Namespace(RebaselineNamespace {
            namespace: ns("shared", "team"),
            discovered: Vec::new(),
            disposition: NamespaceDisposition::Incomplete(Vec::new()),
        }),
        TopologyDiscovery::Families {
            authoritative: vec![
                NamespaceFamily("primary".into()),
                NamespaceFamily("shared".into()),
            ],
            complete: true,
        },
    ]
}

fn account() -> common::StubAccount {
    let mut account = common::StubAccount::new(vec![folder("inbox")]);
    account.topology = Some(discovery());
    account
}

/// A store holding an account demand left by a clear, with children for X
/// (bound to the complete primary namespace) and Y (bound to the failed
/// shared one), as an earlier discovery left them.
async fn seeded(id: &AccountId) -> Arc<InMemoryCheckpointStore> {
    let store = Arc::new(InMemoryCheckpointStore::new());
    let mut ledger = DebtLedger::new();
    ledger.rebaseline_after_account_clear(RebaselineReason::SchemaReset);
    for (scope, namespace) in [
        (folder("x"), ns("primary", "me")),
        (folder("y"), ns("shared", "team")),
    ] {
        let mut demand = RebaselineDemand::new(
            RebaselineTarget::Scope(scope),
            RebaselineReason::MissingCheckpoint,
        );
        demand.namespace = Some(namespace);
        ledger.put_rebaseline_demand(demand);
    }
    let fence = store.claim_attachment(id).await.expect("claim");
    store.put_ledger(id, fence, ledger).await.expect("seed");
    store
}

async fn attach(
    id: &AccountId,
    store: &Arc<InMemoryCheckpointStore>,
    accounts: Vec<Arc<common::StubAccount>>,
) -> SyncEngine {
    let engine = SyncEngine::builder(Arc::clone(store) as Arc<crate::DynCheckpointStore>)
        .build()
        .expect("engine");
    engine
        .attach(id.clone(), Arc::new(common::StubFactory::queue(accounts)))
        .await
        .expect("attach");
    engine
}

/// The marker's demand, discovery id and issuance id.
fn marker(event: &MultiplexerEvent) -> (Option<[u8; 16]>, [u8; 16], [u8; 16]) {
    let SyncEvent::Batch(batch) = event.event.as_ref() else {
        panic!("expected a marker batch, got {:?}", event.event);
    };
    match batch.items.as_slice() {
        [
            Change::Rebaseline(Rebaseline::Topology {
                demand,
                discovery,
                issuance,
                ..
            }),
        ] => (*demand, *discovery, *issuance),
        other => panic!("expected a topology marker, got {other:?}"),
    }
}

fn first(receiver: &mut ChangesReceiver) -> MultiplexerEvent {
    receiver
        .try_recv()
        .expect("the topology marker leads the stream")
}

/// After a clear, the subscriber's first item is the destructive marker.
/// X, absent from a complete namespace, is resolved and both its lanes owe a
/// purge; Y, whose namespace failed, stays owed; the parent stays. A token of
/// any other issuance settles nothing.
#[tokio::test(start_paused = true)]
async fn a_destructive_marker_resolves_only_authoritative_absence() {
    let id = AccountId("topology-accept".into());
    let store = seeded(&id).await;
    let engine = attach(&id, &store, vec![Arc::new(account())]).await;
    let mut receiver = engine.account_changes_stream(&id).expect("subscribe");
    let event = first(&mut receiver);
    let (demand, _, _) = marker(&event);
    assert!(
        demand.is_some(),
        "an outstanding demand makes it destructive"
    );
    let token = event.topology_token().expect("destructive token");

    let mut stale = token;
    stale.issuance = [0; 16];
    assert_eq!(
        engine
            .ack_topology(&id, stale, TopologyVerdict::Reconciled)
            .await
            .expect("ack"),
        TopologyAckOutcome::Stale
    );

    assert_eq!(
        engine
            .ack_topology(&id, token, TopologyVerdict::Reconciled)
            .await
            .expect("ack"),
        TopologyAckOutcome::Recorded {
            account_settled: false
        },
        "no child has a validated continuation yet"
    );
    let ledger = store.get_ledger(&id).await.expect("ledger");
    let owed = |scope: &CursorScope| {
        ledger
            .rebaseline_demands()
            .iter()
            .any(|demand| demand.target == RebaselineTarget::Scope(scope.clone()))
    };
    assert!(!owed(&folder("x")), "authoritatively absent: resolved");
    assert!(owed(&folder("y")), "its namespace failed: unknown, kept");
    assert!(owed(&folder("inbox")), "activation gave the inbox a child");
    assert!(
        ledger
            .rebaseline_demands()
            .iter()
            .any(|demand| demand.target == RebaselineTarget::Account)
    );
    for lane in PurgeLane::ALL {
        assert!(ledger.purges_owed(lane).contains(&folder("x")));
    }
    drop(receiver);
    engine.detach(&id).await.expect("detach");
}

/// Once the only receiver holding the destructive marker departs, the
/// receiver still live gets it again under a fresh issuance id but the same
/// discovery id (a stage it opened stays valid), and the departed receiver's
/// token is stale.
#[tokio::test(start_paused = true)]
async fn a_departed_holder_gets_the_marker_reissued() {
    let id = AccountId("topology-reissue".into());
    let store = seeded(&id).await;
    let engine = attach(&id, &store, vec![Arc::new(account())]).await;
    let mut first_receiver = engine.account_changes_stream(&id).expect("subscribe");
    let old_event = first(&mut first_receiver);
    let old = old_event.topology_token().expect("destructive");
    let (_, old_discovery, _) = marker(&old_event);
    // A second receiver while the first holds it: a provenance snapshot.
    let mut second = engine.account_changes_stream(&id).expect("subscribe");
    assert!(first(&mut second).topology_token().is_none());
    drop(first_receiver);
    // The departure reissued it to the receiver still live.
    let reissued_event = second
        .try_recv()
        .expect("reissued to the remaining receiver");
    let reissued = reissued_event.topology_token().expect("destructive");
    assert_ne!(reissued.issuance(), old.issuance());
    assert_eq!(
        marker(&reissued_event).1,
        old_discovery,
        "a reissue names the same discovery"
    );
    assert_eq!(reissued.demand(), old.demand());
    assert_eq!(
        engine
            .ack_topology(&id, old, TopologyVerdict::Unresolved)
            .await
            .expect("ack"),
        TopologyAckOutcome::Stale
    );
    assert!(matches!(
        engine
            .ack_topology(&id, reissued, TopologyVerdict::Unresolved)
            .await
            .expect("ack"),
        TopologyAckOutcome::Recorded { .. }
    ));
    drop(second);
    engine.detach(&id).await.expect("detach");
}

/// A committed cutover publishes its marker to every live receiver; a token
/// of the replaced discovery is stale.
#[tokio::test(start_paused = true)]
async fn a_cutover_publishes_a_new_marker() {
    let id = AccountId("topology-cutover".into());
    let store = seeded(&id).await;
    let engine = attach(&id, &store, vec![Arc::new(account()), Arc::new(account())]).await;
    let mut receiver = engine.account_changes_stream(&id).expect("subscribe");
    let before_event = first(&mut receiver);
    let before = before_event.topology_token().expect("destructive");
    engine.reattach(&id).await.expect("cutover");
    let (after, after_event) = loop {
        let event = receiver.try_recv().expect("cutover marker");
        if let Some(token) = event.topology_token() {
            break (token, event);
        }
    };
    assert_ne!(after.issuance(), before.issuance());
    assert_ne!(
        marker(&after_event).1,
        marker(&before_event).1,
        "a cutover names a new discovery"
    );
    assert_eq!(
        engine
            .ack_topology(&id, before, TopologyVerdict::Reconciled)
            .await
            .expect("ack"),
        TopologyAckOutcome::Stale
    );
    assert!(matches!(
        engine
            .ack_topology(&id, after, TopologyVerdict::Reconciled)
            .await
            .expect("ack"),
        TopologyAckOutcome::Recorded { .. }
    ));
    drop(receiver);
    engine.detach(&id).await.expect("detach");
}

/// A `Reconciled` verdict followed by an `Unresolved` one on the same
/// issuance leaves the issuance owed again: when its holder then departs,
/// the remaining receiver gets the destructive marker reissued, and a
/// `Reconciled` on that issuance is recorded.
#[tokio::test(start_paused = true)]
async fn an_unresolved_verdict_after_a_reconciled_one_reissues_on_departure() {
    let id = AccountId("topology-reverdict".into());
    let store = seeded(&id).await;
    let engine = attach(&id, &store, vec![Arc::new(account())]).await;
    let mut holder = engine.account_changes_stream(&id).expect("subscribe");
    let token = first(&mut holder).topology_token().expect("destructive");
    let mut other = engine.account_changes_stream(&id).expect("subscribe");
    assert!(first(&mut other).topology_token().is_none());
    for verdict in [TopologyVerdict::Reconciled, TopologyVerdict::Unresolved] {
        assert!(matches!(
            engine.ack_topology(&id, token, verdict).await.expect("ack"),
            TopologyAckOutcome::Recorded { .. }
        ));
    }
    drop(holder);
    let reissued = loop {
        let event = other
            .try_recv()
            .expect("the unresolved issuance is reissued to the live receiver");
        if let Some(token) = event.topology_token() {
            break token;
        }
    };
    assert_ne!(reissued.issuance(), token.issuance());
    assert!(matches!(
        engine
            .ack_topology(&id, reissued, TopologyVerdict::Reconciled)
            .await
            .expect("ack"),
        TopologyAckOutcome::Recorded { .. }
    ));
    drop(other);
    engine.detach(&id).await.expect("detach");
}

/// Gate-level: a destructive marker issued while only an observer is attached
/// reaches the ring as the provenance snapshot of that issuance, with no
/// demand and so no topology token: an observer certifies nothing. The
/// destructive marker is still owed, and the first numbered receiver gets it
/// under a fresh issuance of the same discovery.
#[test]
fn an_observer_gets_no_topology_token() {
    let delivery = Arc::new(crate::delivery::ChangeDelivery::with_ring_capacity(16));
    let mut ring = delivery.observe();
    let control = crate::delivery::tests::lag_test_control();
    delivery.install_topology(bifrost_types::TopologyEvidence::default());
    let (_, installed_discovery, _) = marker(&ring.try_recv().expect("install snapshot"));
    let demand = uuid::Uuid::new_v4();
    delivery.set_topology_demand(Some(demand));
    let observed = ring.try_recv().expect("the ring sees the marker");
    let (observed_demand, discovery, issuance) = marker(&observed);
    assert_eq!(observed_demand, None, "the ring copy carries no demand");
    assert_eq!(discovery, installed_discovery, "provenance is kept");
    assert!(observed.topology_token().is_none());

    let mut numbered = delivery.subscribe(control);
    let token = numbered
        .try_recv()
        .expect("bootstrap")
        .topology_token()
        .expect("nobody numbered held it: still owed, destructive");
    assert_eq!(token.demand(), *demand.as_bytes());
    assert_ne!(token.issuance(), issuance, "a fresh issuance");
    assert!(delivery.accept_topology_ack(token).is_some());
}

/// Gate-level: a verdict pending its ledger write defers every reissue. A
/// holder departing meanwhile reissues nothing and a subscriber gets the
/// snapshot; the landed verdict then decides.
#[test]
fn a_pending_verdict_defers_the_reissue_until_it_resolves() {
    use crate::delivery::VerdictWrite;
    let delivery = Arc::new(crate::delivery::ChangeDelivery::with_ring_capacity(16));
    let _ring = delivery.observe();
    let control = crate::delivery::tests::lag_test_control();
    delivery.install_topology(bifrost_types::TopologyEvidence::default());
    delivery.set_topology_demand(Some(uuid::Uuid::new_v4()));
    let mut holder = delivery.subscribe(control.clone());
    let token = holder
        .try_recv()
        .expect("marker")
        .topology_token()
        .expect("destructive");
    assert!(delivery.accept_topology_ack(token).is_some());
    drop(holder);
    let mut late = delivery.subscribe(control.clone());
    assert!(
        late.try_recv()
            .expect("bootstrap")
            .topology_token()
            .is_none(),
        "pending: the subscriber gets the snapshot"
    );
    delivery.topology_verdict_resolved(token, VerdictWrite::Landed { reconciled: false });
    let reissued = late
        .try_recv()
        .expect("the unresolved verdict leaves the marker owed")
        .topology_token()
        .expect("destructive");
    assert_ne!(reissued.issuance(), token.issuance());
}
