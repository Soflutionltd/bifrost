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

fn marker(event: &MultiplexerEvent) -> (Option<[u8; 16]>, [u8; 16]) {
    let SyncEvent::Batch(batch) = event.event.as_ref() else {
        panic!("expected a marker batch, got {:?}", event.event);
    };
    match batch.items.as_slice() {
        [
            Change::Rebaseline(Rebaseline::Topology {
                demand, evidence, ..
            }),
        ] => (*demand, *evidence),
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
    let (demand, _) = marker(&event);
    assert!(
        demand.is_some(),
        "an outstanding demand makes it destructive"
    );
    let token = event.topology_token().expect("destructive token");

    let mut stale = token;
    stale.evidence = [0; 16];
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

/// Once the only receiver holding the destructive marker departs, the next
/// subscriber gets it again under a fresh id, and the departed receiver's
/// token is stale.
#[tokio::test(start_paused = true)]
async fn a_departed_holder_gets_the_marker_reissued() {
    let id = AccountId("topology-reissue".into());
    let store = seeded(&id).await;
    let engine = attach(&id, &store, vec![Arc::new(account())]).await;
    let mut first_receiver = engine.account_changes_stream(&id).expect("subscribe");
    let old = first(&mut first_receiver)
        .topology_token()
        .expect("destructive");
    // A second receiver while the first holds it: a provenance snapshot.
    let mut second = engine.account_changes_stream(&id).expect("subscribe");
    assert!(first(&mut second).topology_token().is_none());
    drop(first_receiver);
    // The departure reissued it to the receiver still live.
    let reissued = second
        .try_recv()
        .expect("reissued to the remaining receiver")
        .topology_token()
        .expect("destructive");
    assert_ne!(reissued.evidence(), old.evidence());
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
    let before = first(&mut receiver).topology_token().expect("destructive");
    engine.reattach(&id).await.expect("cutover");
    let after = loop {
        let event = receiver.try_recv().expect("cutover marker");
        if let Some(token) = event.topology_token() {
            break token;
        }
    };
    assert_ne!(after.evidence(), before.evidence());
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
