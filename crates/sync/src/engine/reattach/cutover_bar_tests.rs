//! What a reattach cutover does to scopes its discovery proves absent, to a
//! barred scope it sees only unclassified, and to rebaseline attempts open
//! at its marker.

use super::*;
use crate::test_common as common;
use bifrost_types::{
    FolderId, NamespaceDisposition, NamespaceFamily, NamespaceId, RebaselineNamespace,
    TopologyDiscovery,
};

fn folder(name: &str) -> CursorScope {
    CursorScope::Folder(FolderId(name.into()))
}

fn primary() -> NamespaceId {
    NamespaceId {
        family: NamespaceFamily("primary".into()),
        key: "me".into(),
    }
}

/// A complete primary namespace listing `listed`, and `unclassified`
/// sightings beside it.
fn account(listed: &[&str], unclassified: &[&str]) -> Arc<common::StubAccount> {
    let mut scopes: Vec<_> = listed.iter().map(|name| folder(name)).collect();
    scopes.extend(unclassified.iter().map(|name| folder(name)));
    let mut account = common::StubAccount::new(scopes);
    let mut discovery = vec![
        TopologyDiscovery::Families {
            authoritative: vec![NamespaceFamily("primary".into())],
            complete: true,
        },
        TopologyDiscovery::Namespace(RebaselineNamespace {
            namespace: primary(),
            discovered: listed.iter().map(|name| folder(name)).collect(),
            disposition: NamespaceDisposition::Complete,
        }),
    ];
    discovery.extend(
        unclassified
            .iter()
            .map(|name| TopologyDiscovery::Unclassified(folder(name))),
    );
    account.topology = Some(discovery);
    Arc::new(account)
}

async fn turns() {
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
}

async fn attached(
    accounts: Vec<Arc<common::StubAccount>>,
) -> (SyncEngine, AccountId, Arc<AccountSlot>) {
    let engine = SyncEngine::builder(Arc::new(crate::InMemoryCheckpointStore::new()))
        .build()
        .expect("engine");
    let id = AccountId("cutover-bar".into());
    engine
        .attach(id.clone(), Arc::new(common::StubFactory::queue(accounts)))
        .await
        .expect("attach");
    let slot = Arc::clone(engine.accounts.get(&id).expect("slot").value());
    (engine, id, slot)
}

/// A cutover whose discovery authoritatively omits a folder an earlier one
/// listed bars it, stamps its absence on the marker, and purges both of
/// its durable lanes, where it used to keep the row (and its backfill
/// completion) for a later creation to resume.
///
/// Ablation: installing with `install_topology` leaves the folder unbarred
/// and its durable row in place.
#[tokio::test(start_paused = true)]
async fn a_cutover_omitting_a_folder_bars_and_purges_it() {
    let gone = folder("gone");
    let (engine, id, slot) = attached(vec![
        account(&["inbox", "gone"], &[]),
        account(&["inbox"], &[]),
    ])
    .await;
    turns().await;
    assert!(
        slot.cursors.snapshot(&gone).is_some(),
        "attach established it"
    );

    engine.reattach(&id).await.expect("cutover");
    turns().await;
    assert!(slot.delivery.publication_barred(&gone));
    assert!(!slot.delivery.publication_barred(&folder("inbox")));
    assert_eq!(
        slot.delivery.absence(&gone),
        Some(crate::delivery::AbsenceState::Awaiting),
        "the cutover's marker carries its absence proof"
    );
    assert!(slot.cursors.snapshot(&gone).is_none());
    for _ in 0..20 {
        if engine
            .checkpoints
            .get_change_cursor(&id, &gone)
            .await
            .expect("read")
            .is_none()
        {
            break;
        }
        turns().await;
    }
    assert!(
        engine
            .checkpoints
            .get_change_cursor(&id, &gone)
            .await
            .expect("read")
            .is_none(),
        "the absent folder's row is purged, not kept for a resume"
    );
    engine.detach(&id).await.expect("detach");
}

/// A barred folder that a later cutover sees only unclassified is neither
/// established nor unbarred: an unclassified sighting lists it nowhere, so
/// the consumer still ignores its edges. A cutover listing it in a namespace
/// lifts the bar and establishes it.
///
/// Ablation: without the barred-unlisted skip the second cutover installs
/// a cursor for the barred folder.
#[tokio::test(start_paused = true)]
async fn a_cutover_establishes_a_barred_folder_only_once_it_is_listed() {
    let gone = folder("gone");
    let (engine, id, slot) = attached(vec![
        account(&["inbox", "gone"], &[]),
        account(&["inbox"], &[]),
        account(&["inbox"], &["gone"]),
        account(&["inbox", "gone"], &[]),
    ])
    .await;
    turns().await;
    engine.reattach(&id).await.expect("omitting cutover");
    turns().await;
    assert!(slot.delivery.publication_barred(&gone));

    engine.reattach(&id).await.expect("unclassified cutover");
    turns().await;
    assert!(
        slot.cursors.snapshot(&gone).is_none(),
        "a barred folder seen only unclassified is not established"
    );
    assert!(slot.delivery.publication_barred(&gone), "nor unbarred");

    engine.reattach(&id).await.expect("listing cutover");
    turns().await;
    assert!(!slot.delivery.publication_barred(&gone));
    assert!(
        slot.cursors.snapshot(&gone).is_some(),
        "listed again: established after the marker"
    );
    engine.detach(&id).await.expect("detach");
}

/// A creation of a barred folder whose rediscovery sees it only
/// unclassified does not end its return: the read could not say where the
/// folder lives, so it is asked again after a discovery backoff.
///
/// Ablation: without the barred-unlisted defer in `revalidate_discovery`
/// the bar declines the establishment and the return is forgotten after
/// one read.
#[tokio::test(start_paused = true)]
async fn a_barred_return_read_unclassified_stays_owed() {
    let gone = folder("gone");
    let live = account(&["inbox"], &["gone"]);
    let (engine, id, slot) = attached(vec![
        account(&["inbox", "gone"], &[]),
        account(&["inbox"], &[]),
        Arc::clone(&live),
    ])
    .await;
    turns().await;
    engine.reattach(&id).await.expect("omitting cutover");
    engine.reattach(&id).await.expect("unclassified cutover");
    turns().await;
    assert!(slot.delivery.publication_barred(&gone));
    let reads = || {
        live.discover_calls
            .load(std::sync::atomic::Ordering::SeqCst)
    };
    let before = reads();

    slot.pending_deletions.owe_return(gone.clone());
    slot.pending_deletions.wake();
    turns().await;
    assert_eq!(reads(), before + 1, "the return reads the provider once");
    assert!(slot.cursors.snapshot(&gone).is_none());
    let recheck = std::time::Duration::from_secs(30);
    tokio::time::advance(recheck).await;
    turns().await;
    assert_eq!(reads(), before + 1, "a capacity recheck is too soon");
    tokio::time::advance(recheck).await;
    turns().await;
    assert_eq!(reads(), before + 2, "the return is still owed");
    tokio::time::advance(recheck * 2).await;
    turns().await;
    assert_eq!(reads(), before + 2, "the next discovery delay doubles");
    tokio::time::advance(recheck * 2).await;
    turns().await;
    assert_eq!(reads(), before + 3, "the paced retry still runs");
    assert!(slot.cursors.snapshot(&gone).is_none());
    engine.detach(&id).await.expect("detach");
}

/// Gate-level: a cutover's install voids every open, non-completing
/// rebaseline attempt, so the attempt's late incomplete End (sent by its
/// guard after the marker) is refused, and a fresh attempt may begin.
///
/// Ablation: without the voiding the End is admitted after the marker.
#[test]
fn a_cutover_refuses_an_open_attempts_end_after_its_marker() {
    use crate::cursor::coverage::RebaselineUnit;
    let inbox = folder("inbox");
    let delivery = Arc::new(crate::delivery::ChangeDelivery::with_ring_capacity(16));
    let control = crate::delivery::tests::lag_test_control();
    let coverage = control.publication_ledger();
    let listing = |scopes: Vec<CursorScope>| bifrost_types::TopologyEvidence {
        namespaces: vec![RebaselineNamespace {
            namespace: primary(),
            discovered: scopes,
            disposition: NamespaceDisposition::Complete,
        }],
        authoritative_families: vec![NamespaceFamily("primary".into())],
        families_complete: true,
    };
    delivery.install_topology(listing(vec![inbox.clone(), folder("gone")]));
    let _receiver = delivery.subscribe(control.clone());
    let attempt = [5; 16];
    coverage
        .with_rebaseline_unit(&inbox, None, RebaselineUnit::Begin(attempt), || vec![()])
        .expect("begin");

    let mut handed = Vec::new();
    let (absent, retired) = delivery.cutover_topology(listing(vec![inbox.clone()]), |absent| {
        handed = absent.to_vec();
        false
    });
    assert_eq!(absent, [folder("gone")]);
    assert_eq!(handed, absent, "the absent set is handed to the retirement");
    assert!(!retired);
    assert!(delivery.publication_barred(&folder("gone")));
    assert_eq!(
        delivery.absence(&folder("gone")),
        Some(crate::delivery::AbsenceState::Unstamped),
        "a refused retirement bars with no exposure proof"
    );
    assert!(!coverage.rebaseline_unit_admitted(
        &inbox,
        RebaselineUnit::End {
            attempt,
            complete: false
        }
    ));
    assert!(coverage.rebaseline_unit_admitted(&inbox, RebaselineUnit::Begin([6; 16])));
}
