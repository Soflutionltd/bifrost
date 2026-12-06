//! A reopen recreates push from the consumer's INTENT, not from what the old
//! handles happened to cover.
//!
//! Every scope a successful `subscribe_push` asked for stays wanted until
//! `unsubscribe_push`: a scope the provider refused, or one missing from one
//! reopen's discovery, is asked for again by a later reopen. Coverage the user
//! had is recreated first and a fault there aborts the reopen as before; the
//! rest is asked after it, best effort, so an operational failure while
//! asking for never-covered scopes cannot cost the account its reopen.

mod common;

use std::sync::Arc;

use bifrost_sync::SyncEngine;
use bifrost_types::{AccountFactory, AccountId, CursorScope, FolderId, PushCapability};

use common::{PushAsks as Asks, StubAccount, StubFactory};

fn folder(name: &str) -> CursorScope {
    CursorScope::Folder(FolderId(name.into()))
}

/// A push-capable account named `label` that discovers `discovered` and
/// answers asks as `common::scripted_push_subscribe` does.
fn pushing(
    label: &str,
    discovered: Vec<CursorScope>,
    refused: Vec<CursorScope>,
    fail_without_coverage: bool,
    asks: &Asks,
) -> Arc<StubAccount> {
    let mut caps = common::caps();
    caps.push = PushCapability::Webhook;
    let mut account = StubAccount {
        caps,
        push_lane_specs: StubAccount::registration_lanes(),
        push_label: label.to_owned(),
        ..StubAccount::new(discovered)
    };
    account.lanes.push.push_subscribe = Some(common::scripted_push_subscribe(
        label,
        refused,
        fail_without_coverage,
        asks,
    ));
    Arc::new(account)
}

fn asked(asks: &Asks, label: &str) -> Vec<Vec<CursorScope>> {
    asks.lock()
        .expect("asks lock")
        .iter()
        .filter(|(called, _)| called == label)
        .map(|(_, scopes)| scopes.clone())
        .collect()
}

async fn attached(id: &AccountId, accounts: Vec<Arc<StubAccount>>) -> SyncEngine {
    let engine = SyncEngine::builder(Arc::new(bifrost_sync::InMemoryCheckpointStore::new()))
        .build()
        .expect("engine");
    let factory: Arc<dyn AccountFactory> = Arc::new(StubFactory::queue(accounts));
    engine.attach(id.clone(), factory).await.expect("attach");
    engine
}

/// A scope the provider refused stays wanted: the replacement recreates the
/// accepted coverage, then asks for the refused scope again. After
/// `unsubscribe_push` nothing is asked at all.
#[tokio::test]
async fn a_refused_scope_is_asked_again_by_a_reopen_until_unsubscribe() {
    let id = AccountId("intent-refused".into());
    let asks = Asks::default();
    let both = vec![folder("inbox"), folder("archive")];
    let engine = attached(
        &id,
        vec![
            pushing("old", both.clone(), vec![folder("archive")], false, &asks),
            pushing("replacement", both.clone(), vec![], false, &asks),
            pushing("third", both.clone(), vec![], false, &asks),
        ],
    )
    .await;
    engine
        .subscribe_push(&id, &both)
        .await
        .expect("partially accepted subscribe");

    engine.reattach(&id).await.expect("reopen commits");
    assert_eq!(
        asked(&asks, "replacement"),
        vec![vec![folder("inbox")], vec![folder("archive")]],
        "the coverage the user had first, then the refused scope again"
    );

    engine.unsubscribe_push(&id).await.expect("unsubscribe");
    engine.reattach(&id).await.expect("second reopen commits");
    assert!(
        asked(&asks, "third").is_empty(),
        "unsubscribe cleared the intent, so nothing is asked"
    );
}

/// A scope missing from one reopen's discovery is not asked there (and
/// nothing is widened in its place), and rejoins push on the reopen that
/// discovers it again.
#[tokio::test]
async fn a_scope_absent_from_one_reopen_rejoins_push_when_it_returns() {
    let id = AccountId("intent-absent".into());
    let asks = Asks::default();
    let both = vec![folder("inbox"), folder("archive")];
    let engine = attached(
        &id,
        vec![
            pushing("old", both.clone(), vec![], false, &asks),
            pushing(
                "narrow",
                vec![folder("inbox"), folder("other")],
                vec![],
                false,
                &asks,
            ),
            pushing("wide", both.clone(), vec![], false, &asks),
        ],
    )
    .await;
    engine.subscribe_push(&id, &both).await.expect("subscribe");

    engine.reattach(&id).await.expect("narrow reopen commits");
    assert_eq!(asked(&asks, "narrow"), vec![vec![folder("inbox")]]);

    engine.reattach(&id).await.expect("wide reopen commits");
    assert_eq!(
        asked(&asks, "wide"),
        vec![vec![folder("inbox")], vec![folder("archive")]],
        "the returning scope is asked for again"
    );
}

/// The ask for never-covered scopes is optional, so a provider that never
/// answers it cannot hold the reopen: past the close budget the replacement
/// commits with the recreated coverage alone.
#[tokio::test(start_paused = true)]
async fn a_stalled_ask_for_never_covered_scopes_does_not_hold_the_reopen() {
    let id = AccountId("intent-stalled-retry".into());
    let asks = Asks::default();
    let both = vec![folder("inbox"), folder("archive")];
    let mut caps = common::caps();
    caps.push = PushCapability::Webhook;
    let replacement = Arc::new(StubAccount {
        caps,
        push_lane_specs: StubAccount::registration_lanes(),
        push_label: "replacement".to_owned(),
        ..StubAccount::new(both.clone())
    });
    // Parks the replacement's SECOND ask (the renewed `archive`) forever.
    *replacement.push_subscribe_park.lock().expect("park lock") =
        Some((1, Arc::new(tokio::sync::Notify::new())));
    let engine = attached(
        &id,
        vec![
            pushing("old", both.clone(), vec![folder("archive")], false, &asks),
            Arc::clone(&replacement),
        ],
    )
    .await;
    engine.subscribe_push(&id, &both).await.expect("subscribe");

    engine
        .reattach(&id)
        .await
        .expect("the reopen commits past the stalled optional ask");
    assert_eq!(
        replacement.push_log.subscribed(),
        vec![
            ("replacement".to_owned(), vec![folder("inbox")]),
            ("replacement".to_owned(), vec![folder("archive")]),
        ]
    );
    assert_eq!(
        replacement.closed.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "the replacement is the live account"
    );
}

/// A subscribe the provider refused entirely still records the intent, and a
/// network failure on the replacement's renewed ask does not abort the
/// reopen: that scope never had push, so the account keeps polling it and the
/// next reopen asks again.
#[tokio::test]
async fn an_all_refused_ask_keeps_intent_through_a_later_network_failure() {
    let id = AccountId("intent-all-refused".into());
    let asks = Asks::default();
    let archive = vec![folder("archive")];
    let engine = attached(
        &id,
        vec![
            pushing("old", archive.clone(), archive.clone(), false, &asks),
            pushing("offline", archive.clone(), archive.clone(), true, &asks),
            pushing("accepting", archive.clone(), vec![], false, &asks),
        ],
    )
    .await;
    let result = engine
        .subscribe_push(&id, &archive)
        .await
        .expect("an all-refused subscribe is still Ok");
    assert!(result.handle().is_none());

    engine
        .reattach(&id)
        .await
        .expect("a failed ask for never-covered scopes does not abort");
    assert_eq!(asked(&asks, "offline"), vec![archive.clone()]);

    engine.reattach(&id).await.expect("third reopen commits");
    assert_eq!(
        asked(&asks, "accepting"),
        vec![archive.clone()],
        "the intent survived both the refusal and the failed ask"
    );
}
