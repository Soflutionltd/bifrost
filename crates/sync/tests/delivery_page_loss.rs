//! Delivery page loss contract.

mod common;
#[path = "common/recovery.rs"]
mod recovery;

use bifrost_sync::SyncEngine;
use bifrost_types::{AccountFactory, AccountId, CursorScope, SyncEvent};
use recovery::*;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex};

/// Both page loss lanes ride out in the returned `Page`, so this
/// warning reveals no new DATA - it closes an asymmetry. An open-time
/// skip is announced (`open_skipped_scopes` plus a log line) while a
/// page-time skip was entirely silent, so a consumer had to already know
/// to look at the lanes. The warning gives them the reason to look; the
/// `Page` in hand stays the actionable copy.
#[tokio::test]
async fn a_forwarded_page_with_a_loss_lane_warns_on_the_change_stream() {
    let account_id = AccountId("page-loss".to_owned());
    let scope = CursorScope::Account;
    let engine = SyncEngine::builder(Arc::new(bifrost_sync::InMemoryCheckpointStore::new()))
        .build()
        .expect("default engine config is valid");
    let factory: Arc<dyn AccountFactory> = Arc::new(HealFactory::with_contacts_page(
        vec![scope],
        Arc::new(Mutex::new(Vec::new())),
        Arc::new(AtomicUsize::new(0)),
        ContactsPage::Lossy,
    ));
    engine
        .attach(account_id.clone(), factory)
        .await
        .expect("attach succeeds");
    let mut events = engine
        .account_changes_stream(&account_id)
        .expect("attached account has a change stream");

    let page = engine
        .contacts_list(&account_id, None, None)
        .await
        .expect("a degraded page is still a successful call");

    // The lanes reach the caller untouched - the warning is additive.
    assert_eq!(page.failed_ids.len(), 1);
    assert_eq!(page.skipped_scopes.len(), 1);

    let warning = loop {
        let event = events.recv().await.expect("the warning is broadcast");
        if let SyncEvent::Warning(warning) = event.event.as_ref() {
            break warning.clone();
        }
    };
    assert_eq!(
        warning.kind,
        bifrost_types::WarningKind::Engine(bifrost_types::EngineNotice::IncompletePage {
            skipped_scopes: 1,
            failed_ids: 1,
            truncated: false,
        })
    );
    let text = warning.message.value.clone();
    assert!(text.contains("contacts_list"), "{text}");
    assert!(text.contains('1'), "the counts ride in the message: {text}");
    // `failed_ids` holds native provider identifiers, which are not
    // user-safe text. The message counts them and never names them.
    assert!(!text.contains("urn:uuid"), "{text}");
    assert!(
        warning.next_action.is_some(),
        "the warning must point at the lanes that carry the detail"
    );

    engine.detach(&account_id).await.expect("detach succeeds");
}

/// Attach an account whose `contacts_list` answers with `shape`, call it
/// once, and return the page plus every warning the call published.
async fn forwarded_contacts_page(
    shape: ContactsPage,
) -> (
    bifrost_types::Page<bifrost_types::ContactCard>,
    Vec<bifrost_types::Warning>,
) {
    let account_id = AccountId("page-shape".to_owned());
    let engine = SyncEngine::builder(Arc::new(bifrost_sync::InMemoryCheckpointStore::new()))
        .build()
        .expect("default engine config is valid");
    let factory: Arc<dyn AccountFactory> = Arc::new(HealFactory::with_contacts_page(
        vec![CursorScope::Account],
        Arc::new(Mutex::new(Vec::new())),
        Arc::new(AtomicUsize::new(0)),
        shape,
    ));
    engine
        .attach(account_id.clone(), factory)
        .await
        .expect("attach succeeds");
    let mut events = engine
        .account_changes_stream(&account_id)
        .expect("attached account has a change stream");
    let page = engine
        .contacts_list(&account_id, None, None)
        .await
        .expect("the page is a successful call");
    // The warning is published synchronously inside the call, so the
    // stream already holds everything this call produced.
    let mut warnings = Vec::new();
    while let Ok(event) = events.try_recv() {
        if let SyncEvent::Warning(warning) = event.event.as_ref() {
            warnings.push(warning.clone());
        }
    }
    engine.detach(&account_id).await.expect("detach succeeds");
    (page, warnings)
}

/// A result limit that cut the results is not an ordinary end of
/// results: the page warns even with both loss lanes empty and a
/// `next_cursor` present, because the cut part has no continuation. The
/// cursor reaches the caller untouched.
#[tokio::test]
async fn a_truncated_page_with_a_continuation_warns_once() {
    let (page, warnings) = forwarded_contacts_page(ContactsPage::TruncatedOnly).await;
    assert!(page.truncated);
    assert!(page.next_cursor.is_some(), "the continuation is preserved");
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    let warning = &warnings[0];
    assert_eq!(
        warning.kind,
        bifrost_types::WarningKind::Engine(bifrost_types::EngineNotice::IncompletePage {
            skipped_scopes: 0,
            failed_ids: 0,
            truncated: true,
        })
    );
    let text = &warning.message.value;
    assert!(text.contains("result limit"), "{text}");
    assert!(
        !text.contains("unsearched"),
        "a truncation-only page names no empty lanes: {text}"
    );
    let action = &warning.next_action.as_ref().expect("next action").value;
    assert!(action.contains("Page::truncated"), "{action}");
}

/// A page carrying every signal produces ONE notice holding all three,
/// not one notice per signal.
#[tokio::test]
async fn a_lossy_truncated_page_warns_once_with_every_signal() {
    let (_page, warnings) = forwarded_contacts_page(ContactsPage::LossyAndTruncated).await;
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert_eq!(
        warnings[0].kind,
        bifrost_types::WarningKind::Engine(bifrost_types::EngineNotice::IncompletePage {
            skipped_scopes: 1,
            failed_ids: 1,
            truncated: true,
        })
    );
}

/// The complement: a clean page must stay silent, or the warning is
/// noise on every successful call and consumers learn to ignore it.
#[tokio::test]
async fn a_clean_forwarded_page_emits_no_warning() {
    let account_id = AccountId("page-clean".to_owned());
    let engine = SyncEngine::builder(Arc::new(bifrost_sync::InMemoryCheckpointStore::new()))
        .build()
        .expect("default engine config is valid");
    let factory: Arc<dyn AccountFactory> = Arc::new(HealFactory::new(
        vec![CursorScope::Account],
        Arc::new(Mutex::new(Vec::new())),
        Arc::new(AtomicUsize::new(0)),
    ));
    engine
        .attach(account_id.clone(), factory)
        .await
        .expect("attach succeeds");
    let mut events = engine
        .account_changes_stream(&account_id)
        .expect("attached account has a change stream");
    let _topology = events
        .try_recv()
        .expect("the topology marker leads the stream");

    let page = engine
        .contacts_list(&account_id, None, None)
        .await
        .expect("the clean page succeeds");
    assert!(page.failed_ids.is_empty() && page.skipped_scopes.is_empty());

    assert!(
        matches!(
            events.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Empty)
        ),
        "a call with no page-lane loss must not warn"
    );

    engine.detach(&account_id).await.expect("detach succeeds");
}
