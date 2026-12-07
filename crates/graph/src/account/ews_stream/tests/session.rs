use super::*;

// Session transcripts, entirely in memory.
use bifrost_types::{PushSessionEnd as End, PushSessionEvent as E, SessionStop};
use std::sync::Arc;

async fn setup(
    steps: Vec<ScriptStep>,
) -> (
    GraphAccount,
    bifrost_types::AccountStream<E>,
    tokio::sync::mpsc::UnboundedReceiver<String>,
) {
    let account = GraphAccount::new_for_tests(GraphClient::new("token"), PushMode::EwsStreaming);
    register(&account, "h1", vec![ews_scope("rest-a", "folder-1")]).await;
    let (transport, requests) = scripted(steps);
    let session = ews_session(account.clone(), Arc::new(transport), SessionStop::never());
    (account, session, requests)
}

#[tokio::test]
async fn withdrawing_ews_scope_filters_registration_and_notification_routing() {
    use bifrost_types::Account;

    let account = GraphAccount::new_for_tests(GraphClient::new("token"), PushMode::EwsStreaming);
    let first = ews_scope("rest-a", "folder-1");
    let second = ews_scope("rest-b", "folder-2");
    register(&account, "handle", vec![first.clone(), second.clone()]).await;
    let mut topology = account.ews.topology();
    account.push_withdraw_scope(&first.scope);
    assert!(topology.has_changed().unwrap());
    topology.borrow_and_update();
    let active = account.ews.active_scopes().await;
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].scope, second.scope);
    assert!(account.ews.scopes_for_folder("folder-1").await.is_empty());

    account.push_restore_scope(&first.scope);
    assert!(topology.has_changed().unwrap());
    assert_eq!(account.ews.active_scopes().await.len(), 2);
    assert_eq!(
        account.ews.scopes_for_folder("folder-1").await,
        vec![first.scope]
    );
}

#[tokio::test]
async fn an_uncertain_subscribe_is_forwarded_for_reconciliation() {
    let (_, mut session, mut requests) = setup(vec![ScriptStep::Fail(EwsError::Transport(
        bifrost_net::Error::Network {
            message: "lost".into(),
            transmission_state: bifrost_types::TransmissionState::InFlight,
            source: None,
        },
    ))])
    .await;
    assert!(
        matches!(session.next().await, Some(E::Failed(e)) if e.recovery().requires_reconciliation())
    );
    assert!(session.next().await.is_none());
    assert!(requests.recv().await.unwrap().contains("Subscribe"));
    assert!(requests.try_recv().is_err());
}
#[tokio::test]
async fn an_unreplayed_subscribe_status_fails_the_session_without_resubscribing() {
    let (_, mut session, mut requests) =
        setup(vec![ScriptStep::Fail(unreplayed_unavailable())]).await;
    assert!(
        matches!(session.next().await, Some(E::Failed(e)) if e.recovery().requires_reconciliation())
    );
    assert!(session.next().await.is_none());
    assert!(requests.recv().await.is_some());
    assert!(requests.try_recv().is_err());
}
#[tokio::test]
async fn a_complete_long_poll_reports_healthy() {
    let (_, mut session, _) = setup(vec![ScriptStep::Respond(subscribe_response_xml("sub-1")), ScriptStep::Respond("<m:GetStreamingEventsResponseMessage ResponseClass=\"Success\"><m:ResponseCode>NoError</m:ResponseCode></m:GetStreamingEventsResponseMessage>".into()), ScriptStep::Hang]).await;
    assert!(matches!(session.next().await, Some(E::Established)));
    assert!(matches!(session.next().await, Some(E::Healthy)));
}
#[tokio::test]
async fn a_topology_change_hands_off_the_stream_without_a_false_disconnect() {
    let (account, mut session, mut requests) = setup(vec![
        ScriptStep::Respond(subscribe_response_xml("sub-1")),
        ScriptStep::Hang,
        ScriptStep::Respond(unsubscribe_response_xml()),
    ])
    .await;
    assert!(matches!(session.next().await, Some(E::Established)));
    let mut next = Box::pin(session.next());
    assert!(futures::poll!(&mut next).is_pending());
    register(&account, "h2", vec![ews_scope("rest-b", "folder-2")]).await;
    assert!(matches!(next.await, Some(E::Ended(End::Reconfigure))));
    let bodies: Vec<_> = std::iter::from_fn(|| requests.try_recv().ok()).collect();
    assert_eq!(bodies.len(), 3);
    assert!(bodies[2].contains("<m:Unsubscribe>"));
    assert!(session.next().await.is_none());
}
#[tokio::test]
async fn the_first_registration_subscribes_exactly_once() {
    let (_, mut session, mut requests) = setup(vec![
        ScriptStep::Respond(subscribe_response_xml("sub-1")),
        ScriptStep::Hang,
    ])
    .await;
    assert!(matches!(session.next().await, Some(E::Established)));
    let mut next = Box::pin(session.next());
    assert!(futures::poll!(&mut next).is_pending());
    assert!(requests.recv().await.unwrap().contains("<m:Subscribe>"));
    assert!(
        requests
            .recv()
            .await
            .unwrap()
            .contains("GetStreamingEvents")
    );
    assert!(requests.try_recv().is_err());
}
#[tokio::test]
async fn every_classified_stream_failure_ends_the_session_failed() {
    for code in [
        crate::ews::SoapFaultCode::ErrorAccessDenied,
        crate::ews::SoapFaultCode::ErrorStreamingSubscriptionInvalid,
    ] {
        let (_, mut session, mut requests) = setup(vec![
            ScriptStep::Respond(subscribe_response_xml("sub-1")),
            ScriptStep::Fail(EwsError::SoapFault {
                code,
                detail: DiagnosticText::support_only("fault"),
            }),
            ScriptStep::Respond(unsubscribe_response_xml()),
        ])
        .await;
        assert!(matches!(session.next().await, Some(E::Established)));
        assert!(matches!(session.next().await, Some(E::Failed(_))));
        assert!(session.next().await.is_none());
        let bodies: Vec<_> = std::iter::from_fn(|| requests.try_recv().ok()).collect();
        assert_eq!(bodies.len(), 3);
        assert!(bodies[2].contains("Unsubscribe"));
    }
}
/// End-to-end dispatch: a streamed notification for a subscribed folder
/// comes back as `Invalidated` hints naming that folder's registered scope,
/// one per event, and the session then reports the complete poll healthy.
#[tokio::test]
async fn a_streamed_notification_invalidates_the_folder_scope() {
    let (_, mut session, mut requests) = setup(vec![
        ScriptStep::Respond(subscribe_response_xml("sub-1")),
        ScriptStep::Respond(NOTIFICATION_XML.to_string()),
        ScriptStep::Hang,
    ])
    .await;
    assert!(matches!(session.next().await, Some(E::Established)));
    // The fixture carries two events on folder-1; each maps to the one
    // registered scope.
    for _ in 0..2 {
        match session.next().await {
            Some(E::Invalidated(hint)) => {
                assert!(matches!(hint.source, PushSource::EwsStreaming));
                assert!(
                    matches!(&hint.payload, HintPayload::SpecificCursorScope(scope) if *scope == email_scope("rest-a")),
                    "expected the registered scope, got {:?}",
                    hint.payload
                );
            }
            other => panic!("expected Invalidated, got {other:?}"),
        }
    }
    assert!(matches!(session.next().await, Some(E::Healthy)));
    let mut next = Box::pin(session.next());
    assert!(futures::poll!(&mut next).is_pending());
    let bodies: Vec<_> = std::iter::from_fn(|| requests.try_recv().ok()).collect();
    assert_eq!(bodies.len(), 3, "subscribe, the poll, the re-poll");
    assert!(bodies[2].contains("GetStreamingEvents"));
}

/// The same dispatch, over a response that binds the EWS namespaces to
/// prefixes other than `m:`/`t:`. The framing keys on local names, so this
/// is an ordinary notification - not a silently discarded one that ends the
/// poll `Healthy` with nothing invalidated.
#[tokio::test]
async fn a_notification_under_an_alien_namespace_prefix_still_invalidates() {
    const ALIEN_PREFIX_XML: &str = r#"<?xml version="1.0" encoding="utf-8"?>
<x:Envelope xmlns:x="http://schemas.xmlsoap.org/soap/envelope/">
  <x:Body>
    <a:GetStreamingEventsResponse xmlns:a="http://schemas.microsoft.com/exchange/services/2006/messages"
                                  xmlns:b="http://schemas.microsoft.com/exchange/services/2006/types">
      <a:ResponseMessages>
        <a:GetStreamingEventsResponseMessage ResponseClass="Success">
          <a:Notifications>
            <b:Notification>
              <b:SubscriptionId>sub-1</b:SubscriptionId>
              <b:NewMailEvent>
                <b:ItemId Id="item-1"/>
                <b:ParentFolderId Id="folder-1"/>
              </b:NewMailEvent>
            </b:Notification>
          </a:Notifications>
        </a:GetStreamingEventsResponseMessage>
      </a:ResponseMessages>
    </a:GetStreamingEventsResponse>
  </x:Body>
</x:Envelope>"#;
    let (_, mut session, _) = setup(vec![
        ScriptStep::Respond(subscribe_response_xml("sub-1")),
        ScriptStep::Respond(ALIEN_PREFIX_XML.to_string()),
        ScriptStep::Hang,
    ])
    .await;
    assert!(matches!(session.next().await, Some(E::Established)));
    match session.next().await {
        Some(E::Invalidated(hint)) => assert!(
            matches!(&hint.payload, HintPayload::SpecificCursorScope(scope) if *scope == email_scope("rest-a")),
            "expected the registered scope, got {:?}",
            hint.payload
        ),
        other => panic!("expected Invalidated, got {other:?}"),
    }
    assert!(matches!(session.next().await, Some(E::Healthy)));
}
#[tokio::test]
async fn a_session_with_no_registrations_parks() {
    let account = GraphAccount::new_for_tests(GraphClient::new("token"), PushMode::EwsStreaming);
    let (transport, mut requests) = scripted(vec![]);
    let (stopper, stop) = SessionStop::pair();
    let mut session = ews_session(account, Arc::new(transport), stop);
    let mut next = Box::pin(session.next());
    assert!(futures::poll!(&mut next).is_pending());
    assert!(requests.try_recv().is_err());
    stopper.stop();
    assert!(matches!(next.await, Some(E::Ended(End::Stopped))));
}

#[tokio::test]
async fn ews_release_is_claimed_once_and_joined_by_every_caller() {
    let account = GraphAccount::new_for_tests(GraphClient::new("token"), PushMode::EwsStreaming);
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let gate = Arc::new(tokio::sync::Notify::new());
    let count = Arc::clone(&calls);
    let ready = Arc::clone(&gate);
    use futures::FutureExt;
    let releaser: EwsReleaser = Arc::new(move |_| {
        let count = Arc::clone(&count);
        let ready = Arc::clone(&ready);
        async move {
            count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            ready.notified().await;
            Ok(())
        }
        .boxed()
    });
    account.ews.ledger.lock().unwrap().entries.insert(
        "id".into(),
        EwsEntry {
            state: EwsEntryState::Live,
            releaser,
        },
    );
    let first = account
        .ews
        .release(&account.push_tasks, "id", ReleaseAuthority::Counted);
    let second = account
        .ews
        .release(&account.push_tasks, "id", ReleaseAuthority::Session);
    tokio::task::yield_now().await;
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(first.clone().now_or_never().is_none());
    gate.notify_one();
    futures::future::join(first, second).await;
    assert!(account.ews.ledger.lock().unwrap().entries.is_empty());
}

#[tokio::test]
async fn a_failed_ews_release_keeps_its_obligation_without_hiding_a_newer_subscription() {
    use futures::FutureExt;
    let account = GraphAccount::new_for_tests(GraphClient::new("token"), PushMode::EwsStreaming);
    let fail: EwsReleaser =
        Arc::new(|_| async { Err(EwsError::Internal("failed cleanup".into())) }.boxed());
    let good: EwsReleaser = Arc::new(|_| async { Ok(()) }.boxed());
    {
        let mut ledger = account.ews.ledger.lock().unwrap();
        ledger.entries.insert(
            "old".into(),
            EwsEntry {
                state: EwsEntryState::Live,
                releaser: fail,
            },
        );
        ledger.entries.insert(
            "new".into(),
            EwsEntry {
                state: EwsEntryState::Live,
                releaser: good,
            },
        );
    }
    account
        .ews
        .release(&account.push_tasks, "old", ReleaseAuthority::Counted)
        .await;
    let ledger = account.ews.ledger.lock().unwrap();
    assert!(matches!(
        ledger.entries["old"].state,
        EwsEntryState::Orphaned
    ));
    assert!(matches!(ledger.entries["new"].state, EwsEntryState::Live));
}

#[tokio::test]
async fn denied_ews_release_is_retired() {
    let registry = EwsRegistry::default();
    let tasks = crate::account::push_tasks::PushTasks::default();
    use futures::FutureExt;
    let denied: EwsReleaser = Arc::new(|_| {
        async {
            Err::<(), _>(EwsError::SoapFault {
                code: crate::ews::SoapFaultCode::ErrorSubscriptionAccessDenied,
                detail: bifrost_types::DiagnosticText::support_only("denied"),
            })
        }
        .boxed()
    });
    assert_eq!(
        registry.record("id".into(), denied),
        Recorded::Fresh { retired: false }
    );
    registry
        .release(&tasks, "id", ReleaseAuthority::Counted)
        .await;
    assert!(registry.orphans().is_empty());
    assert!(registry.ledger.lock().unwrap().entries.is_empty());
}

#[tokio::test]
async fn a_forced_session_drop_leaves_the_subscription_for_close_to_release() {
    use bifrost_types::Account;
    let (account, mut session, mut requests) = setup(vec![
        ScriptStep::Respond(subscribe_response_xml("sub-1")),
        ScriptStep::Respond(unsubscribe_response_xml()),
    ])
    .await;
    assert!(matches!(session.next().await, Some(E::Established)));
    drop(session);
    assert!(matches!(
        account.ews.ledger.lock().unwrap().entries["sub-1"].state,
        EwsEntryState::Orphaned
    ));
    account.close().await.unwrap();
    assert!(account.ews.ledger.lock().unwrap().entries.is_empty());
    let bodies: Vec<_> = std::iter::from_fn(|| requests.try_recv().ok()).collect();
    assert_eq!(bodies.len(), 2);
    assert!(bodies[1].contains("Unsubscribe"));
}

/// An orphan left by an earlier session is released by the next session's
/// Subscribe task, under the subscribe turn and before its Subscribe goes
/// out. (The session stream itself no longer releases orphans at its start:
/// it is nobody's counted child, so after `close()` that release would be
/// work close cannot see.)
#[tokio::test]
async fn the_next_subscribe_releases_orphaned_subscriptions_first() {
    use futures::FutureExt;
    let account = GraphAccount::new_for_tests(GraphClient::new("token"), PushMode::EwsStreaming);
    register(&account, "h", vec![ews_scope("rest", "ews")]).await;
    let released = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let answer = Arc::new(tokio::sync::Notify::new());
    let seen = Arc::clone(&released);
    let gate = Arc::clone(&answer);
    let releaser: EwsReleaser = Arc::new(move |_| {
        let seen = Arc::clone(&seen);
        let gate = Arc::clone(&gate);
        async move {
            seen.store(true, std::sync::atomic::Ordering::SeqCst);
            gate.notified().await;
            Ok(())
        }
        .boxed()
    });
    account.ews.ledger.lock().unwrap().entries.insert(
        "old".into(),
        EwsEntry {
            state: EwsEntryState::Orphaned,
            releaser,
        },
    );
    let (transport, mut requests) = scripted(vec![
        ScriptStep::Respond(subscribe_response_xml("new")),
        ScriptStep::Hang,
    ]);
    // Another Subscribe holds the turn: the orphan must wait for it. A
    // release at the session's start (the old place) would not.
    let turn = Arc::clone(&account.ews.subscribe_turn).lock_owned().await;
    let mut session = ews_session(account.clone(), Arc::new(transport), SessionStop::never());
    let mut next = Box::pin(session.next());
    for _ in 0..20 {
        assert!(futures::poll!(&mut next).is_pending());
        tokio::task::yield_now().await;
    }
    assert!(
        !released.load(std::sync::atomic::Ordering::SeqCst),
        "the orphan is released under the subscribe turn, not before it",
    );
    drop(turn);
    for _ in 0..20 {
        assert!(futures::poll!(&mut next).is_pending());
        tokio::task::yield_now().await;
    }
    assert!(released.load(std::sync::atomic::Ordering::SeqCst));
    assert!(
        requests.try_recv().is_err(),
        "the Subscribe waits until the orphan's release settles"
    );
    answer.notify_one();
    assert!(requests.recv().await.unwrap().contains("<m:Subscribe>"));
    assert!(matches!(next.await, Some(E::Established)));
    assert!(
        !account
            .ews
            .ledger
            .lock()
            .unwrap()
            .entries
            .contains_key("old")
    );
}

/// A release that fails after the ledger is retired keeps its id as debt,
/// and a later close retries it. Close still certifies completion, not
/// success. A session polled after close starts no release of its own.
#[tokio::test]
async fn a_failed_release_at_close_stays_debt_a_later_close_retries() {
    use bifrost_types::Account;
    use futures::FutureExt;
    let account = GraphAccount::new_for_tests(GraphClient::new("token"), PushMode::EwsStreaming);
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let count = Arc::clone(&calls);
    let releaser: EwsReleaser = Arc::new(move |_| {
        let count = Arc::clone(&count);
        async move {
            count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Err(EwsError::Internal("transient".into()))
        }
        .boxed()
    });
    account.ews.ledger.lock().unwrap().entries.insert(
        "id".into(),
        EwsEntry {
            state: EwsEntryState::Live,
            releaser,
        },
    );
    account.close().await.unwrap();
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(matches!(
        account.ews.ledger.lock().unwrap().entries["id"].state,
        EwsEntryState::Orphaned
    ));

    register(&account, "h", vec![ews_scope("rest", "ews")]).await;
    let (transport, _requests) = scripted(vec![]);
    let mut session = ews_session(account.clone(), Arc::new(transport), SessionStop::never());
    assert!(matches!(session.next().await, Some(E::Ended(End::Stopped))));
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        calls.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "a session after close starts no release"
    );

    account.close().await.unwrap();
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
}

/// A Subscribe response naming more than one subscription is refused, and
/// every id it named is released before the session fails. Both ids sit in
/// ONE result message: an earlier parser kept only the last id of a message,
/// so the first would have gone unreleased.
#[tokio::test]
async fn a_subscribe_answer_with_two_ids_is_refused_and_both_are_released() {
    let two = subscribe_response_xml("first").replace(
        "</m:SubscribeResponseMessage>",
        "<m:SubscriptionId>second</m:SubscriptionId></m:SubscribeResponseMessage>",
    );
    let (account, mut session, mut requests) = setup(vec![
        ScriptStep::Respond(two),
        ScriptStep::Respond(unsubscribe_response_xml()),
        ScriptStep::Respond(unsubscribe_response_xml()),
    ])
    .await;
    assert!(matches!(session.next().await, Some(E::Failed(_))));
    assert!(session.next().await.is_none());
    let bodies: Vec<_> = std::iter::from_fn(|| requests.try_recv().ok()).collect();
    assert_eq!(bodies.len(), 3, "{bodies:?}");
    assert!(bodies[1].contains("Unsubscribe"));
    assert!(bodies[2].contains("Unsubscribe"));
    let unsubscribed: Vec<bool> = ["first", "second"]
        .iter()
        .map(|id| bodies[1..].iter().any(|body| body.contains(id)))
        .collect();
    assert_eq!(unsubscribed, [true, true]);
    assert!(account.ews.ledger.lock().unwrap().entries.is_empty());
}

/// A session holding its ended stream does not keep the lane: the lease is
/// released before the terminal item is yielded, so a replacement session
/// can claim it while the old stream is still held.
#[tokio::test]
async fn an_ended_session_frees_its_lane_before_the_terminal_item() {
    let (account, mut session, _requests) =
        setup(vec![ScriptStep::Fail(EwsError::Internal("refused".into()))]).await;
    assert!(matches!(session.next().await, Some(E::Failed(_))));
    assert!(
        account.push_lease.try_claim().is_some(),
        "the ended stream, still held, must not keep the lane lease"
    );
    drop(session);
}

/// A session stopped while its Subscribe is in flight: the caller may keep
/// the ended stream without polling it again, and the Subscribe task must
/// still release the late answer rather than wait on that caller.
///
/// This pins the public behaviour, not the session body's explicit drop of
/// its handoff ends before the terminal item: through the public stream that
/// drop cannot be isolated, because `leased_push_session` already drops the whole
/// inner stream before forwarding a terminal item, and the task's ack wait
/// also yields to the stop. The drain's own disposition is pinned by
/// `a_failure_queued_when_stop_wins_is_delivered_and_acked`.
#[tokio::test]
async fn a_stopped_session_held_unpolled_does_not_hold_the_late_answer() {
    let account = GraphAccount::new_for_tests(GraphClient::new("token"), PushMode::EwsStreaming);
    register(&account, "h", vec![ews_scope("rest", "ews")]).await;
    let ready = Arc::new(tokio::sync::Notify::new());
    let (transport, mut requests) = scripted(vec![
        ScriptStep::Delayed(Arc::clone(&ready), subscribe_response_xml("late")),
        ScriptStep::Respond(unsubscribe_response_xml()),
    ]);
    let (stopper, stop) = SessionStop::pair();
    let mut session = ews_session(account.clone(), Arc::new(transport), stop);
    let mut next = Box::pin(session.next());
    assert!(futures::poll!(&mut next).is_pending());
    assert!(requests.recv().await.unwrap().contains("<m:Subscribe>"));
    stopper.stop();
    assert!(matches!(next.await, Some(E::Ended(End::Stopped))));
    // The ended stream is kept, never polled again.
    ready.notify_one();
    assert!(requests.recv().await.unwrap().contains("Unsubscribe"));
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
    assert!(account.ews.ledger.lock().unwrap().entries.is_empty());
    drop(session);
}

/// A Subscribe still in flight when `close()` runs is owned by the account:
/// close waits for its answer and for the release attempt on the id, so a
/// returned `Ok` certifies that cleanup settled.
#[tokio::test]
async fn close_waits_for_a_subscribe_in_flight_and_its_release() {
    use bifrost_types::Account;
    let account = GraphAccount::new_for_tests(GraphClient::new("token"), PushMode::EwsStreaming);
    register(&account, "h", vec![ews_scope("rest", "ews")]).await;
    let ready = Arc::new(tokio::sync::Notify::new());
    let unsubscribed = Arc::new(tokio::sync::Notify::new());
    let (transport, mut requests) = scripted(vec![
        ScriptStep::Delayed(Arc::clone(&ready), subscribe_response_xml("late")),
        ScriptStep::Delayed(Arc::clone(&unsubscribed), unsubscribe_response_xml()),
    ]);
    let mut session = ews_session(account.clone(), Arc::new(transport), SessionStop::never());
    let mut next = Box::pin(session.next());
    assert!(futures::poll!(&mut next).is_pending());
    assert!(requests.recv().await.unwrap().contains("Subscribe"));
    let closer = account.clone();
    let mut close = Box::pin(async move { closer.close().await });
    for _ in 0..20 {
        assert!(futures::poll!(&mut close).is_pending());
        tokio::task::yield_now().await;
    }
    assert!(
        futures::poll!(&mut close).is_pending(),
        "close must wait for the Subscribe it admitted",
    );
    assert!(matches!(next.await, Some(E::Ended(End::Stopped))));
    ready.notify_one();
    assert!(requests.recv().await.unwrap().contains("Unsubscribe"));
    for _ in 0..20 {
        assert!(futures::poll!(&mut close).is_pending());
        tokio::task::yield_now().await;
    }
    assert!(
        futures::poll!(&mut close).is_pending(),
        "close must wait for the Unsubscribe to answer",
    );
    unsubscribed.notify_one();
    close.await.unwrap();
    assert!(account.ews.ledger.lock().unwrap().entries.is_empty());
}

/// A session dropped while its Subscribe is in flight does not leave the
/// answer orphaned: the owning task releases it, and a second session's
/// Subscribe waits its turn rather than stacking beside it.
#[tokio::test]
async fn an_abandoned_subscribe_answer_is_released_before_the_next_subscribe() {
    let account = GraphAccount::new_for_tests(GraphClient::new("token"), PushMode::EwsStreaming);
    register(&account, "h", vec![ews_scope("rest", "ews")]).await;
    let ready = Arc::new(tokio::sync::Notify::new());
    let unsubscribed = Arc::new(tokio::sync::Notify::new());
    let (transport, mut requests) = scripted(vec![
        ScriptStep::Delayed(Arc::clone(&ready), subscribe_response_xml("first")),
        ScriptStep::Delayed(Arc::clone(&unsubscribed), unsubscribe_response_xml()),
        ScriptStep::Respond(subscribe_response_xml("second")),
        ScriptStep::Hang,
    ]);
    let transport = Arc::new(transport);
    let mut first = ews_session(
        account.clone(),
        Arc::clone(&transport),
        SessionStop::never(),
    );
    {
        let mut next = Box::pin(first.next());
        assert!(futures::poll!(&mut next).is_pending());
    }
    assert!(requests.recv().await.unwrap().contains("<m:Subscribe>"));
    drop(first);
    let mut second = ews_session(account.clone(), transport, SessionStop::never());
    let mut next = Box::pin(second.next());
    for _ in 0..20 {
        assert!(futures::poll!(&mut next).is_pending());
        tokio::task::yield_now().await;
    }
    assert!(
        requests.try_recv().is_err(),
        "the second Subscribe must wait for the abandoned one to be disposed of",
    );
    ready.notify_one();
    assert!(requests.recv().await.unwrap().contains("Unsubscribe"));
    // The abandoned answer's Unsubscribe has not answered: the turn is still
    // held, so the second Subscribe must not go out yet.
    for _ in 0..20 {
        assert!(futures::poll!(&mut next).is_pending());
        tokio::task::yield_now().await;
    }
    assert!(
        requests.try_recv().is_err(),
        "the second Subscribe must wait for the abandoned one's Unsubscribe to answer",
    );
    unsubscribed.notify_one();
    assert!(matches!(next.await, Some(E::Established)));
    let bodies: Vec<_> = std::iter::from_fn(|| requests.try_recv().ok()).collect();
    assert_eq!(bodies.len(), 1, "{bodies:?}");
    assert!(bodies[0].contains("<m:Subscribe>"));
    assert!(
        !account
            .ews
            .ledger
            .lock()
            .unwrap()
            .entries
            .contains_key("first")
    );
}

#[tokio::test]
async fn a_terminal_response_error_in_the_stream_terminates_instead_of_reconnecting() {
    let frame = r#"<m:GetStreamingEventsResponseMessage ResponseClass="Error"><m:MessageText>denied</m:MessageText><m:ResponseCode>ErrorAccessDenied</m:ResponseCode></m:GetStreamingEventsResponseMessage>"#;
    let (_, mut session, mut requests) = setup(vec![
        ScriptStep::Respond(subscribe_response_xml("sub-1")),
        ScriptStep::Respond(frame.into()),
        ScriptStep::Respond(unsubscribe_response_xml()),
    ])
    .await;
    assert!(matches!(session.next().await, Some(E::Established)));
    assert!(matches!(session.next().await, Some(E::Failed(e)) if e.recovery().is_terminal()));
    assert!(session.next().await.is_none());
    let bodies: Vec<_> = std::iter::from_fn(|| requests.try_recv().ok()).collect();
    assert_eq!(bodies.len(), 3);
    assert!(bodies[2].contains("Unsubscribe"));
}

#[tokio::test]
async fn closing_a_metered_view_releases_the_original_sessions_subscription() {
    use bifrost_types::Account;
    let (account, mut session, mut requests) = setup(vec![
        ScriptStep::Respond(subscribe_response_xml("sub-1")),
        ScriptStep::Respond(unsubscribe_response_xml()),
    ])
    .await;
    assert!(matches!(session.next().await, Some(E::Established)));
    let (metered, _) = account.metered();
    drop(session);
    metered.close().await.unwrap();
    assert!(account.ews.ledger.lock().unwrap().entries.is_empty());
    assert!(account.shutdown.is_cancelled());
    let bodies: Vec<_> = std::iter::from_fn(|| requests.try_recv().ok()).collect();
    assert_eq!(bodies.len(), 2);
    assert!(bodies[1].contains("Unsubscribe"));
}
