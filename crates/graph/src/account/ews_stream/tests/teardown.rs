//! Subscribe-failure receipt, Unsubscribe debt retirement and ledger
//! collisions, each driven through the session or the scripted transport.

use super::*;

use bifrost_types::{PushSessionEvent as E, SessionStop};
use std::sync::Arc;

/// Counts the warning `fail_subscribe` logs for a failure nobody read.
#[derive(Clone, Default)]
struct UnreadFailures(Arc<std::sync::atomic::AtomicUsize>);

impl UnreadFailures {
    fn count(&self) -> usize {
        self.0.load(std::sync::atomic::Ordering::SeqCst)
    }
}

impl tracing::field::Visit for UnreadFailures {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" && format!("{value:?}").contains("never read by its session") {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }
}

impl tracing::Subscriber for UnreadFailures {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        event.record(&mut self.clone());
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

fn subscribe_error_xml(code: &str) -> String {
    let xml = subscribe_response_xml("unused").replace(
        r#"ResponseClass="Success">"#,
        &format!(r#"ResponseClass="Error"><m:ResponseCode>{code}</m:ResponseCode>"#),
    );
    xml.replace("<m:SubscriptionId>unused</m:SubscriptionId>", "")
}

fn unsubscribe_error_xml(code: &str) -> String {
    unsubscribe_response_xml()
        .replace(r#"ResponseClass="Success""#, r#"ResponseClass="Error""#)
        .replace("NoError", code)
}

async fn registered() -> GraphAccount {
    let account = GraphAccount::new_for_tests(GraphClient::new("token"), PushMode::EwsStreaming);
    register(&account, "h", vec![ews_scope("rest", "ews")]).await;
    account
}

/// A session parked on a Subscribe whose failure is then sent into its
/// handoff, and which is dropped without being polled again: the send
/// succeeded but nobody read it, so the task logs it. A task that took a
/// successful send as receipt would stay silent.
#[tokio::test]
async fn a_failure_sent_to_a_session_dropped_unread_is_logged() {
    use bifrost_types::Account;
    let log = UnreadFailures::default();
    let _subscriber = tracing::subscriber::set_default(log.clone());
    let account = registered().await;
    let ready = Arc::new(tokio::sync::Notify::new());
    let (transport, mut requests) = scripted(vec![ScriptStep::Delayed(
        Arc::clone(&ready),
        subscribe_error_xml("ErrorServerBusy"),
    )]);
    let mut session = ews_session(account.clone(), Arc::new(transport), SessionStop::never());
    {
        let mut next = Box::pin(session.next());
        assert!(futures::poll!(&mut next).is_pending());
    }
    assert!(requests.recv().await.unwrap().contains("<m:Subscribe>"));
    ready.notify_one();
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
    // `fail_subscribe` frees the turn and sends with no await between, so a
    // free turn proves the send already succeeded into the live session.
    assert!(
        account.ews.subscribe_turn.try_lock().is_ok(),
        "the failure was sent before the session went away"
    );
    assert_eq!(log.count(), 0, "sent, not yet known unread");
    drop(session);
    account.close().await.unwrap();
    assert_eq!(log.count(), 1);
}

/// The control: a failure the session took and acked is not logged.
#[tokio::test]
async fn a_failure_the_session_read_is_not_logged() {
    use bifrost_types::Account;
    let log = UnreadFailures::default();
    let _subscriber = tracing::subscriber::set_default(log.clone());
    let account = registered().await;
    let (transport, _requests) = scripted(vec![ScriptStep::Respond(subscribe_error_xml(
        "ErrorServerBusy",
    ))]);
    let mut session = ews_session(account.clone(), Arc::new(transport), SessionStop::never());
    assert!(matches!(session.next().await, Some(E::Failed(_))));
    account.close().await.unwrap();
    assert_eq!(log.count(), 0);
}

/// A Subscribe failure already queued in the handoff when stop wins is
/// still delivered: the stopping session drains it, acks it in the same
/// step, and yields it instead of `Stopped`; the task then logs nothing.
#[tokio::test]
async fn a_failure_queued_when_stop_wins_is_delivered_and_acked() {
    use bifrost_types::Account;
    let log = UnreadFailures::default();
    let _subscriber = tracing::subscriber::set_default(log.clone());
    let account = registered().await;
    let ready = Arc::new(tokio::sync::Notify::new());
    let (transport, mut requests) = scripted(vec![ScriptStep::Delayed(
        Arc::clone(&ready),
        subscribe_error_xml("ErrorServerBusy"),
    )]);
    let (stopper, stop) = SessionStop::pair();
    let mut session = ews_session(account.clone(), Arc::new(transport), stop);
    let mut next = Box::pin(session.next());
    assert!(futures::poll!(&mut next).is_pending());
    assert!(requests.recv().await.unwrap().contains("<m:Subscribe>"));
    ready.notify_one();
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
    // Stop and poll in one scheduling step, before the task runs again.
    stopper.stop();
    let futures::task::Poll::Ready(item) = futures::poll!(&mut next) else {
        panic!("the stopping session drains synchronously");
    };
    assert!(matches!(item, Some(E::Failed(_))), "{item:?}");
    drop(next);
    drop(session);
    account.close().await.unwrap();
    assert_eq!(log.count(), 0);
}

/// An Unsubscribe Exchange answers `ErrorSubscriptionNotFound` retires the
/// id; a transient failure keeps it as debt the next close retries (the
/// control). A third close sends nothing: the script would panic.
#[tokio::test]
async fn an_unsubscribe_answered_not_found_retires_the_id() {
    use bifrost_types::Account;
    use futures::FutureExt;
    let account = GraphAccount::new_for_tests(GraphClient::new("token"), PushMode::EwsStreaming);
    let (transport, mut requests) = scripted(vec![
        ScriptStep::Respond(unsubscribe_error_xml("ErrorServerBusy")),
        ScriptStep::Respond(unsubscribe_error_xml("ErrorSubscriptionNotFound")),
    ]);
    let transport = Arc::new(transport);
    let releaser: EwsReleaser = Arc::new(move |id| {
        let transport = Arc::clone(&transport);
        async move { unsubscribe(transport.as_ref(), &id).await }.boxed()
    });
    account.ews.ledger.lock().unwrap().entries.insert(
        "gone".into(),
        EwsEntry {
            state: EwsEntryState::Live,
            releaser,
        },
    );
    account.close().await.unwrap();
    assert_eq!(
        account.ews.orphans(),
        ["gone"],
        "a busy server keeps the debt"
    );
    account.close().await.unwrap();
    assert!(account.ews.ledger.lock().unwrap().entries.is_empty());
    account.close().await.unwrap();
    let bodies: Vec<_> = std::iter::from_fn(|| requests.try_recv().ok()).collect();
    assert_eq!(bodies.len(), 2);
}

/// The same not-found code read out of a MIXED Unsubscribe answer (a success
/// result beside it) is not one sound outcome: the id stays debt.
#[tokio::test]
async fn a_not_found_in_a_mixed_unsubscribe_answer_keeps_the_debt() {
    use bifrost_types::Account;
    use futures::FutureExt;
    let account = GraphAccount::new_for_tests(GraphClient::new("token"), PushMode::EwsStreaming);
    let error = unsubscribe_error_xml("ErrorSubscriptionNotFound");
    let error_message = &error[error.find("<m:UnsubscribeResponseMessage").unwrap()
        ..error.find("</m:ResponseMessages>").unwrap()];
    let mixed = unsubscribe_response_xml().replace(
        "</m:ResponseMessages>",
        &format!("{error_message}</m:ResponseMessages>"),
    );
    let (transport, _requests) = scripted(vec![ScriptStep::Respond(mixed)]);
    let transport = Arc::new(transport);
    let releaser: EwsReleaser = Arc::new(move |id| {
        let transport = Arc::clone(&transport);
        async move { unsubscribe(transport.as_ref(), &id).await }.boxed()
    });
    account.ews.ledger.lock().unwrap().entries.insert(
        "maybe".into(),
        EwsEntry {
            state: EwsEntryState::Live,
            releaser,
        },
    );
    account.close().await.unwrap();
    assert_eq!(account.ews.orphans(), ["maybe"]);
}

/// The same, through the releaser a real Subscribe records: a session's id
/// answered with a mixed not-found Unsubscribe stays debt. A releaser wired
/// back to the general executor scan would read the error and retire it.
#[tokio::test]
async fn a_sessions_own_release_reads_the_unsubscribe_strictly() {
    use bifrost_types::Account;
    let account = registered().await;
    let error = unsubscribe_error_xml("ErrorSubscriptionNotFound");
    let error_message = &error[error.find("<m:UnsubscribeResponseMessage").unwrap()
        ..error.find("</m:ResponseMessages>").unwrap()];
    let mixed = unsubscribe_response_xml().replace(
        "</m:ResponseMessages>",
        &format!("{error_message}</m:ResponseMessages>"),
    );
    let (transport, mut requests) = scripted(vec![
        ScriptStep::Respond(subscribe_response_xml("sub-1")),
        ScriptStep::Respond(mixed),
    ]);
    let mut session = ews_session(account.clone(), Arc::new(transport), SessionStop::never());
    assert!(matches!(session.next().await, Some(E::Established)));
    drop(session);
    account.close().await.unwrap();
    assert_eq!(account.ews.orphans(), ["sub-1"]);
    let bodies: Vec<_> = std::iter::from_fn(|| requests.try_recv().ok()).collect();
    assert_eq!(bodies.len(), 2, "{bodies:?}");
    assert!(bodies[0].starts_with(RAW) && bodies[0].contains("<m:Subscribe>"));
    assert!(
        bodies[1].starts_with(RAW)
            && bodies[1].contains("<m:Unsubscribe>")
            && bodies[1].contains("sub-1"),
        "the Unsubscribe skips the general executor scan: {}",
        bodies[1]
    );
}

/// A Subscribe success naming an id the ledger already holds (here an
/// orphan whose release keeps failing) did not acquire it: the session
/// fails, and the orphan keeps its own entry and disposition.
#[tokio::test]
async fn a_subscribe_naming_an_id_already_held_leaves_the_incumbent_alone() {
    use futures::FutureExt;
    let account = registered().await;
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let count = Arc::clone(&calls);
    let fail: EwsReleaser = Arc::new(move |_| {
        count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        async { Err(EwsError::Internal("still failing".into())) }.boxed()
    });
    account.ews.ledger.lock().unwrap().entries.insert(
        "old".into(),
        EwsEntry {
            state: EwsEntryState::Orphaned,
            releaser: fail,
        },
    );
    let (transport, mut requests) =
        scripted(vec![ScriptStep::Respond(subscribe_response_xml("old"))]);
    let mut session = ews_session(account.clone(), Arc::new(transport), SessionStop::never());
    assert!(matches!(session.next().await, Some(E::Failed(_))));
    assert_eq!(account.ews.orphans(), ["old"]);
    let bodies: Vec<_> = std::iter::from_fn(|| requests.try_recv().ok()).collect();
    assert_eq!(bodies.len(), 1, "no Unsubscribe on the incumbent's behalf");
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        calls.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "only the pre-Subscribe orphan retry, no release on the answer's behalf"
    );
}
