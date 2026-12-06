use std::collections::HashSet;
#[cfg(test)]
use std::time::Duration;

use bifrost_types::{
    AccountOperation, CursorScope, DiagnosticText, HintPayload, InvalidationHint, PushSource,
};
use futures::StreamExt;

#[cfg(test)]
use crate::ews::streaming::{
    EwsStreamingEventType, find_frame_end, find_frame_start, local_name,
    parse_streaming_notifications,
};
use crate::ews::streaming::{
    EwsStreamingNotification, StreamingFrameDecoder, build_get_streaming_events_request,
    build_subscribe_request, build_unsubscribe_request, notifications_from_streaming_frame,
    parse_subscribe_response,
};
use crate::ews::{EwsClient, EwsError, EwsExecute, EwsHeaders};

use super::GraphAccount;
use super::graph_error::{GraphErrorContext, ews_error_to_account_error};
use super::push::EwsSubscriptionScope;

pub(crate) type EwsReleaser = std::sync::Arc<
    dyn Fn(String) -> futures::future::BoxFuture<'static, Result<(), EwsError>> + Send + Sync,
>;
type Completion = futures::future::Shared<futures::future::BoxFuture<'static, ()>>;
#[derive(Default)]
struct EwsLedger {
    retired: bool,
    entries: std::collections::HashMap<String, EwsEntry>,
}
struct EwsEntry {
    state: EwsEntryState,
    releaser: EwsReleaser,
}
enum EwsEntryState {
    Live,
    Orphaned,
    Releasing(Completion),
}

type EwsRegistrations =
    std::collections::HashMap<bifrost_types::SubscriptionHandle, super::push::EwsSubscriptionState>;

/// Owns EWS registrations, their wakeup generation and server release state.
/// Clones share all mutable state, including metered account views.
#[derive(Clone)]
pub(crate) struct EwsRegistry {
    registrations: std::sync::Arc<tokio::sync::RwLock<EwsRegistrations>>,
    topology: std::sync::Arc<tokio::sync::watch::Sender<u64>>,
    ledger: std::sync::Arc<std::sync::Mutex<EwsLedger>>,
    withdrawn: std::sync::Arc<std::sync::Mutex<HashSet<CursorScope>>>,
    /// One Subscribe at a time per account, held from the request through
    /// its disposition (handed to a session, or released). A session dropped
    /// while its Subscribe is in flight frees the lane lease at once; without
    /// this, its replacement's Subscribe would stack beside the abandoned one
    /// and, repeated, burn Exchange's per-mailbox streaming subscription cap.
    subscribe_turn: std::sync::Arc<tokio::sync::Mutex<()>>,
}
impl Default for EwsRegistry {
    fn default() -> Self {
        Self {
            registrations: std::sync::Arc::default(),
            topology: std::sync::Arc::new(tokio::sync::watch::Sender::new(0)),
            ledger: std::sync::Arc::default(),
            withdrawn: std::sync::Arc::default(),
            subscribe_turn: std::sync::Arc::default(),
        }
    }
}
impl EwsRegistry {
    pub(crate) async fn register(
        &self,
        shutdown: &tokio_util::sync::CancellationToken,
        handle: bifrost_types::SubscriptionHandle,
        scopes: Vec<EwsSubscriptionScope>,
    ) -> bool {
        let mut registrations = self.registrations.write().await;
        if shutdown.is_cancelled() {
            return false;
        }
        registrations.insert(handle, super::push::EwsSubscriptionState { scopes });
        drop(registrations);
        // No await after commit. Observe topology before reading the scope
        // union so registration between that read and a wait cannot be lost.
        self.topology.send_modify(|n| *n = n.wrapping_add(1));
        true
    }
    pub(crate) async fn remove(&self, handle: &bifrost_types::SubscriptionHandle) {
        let removed = self.registrations.write().await.remove(handle).is_some();
        if removed {
            self.topology.send_modify(|n| *n = n.wrapping_add(1));
        }
    }
    fn topology(&self) -> tokio::sync::watch::Receiver<u64> {
        self.topology.subscribe()
    }
    pub(crate) fn set_scope_withdrawn(&self, scope: &CursorScope, withdrawn: bool) {
        let mut scopes = self.withdrawn.lock().expect("EWS withdrawn scopes lock");
        let changed = if withdrawn {
            scopes.insert(scope.clone())
        } else {
            scopes.remove(scope)
        };
        if changed {
            self.topology.send_modify(|n| *n = n.wrapping_add(1));
        }
    }

    async fn active_scopes(&self) -> Vec<EwsSubscriptionScope> {
        let states = self.registrations.read().await;
        let withdrawn = self.withdrawn.lock().expect("EWS withdrawn scopes lock");
        dedupe_by_ews_folder(
            states
                .values()
                .flat_map(|s| s.scopes.iter())
                .filter(|s| !withdrawn.contains(&s.scope)),
        )
    }
    async fn scopes_for_folder(&self, folder: &str) -> Vec<CursorScope> {
        let states = self.registrations.read().await;
        let withdrawn = self.withdrawn.lock().expect("EWS withdrawn scopes lock");
        unique_scopes_for_folder(
            states
                .values()
                .flat_map(|s| s.scopes.iter())
                .filter(|s| !withdrawn.contains(&s.scope)),
            folder,
        )
    }
    fn record(&self, id: String, releaser: EwsReleaser) -> bool {
        let mut ledger = self.ledger.lock().expect("EWS ledger lock");
        ledger.entries.insert(
            id,
            EwsEntry {
                state: EwsEntryState::Live,
                releaser,
            },
        );
        ledger.retired
    }
    fn orphans(&self) -> Vec<String> {
        self.ledger
            .lock()
            .expect("EWS ledger lock")
            .entries
            .iter()
            .filter(|(_, e)| matches!(e.state, EwsEntryState::Orphaned))
            .map(|(id, _)| id.clone())
            .collect()
    }
    /// Every id not held live by a session: orphaned, or with a release in
    /// flight.
    fn unheld(&self) -> Vec<String> {
        self.ledger
            .lock()
            .expect("EWS ledger lock")
            .entries
            .iter()
            .filter(|(_, e)| !matches!(e.state, EwsEntryState::Live))
            .map(|(id, _)| id.clone())
            .collect()
    }
    fn orphan(&self, id: &str) {
        let mut ledger = self.ledger.lock().expect("EWS ledger lock");
        if let Some(entry) = ledger.entries.get_mut(id)
            && matches!(entry.state, EwsEntryState::Live)
        {
            entry.state = EwsEntryState::Orphaned;
        }
    }
    #[cfg(test)]
    pub(crate) fn registrations_for_tests(&self) -> &tokio::sync::RwLock<EwsRegistrations> {
        &self.registrations
    }
    #[cfg(test)]
    pub(crate) fn topology_for_tests(&self) -> &tokio::sync::watch::Sender<u64> {
        &self.topology
    }
    pub(crate) fn release(&self, tasks: &super::push_tasks::PushTasks, id: &str) -> Completion {
        use futures::FutureExt;
        let mut ledger = self.ledger.lock().expect("EWS ledger lock");
        let Some(entry) = ledger.entries.get_mut(id) else {
            return futures::future::ready(()).boxed().shared();
        };
        if let EwsEntryState::Releasing(done) = &entry.state {
            return done.clone();
        }
        let releaser = std::sync::Arc::clone(&entry.releaser);
        let id = id.to_owned();
        let owner = self.clone();
        let (tx, rx) = futures::channel::oneshot::channel();
        let done = async move {
            let _ = rx.await;
        }
        .boxed()
        .shared();
        entry.state = EwsEntryState::Releasing(done.clone());
        let task = tokio::spawn(async move {
            let result = releaser(id.clone()).await;
            let mut ledger = owner.ledger.lock().expect("EWS ledger lock");
            // A subscription ownership denial is terminal for this account.
            // A later session must not keep retrying the same release.
            let denied = matches!(
                &result,
                Err(EwsError::SoapFault {
                    code: crate::ews::SoapFaultCode::ErrorSubscriptionAccessDenied,
                    ..
                })
            );
            if result.is_ok() || denied || ledger.retired {
                ledger.entries.remove(&id);
            } else if let Some(entry) = ledger.entries.get_mut(&id) {
                entry.state = EwsEntryState::Orphaned;
            }
            if let Err(error) = result {
                tracing::debug!(?error, "EWS Unsubscribe failed");
            }
            let _ = tx.send(());
        });
        // Ledger -> task registry is the lock order. Publish the handle before
        // close can observe Releasing, so a claimed release cannot slip between
        // its ledger snapshot and its task join.
        tasks.track(task);
        drop(ledger);
        done
    }
    pub(crate) fn retire(&self, tasks: &super::push_tasks::PushTasks) {
        let ids = {
            let mut ledger = self.ledger.lock().expect("EWS ledger lock");
            ledger.retired = true;
            ledger.entries.keys().cloned().collect::<Vec<_>>()
        };
        for id in ids {
            drop(self.release(tasks, &id));
        }
    }
}
struct LiveSubscription {
    account: GraphAccount,
    id: String,
}
impl Drop for LiveSubscription {
    fn drop(&mut self) {
        self.account.ews.orphan(&self.id);
    }
}

pub(crate) fn streaming_session(
    account: GraphAccount,
    stop: bifrost_types::SessionStop,
) -> bifrost_types::AccountStream<bifrost_types::PushSessionEvent> {
    let Some(net) = account.mailboxes.primary().account_net() else {
        return Box::pin(futures::stream::once(async {
            bifrost_types::PushSessionEvent::Failed(ews_error_to_account_error(
                EwsError::Internal("EWS session has no attached account transport".into()),
                GraphErrorContext::ews(AccountOperation::PushStream),
            ))
        }));
    };
    let ews = std::sync::Arc::new(EwsClient::new(
        net,
        account.mailboxes.primary().ews_url(),
        account.mailboxes.primary().outlook_auth(),
    ));
    ews_session(account, ews, stop)
}

fn ews_session<E: EwsExecute + Send + Sync + 'static>(
    account: GraphAccount,
    ews: std::sync::Arc<E>,
    stop: bifrost_types::SessionStop,
) -> bifrost_types::AccountStream<bifrost_types::PushSessionEvent> {
    use bifrost_types::{PushSessionEnd as End, PushSessionEvent as E};
    Box::pin(async_stream::stream! {
        let Some(_lease) = account.push_lease.try_claim() else { yield E::Failed(bifrost_types::push_lane_contract_error(bifrost_types::Protocol::Ews, bifrost_types::PushLane(0), "already driven")); return; };
        let orphans = account.ews.orphans();
        for id in orphans { drop(account.ews.release(&account.push_tasks, &id)); }
        let mut topology = account.ews.topology();
        // Park until something is registered. The Subscribe task re-reads the
        // union once it holds the subscribe turn, which it may wait for.
        loop {
            topology.borrow_and_update();
            if !account.ews.active_scopes().await.is_empty() { break; }
            tokio::select! { () = stop.stopped() => { yield E::Ended(End::Stopped); return; }, () = account.shutdown.cancelled() => { yield E::Ended(End::Stopped); return; }, _ = topology.changed() => {} }
        }
        // The Subscribe runs in an account-owned task admitted through the
        // push registry (see `subscribe_task`), so `close()` waits for it and
        // for the release of an answer nobody can use. Refused once close
        // has sealed the account.
        let (answer_tx, answer_rx) = tokio::sync::oneshot::channel();
        let (ack_tx, ack_rx) = tokio::sync::oneshot::channel::<()>();
        let task = subscribe_task(account.clone(), std::sync::Arc::clone(&ews), stop.clone(), answer_tx, ack_rx);
        if !account.push_tasks.admit(move || tokio::spawn(task)) { yield E::Ended(End::Stopped); return; }
        // Stop and close need not wait for the answer: the task owns it, and
        // releases it when this side is gone. Both handoff ends are dropped
        // BEFORE the terminal yield: a caller may hold the ended stream
        // without polling it again, and an answer queued in the receiver
        // must not wait on that caller to be released.
        // Biased: a stop or close already pending wins over a queued answer,
        // so the session never waits on a cleanup the task owns anyway.
        let mut answer_rx = answer_rx;
        let answer = tokio::select! {
            biased;
            () = stop.stopped() => None,
            () = account.shutdown.cancelled() => None,
            answer = &mut answer_rx => Some(answer),
        };
        let Some(answer) = answer else {
            drop(ack_tx);
            // A Subscribe failure already queued is still evidence the caller
            // needs (an uncertain one may have left a subscription nobody
            // can name); anything else queued dies with the receiver, and
            // the task releases an id it handed over unacked.
            // Close first: a send racing this drain is then either seen
            // here or rejected, which makes the task log it.
            answer_rx.close();
            let queued = answer_rx.try_recv();
            drop(answer_rx);
            if let Ok(SubscribeAnswer::Failed(e)) = queued { yield E::Failed(ews_error_to_account_error(e, GraphErrorContext::ews(AccountOperation::PushSubscribe))); return; }
            yield E::Ended(End::Stopped);
            return;
        };
        let id = match answer {
            Ok(SubscribeAnswer::Subscribed(id)) => id,
            Ok(SubscribeAnswer::Stopped) => { yield E::Ended(End::Stopped); return; }
            Ok(SubscribeAnswer::Reconfigure) => { yield E::Ended(End::Reconfigure); return; }
            Ok(SubscribeAnswer::Failed(e)) => { yield E::Failed(ews_error_to_account_error(e, GraphErrorContext::ews(AccountOperation::PushSubscribe))); return; }
            Err(_) => { yield E::Failed(ews_error_to_account_error(EwsError::Internal("the EWS Subscribe task ended without an answer".into()), GraphErrorContext::ews(AccountOperation::PushSubscribe))); return; }
        };
        // Ack in the same synchronous step that took the id, and guard it
        // before the next await: no drop point between "received" and owned.
        let _ = ack_tx.send(());
        let _live = LiveSubscription { account: account.clone(), id: id.clone() };
        if stop.is_stopped() || account.shutdown.is_cancelled() { account.ews.release(&account.push_tasks, &id).await; yield E::Ended(End::Stopped); return; }
        yield E::Established;
        let outcome = 'poll: loop {
            let body = build_get_streaming_events_request(&id, 30);
            let headers = EwsHeaders::default();
            let response = tokio::select! {
                () = stop.stopped() => break E::Ended(End::Stopped),
                () = account.shutdown.cancelled() => break E::Ended(End::Stopped),
                _ = topology.changed() => break E::Ended(End::Reconfigure),
                response = ews.execute_streaming(&body, &headers) => response,
            };
            let mut response = match response { Ok(response) => response, Err(e) => break E::Failed(ews_error_to_account_error(e, GraphErrorContext::ews(AccountOperation::PushStream))) };
            let mut decoder = StreamingFrameDecoder::default();
            loop {
                let chunk = tokio::select! {
                    () = stop.stopped() => break 'poll E::Ended(End::Stopped),
                    () = account.shutdown.cancelled() => break 'poll E::Ended(End::Stopped),
                    _ = topology.changed() => break 'poll E::Ended(End::Reconfigure),
                    chunk = response.next() => chunk,
                };
                let Some(chunk) = chunk else { if decoder.has_partial_frame() { break 'poll E::Ended(End::Lost); } break; };
                let chunk = match chunk { Ok(chunk) => chunk, Err(e) => break 'poll E::Failed(ews_error_to_account_error(e, GraphErrorContext::ews(AccountOperation::PushStream))) };
                let frames = match decoder.push(&chunk) { Ok(frames) => frames, Err(_) => break 'poll E::Ended(End::Lost) };
                for frame in frames {
                    let notifications = match notifications_from_streaming_frame(&frame) {
                        Ok(n) => n,
                        Err(EwsError::MalformedXml(_)) => break 'poll E::Ended(End::Lost),
                        Err(e) => break 'poll E::Failed(ews_error_to_account_error(e, GraphErrorContext::ews(AccountOperation::PushStream))),
                    };
                    for hint in streaming_hints(&account, notifications).await { yield E::Invalidated(hint); }
                }
            }
            yield E::Healthy;
        };
        account.ews.release(&account.push_tasks, &id).await;
        yield outcome;
    })
}

/// What the Subscribe task hands its session.
enum SubscribeAnswer {
    Subscribed(String),
    /// Stop or close won before the session could use a subscription; any
    /// id was released.
    Stopped,
    /// Every registration went away while the task waited for its turn.
    Reconfigure,
    Failed(EwsError),
}

/// The owned half of a session's Subscribe: take the account's subscribe
/// turn, send the request, record the id, and hand it over - or release it
/// when nobody can use it.
///
/// The turn wait yields to shutdown, the session's stop and the session
/// going away, and those are re-checked once the turn is held: that check is
/// the start boundary, after which the task owns the request through its
/// answer and disposition. A Subscribe cannot be abandoned mid-flight, since
/// an unread answer is a subscription nobody can name.
///
/// Disposition of a recorded id, against `close()`: a record before the
/// ledger is retired is in retirement's snapshot, so close releases it; a
/// record after it sees `retired` and this task awaits the release itself.
/// An answer the session never took (it was dropped, or the value died
/// unread) is released here at once, not left orphaned for a next session
/// that may already have scanned.
async fn subscribe_task<E: EwsExecute + Send + Sync + 'static>(
    account: GraphAccount,
    ews: std::sync::Arc<E>,
    stop: bifrost_types::SessionStop,
    mut answer_tx: tokio::sync::oneshot::Sender<SubscribeAnswer>,
    ack_rx: tokio::sync::oneshot::Receiver<()>,
) {
    use futures::FutureExt;
    let turn = std::sync::Arc::clone(&account.ews.subscribe_turn);
    let turn = tokio::select! {
        turn = turn.lock_owned() => Some(turn),
        () = account.shutdown.cancelled() => None,
        () = stop.stopped() => None,
        () = answer_tx.closed() => None,
    };
    let Some(_turn) = turn else {
        let _ = answer_tx.send(SubscribeAnswer::Stopped);
        return;
    };
    // Free the mailbox slots this account no longer holds before taking
    // another: an orphan left after the session's start-of-session scan (an
    // abandoned Subscribe's failed Unsubscribe), and any release still in
    // flight (joined through its shared claim, not sent twice).
    for id in account.ews.unheld() {
        account.ews.release(&account.push_tasks, &id).await;
    }
    // Read the union only now: the turn may have been held by an abandoned
    // Subscribe while registrations changed, and a stale folder list could
    // name a folder that is gone. A change after this read is the session's
    // topology watch's to act on, as before.
    let scopes = account.ews.active_scopes().await;
    // The start boundary: nothing after this check awaits before the request
    // goes out, so stop, close or an abandoned session never meet a fresh
    // Subscribe.
    if account.shutdown.is_cancelled() || stop.is_stopped() || answer_tx.is_closed() {
        let _ = answer_tx.send(SubscribeAnswer::Stopped);
        return;
    }
    if scopes.is_empty() {
        let _ = answer_tx.send(SubscribeAnswer::Reconfigure);
        return;
    }
    let id = match subscribe(ews.as_ref(), &scopes).await {
        Ok(id) => id,
        Err(error) => {
            // A session that stopped meanwhile cannot surface the failure; an
            // uncertain one may have left a subscription whose id nobody
            // read, so it is logged rather than dropped silently.
            if let Err(SubscribeAnswer::Failed(error)) =
                answer_tx.send(SubscribeAnswer::Failed(error))
            {
                let error = ews_error_to_account_error(
                    error,
                    GraphErrorContext::ews(AccountOperation::PushSubscribe),
                );
                let telemetry = error.telemetry_fields();
                tracing::warn!(
                    target: "bifrost_graph::push",
                    message_key = telemetry.message_key,
                    recovery = telemetry.recovery_discriminant,
                    "an EWS Subscribe failed after its session stopped; \
                     an uncertain one may have left an unreadable subscription"
                );
            }
            return;
        }
    };
    let transport = std::sync::Arc::clone(&ews);
    let releaser: EwsReleaser = std::sync::Arc::new(move |id| {
        let transport = std::sync::Arc::clone(&transport);
        async move {
            transport
                .execute(
                    &build_unsubscribe_request(&id),
                    &EwsHeaders::default(),
                    bifrost_net::ReplayPolicy::Idempotent,
                )
                .await
                .map(|_| ())
        }
        .boxed()
    });
    let retired = account.ews.record(id.clone(), releaser);
    if retired || stop.is_stopped() || account.shutdown.is_cancelled() {
        account.ews.release(&account.push_tasks, &id).await;
        let _ = answer_tx.send(SubscribeAnswer::Stopped);
        return;
    }
    if answer_tx
        .send(SubscribeAnswer::Subscribed(id.clone()))
        .is_err()
    {
        account.ews.release(&account.push_tasks, &id).await;
        return;
    }
    let received = tokio::select! {
        biased;
        ack = ack_rx => ack.is_ok(),
        // Recorded before retirement, so `close()` releases it; a session
        // that took it releases it too, through the same claim.
        () = account.shutdown.cancelled() => return,
        // A stopped session may be kept unpolled: release rather than wait
        // on it. If it later takes the id it sees the stop and releases
        // through the same claim.
        () = stop.stopped() => false,
    };
    if !received {
        account.ews.release(&account.push_tasks, &id).await;
    }
}

async fn subscribe<E: EwsExecute>(
    ews: &E,
    scopes: &[EwsSubscriptionScope],
) -> Result<String, EwsError> {
    let body = build_subscribe_request(scopes.iter().map(|scope| scope.ews_folder_id.as_str()));
    let xml = ews
        .execute(
            &body,
            &EwsHeaders::default(),
            bifrost_net::ReplayPolicy::Never,
        )
        .await?;
    let subscriptions = parse_subscribe_response(&xml)
        .map_err(|error| EwsError::MalformedXml(DiagnosticText::support_only(error)))?;
    subscriptions.into_iter().next().ok_or_else(|| {
        EwsError::MalformedXml(DiagnosticText::support_only(
            "EWS Subscribe returned no StreamingSubscription".to_string(),
        ))
    })
}

async fn streaming_hints(
    account: &GraphAccount,
    notifications: Vec<EwsStreamingNotification>,
) -> Vec<InvalidationHint> {
    let mut hints = Vec::new();
    for notification in notifications {
        let payloads = match notification.parent_folder_id.as_deref() {
            Some(folder_id) => {
                let scopes = scopes_for_folder(account, folder_id).await;
                if scopes.is_empty() {
                    vec![HintPayload::Unknown]
                } else {
                    scopes
                        .into_iter()
                        .map(HintPayload::SpecificCursorScope)
                        .collect()
                }
            }
            None => vec![HintPayload::Unknown],
        };
        for payload in payloads {
            hints.push(InvalidationHint {
                source: PushSource::EwsStreaming,
                payload,
            });
        }
    }
    hints
}

/// The union a session subscribes to. The session inlines this read (see
/// `ews_session`); this wrapper exists for tests that only want the union.
#[cfg(test)]
async fn active_ews_scopes(account: &GraphAccount) -> Vec<EwsSubscriptionScope> {
    account.ews.active_scopes().await
}

/// The union of every handle's registrations, one entry per EWS folder.
///
/// `build_subscribe_request` emits one `<t:FolderId>` per entry, and the
/// same folder can be registered more than once (two `push_subscribe`
/// calls over overlapping scopes, or two `FolderType` scopes differing
/// only in `ObjectType` - the translation request already collapses those
/// onto one `ewsId`). A repeated `FolderId` in a Subscribe body is
/// something EWS may accept, ignore, or reject the whole subscription
/// over; nothing here can find out, so the body simply never contains one.
/// Which registration survives is immaterial - only `ews_folder_id` is
/// read from it.
///
/// Pure over the scope registrations so the rule is pinnable without a
/// live client.
fn dedupe_by_ews_folder<'a>(
    scopes: impl Iterator<Item = &'a EwsSubscriptionScope>,
) -> Vec<EwsSubscriptionScope> {
    let mut seen: HashSet<&str> = HashSet::new();
    let mut deduped = Vec::new();
    for scope in scopes {
        if seen.insert(scope.ews_folder_id.as_str()) {
            deduped.push(scope.clone());
        }
    }
    deduped
}

async fn scopes_for_folder(account: &GraphAccount, folder_id: &str) -> Vec<CursorScope> {
    account.ews.scopes_for_folder(folder_id).await
}

/// Every DISTINCT cursor scope registered against `folder_id`, in
/// first-seen order.
///
/// Fan-out is per scope, not per registration: one EWS folder can back
/// several scopes (a `FolderType` per `ObjectType` over one container),
/// and each of those needs its own invalidation because each owns its own
/// delta cursor. The SAME scope reaching us twice is a different story -
/// two handles registering overlapping scopes, or one request naming a
/// scope twice - and every repeat costs the reconciler another full
/// `changes_stream` run over a scope it is already reconciling. Distinct
/// scopes are kept; equal ones collapse.
///
/// Pure over the scope registrations so the routing rule is pinnable
/// without a live client.
fn unique_scopes_for_folder<'a>(
    scopes: impl Iterator<Item = &'a EwsSubscriptionScope>,
    folder_id: &str,
) -> Vec<CursorScope> {
    let mut seen: HashSet<&CursorScope> = HashSet::new();
    let mut routed = Vec::new();
    for scope in scopes {
        if scope.ews_folder_id == folder_id && seen.insert(&scope.scope) {
            routed.push(scope.scope.clone());
        }
    }
    routed
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod replay_tests;
