use std::collections::HashSet;
#[cfg(test)]
use std::time::Duration;

use bifrost_types::{
    AccountError, AccountOperation, CursorScope, DiagnosticText, HintPayload, InvalidationHint,
    PushSource,
};
use futures::StreamExt;

use crate::ews::single_result::{SingleResultOp, interpret_single_result};
#[cfg(test)]
use crate::ews::streaming::{
    EwsStreamingEventType, find_frame_end, find_frame_start, local_name,
    parse_streaming_notifications,
};
use crate::ews::streaming::{
    EwsStreamingNotification, StreamingFrameDecoder, build_get_streaming_events_request,
    build_subscribe_request, build_unsubscribe_request, notifications_from_streaming_frame,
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
    next_claim: u64,
}
struct EwsEntry {
    state: EwsEntryState,
    releaser: EwsReleaser,
}
enum EwsEntryState {
    Live,
    Orphaned,
    /// A release attempt is in flight; `claim` identifies it, so only that
    /// attempt settles the entry.
    Releasing {
        claim: u64,
        done: Completion,
    },
}

/// Who is asking for a release, which decides whether it may start a fresh
/// Unsubscribe once the account is closing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReleaseAuthority {
    /// Work `close()` already counts: the retirement root, and a Subscribe
    /// task disposing of ids it recorded itself. Always starts the release,
    /// tracked as a child.
    Counted,
    /// A session stream. It is nobody's counted child, so a fresh attempt
    /// must pass admission; once the account is sealed it only joins an
    /// attempt in flight and leaves the id to retirement.
    Session,
}

/// A claimed Unsubscribe. Settles its ledger entry through `settle`. If the
/// task panicked or was dropped before its first poll, dropping the claim
/// fires every joiner's completion WITHOUT touching the ledger: a runtime
/// that refuses a spawn drops the future inside `tokio::spawn`, which
/// `release` calls under the ledger lock, so taking the lock there would
/// deadlock. The entry is left `Releasing` with a completed completion, which
/// `release` treats as `Orphaned` (still debt a later Subscribe or close
/// retries).
struct ReleaseClaim {
    owner: EwsRegistry,
    id: String,
    claim: u64,
    done: Option<futures::channel::oneshot::Sender<()>>,
}

impl ReleaseClaim {
    fn settle(mut self, result: &Result<(), EwsError>) {
        let Some(done) = self.done.take() else {
            return;
        };
        // Two answers end the debt without a success: an ownership denial
        // (terminal for this account), and Exchange saying the subscription
        // is gone (`ErrorSubscriptionNotFound` / `ErrorSubscriptionUnsubscribed`),
        // which every later Subscribe and close would otherwise retry, one
        // request against the mailbox's EWS budget each time, forever. The
        // releaser only lets either code through when it came from one sound
        // Unsubscribe outcome (see `unsubscribe`).
        //
        // Retiring on not-found is a client policy, not proof: Microsoft
        // documents a wrong-backend `ErrorSubscriptionNotFound` for requests
        // sent without streaming affinity (the backend cookie Exchange
        // returns, which `X-AnchorMailbox` alone does not give), and this
        // client keeps no affinity. Misjudged, the subscription lives to its
        // own idle timeout (about half an hour without a GetStreamingEvents),
        // which an Outlook user never sees; retried forever, a gone id costs
        // the mailbox's throttle budget for as long as the account is open.
        // `ErrorInvalidSubscription` is NOT retired: Exchange also answers it
        // across a server restart. Nothing bounds the retries of an id that
        // keeps failing any other way (a salvaged id Exchange answers with an
        // unclassified fault stays debt like any other).
        let retire = matches!(
            result,
            Err(EwsError::SoapFault {
                code: crate::ews::SoapFaultCode::ErrorSubscriptionAccessDenied
                    | crate::ews::SoapFaultCode::ErrorSubscriptionNotFound,
                ..
            })
        );
        {
            let mut ledger = self.owner.ledger.lock().expect("EWS ledger lock");
            let current = ledger.entries.get(&self.id).is_some_and(|entry| {
                matches!(entry.state, EwsEntryState::Releasing { claim, .. } if claim == self.claim)
            });
            if current {
                // Any other failure keeps the id as an orphan, retired ledger
                // or not: the mailbox slot is still held, and an Outlook user
                // removing or reopening the account expects the next close
                // (which re-runs retirement) to try again, not the id to be
                // forgotten while Exchange keeps it until it times out.
                if result.is_ok() || retire {
                    ledger.entries.remove(&self.id);
                } else if let Some(entry) = ledger.entries.get_mut(&self.id) {
                    entry.state = EwsEntryState::Orphaned;
                }
            }
        }
        let _ = done.send(());
    }
}

impl Drop for ReleaseClaim {
    fn drop(&mut self) {
        if let Some(done) = self.done.take() {
            let _ = done.send(());
        }
    }
}

/// What `EwsRegistry::record` did with an id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Recorded {
    /// Newly entered `Live`; `retired` says close had already retired the
    /// ledger, so the recorder must release it itself.
    Fresh { retired: bool },
    /// The ledger already held it; nothing changed.
    Incumbent,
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
    /// Record a subscription id a Subscribe returned, unless the ledger
    /// already knows it, in one ledger-lock step.
    ///
    /// Exchange mints a fresh id per subscription, so an answer naming an id
    /// this account already holds (an orphan whose release failed, a live
    /// session's) did not acquire it: that entry is the incumbent's, and is
    /// left exactly as it is - neither reset to `Live`, which would hide its
    /// debt, nor released on this answer's behalf, which could tear down a
    /// subscription a session is using.
    fn record(&self, id: String, releaser: EwsReleaser) -> Recorded {
        let mut ledger = self.ledger.lock().expect("EWS ledger lock");
        let retired = ledger.retired;
        match ledger.entries.entry(id) {
            std::collections::hash_map::Entry::Occupied(_) => Recorded::Incumbent,
            std::collections::hash_map::Entry::Vacant(slot) => {
                slot.insert(EwsEntry {
                    state: EwsEntryState::Live,
                    releaser,
                });
                Recorded::Fresh { retired }
            }
        }
    }
    #[cfg(test)]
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
    pub(crate) fn release(
        &self,
        tasks: &super::push_tasks::PushTasks,
        id: &str,
        authority: ReleaseAuthority,
    ) -> Completion {
        use futures::FutureExt;
        let settled = || futures::future::ready(()).boxed().shared();
        let mut ledger = self.ledger.lock().expect("EWS ledger lock");
        ledger.next_claim += 1;
        let claim = ledger.next_claim;
        let Some(entry) = ledger.entries.get(id) else {
            return settled();
        };
        // A claim whose completion already fired but which never settled the
        // entry was abandoned (its task dropped unrun); it is an orphan.
        if let EwsEntryState::Releasing { done, .. } = &entry.state
            && done.clone().now_or_never().is_none()
        {
            return done.clone();
        }
        let releaser = std::sync::Arc::clone(&entry.releaser);
        let (tx, rx) = futures::channel::oneshot::channel();
        let done = async move {
            let _ = rx.await;
        }
        .boxed()
        .shared();
        let owner = self.clone();
        let id_owned = id.to_owned();
        // The claim is built inside the spawn step and moved into the task
        // before it is spawned, so a task dropped before its first poll still
        // settles it. A spawn step admission refuses is dropped unrun, which
        // touches nothing (it drops only the sender).
        let spawn = move || {
            let settle = ReleaseClaim {
                owner,
                id: id_owned,
                claim,
                done: Some(tx),
            };
            tokio::spawn(bifrost_types::WorkClass::Live.scope(async move {
                let result = releaser(settle.id.clone()).await;
                settle.settle(&result);
                if let Err(error) = result {
                    let error = ews_error_to_account_error(
                        error,
                        GraphErrorContext::ews(AccountOperation::PushUnsubscribe),
                    );
                    let telemetry = error.telemetry_fields();
                    tracing::warn!(
                        target: "bifrost_graph::push",
                        message_key = telemetry.message_key,
                        recovery = telemetry.recovery_discriminant,
                        "an EWS Unsubscribe failed; the subscription stays orphaned for a \
                         later Subscribe or close to retry, unless Exchange denied ownership \
                         or said it is gone"
                    );
                }
            }))
        };
        // Ledger -> task registry is the lock order. The entry is marked
        // Releasing under the same ledger hold that publishes the task, so
        // close cannot observe a claim it has no task to wait for, and the
        // task cannot settle before the mark (settling needs this lock).
        match authority {
            ReleaseAuthority::Counted => tasks.track(spawn()),
            ReleaseAuthority::Session => {
                if !tasks.admit(spawn) {
                    // Sealed: retirement owns this id.
                    return settled();
                }
            }
        }
        if let Some(entry) = ledger.entries.get_mut(id) {
            entry.state = EwsEntryState::Releasing {
                claim,
                done: done.clone(),
            };
        }
        drop(ledger);
        done
    }
    /// Every close re-runs this: a release that failed left its id
    /// `Orphaned`, and this claims it again.
    pub(crate) fn retire(&self, tasks: &super::push_tasks::PushTasks) {
        let ids = {
            let mut ledger = self.ledger.lock().expect("EWS ledger lock");
            ledger.retired = true;
            ledger.entries.keys().cloned().collect::<Vec<_>>()
        };
        for id in ids {
            drop(self.release(tasks, &id, ReleaseAuthority::Counted));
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
    let lease = account.push_lease.clone();
    // Graph declares the single lane 0; push_stream refuses any other first.
    bifrost_types::leased_push_session(
        lease,
        bifrost_types::Protocol::Ews,
        bifrost_types::PushLane(0),
        move || ews_session_body(account, ews, stop),
    )
}

/// The session itself, run under the lane lease `bifrost_types::leased_push_session`
/// holds.
///
/// Orphans left by an earlier session are not released here: a session
/// stream is nobody's counted child, so a poll after `close()` must not start
/// an Unsubscribe close cannot see. The Subscribe task, an admitted producer,
/// releases every unheld id under the subscribe turn before it subscribes.
fn ews_session_body<E: EwsExecute + Send + Sync + 'static>(
    account: GraphAccount,
    ews: std::sync::Arc<E>,
    stop: bifrost_types::SessionStop,
) -> bifrost_types::AccountStream<bifrost_types::PushSessionEvent> {
    use bifrost_types::{PushSessionEnd as End, PushSessionEvent as E};
    Box::pin(async_stream::stream! {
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
        // Push maintenance runs as live work: the caller's class does not
        // cross the spawn, and unclassified work would rank as Interactive.
        if !account.push_tasks.admit(move || tokio::spawn(bifrost_types::WorkClass::Live.scope(task))) { yield E::Ended(End::Stopped); return; }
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
            // A Subscribe failure already queued is still evidence the caller
            // needs (an uncertain one may have left a subscription nobody
            // can name); anything else queued dies with the receiver, and
            // the task releases an id it handed over unacked.
            // Close first: a send racing this drain is then either seen
            // here or rejected, which makes the task log it. The ack end is
            // kept until the drain: a drained failure is acked in the same
            // step that takes it (the task logs one nobody took).
            answer_rx.close();
            let queued = answer_rx.try_recv();
            drop(answer_rx);
            if let Ok(SubscribeAnswer::Failed(e)) = queued {
                let _ = ack_tx.send(());
                yield E::Failed(ews_error_to_account_error(e, GraphErrorContext::ews(AccountOperation::PushSubscribe)));
                return;
            }
            drop(ack_tx);
            yield E::Ended(End::Stopped);
            return;
        };
        let id = match answer {
            Ok(SubscribeAnswer::Subscribed(id)) => id,
            Ok(SubscribeAnswer::Stopped) => { yield E::Ended(End::Stopped); return; }
            Ok(SubscribeAnswer::Reconfigure) => { yield E::Ended(End::Reconfigure); return; }
            Ok(SubscribeAnswer::Failed(e)) => {
                // Taken: acked in the same step, so the task does not log it.
                let _ = ack_tx.send(());
                yield E::Failed(ews_error_to_account_error(e, GraphErrorContext::ews(AccountOperation::PushSubscribe)));
                return;
            }
            Err(_) => { yield E::Failed(ews_error_to_account_error(EwsError::Internal("the EWS Subscribe task ended without an answer".into()), GraphErrorContext::ews(AccountOperation::PushSubscribe))); return; }
        };
        // Ack in the same synchronous step that took the id, and guard it
        // before the next await: no drop point between "received" and owned.
        let _ = ack_tx.send(());
        let _live = LiveSubscription { account: account.clone(), id: id.clone() };
        if stop.is_stopped() || account.shutdown.is_cancelled() { account.ews.release(&account.push_tasks, &id, ReleaseAuthority::Session).await; yield E::Ended(End::Stopped); return; }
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
        account.ews.release(&account.push_tasks, &id, ReleaseAuthority::Session).await;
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
    // Held until this task's disposition is done (dropped at its end), or
    // handed to `fail_subscribe`, which frees it before its receipt wait.
    let Some(turn) = turn else {
        let _ = answer_tx.send(SubscribeAnswer::Stopped);
        return;
    };
    // Free the mailbox slots this account no longer holds before taking
    // another: an orphan (a session dropped holding its id, an abandoned
    // Subscribe's failed Unsubscribe), and any release still in flight
    // (joined through its shared claim, not sent twice). This is the only
    // place an open account retries orphans; it stops claiming old debt once
    // close has begun, which re-runs retirement over every entry itself.
    for id in account.ews.unheld() {
        if account.shutdown.is_cancelled() {
            break;
        }
        account
            .ews
            .release(&account.push_tasks, &id, ReleaseAuthority::Counted)
            .await;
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
    let transport = std::sync::Arc::clone(&ews);
    let releaser: EwsReleaser = std::sync::Arc::new(move |id| {
        let transport = std::sync::Arc::clone(&transport);
        async move { unsubscribe(transport.as_ref(), &id).await }.boxed()
    });
    let id = match subscribe(ews.as_ref(), &scopes).await {
        Ok(id) => id,
        Err(SubscribeFailure { error, ids }) => {
            // Ids a refused response still named are live subscriptions:
            // record every one the ledger did not already hold and claim all
            // their releases before awaiting any, holding the turn until they
            // settle, so the next Subscribe never stacks beside them. An
            // incumbent id is not this answer's to release (see `record`).
            let releases: Vec<Completion> = ids
                .into_iter()
                .filter(|id| {
                    matches!(
                        account
                            .ews
                            .record(id.clone(), std::sync::Arc::clone(&releaser)),
                        Recorded::Fresh { .. }
                    )
                })
                .map(|id| {
                    account
                        .ews
                        .release(&account.push_tasks, &id, ReleaseAuthority::Counted)
                })
                .collect();
            futures::future::join_all(releases).await;
            fail_subscribe(&account, &stop, answer_tx, ack_rx, turn, error).await;
            return;
        }
    };
    let retired = match account
        .ews
        .record(id.clone(), std::sync::Arc::clone(&releaser))
    {
        Recorded::Fresh { retired } => retired,
        Recorded::Incumbent => {
            // A success naming an id this account already holds did not
            // establish this request's coverage; the incumbent entry keeps
            // its own disposition.
            let error = EwsError::MalformedXml(DiagnosticText::support_only(
                "EWS Subscribe named a subscription id this account already holds".to_string(),
            ));
            fail_subscribe(&account, &stop, answer_tx, ack_rx, turn, error).await;
            return;
        }
    };
    if retired || stop.is_stopped() || account.shutdown.is_cancelled() {
        account
            .ews
            .release(&account.push_tasks, &id, ReleaseAuthority::Counted)
            .await;
        let _ = answer_tx.send(SubscribeAnswer::Stopped);
        return;
    }
    if answer_tx
        .send(SubscribeAnswer::Subscribed(id.clone()))
        .is_err()
    {
        account
            .ews
            .release(&account.push_tasks, &id, ReleaseAuthority::Counted)
            .await;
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
        account
            .ews
            .release(&account.push_tasks, &id, ReleaseAuthority::Counted)
            .await;
    }
}

/// Hand a Subscribe failure to the session, and make sure it is not lost.
///
/// A `oneshot` send that succeeds is not receipt: a session dropped after
/// the send but before its next poll discards the value unread. The session
/// therefore acks a failure in the same step it takes it, and this logs the
/// failure whenever no ack arrives (the send failed, the session went away,
/// or stop or close won), so an uncertain Subscribe that may hold a mailbox
/// slot under an unknown id always leaves a trace. A stop racing the session's
/// own drain can log a failure the session also yields; that duplicate is
/// accepted. The subscribe turn is released before the wait: the receipt is
/// diagnostic, and the next Subscribe must not depend on an error being read.
async fn fail_subscribe(
    account: &GraphAccount,
    stop: &bifrost_types::SessionStop,
    answer_tx: tokio::sync::oneshot::Sender<SubscribeAnswer>,
    ack_rx: tokio::sync::oneshot::Receiver<()>,
    turn: tokio::sync::OwnedMutexGuard<()>,
    error: EwsError,
) {
    drop(turn);
    let unread = match answer_tx.send(SubscribeAnswer::Failed(error)) {
        Err(SubscribeAnswer::Failed(error)) => Some(error),
        Err(_) => None,
        Ok(()) => {
            let acked = tokio::select! {
                biased;
                ack = ack_rx => ack.is_ok(),
                () = account.shutdown.cancelled() => false,
                () = stop.stopped() => false,
            };
            if acked {
                return;
            }
            None
        }
    };
    let unread = unread.map(|error| {
        ews_error_to_account_error(
            error,
            GraphErrorContext::ews(AccountOperation::PushSubscribe),
        )
    });
    let telemetry = unread.as_ref().map(AccountError::telemetry_fields);
    tracing::warn!(
        target: "bifrost_graph::push",
        message_key = telemetry.as_ref().map(|t| t.message_key),
        recovery = telemetry.as_ref().map(|t| t.recovery_discriminant),
        "an EWS Subscribe failure was never read by its session; a Subscribe whose \
         answer was lost may hold a streaming subscription nobody can name"
    );
}

/// A Subscribe that did not yield exactly one subscription.
struct SubscribeFailure {
    error: EwsError,
    /// Every distinct subscription id the response named anyway, each a
    /// live subscription the caller must release.
    ids: Vec<String>,
}

impl From<EwsError> for SubscribeFailure {
    fn from(error: EwsError) -> Self {
        Self {
            error,
            ids: Vec::new(),
        }
    }
}

/// One Subscribe request; exactly one subscription id is a success.
///
/// The request is one `StreamingSubscriptionRequest`, which Exchange answers
/// with one subscription. A response naming more than one (or one id twice)
/// is refused rather than half-used: establishing push on the first would
/// claim coverage the response has made ambiguous (the others may cover some
/// of the folders), and an Outlook user is better served by a failed session
/// the engine retries, with polling meanwhile, than by folders that silently
/// never notify. Every id it named is returned for release.
///
/// The answer is read by `single_result`, not by the executor's general
/// scans: those refuse a mixed answer (an error result beside a success
/// naming an id) or a malformed suffix outright, which used to lose the id
/// of a subscription Exchange had created. Now every id closed at the result
/// position is returned with the refusal, whatever else the answer says. A
/// response the transport itself turns into an error (an HTTP error status,
/// a lost connection) still names nothing we can read.
///
/// Streaming subscriptions carry no resume state: the `Watermark` a
/// Subscribe response may include belongs to the pull/push families and
/// cannot be fed back into a `StreamingSubscriptionRequest`, so nothing
/// reads it. Gap coverage is the full reconcile the engine owes at the next
/// session's `Established`.
async fn subscribe<E: EwsExecute>(
    ews: &E,
    scopes: &[EwsSubscriptionScope],
) -> Result<String, SubscribeFailure> {
    let body = build_subscribe_request(scopes.iter().map(|scope| scope.ews_folder_id.as_str()));
    let raw = ews
        .execute_raw(
            &body,
            &EwsHeaders::default(),
            bifrost_net::ReplayPolicy::Never,
        )
        .await?;
    let answer = interpret_single_result(&raw, SingleResultOp::Subscribe);
    let mut distinct: Vec<String> = Vec::new();
    for id in &answer.ids {
        if !distinct.contains(id) {
            distinct.push(id.clone());
        }
    }
    match answer.verdict {
        // A success carries exactly one id occurrence.
        Ok(()) => Ok(distinct.into_iter().next().expect("a success names one id")),
        Err(error) => Err(SubscribeFailure {
            error,
            ids: distinct,
        }),
    }
}

/// One Unsubscribe; its verdict decides whether the id stays debt.
///
/// A code that retires debt (`ReleaseClaim::settle`) counts only when it
/// is the answer's one sound outcome: read from a mixed or truncated answer
/// it may explain the failure, but the only id we could retry must not be
/// forgotten on it, so it is reported as a malformed answer instead.
async fn unsubscribe<E: EwsExecute>(ews: &E, id: &str) -> Result<(), EwsError> {
    let raw = ews
        .execute_raw(
            &build_unsubscribe_request(id),
            &EwsHeaders::default(),
            bifrost_net::ReplayPolicy::Idempotent,
        )
        .await?;
    let answer = interpret_single_result(&raw, SingleResultOp::Unsubscribe);
    match answer.verdict {
        Err(EwsError::SoapFault { code, detail })
            if !answer.sound
                && matches!(
                    code,
                    crate::ews::SoapFaultCode::ErrorSubscriptionAccessDenied
                        | crate::ews::SoapFaultCode::ErrorSubscriptionNotFound
                ) =>
        {
            Err(EwsError::MalformedXml(DiagnosticText::support_only(
                format!(
                    "EWS Unsubscribe answered {code:?} in an answer that is not one sound \
                 outcome: {}",
                    detail.as_str()
                ),
            )))
        }
        verdict => verdict,
    }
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
