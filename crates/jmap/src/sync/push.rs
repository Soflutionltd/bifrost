use crate::core::id::PushState;

use super::error::push_set_error;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bifrost_types::{
    AccountError, AccountFuture, AccountOperation, AccountStream, CursorScope, HintPayload,
    InvalidationHint, ObjectType, PushCapability, PushSource, SubscriptionHandle,
};

use tokio::sync::{Mutex, watch};
use tokio_util::sync::CancellationToken;

use crate::client::Client;
use crate::{DataType, PushBlock, PushObject};

pub(crate) type DataTypeSet = HashSet<DataType>;

pub(crate) struct PushSubscriptions {
    scopes: Mutex<HashMap<SubscriptionHandle, HashSet<CursorScope>>>,
    withdrawn: watch::Sender<HashSet<CursorScope>>,
}

impl PushSubscriptions {
    pub(crate) fn new() -> Self {
        Self {
            scopes: Mutex::new(HashMap::new()),
            withdrawn: watch::Sender::new(HashSet::new()),
        }
    }

    // Keep consumer intent so restoring a cursor brings back its coverage.
    // A synchronous eligibility change wakes the push lane to update the wire.
    pub(crate) fn set_withdrawn(&self, scope: &CursorScope, withdraw: bool) {
        self.withdrawn.send_if_modified(|scopes| {
            if withdraw {
                scopes.insert(scope.clone())
            } else {
                scopes.remove(scope)
            }
        });
    }
}

/// State handles held while a subscription transaction applies and commits a
/// new union. The values retain their independent locks and lifetimes.
pub(crate) struct SubscribeState {
    pub(crate) subscriptions: Arc<PushSubscriptions>,
    pub(crate) enabled: Arc<Mutex<DataTypeSet>>,
    pub(crate) push_state: Arc<Mutex<Option<PushState>>>,
    pub(crate) closed: Arc<AtomicBool>,
}

/// Registry view for push notifications: which JMAP `accountId` is the
/// primary, and which seeded account-level `Folder` cursor scope each
/// foreign (shared/delegate) account's state changes drive.
///
/// RFC 8620 s7.1 keys `StateChange.changed` by `accountId`, so a
/// notification names the account whose state moved. Each foreign account
/// seeds exactly ONE cursor scope (JMAP state is per `(accountId, type)`),
/// so one foreign push is one hint - each slot owns a single scope by
/// construction, never a fanout list. The engine's cursor topology is
/// read from the same registry at attach, so the two views cannot
/// drift within a session; a share granted after open is invisible to
/// both until reopen (the documented foreign-lifecycle limit).
trait RoutingView: Send + Sync {
    fn primary_id(&self) -> &str;
    fn foreign_scope(&self, account: &str) -> Option<&CursorScope>;
}

impl RoutingView for super::registry::Registry {
    fn primary_id(&self) -> &str {
        self.primary.mail.id_str()
    }
    fn foreign_scope(&self, account: &str) -> Option<&CursorScope> {
        self.push_scope(account)
    }
}

#[derive(Clone)]
pub(crate) struct PushRouting {
    registry: Arc<dyn RoutingView>,
}

impl PushRouting {
    pub(crate) fn from_registry(registry: Arc<super::registry::Registry>) -> Self {
        Self { registry }
    }

    #[cfg(test)]
    pub(crate) fn new<'a>(
        primary_account_id: String,
        seed_scopes: impl Iterator<Item = &'a CursorScope>,
    ) -> Self {
        let scopes: Vec<_> = seed_scopes.cloned().collect();
        Self::from_registry(Arc::new(super::registry::test_registry(
            &primary_account_id,
            &scopes,
        )))
    }
}

/// Push state is three values under three locks, and collapsing them into one
/// mutex-protected object was proposed and rejected. Keep the shape.
///
/// The argument for collapsing rested on there being no transaction boundary,
/// and that premise is stale. Subscribe and unsubscribe hold the subscriptions
/// registry, the enabled set and the push position across their sole apply
/// await in ONE lock order (`subscriptions -> enabled -> push_state`) and
/// commit all three only after it succeeds, so cancellation and apply failure
/// mutate nothing; the reader can update the position only after taking that
/// same final guard, so it cannot interleave a new position into an in-flight
/// reconfigure.
///
/// The three also have deliberately different meanings and lifetimes, which a
/// single object would blur rather than encode: the registry is the REQUESTED
/// handle set, `enabled` is the last wire-APPLIED union, and `push_state` is
/// the RFC 8887 position, retained across a non-empty reconfigure and cleared
/// when the union goes empty. Merging their storage would reduce the mutex
/// count without strengthening the existing boundary or capturing those rules
/// in a type, at the price of rewriting test-pinned cancellation and replay
/// machinery with no invariant gap left to close.
pub(crate) struct WsState {
    pub(crate) enabled: Arc<Mutex<DataTypeSet>>,
    pub(crate) push_state: Arc<Mutex<Option<PushState>>>,
    pub(crate) policy: ReconnectPolicy,
    pub(crate) routing: Arc<PushRouting>,
    pub(crate) lease: bifrost_types::LaneLease,
    pub(crate) available: bool,
    teardown_timeout: Duration,
}

// pub: re-exported through crate::sync for AccountFactory reconnect tuning.
#[derive(Debug, Clone, Copy)]
pub struct ReconnectPolicy {
    /// First reconnect delay after a failed push session. Feeds the push
    /// lane's `BackoffPolicy`, which the sync engine applies.
    pub initial: Duration,
    /// Ceiling of that doubling reconnect delay; also feeds the lane policy.
    pub max: Duration,
    /// Upper bound on each pre-read setup await in a push session: the
    /// WebSocket handshake and the push re-enable frame that follows it.
    ///
    /// Neither has a protocol-level deadline, and both can park on a
    /// half-open socket indefinitely. Without a bound a wedged handshake
    /// stalls push for the life of the session without ever ending it,
    /// and a wedged re-enable holds the client's WebSocket sink lock,
    /// blocking every `push_subscribe` caller too. Exceeding the bound
    /// ends the session `Lost`.
    pub connect_timeout: Duration,
    /// How long the read loop tolerates total silence before probing the
    /// link with a WebSocket ping.
    ///
    /// The read loop is where a session spends essentially all of its
    /// life, and JMAP defines no application-level keepalive: on a
    /// half-open TCP connection (NAT or firewall silently dropping state,
    /// the common fate of a long-lived idle WebSocket) the stream never
    /// errors and never closes, so the session parks forever and push is
    /// dead with the engine unable to tell it apart from a quiet mailbox.
    /// A ping after this much silence forces the question; the pong must
    /// then arrive within `connect_timeout` or the session ends `Lost`.
    pub keepalive: Duration,
}

impl Default for ReconnectPolicy {
    fn default() -> Self {
        Self {
            initial: Duration::from_secs(1),
            max: Duration::from_secs(60),
            connect_timeout: Duration::from_secs(30),
            keepalive: Duration::from_secs(120),
        }
    }
}

/// The client operations a push session awaits outside its read loop.
///
/// WebSocket push remains the reqwest production specialization, so this
/// narrow trait makes the session's stop, shutdown and timeout behavior
/// testable without a socket. It carries nothing the session does not
/// already call.
pub(crate) trait PushTransport: Send + Sync + 'static {
    type Stream: futures::Stream<Item = crate::Result<crate::client_ws::WebSocketMessage>>
        + Send
        + Unpin;

    /// Perform the WebSocket handshake and yield the message stream.
    fn connect_push(&self) -> impl Future<Output = crate::Result<Self::Stream>> + Send;

    /// Apply `data_types` as the connection's push subscription.
    ///
    /// Returns the crate error unconverted, because the callers do not all
    /// treat it alike: `unsubscribe` reads a failed sink write as a
    /// completed removal (see there), `subscribe` reports it through
    /// `push_set_error`, and the reader only needs to know it failed.
    fn set_push_data_types(
        &self,
        data_types: &DataTypeSet,
        push_state: Option<PushState>,
    ) -> impl Future<Output = crate::Result<()>> + Send;

    /// Send a WebSocket ping on the current connection.
    ///
    /// The reader's only liveness probe: the answering pong is the sole
    /// evidence a silent connection is still carrying bytes.
    fn ping_push(&self) -> impl Future<Output = crate::Result<()>> + Send;
}

type BoxedWsStream =
    Pin<Box<dyn futures::Stream<Item = crate::Result<crate::client_ws::WebSocketMessage>> + Send>>;

impl PushTransport for Client {
    type Stream = BoxedWsStream;

    async fn connect_push(&self) -> crate::Result<Self::Stream> {
        let stream: Self::Stream = self.connect_ws().await?;
        Ok(stream)
    }

    fn set_push_data_types(
        &self,
        data_types: &DataTypeSet,
        push_state: Option<PushState>,
    ) -> impl Future<Output = crate::Result<()>> + Send {
        apply_push_set(self, data_types, push_state)
    }

    fn ping_push(&self) -> impl Future<Output = crate::Result<()>> + Send {
        self.ws_ping()
    }
}

impl WsState {
    pub(crate) fn new(available: bool, policy: ReconnectPolicy, routing: Arc<PushRouting>) -> Self {
        Self {
            enabled: Arc::new(Mutex::new(HashSet::new())),
            push_state: Arc::new(Mutex::new(None)),
            policy,
            routing,
            lease: bifrost_types::LaneLease::new(),
            available,
            teardown_timeout: policy.connect_timeout,
        }
    }
    pub(crate) fn teardown_timeout(&self) -> Duration {
        self.teardown_timeout
    }
}

pub(crate) fn check_subscribe_available(
    push: PushCapability,
    closed: &AtomicBool,
) -> Result<(), AccountError> {
    if push != PushCapability::InProcess {
        return Err(super::error::unsupported_error(
            AccountOperation::PushSubscribe,
            None,
            bifrost_types::UnsupportedReason::CapabilityUnavailable,
            "JMAP push requires WebSocket subprotocol support",
        ));
    }
    if closed.load(Ordering::Acquire) {
        return Err(super::error::account_closed(
            AccountOperation::PushSubscribe,
        ));
    }
    Ok(())
}

// A handle is present exactly when at least one routed position was accepted.
type SubscribeOutcome = (Option<SubscriptionHandle>, Vec<bool>);

pub(crate) fn subscribe<T: PushTransport>(
    client: T,
    push: PushCapability,
    make_handle: impl FnOnce() -> Result<SubscriptionHandle, AccountError> + Send + 'static,
    scopes: Vec<CursorScope>,
    state: SubscribeState,
) -> AccountFuture<Result<SubscribeOutcome, AccountError>> {
    Box::pin(async move {
        check_subscribe_available(push, &state.closed)?;

        let accepted = scopes
            .iter()
            .map(|scope| data_type_for_scope(scope).is_some())
            .collect::<Vec<_>>();
        let accepted_scopes = scopes
            .into_iter()
            .zip(accepted.iter())
            .filter_map(|(scope, &accepted)| accepted.then_some(scope))
            .collect::<HashSet<_>>();

        if accepted_scopes.is_empty() {
            // The account may have filtered every scope as a departed share.
            // Users expect per-scope refusals for unwatched scopes, with no
            // handle or wire update when nothing can be watched.
            return Ok((None, accepted));
        }
        let handle = make_handle()?;

        // Lock order is subscriptions -> enabled -> push_state everywhere that
        // takes more than one, and every commit happens after the frame send
        // succeeds. Holding all three across the send is what makes a
        // cancelled subscribe future commit nothing at all.
        let mut subscriptions_guard = state.subscriptions.scopes.lock().await;
        let mut enabled_guard = state.enabled.lock().await;
        let mut push_state_guard = state.push_state.lock().await;
        if state.closed.load(Ordering::Acquire) {
            return Err(super::error::account_closed(
                AccountOperation::PushSubscribe,
            ));
        }
        let mut prospective = subscriptions_guard.clone();
        prospective.insert(handle.clone(), accepted_scopes.clone());
        let union = union_data_types(&prospective, &state.subscriptions.withdrawn.borrow());
        match client
            .set_push_data_types(&union, push_state_guard.clone())
            .await
        {
            Ok(()) => {}
            // No connection yet: the sink is unset only before the reader's
            // first handshake and is never cleared, and the capability check
            // above already refused a server without WebSocket support. So
            // this is the reader not having connected YET, not a refusal.
            // Commit the desired set as a deferred success: the reader
            // applies the committed `enabled` union and `push_state` on every
            // connect, and it reads them only after installing its sink -
            // behind the guards this call holds until the commit - so it
            // cannot apply the set from before this subscribe.
            //
            // Reporting it as a terminal `Unsupported` cost whole accounts:
            // the engine's reopen aborts on any error from the replacement's
            // subscribe, so a WebSocket endpoint slow to answer during reopen
            // could exhaust `restart_account`'s attempts and pause the
            // account, HTTP sync included.
            //
            // A dead sink (`WebSocketSend`) is the same deferred success. In
            // tokio-websockets every send error leaves the stream closed for
            // good: `start_send` fails only with `AlreadyClosed`, and a
            // failed flush sets `CloseAcknowledged`, which nothing resets to
            // `Active`. The writer's failure does not wake the reader, but
            // its keepalive ping then fails and it reconnects, re-applying
            // the committed `enabled` set under the same guard ordering as
            // above. The cost is that push for this subscription can start up
            // to one keepalive interval late. Re-verify this if
            // tokio-websockets is bumped.
            Err(crate::Error::WebSocketNotConnected | crate::Error::WebSocketSend(_)) => {}
            Err(err) => return Err(push_set_error(err)),
        }
        subscriptions_guard.insert(handle.clone(), accepted_scopes);
        commit_push_set(&mut enabled_guard, &mut push_state_guard, union);
        Ok((Some(handle), accepted))
    })
}

/// Disable push while holding the same lock chain as subscribe and
/// unsubscribe. The account sets `closed` before entering here, so a
/// subscriber already holding these guards completes first and is then
/// disabled; one waiting behind close observes `closed` and cannot re-enable.
pub(crate) async fn disable_for_close<T: PushTransport>(
    client: T,
    subscriptions: Arc<PushSubscriptions>,
    enabled: Arc<Mutex<DataTypeSet>>,
    push_state: Arc<Mutex<Option<PushState>>>,
) -> crate::Result<()> {
    let mut subscriptions_guard = subscriptions.scopes.lock().await;
    let mut enabled_guard = enabled.lock().await;
    let mut push_state_guard = push_state.lock().await;
    let empty = DataTypeSet::new();
    match client
        .set_push_data_types(&empty, push_state_guard.clone())
        .await
    {
        Ok(()) | Err(crate::Error::WebSocketNotConnected | crate::Error::WebSocketSend(_)) => {}
        Err(error) => return Err(error),
    }
    subscriptions_guard.clear();
    commit_push_set(&mut enabled_guard, &mut push_state_guard, empty);
    Ok(())
}

/// Tear down a subscription handle.
///
/// This crate's push is RFC 8887 WebSocket enable/disable only: a handle is a
/// key into the in-memory `subscriptions` registry, and the server-side state
/// it stands for (the enabled data-type set) belongs to the socket and dies
/// with it. No RFC 8620 section 7.2 `PushSubscription` object is ever created
/// (the `push_subscription` module is an unwired wire-type surface), so there
/// is nothing that outlives a connection for a handle to name.
///
/// That is why the engine's retry of an orphaned handle against a NEWER
/// account instance is correct and deletes nothing: handles are random per
/// subscribe (`JmapAccount::new_subscription_handle`), so the newer instance's
/// registry does not hold it, and a handle this registry does not hold
/// returns `Ok` before any lock past the registry or any frame. Sending the
/// unchanged union anyway used to put a stale teardown on the live
/// replacement's socket, where it could wait on or fail a write that had
/// nothing to do with it. If a `PushSubscription`-backed mode is ever added,
/// the handle must carry the server id so any instance can destroy it.
pub(crate) fn unsubscribe<T: PushTransport>(
    client: T,
    handle: SubscriptionHandle,
    subscriptions: Arc<PushSubscriptions>,
    enabled: Arc<Mutex<DataTypeSet>>,
    push_state: Arc<Mutex<Option<PushState>>>,
) -> AccountFuture<Result<(), AccountError>> {
    Box::pin(async move {
        let mut subscriptions_guard = subscriptions.scopes.lock().await;
        if !subscriptions_guard.contains_key(&handle) {
            return Ok(());
        }
        let mut enabled_guard = enabled.lock().await;
        let mut push_state_guard = push_state.lock().await;
        let mut prospective = subscriptions_guard.clone();
        prospective.remove(&handle);
        let union = union_data_types(&prospective, &subscriptions.withdrawn.borrow());
        match client
            .set_push_data_types(&union, push_state_guard.clone())
            .await
        {
            Ok(()) => {}
            // The frame could not be written because the connection is
            // finished: every failed sink write leaves the stream closed
            // for good. RFC 8887 push is enabled per connection, so the
            // subscription this frame would have narrowed exists nowhere
            // any more, and the removal is complete rather than pending.
            // Commit it: the reader re-applies the committed `enabled`
            // union on its next connection. It cannot apply a stale one:
            // the send found the dead sink, so the reader had not yet
            // installed its next connection, and its re-enable reads
            // `enabled` only after installing it - behind the guard this
            // call holds until the commit.
            //
            // Reporting this as a failure lost subscriptions. The engine's
            // reopen tears down each old handle on the old account before
            // cutover; after a WebSocket drop that account's sink is dead,
            // the teardown failed, the reopen aborted, and the record was
            // marked `teardown_unconfirmed` - which the next attempt
            // carries but never recreates, so the consumer's subscription
            // silently stopped existing on the replacement.
            //
            // No connection yet is the same answer, for a simpler reason:
            // before the first handshake no subscription exists anywhere, so
            // there is nothing to narrow. See `subscribe`.
            Err(crate::Error::WebSocketSend(_) | crate::Error::WebSocketNotConnected) => {}
            Err(err) => return Err(push_set_error(err)),
        }
        subscriptions_guard.remove(&handle);
        commit_push_set(&mut enabled_guard, &mut push_state_guard, union);
        Ok(())
    })
}

/// Commit a newly applied data-type union.
///
/// The RFC 8887 `pushState` we hold is the last position the server
/// acknowledged for a LIVE subscription. Reconfiguring the data-type set keeps
/// that position - it is what stops changes around the reconfigure from being
/// missed - but disabling push retires the subscription the position belongs
/// to, so the cached value must be dropped. Keeping it would let a later
/// re-enable replay a position minted under an abandoned configuration, which
/// is a wrong replay rather than merely a cold start.
fn commit_push_set(
    enabled: &mut DataTypeSet,
    push_state: &mut Option<PushState>,
    union: DataTypeSet,
) {
    if union.is_empty() {
        *push_state = None;
    }
    *enabled = union;
}

fn data_type_for_scope(scope: &CursorScope) -> Option<DataType> {
    super::state::JmapScopeRepr::from_cursor_scope(scope)
        .ok()
        .and_then(|scope| scope.data_type())
}

fn scope_for_data_type(data_type: &DataType) -> Option<CursorScope> {
    match data_type {
        DataType::Email => Some(CursorScope::Type(ObjectType::Email)),
        // RFC 8621's EmailDelivery state changes only when a new Email is
        // added, which also changes Email state. Email is the tracked
        // cursor; emitting a second Unknown hint would broaden that signal.
        DataType::EmailDelivery => Some(CursorScope::Type(ObjectType::Email)),
        DataType::Mailbox => Some(CursorScope::Type(ObjectType::Mailbox)),
        _ => None,
    }
}

fn union_data_types(
    subscriptions: &HashMap<SubscriptionHandle, HashSet<CursorScope>>,
    withdrawn: &HashSet<CursorScope>,
) -> DataTypeSet {
    subscriptions
        .values()
        .flatten()
        .filter(|scope| !withdrawn.contains(*scope))
        .filter_map(data_type_for_scope)
        .collect()
}

/// An empty set maps to a disable frame, including on the FIRST reader pass,
/// where `enabled` is still empty from `open()` and nobody had enabled push.
/// So a freshly opened connection sends a disable nobody asked for and then
/// announces `Reconnected`. That is intended and was rejected as a defect;
/// leave it.
///
/// `PushSessionEvent::Reconnected` is defined in `bifrost-types` as a connection
/// HEALTH transition, not as proof that any scope is subscribed, and the empty
/// set is the applied desired state - the frame makes that state explicit on
/// every newly opened connection rather than leaving it implied. The sync
/// reconciler deliberately turns every reconnect, this first one included,
/// into a full `Unknown` reconcile, so suppressing the event or skipping the
/// frame would give the same transition a second meaning and make the reader's
/// applied-state guarantee conditional on which pass it is. What remains is
/// one frame of cosmetic wire traffic with no incorrect state behind it.
async fn apply_push_set(
    client: &Client,
    data_types: &DataTypeSet,
    push_state: Option<PushState>,
) -> crate::Result<()> {
    if data_types.is_empty() {
        client.disable_push_ws().await
    } else {
        let values = data_types.iter().cloned().collect::<Vec<_>>();
        client.enable_push_ws(Some(values), push_state).await
    }
}

/// Await `future` under the session's shutdown token and a wall-clock
/// bound, yielding `None` if either fires first.
///
/// Every await a session performs outside its (already
/// cancellation-covered) read loop goes through here. Dropping the
/// in-flight future is what makes `close()` prompt: otherwise a handshake
/// against a black-holed peer, or a re-enable frame on a half-open
/// socket, keeps the session and the client resources it borrows alive
/// long after the account is gone.
async fn bounded<F: Future>(
    shutdown: &CancellationToken,
    timeout: Duration,
    future: F,
) -> Option<F::Output> {
    tokio::select! {
        () = shutdown.cancelled() => None,
        () = tokio::time::sleep(timeout) => None,
        output = future => Some(output),
    }
}

#[cfg(test)]
impl<T: PushTransport> PushTransport for Arc<T> {
    type Stream = T::Stream;
    async fn connect_push(&self) -> crate::Result<Self::Stream> {
        self.as_ref().connect_push().await
    }
    async fn set_push_data_types(
        &self,
        data_types: &DataTypeSet,
        push_state: Option<PushState>,
    ) -> crate::Result<()> {
        self.as_ref()
            .set_push_data_types(data_types, push_state)
            .await
    }
    async fn ping_push(&self) -> crate::Result<()> {
        self.as_ref().ping_push().await
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "owned session state handles remain independent"
)]
pub(crate) fn session<T: PushTransport>(
    transport: T,
    subscriptions: Arc<PushSubscriptions>,
    enabled: Arc<Mutex<DataTypeSet>>,
    push_state: Arc<Mutex<Option<PushState>>>,
    shutdown: CancellationToken,
    policy: ReconnectPolicy,
    routing: Arc<PushRouting>,
    lease: bifrost_types::LaneLease,
    stop: bifrost_types::SessionStop,
) -> AccountStream<bifrost_types::PushSessionEvent> {
    use bifrost_types::{PushSessionEnd as End, PushSessionEvent as E};
    // The lease frees the lane before the terminal item, so a consumer that
    // keeps this stream while opening the replacement is not refused.
    bifrost_types::leased_push_session(
        lease,
        bifrost_types::Protocol::Jmap,
        bifrost_types::PushLane(0),
        move || {
            Box::pin(async_stream::stream! {
                let cancel = shutdown.child_token();
                let mut withdrawn = subscriptions.withdrawn.subscribe();
                let setup = async {
                    let ws = bounded(&cancel, policy.connect_timeout, transport.connect_push()).await;
                    match ws {
                        Some(Ok(ws)) => match bounded(&cancel, policy.connect_timeout, reconcile_push_set(&transport, &subscriptions, &enabled, &push_state, true)).await {
                            Some(Ok(())) => Ok(Some(ws)), Some(Err(e)) => Err(e), None => Ok(None),
                        },
                        Some(Err(e)) => Err(e), None => Ok(None),
                    }
                };
                let result = tokio::select! { () = stop.stopped() => { yield E::Ended(End::Stopped); return; }, result = setup => result };
                let mut ws = match result {
                    Ok(Some(ws)) => ws,
                    Ok(None) => { yield E::Ended(if shutdown.is_cancelled() { End::Stopped } else { End::Lost }); return; },
                    Err(e) => { yield E::Failed(classify_session_error(e)); return; }
                };
                yield E::Established;
                let mut awaiting_pong = false;
                loop {
                    let silence = if awaiting_pong { policy.connect_timeout } else { policy.keepalive };
                    let message = tokio::select! {
                        () = stop.stopped() => { yield E::Ended(End::Stopped); return; },
                        () = shutdown.cancelled() => { yield E::Ended(End::Stopped); return; },
                        _ = withdrawn.changed() => {
                            let apply = reconcile_push_set(&transport, &subscriptions, &enabled, &push_state, false);
                            let result = tokio::select! {
                                () = stop.stopped() => { yield E::Ended(End::Stopped); return; },
                                result = bounded(&shutdown, policy.connect_timeout, apply) => result,
                            };
                            match result {
                                Some(Ok(())) => continue,
                                Some(Err(error)) => { yield E::Failed(classify_session_error(error)); return; },
                                None => { yield E::Ended(if shutdown.is_cancelled() { End::Stopped } else { End::Lost }); return; },
                            }
                        },
                        () = tokio::time::sleep(silence) => {
                            if awaiting_pong { yield E::Ended(End::Lost); return; }
                            let ping = tokio::select! { () = stop.stopped() => { yield E::Ended(End::Stopped); return; }, ping = bounded(&shutdown, policy.connect_timeout, transport.ping_push()) => ping };
                            match ping {
                                Some(Ok(())) => { awaiting_pong = true; continue; },
                                Some(Err(e)) => { yield E::Failed(classify_session_error(e)); return; },
                                None => { yield E::Ended(if shutdown.is_cancelled() { End::Stopped } else { End::Lost }); return; }
                            }
                        },
                        message = futures::StreamExt::next(&mut ws) => message,
                    };
                    let Some(message) = message else { yield E::Ended(End::Lost); return; };
                    awaiting_pong = false;
                    match message {
                        Ok(crate::client_ws::WebSocketMessage::PushNotification(push)) => {
                            let block = push.decompose();
                            let hints = collect_push(&block, &routing);
                            {
                                let enabled = enabled.lock().await;
                                if !enabled.is_empty() {
                                    remember_push_state(&block, &push_state).await;
                                }
                            }
                            for hint in hints {
                                if let HintPayload::SpecificCursorScope(scope) = &hint.payload
                                    && subscriptions.withdrawn.borrow().contains(scope)
                                {
                                    continue;
                                }
                                yield E::Invalidated(hint);
                            }
                        },
                        Ok(crate::client_ws::WebSocketMessage::UnknownFrame) => yield E::Invalidated(InvalidationHint { source: PushSource::JmapStateChange, payload: HintPayload::Unknown }),
                        Ok(_) => {},
                        Err(e) => { yield E::Failed(classify_session_error(e)); return; }
                    }
                    yield E::Healthy;
                }
            })
        },
    )
}
fn classify_session_error(e: crate::Error) -> AccountError {
    super::error::into_account_error(
        e,
        super::error::JmapErrorContext::new(AccountOperation::PushStream),
    )
}

/// Apply the current eligibility under the same lock order as subscribe,
/// unsubscribe and close. A cancelled write leaves the cached union unchanged.
async fn reconcile_push_set<T: PushTransport>(
    transport: &T,
    subscriptions: &PushSubscriptions,
    enabled: &Mutex<DataTypeSet>,
    push_state: &Mutex<Option<PushState>>,
    new_connection: bool,
) -> crate::Result<()> {
    let scopes = subscriptions.scopes.lock().await;
    let mut enabled = enabled.lock().await;
    let mut push_state = push_state.lock().await;
    let union = union_data_types(&scopes, &subscriptions.withdrawn.borrow());
    if new_connection || *enabled != union {
        transport
            .set_push_data_types(&union, push_state.clone())
            .await?;
        commit_push_set(&mut enabled, &mut push_state, union);
    }
    Ok(())
}

/// Keep the last present `pushState` of the block. `decompose` already
/// resolved it across groups, so a block without one leaves the stored
/// position untouched.
async fn remember_push_state(block: &PushBlock, state: &Arc<Mutex<Option<PushState>>>) {
    if let Some(value) = block.state.as_ref().and_then(|s| s.push_state.clone()) {
        *state.lock().await = Some(value);
    }
}

/// Route one decomposed push block to invalidation hints.
///
/// The token-free notifications come first, matching `decompose`'s ordering,
/// then the merged per-account, per-type state changes.
fn collect_push(block: &PushBlock, routing: &PushRouting) -> Vec<InvalidationHint> {
    let mut tx = Vec::new();
    let changed = block.state.as_ref().map(|s| &s.changed);
    for notification in &block.notifications {
        match notification {
            PushObject::EmailPush { account_id, .. } => {
                // A new message arrived in this account: exactly the Email
                // state change a StateChange would announce. Route it the
                // same narrow way, and skip it when the block's merged state
                // already names Email or EmailDelivery for the account, which
                // would emit the same hint twice.
                let covered = changed
                    .and_then(|c| c.get(account_id))
                    .is_some_and(|types| {
                        types.contains_key(&DataType::Email)
                            || types.contains_key(&DataType::EmailDelivery)
                    });
                if !covered {
                    collect_state_change(account_id, &DataType::Email, &mut tx, routing);
                }
            }
            // A fired alert reports a reminder time, not a data change: no
            // event, calendar or mailbox state moved. An enterprise user
            // expects the reminder, not a full account repoll, so the sync
            // lane emits nothing for it.
            #[cfg(feature = "calendars")]
            PushObject::CalendarAlert(_) => {}
            // `decompose` folds these into `block.state` and never leaves
            // them in `notifications`.
            PushObject::StateChange { .. } | PushObject::Group { .. } => {}
        }
    }
    let Some(changed) = changed else {
        return tx;
    };
    // RFC 8620 s7.1: `changed` is keyed by `accountId`. Route each entry to
    // the cursor scopes that account actually drives instead of collapsing
    // every account onto the primary type scopes.
    for (account_id, by_type) in changed {
        let has_email_state = by_type.contains_key(&DataType::Email);
        for data_type in by_type.keys() {
            // RFC 8621 advances EmailDelivery when a new Email is added,
            // which also advances Email. If a server includes both keys, the
            // Email hint already covers the same tracked cursor; do not emit
            // it twice.
            if has_email_state && matches!(data_type, DataType::EmailDelivery) {
                continue;
            }
            collect_state_change(account_id, data_type, &mut tx, routing);
        }
    }
    tx
}

fn collect_state_change(
    account_id: &str,
    data_type: &DataType,
    tx: &mut Vec<InvalidationHint>,
    routing: &PushRouting,
) {
    if account_id == routing.registry.primary_id() {
        if let Some(scope) = scope_for_data_type(data_type) {
            tx.push(session_hint(HintPayload::SpecificCursorScope(scope)));
        } else if !matches!(data_type, DataType::Thread) {
            // Preserve broad invalidation for unmapped types: this client
            // cannot know which tracked scope their state may affect. RFC
            // 8887 filters conforming notifications to requested types, so
            // an extra untracked state is not part of the normal Email push.
            // Thread is known but has no inventory or changes stream.
            tx.push(session_hint(HintPayload::Unknown));
        }
        return;
    }
    let Some(scope) = routing.registry.foreign_scope(account_id) else {
        // An accountId this session never seeded: a probe-skipped share
        // or one granted after open. JMAP state is per-(accountId, type),
        // so no registered cursor's state can have moved - there is
        // nothing to invalidate, and a broad repoll would gain nothing.
        return;
    };
    if !matches!(data_type, DataType::Email | DataType::EmailDelivery) {
        // Foreign Mailbox / Thread state is tracked by no cursor: foreign
        // mailbox lifecycle is reopen-only by design and no foreign
        // Thread scope exists. A count-only Mailbox bump arrives alongside
        // the Email entry that caused it, which is routed below; degrading
        // to `Unknown` here would full-repoll the whole account on every
        // foreign delivery and defeat the narrow routing.
        return;
    }
    // A foreign account's Email state is account-wide and the account
    // syncs as exactly one account-level `Folder` cursor scope, so one
    // push is one hint. The engine's reconciler skips a scope without a
    // registered cursor, so a hint for a quarantined scope is a no-op.
    tx.push(session_hint(HintPayload::SpecificCursorScope(
        scope.clone(),
    )));
}

fn session_hint(payload: HintPayload) -> InvalidationHint {
    InvalidationHint {
        source: PushSource::JmapStateChange,
        payload,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bifrost_types::{PushSessionEnd as End, PushSessionEvent as E};
    use futures::StreamExt;
    use std::sync::Mutex as StdMutex;
    use tokio::sync::broadcast;

    /// Route one push frame exactly as the session does and hand each hint
    /// to `tx`, so the routing tests read hints one by one.
    fn emit_push(push: PushObject, tx: &broadcast::Sender<E>, routing: &PushRouting) {
        for hint in collect_push(&push.decompose(), routing) {
            let _ = tx.send(E::Invalidated(hint));
        }
    }

    fn test_subscriptions(
        scopes: HashMap<SubscriptionHandle, HashSet<CursorScope>>,
    ) -> Arc<PushSubscriptions> {
        Arc::new(PushSubscriptions {
            scopes: Mutex::new(scopes),
            ..PushSubscriptions::new()
        })
    }

    /// A session over `transport` with empty push state.
    fn session_over<T: PushTransport>(
        transport: T,
        policy: ReconnectPolicy,
        shutdown: CancellationToken,
        stop: bifrost_types::SessionStop,
    ) -> AccountStream<E> {
        session(
            transport,
            Arc::new(PushSubscriptions::new()),
            Arc::new(Mutex::new(HashSet::new())),
            Arc::new(Mutex::new(None)),
            shutdown,
            policy,
            Arc::new(routing()),
            bifrost_types::LaneLease::new(),
            stop,
        )
    }

    /// Every item of a session that ends on its own.
    async fn all_events<T: PushTransport>(transport: T) -> Vec<E> {
        session_over(
            transport,
            ReconnectPolicy::default(),
            CancellationToken::new(),
            bifrost_types::SessionStop::never(),
        )
        .collect()
        .await
    }

    async fn subscribe<T: PushTransport>(
        client: T,
        push: PushCapability,
        handle: SubscriptionHandle,
        scopes: Vec<CursorScope>,
        subscriptions: Arc<PushSubscriptions>,
        enabled: Arc<Mutex<DataTypeSet>>,
        push_state: Arc<Mutex<Option<PushState>>>,
    ) -> Result<SubscribeOutcome, AccountError> {
        super::subscribe(
            client,
            push,
            || Ok(handle),
            scopes,
            SubscribeState {
                subscriptions,
                enabled,
                push_state,
                closed: Arc::new(AtomicBool::new(false)),
            },
        )
        .await
    }

    fn drain(rx: &mut broadcast::Receiver<E>) -> Vec<E> {
        let mut events = Vec::new();
        while let Ok(event) = rx.try_recv() {
            events.push(event);
        }
        events
    }

    fn state_change(account_id: &str, data_type: DataType, state: &str) -> PushObject {
        let mut changed = HashMap::new();
        let mut by_type = HashMap::new();
        by_type.insert(data_type, state.to_string());
        changed.insert(account_id.into(), by_type);
        PushObject::StateChange {
            changed,
            push_state: None,
        }
    }

    fn foreign_scope(account_id: &str) -> CursorScope {
        CursorScope::Folder(super::super::foreign::encode_foreign_account(account_id))
    }

    /// A primary account plus one seeded foreign account - the same
    /// snapshot `factory.rs::open` builds from `seed_states`: exactly one
    /// account-level `Folder` scope per share, however many mailboxes it
    /// holds.
    fn routing() -> PushRouting {
        let seeds = [foreign_scope("acct-foreign")];
        PushRouting::new("acct-primary".to_string(), seeds.iter())
    }

    fn hinted_scope(event: &E) -> Option<CursorScope> {
        match event {
            E::Invalidated(hint) => match &hint.payload {
                HintPayload::SpecificCursorScope(scope) => Some(scope.clone()),
                _ => None,
            },
            _ => None,
        }
    }

    #[test]
    fn a_primary_email_state_change_invalidates_the_email_cursor_scope() {
        let (tx, mut rx) = broadcast::channel(8);
        emit_push(
            state_change("acct-primary", DataType::Email, "s2"),
            &tx,
            &routing(),
        );

        let events = drain(&mut rx);
        assert_eq!(events.len(), 1);
        match &events[0] {
            E::Invalidated(hint) => {
                assert_eq!(hint.source, PushSource::JmapStateChange);
            }
            other => panic!("expected Invalidated, got {other:?}"),
        }
        assert_eq!(
            hinted_scope(&events[0]),
            Some(CursorScope::Type(ObjectType::Email))
        );
    }

    #[test]
    fn an_untracked_primary_data_type_degrades_to_an_unknown_hint() {
        let (tx, mut rx) = broadcast::channel(8);
        emit_push(
            state_change("acct-primary", DataType::Principal, "s2"),
            &tx,
            &routing(),
        );

        let events = drain(&mut rx);
        assert_eq!(events.len(), 1);
        assert!(matches!(
            &events[0],
            E::Invalidated(hint)
                if matches!(&hint.payload, HintPayload::Unknown)
        ));
    }

    #[test]
    fn email_delivery_invalidates_the_email_scope_without_a_broad_hint() {
        let (tx, mut rx) = broadcast::channel(8);
        emit_push(
            state_change("acct-primary", DataType::EmailDelivery, "d2"),
            &tx,
            &routing(),
        );

        let events = drain(&mut rx);
        assert_eq!(events.len(), 1);
        assert_eq!(
            hinted_scope(&events[0]),
            Some(CursorScope::Type(ObjectType::Email))
        );
    }

    #[test]
    fn email_and_email_delivery_in_one_change_emit_one_email_hint() {
        let (tx, mut rx) = broadcast::channel(8);
        let mut by_type = HashMap::new();
        by_type.insert(DataType::Email, "e2".to_string());
        by_type.insert(DataType::EmailDelivery, "d2".to_string());
        let mut changed = HashMap::new();
        changed.insert("acct-primary".into(), by_type);

        emit_push(
            PushObject::StateChange {
                changed,
                push_state: None,
            },
            &tx,
            &routing(),
        );

        let events = drain(&mut rx);
        assert_eq!(events.len(), 1);
        assert_eq!(
            hinted_scope(&events[0]),
            Some(CursorScope::Type(ObjectType::Email))
        );
    }

    #[test]
    fn thread_state_changes_are_dropped_without_a_thread_cursor() {
        let (tx, mut rx) = broadcast::channel(8);
        emit_push(
            state_change("acct-primary", DataType::Thread, "t2"),
            &tx,
            &routing(),
        );

        assert!(drain(&mut rx).is_empty());
        assert_eq!(
            data_type_for_scope(&CursorScope::Type(ObjectType::Thread)),
            None
        );
    }

    #[test]
    fn a_grouped_push_fans_out_to_one_event_per_entry() {
        let (tx, mut rx) = broadcast::channel(8);
        emit_push(
            PushObject::Group {
                entries: vec![
                    state_change("acct-primary", DataType::Email, "s2"),
                    state_change("acct-primary", DataType::Mailbox, "m2"),
                ],
            },
            &tx,
            &routing(),
        );

        let events = drain(&mut rx);
        assert_eq!(events.len(), 2);
        let scopes = events.iter().filter_map(hinted_scope).collect::<Vec<_>>();
        assert!(scopes.contains(&CursorScope::Type(ObjectType::Email)));
        assert!(scopes.contains(&CursorScope::Type(ObjectType::Mailbox)));
    }

    // RFC 8620 s7.1 keys `StateChange.changed` by `accountId`. A foreign
    // account's Email state is account-wide and the account seeds exactly
    // one account-level `Folder` cursor scope, so a foreign Email change
    // is exactly ONE hint - not a per-mailbox fanout - and must NOT touch
    // the primary `Type(Email)` scope, which did not change.
    #[test]
    fn a_foreign_account_email_change_is_one_hint_for_its_account_scope() {
        let (tx, mut rx) = broadcast::channel(8);
        emit_push(
            state_change("acct-foreign", DataType::Email, "s2"),
            &tx,
            &routing(),
        );

        let events = drain(&mut rx);
        let scopes = events.iter().filter_map(hinted_scope).collect::<Vec<_>>();
        assert_eq!(scopes, vec![foreign_scope("acct-foreign")]);
        assert!(
            !scopes.contains(&CursorScope::Type(ObjectType::Email)),
            "the primary scope did not change and must not be repolled"
        );
    }

    #[test]
    fn a_foreign_email_delivery_change_uses_its_account_scope() {
        let (tx, mut rx) = broadcast::channel(8);
        emit_push(
            state_change("acct-foreign", DataType::EmailDelivery, "d2"),
            &tx,
            &routing(),
        );

        let events = drain(&mut rx);
        let scopes = events.iter().filter_map(hinted_scope).collect::<Vec<_>>();
        assert_eq!(scopes, vec![foreign_scope("acct-foreign")]);
    }

    // Foreign Mailbox state is tracked by no cursor (foreign mailbox
    // lifecycle is reopen-only by design). Count-only Mailbox bumps ride
    // alongside the Email entry that caused them, so emitting anything
    // here - especially `Unknown`, a full-account repoll - would be
    // noise on every foreign delivery.
    #[test]
    fn a_foreign_mailbox_change_emits_no_hint() {
        let (tx, mut rx) = broadcast::channel(8);
        emit_push(
            state_change("acct-foreign", DataType::Mailbox, "m2"),
            &tx,
            &routing(),
        );

        assert!(drain(&mut rx).is_empty());
    }

    // An accountId this session never seeded (probe-skipped share, or
    // one granted after open) drives no registered cursor: JMAP state is
    // per-(accountId, type), so nothing this session tracks can have
    // moved.
    #[test]
    fn an_unseeded_account_change_emits_no_hint() {
        let (tx, mut rx) = broadcast::channel(8);
        emit_push(
            state_change("acct-stranger", DataType::Email, "s2"),
            &tx,
            &routing(),
        );

        assert!(drain(&mut rx).is_empty());
    }

    // An `EmailPush` is new mail in one account: it routes to that
    // account's Email scope, never to a broad repoll, and collapses into a
    // StateChange in the same block that already names Email.
    #[test]
    fn an_email_push_routes_narrowly_and_dedups_against_its_block_state() {
        let push = || PushObject::EmailPush {
            account_id: "acct-foreign".into(),
            email: serde_json::Value::Null,
        };
        let (tx, mut rx) = broadcast::channel(8);
        emit_push(push(), &tx, &routing());
        let scopes = drain(&mut rx)
            .iter()
            .filter_map(hinted_scope)
            .collect::<Vec<_>>();
        assert_eq!(scopes, vec![foreign_scope("acct-foreign")]);

        emit_push(
            PushObject::Group {
                entries: vec![push(), state_change("acct-foreign", DataType::Email, "f2")],
            },
            &tx,
            &routing(),
        );
        let scopes = drain(&mut rx)
            .iter()
            .filter_map(hinted_scope)
            .collect::<Vec<_>>();
        assert_eq!(scopes, vec![foreign_scope("acct-foreign")]);
    }

    // A fired calendar alert moved no state; it must not cost a repoll.
    #[cfg(feature = "calendars")]
    #[test]
    fn a_calendar_alert_emits_no_hint() {
        let alert: PushObject = serde_json::from_str(
            r#"{"@type":"CalendarAlert","accountId":"acct-primary","calendarEventId":"e1","uid":"u1","alertId":"al1"}"#,
        )
        .expect("alert decodes");
        let (tx, mut rx) = broadcast::channel(8);
        emit_push(alert, &tx, &routing());
        assert!(drain(&mut rx).is_empty());
    }

    #[test]
    fn a_mixed_group_routes_each_entry_to_its_own_account() {
        let (tx, mut rx) = broadcast::channel(8);
        emit_push(
            PushObject::Group {
                entries: vec![
                    state_change("acct-primary", DataType::Email, "s2"),
                    state_change("acct-foreign", DataType::Email, "f2"),
                ],
            },
            &tx,
            &routing(),
        );

        let scopes = drain(&mut rx)
            .iter()
            .filter_map(hinted_scope)
            .collect::<Vec<_>>();
        assert_eq!(scopes.len(), 2);
        assert!(scopes.contains(&CursorScope::Type(ObjectType::Email)));
        assert!(scopes.contains(&foreign_scope("acct-foreign")));
    }

    // `PushRouting::new` buckets only foreign-encoded `Folder` scopes;
    // primary `Type(_)` seeds and a codec-less `Folder` id contribute
    // nothing.
    #[test]
    fn push_routing_buckets_only_foreign_folder_scopes() {
        let seeds = [
            CursorScope::Type(ObjectType::Email),
            CursorScope::Folder(bifrost_types::FolderId("no-separator".to_string())),
            foreign_scope("acct-a"),
            foreign_scope("acct-b"),
        ];
        let routing = PushRouting::new("acct-primary".to_string(), seeds.iter());
        assert!(routing.registry.foreign_scope("acct-a").is_some());
        assert!(routing.registry.foreign_scope("acct-b").is_some());
        assert_eq!(
            *routing.registry.foreign_scope("acct-a").unwrap(),
            foreign_scope("acct-a")
        );
        assert_eq!(
            *routing.registry.foreign_scope("acct-b").unwrap(),
            foreign_scope("acct-b")
        );
    }

    #[test]
    fn malformed_folder_scope_does_not_map_to_email_push() {
        assert_eq!(
            data_type_for_scope(&CursorScope::Folder(bifrost_types::FolderId(
                "no-separator".to_string(),
            ))),
            None,
        );
    }

    #[test]
    fn a_foreign_folder_scope_maps_to_email_push_data_type() {
        let folder = foreign_scope("acct-9");
        assert_eq!(data_type_for_scope(&folder), Some(DataType::Email));

        // Primary type scopes do map.
        assert_eq!(
            data_type_for_scope(&CursorScope::Type(ObjectType::Email)),
            Some(DataType::Email)
        );
        assert_eq!(
            data_type_for_scope(&CursorScope::Type(ObjectType::Mailbox)),
            Some(DataType::Mailbox)
        );
    }

    #[test]
    fn data_type_and_scope_mappings_are_inverse_for_the_supported_types() {
        for (scope, data_type) in [
            (CursorScope::Type(ObjectType::Email), DataType::Email),
            (CursorScope::Type(ObjectType::Mailbox), DataType::Mailbox),
        ] {
            assert_eq!(data_type_for_scope(&scope), Some(data_type.clone()));
            assert_eq!(scope_for_data_type(&data_type), Some(scope));
        }
    }

    type AppliedPushSets = Arc<StdMutex<Vec<(DataTypeSet, Option<PushState>)>>>;

    struct RecordingPushTransport {
        fail: bool,
        applied: AppliedPushSets,
    }

    #[derive(Clone)]
    struct CloseRacePushTransport {
        applied: AppliedPushSets,
        nonempty_entered: Arc<tokio::sync::Notify>,
        release_nonempty: Arc<tokio::sync::Notify>,
    }

    impl PushTransport for RecordingPushTransport {
        type Stream = BoxedWsStream;

        async fn connect_push(&self) -> crate::Result<Self::Stream> {
            Ok(Box::pin(futures::stream::pending()))
        }

        async fn set_push_data_types(
            &self,
            data_types: &DataTypeSet,
            push_state: Option<PushState>,
        ) -> crate::Result<()> {
            self.applied
                .lock()
                .expect("apply log")
                .push((data_types.clone(), push_state));
            // A genuine failure. `WebSocketNotConnected` is not one: subscribe
            // and unsubscribe absorb it as a deferred success.
            if self.fail {
                Err(unrelated_failure())
            } else {
                Ok(())
            }
        }

        async fn ping_push(&self) -> crate::Result<()> {
            Ok(())
        }
    }

    impl PushTransport for CloseRacePushTransport {
        type Stream = BoxedWsStream;

        async fn connect_push(&self) -> crate::Result<Self::Stream> {
            Ok(Box::pin(futures::stream::pending()))
        }

        async fn set_push_data_types(
            &self,
            data_types: &DataTypeSet,
            push_state: Option<PushState>,
        ) -> crate::Result<()> {
            self.applied
                .lock()
                .expect("apply log")
                .push((data_types.clone(), push_state));
            if !data_types.is_empty() {
                self.nonempty_entered.notify_one();
                self.release_nonempty.notified().await;
            }
            Ok(())
        }

        async fn ping_push(&self) -> crate::Result<()> {
            Ok(())
        }
    }

    struct FramePushTransport {
        frames: StdMutex<Option<Vec<crate::Result<crate::client_ws::WebSocketMessage>>>>,
    }

    impl PushTransport for FramePushTransport {
        type Stream = BoxedWsStream;

        async fn connect_push(&self) -> crate::Result<Self::Stream> {
            let frames = self
                .frames
                .lock()
                .expect("frame script")
                .take()
                .unwrap_or_default();
            Ok(Box::pin(futures::stream::iter(frames)))
        }

        async fn set_push_data_types(
            &self,
            _data_types: &DataTypeSet,
            _push_state: Option<PushState>,
        ) -> crate::Result<()> {
            Ok(())
        }

        async fn ping_push(&self) -> crate::Result<()> {
            Ok(())
        }
    }

    struct TerminalHandshakeTransport;

    impl PushTransport for TerminalHandshakeTransport {
        type Stream = BoxedWsStream;

        async fn connect_push(&self) -> crate::Result<Self::Stream> {
            Err(crate::Error::NotParsable("handshake response".to_string()))
        }

        async fn set_push_data_types(
            &self,
            _data_types: &DataTypeSet,
            _push_state: Option<PushState>,
        ) -> crate::Result<()> {
            Ok(())
        }

        async fn ping_push(&self) -> crate::Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn capability_failure_in_a_push_frame_reaches_engine_recovery() {
        let events = all_events(FramePushTransport {
            frames: StdMutex::new(Some(vec![Err(crate::Error::from_subprotocol(
                "push capability changed",
            ))])),
        })
        .await;
        assert!(matches!(events.first(), Some(E::Established)));
        assert!(
            matches!(events.last(), Some(E::Failed(error)) if error.recovery().requires_engine_action()),
            "a capability failure must end the session with its engine class, got {events:?}"
        );
    }

    #[tokio::test]
    async fn capability_failure_in_reenable_is_not_retried() {
        fn capability_changed() -> crate::Error {
            crate::Error::from_subprotocol("push capability changed")
        }
        let events = all_events(FailingPushSetTransport {
            error: capability_changed,
        })
        .await;
        assert_eq!(
            events.len(),
            1,
            "no Established before the failure: {events:?}"
        );
        assert!(
            matches!(&events[0], E::Failed(error) if error.recovery().requires_engine_action()),
            "re-enable must forward the engine directive"
        );
    }

    #[test]
    fn capability_failure_at_setup_is_not_a_local_retry() {
        assert!(
            classify_session_error(crate::Error::from_subprotocol("changed"))
                .recovery()
                .requires_engine_action(),
            "setup must forward the engine directive"
        );
        assert!(
            classify_session_error(crate::Error::WebSocketClosed)
                .recovery()
                .is_retryable()
        );
    }

    /// A handshake error ends the session `Failed` with its classification,
    /// whatever its class, and nothing precedes it: no `Established`.
    #[tokio::test]
    async fn a_failed_handshake_ends_the_session_failed_before_establishing() {
        let events = all_events(TerminalHandshakeTransport).await;
        assert!(
            matches!(events.as_slice(), [E::Failed(error)] if error.operation() == Some(AccountOperation::PushStream)),
            "{events:?}"
        );
    }

    #[tokio::test]
    async fn an_unreadable_push_frame_invalidates_broadly_then_keeps_reading() {
        let events = all_events(FramePushTransport {
            frames: StdMutex::new(Some(vec![
                Ok(crate::client_ws::WebSocketMessage::UnknownFrame),
                Ok(crate::client_ws::WebSocketMessage::PushNotification(
                    state_change("acct-primary", DataType::Email, "s2"),
                )),
            ])),
        })
        .await;
        assert_eq!(events.len(), 6, "{events:?}");
        assert!(matches!(events[0], E::Established));
        match &events[1] {
            E::Invalidated(hint) => {
                assert_eq!(hint.source, PushSource::JmapStateChange);
                assert!(matches!(hint.payload, HintPayload::Unknown));
            }
            other => panic!("expected broad invalidation, got {other:?}"),
        }
        assert!(matches!(events[2], E::Healthy));
        assert!(matches!(
            &events[3],
            E::Invalidated(hint) if matches!(hint.payload, HintPayload::SpecificCursorScope(_))
        ));
        assert!(matches!(events[4], E::Healthy));
        // The scripted stream then ends: an unclassified end of stream.
        assert!(matches!(events[5], E::Ended(End::Lost)));
    }

    /// Push transport whose every push-set frame fails with `error()`.
    struct FailingPushSetTransport {
        error: fn() -> crate::Error,
    }

    impl PushTransport for FailingPushSetTransport {
        type Stream = BoxedWsStream;

        async fn connect_push(&self) -> crate::Result<Self::Stream> {
            Ok(Box::pin(futures::stream::pending()))
        }

        async fn set_push_data_types(
            &self,
            _data_types: &DataTypeSet,
            _push_state: Option<PushState>,
        ) -> crate::Result<()> {
            Err((self.error)())
        }

        async fn ping_push(&self) -> crate::Result<()> {
            Ok(())
        }
    }

    fn sink_refused() -> crate::Error {
        crate::Error::WebSocketSend(tokio_websockets::Error::AlreadyClosed)
    }

    fn sink_failed_mid_flush() -> crate::Error {
        crate::Error::WebSocketSend(tokio_websockets::Error::Io(std::io::Error::from(
            std::io::ErrorKind::BrokenPipe,
        )))
    }

    fn unrelated_failure() -> crate::Error {
        crate::Error::NotParsable("scripted".to_string())
    }

    /// A subscribe whose frame hit a dead sink is a deferred success, like
    /// one before the first connect. Failing it let a WebSocket that died
    /// during the engine's reopen abort the reopen and pause the account.
    /// The dead stream never revives, so the reader's keepalive fails, it
    /// reconnects, and the re-enable applies the committed set.
    #[tokio::test]
    async fn a_subscribe_on_a_dead_sink_commits_and_the_next_connection_applies_it() {
        for error in [sink_refused as fn() -> crate::Error, sink_failed_mid_flush] {
            let subscriptions = Arc::new(PushSubscriptions::new());
            let enabled = Arc::new(Mutex::new(HashSet::new()));
            let push_state = Arc::new(Mutex::new(None));
            let handle = SubscriptionHandle("dead".to_string());
            subscribe(
                FailingPushSetTransport { error },
                PushCapability::InProcess,
                handle.clone(),
                vec![CursorScope::Type(ObjectType::Email)],
                Arc::clone(&subscriptions),
                Arc::clone(&enabled),
                Arc::clone(&push_state),
            )
            .await
            .expect("a dead sink defers the subscription to the next connection");
            assert!(subscriptions.scopes.lock().await.contains_key(&handle));

            let applied = Arc::new(StdMutex::new(Vec::new()));
            reconcile_push_set(
                &RecordingPushTransport {
                    fail: false,
                    applied: Arc::clone(&applied),
                },
                &subscriptions,
                &enabled,
                &push_state,
                true,
            )
            .await
            .expect("re-enable succeeds");
            assert_eq!(
                applied.lock().expect("apply log").clone(),
                vec![([DataType::Email].into_iter().collect::<DataTypeSet>(), None)],
                "the next connection applies the committed subscription"
            );
        }
    }

    #[tokio::test]
    async fn close_serializes_after_an_inflight_subscribe_and_blocks_waiters() {
        let subscriptions = Arc::new(PushSubscriptions::new());
        let enabled = Arc::new(Mutex::new(HashSet::new()));
        let push_state = Arc::new(Mutex::new(None));
        let closed = Arc::new(AtomicBool::new(false));
        let applied = Arc::new(StdMutex::new(Vec::new()));
        let transport = CloseRacePushTransport {
            applied: Arc::clone(&applied),
            nonempty_entered: Arc::new(tokio::sync::Notify::new()),
            release_nonempty: Arc::new(tokio::sync::Notify::new()),
        };

        let subscribe_transport = transport.clone();
        let subscribe_closed = Arc::clone(&closed);
        let subscribe_subscriptions = Arc::clone(&subscriptions);
        let subscribe_enabled = Arc::clone(&enabled);
        let subscribe_push_state = Arc::clone(&push_state);
        let subscribe_task = tokio::spawn(async move {
            super::subscribe(
                subscribe_transport,
                PushCapability::InProcess,
                || Ok(SubscriptionHandle("in-flight".to_string())),
                vec![CursorScope::Type(ObjectType::Email)],
                SubscribeState {
                    subscriptions: subscribe_subscriptions,
                    enabled: subscribe_enabled,
                    push_state: subscribe_push_state,
                    closed: subscribe_closed,
                },
            )
            .await
        });
        transport.nonempty_entered.notified().await;
        closed.store(true, Ordering::Release);

        let close_task = tokio::spawn(disable_for_close(
            transport.clone(),
            Arc::clone(&subscriptions),
            Arc::clone(&enabled),
            Arc::clone(&push_state),
        ));
        tokio::task::yield_now().await;
        transport.release_nonempty.notify_one();
        subscribe_task
            .await
            .expect("subscribe task joins")
            .expect("a subscribe already in flight may commit before close");
        close_task
            .await
            .expect("close task joins")
            .expect("close applies the empty union");

        assert_eq!(
            applied.lock().expect("apply log").clone(),
            vec![
                ([DataType::Email].into_iter().collect(), None),
                (DataTypeSet::new(), None),
            ]
        );
        assert!(subscriptions.scopes.lock().await.is_empty());
        assert!(enabled.lock().await.is_empty());
        assert_eq!(push_state.lock().await.as_deref(), None);

        let refused = super::subscribe(
            transport,
            PushCapability::InProcess,
            || Ok(SubscriptionHandle("after-close".to_string())),
            vec![CursorScope::Type(ObjectType::Email)],
            SubscribeState {
                subscriptions,
                enabled,
                push_state,
                closed,
            },
        )
        .await
        .expect_err("a waiter after close cannot re-enable push");
        assert_eq!(
            refused.kind(),
            &bifrost_types::AccountErrorKind::AccountClosed
        );
        assert_eq!(applied.lock().expect("apply log").len(), 2);
    }

    /// The knock-on the dead-sink failure caused. After a WebSocket drop
    /// the engine's reopen tears each old handle down on the OLD account,
    /// whose sink is dead; the teardown failed, the record was marked
    /// `teardown_unconfirmed`, and unconfirmed records are never recreated
    /// on the replacement, so the consumer's subscription vanished.
    ///
    /// Push is per connection, so the dead connection's subscription is
    /// already gone: the removal succeeds and commits, and the next
    /// connection's re-enable applies the narrowed union.
    #[tokio::test]
    async fn an_unsubscribe_on_a_dead_sink_completes_and_the_next_connection_applies_it() {
        for error in [sink_refused as fn() -> crate::Error, sink_failed_mid_flush] {
            let kept = SubscriptionHandle("kept".to_string());
            let dropped = SubscriptionHandle("dropped".to_string());
            let subscriptions = test_subscriptions(HashMap::from([
                (
                    kept.clone(),
                    [CursorScope::Type(ObjectType::Email)].into_iter().collect(),
                ),
                (
                    dropped.clone(),
                    [CursorScope::Type(ObjectType::Mailbox)]
                        .into_iter()
                        .collect(),
                ),
            ]));
            let enabled = Arc::new(Mutex::new(
                [DataType::Email, DataType::Mailbox].into_iter().collect(),
            ));
            let push_state = Arc::new(Mutex::new(Some("push-7".into())));

            unsubscribe(
                FailingPushSetTransport { error },
                dropped.clone(),
                Arc::clone(&subscriptions),
                Arc::clone(&enabled),
                Arc::clone(&push_state),
            )
            .await
            .expect("the dead connection's subscription is already gone");

            assert!(!subscriptions.scopes.lock().await.contains_key(&dropped));
            assert!(subscriptions.scopes.lock().await.contains_key(&kept));

            let applied = Arc::new(StdMutex::new(Vec::new()));
            reconcile_push_set(
                &RecordingPushTransport {
                    fail: false,
                    applied: Arc::clone(&applied),
                },
                &subscriptions,
                &enabled,
                &push_state,
                true,
            )
            .await
            .expect("re-enable succeeds");
            let applied = applied.lock().expect("apply log").clone();
            assert_eq!(
                applied,
                vec![(
                    [DataType::Email].into_iter().collect::<DataTypeSet>(),
                    Some("push-7".into())
                )],
                "the next connection carries the narrowed union and the live position"
            );
        }
    }

    /// The absorption is for a finished or not-yet-made connection only. Any
    /// other failure is still reported, and still commits nothing.
    #[tokio::test]
    async fn an_unsubscribe_that_fails_otherwise_still_fails_and_commits_nothing() {
        let handle = SubscriptionHandle("only".to_string());
        let subscriptions = test_subscriptions(HashMap::from([(
            handle.clone(),
            [CursorScope::Type(ObjectType::Email)].into_iter().collect(),
        )]));
        let enabled = Arc::new(Mutex::new([DataType::Email].into_iter().collect()));

        unsubscribe(
            FailingPushSetTransport {
                error: unrelated_failure,
            },
            handle.clone(),
            Arc::clone(&subscriptions),
            Arc::clone(&enabled),
            Arc::new(Mutex::new(None)),
        )
        .await
        .expect_err("only a failed sink write proves the connection finished");

        assert!(subscriptions.scopes.lock().await.contains_key(&handle));
        assert_eq!(
            *enabled.lock().await,
            [DataType::Email].into_iter().collect::<DataTypeSet>()
        );
    }

    #[tokio::test]
    async fn a_failed_subscribe_commits_neither_handle_nor_enabled_union() {
        let subscriptions = Arc::new(PushSubscriptions::new());
        let enabled = Arc::new(Mutex::new(HashSet::new()));
        let result = subscribe(
            RecordingPushTransport {
                fail: true,
                applied: Arc::new(StdMutex::new(Vec::new())),
            },
            PushCapability::InProcess,
            SubscriptionHandle("hidden".to_string()),
            vec![CursorScope::Type(ObjectType::Email)],
            Arc::clone(&subscriptions),
            Arc::clone(&enabled),
            Arc::new(Mutex::new(None)),
        )
        .await;

        assert!(result.is_err());
        assert!(subscriptions.scopes.lock().await.is_empty());
        assert!(enabled.lock().await.is_empty());
    }

    /// Subscribing before the reader's first handshake is not a refusal: the
    /// sink is simply not installed yet. It used to be a terminal
    /// `Unsupported`, and the engine's reopen aborts on any error from the
    /// replacement's subscribe, so a slow WebSocket endpoint during reopen
    /// could pause the whole account. It now commits the desired set, and the
    /// first connection's re-enable applies it.
    #[tokio::test]
    async fn a_subscribe_before_the_first_connect_is_a_deferred_success() {
        let subscriptions = Arc::new(PushSubscriptions::new());
        let enabled = Arc::new(Mutex::new(HashSet::new()));
        let push_state = Arc::new(Mutex::new(None));
        let handle = SubscriptionHandle("early".to_string());
        let (returned, accepted) = subscribe(
            FailingPushSetTransport {
                error: || crate::Error::WebSocketNotConnected,
            },
            PushCapability::InProcess,
            handle.clone(),
            vec![CursorScope::Type(ObjectType::Email)],
            Arc::clone(&subscriptions),
            Arc::clone(&enabled),
            Arc::clone(&push_state),
        )
        .await
        .expect("no connection yet is a deferred success, not a refusal");
        assert_eq!(returned, Some(handle.clone()));
        assert_eq!(accepted, vec![true]);
        assert!(subscriptions.scopes.lock().await.contains_key(&handle));

        let applied = Arc::new(StdMutex::new(Vec::new()));
        reconcile_push_set(
            &RecordingPushTransport {
                fail: false,
                applied: Arc::clone(&applied),
            },
            &subscriptions,
            &enabled,
            &push_state,
            true,
        )
        .await
        .expect("re-enable succeeds");
        assert_eq!(
            applied.lock().expect("apply log").clone(),
            vec![([DataType::Email].into_iter().collect::<DataTypeSet>(), None)],
            "the first connection applies the set committed before it existed"
        );

        // And the matching teardown before any connection completes too:
        // nothing exists server-side to narrow.
        unsubscribe(
            FailingPushSetTransport {
                error: || crate::Error::WebSocketNotConnected,
            },
            handle.clone(),
            Arc::clone(&subscriptions),
            Arc::clone(&enabled),
            Arc::clone(&push_state),
        )
        .await
        .expect("no connection yet has nothing to tear down");
        assert!(subscriptions.scopes.lock().await.is_empty());
        assert!(enabled.lock().await.is_empty());
    }

    #[tokio::test]
    async fn subscribe_reports_each_supported_and_unsupported_position() {
        let result = subscribe(
            RecordingPushTransport {
                fail: false,
                applied: Arc::new(StdMutex::new(Vec::new())),
            },
            PushCapability::InProcess,
            SubscriptionHandle("mixed".to_string()),
            vec![
                CursorScope::Type(ObjectType::Email),
                CursorScope::Query(bifrost_types::QueryId("q1".to_string())),
                CursorScope::Type(ObjectType::Email),
            ],
            Arc::new(PushSubscriptions::new()),
            Arc::new(Mutex::new(HashSet::new())),
            Arc::new(Mutex::new(None)),
        )
        .await
        .expect("supported subset applies");

        assert_eq!(result.1, vec![true, false, true]);
    }

    #[tokio::test]
    async fn unmappable_push_scopes_are_refused_without_committing() {
        let applied = Arc::new(StdMutex::new(Vec::new()));
        let subscriptions = Arc::new(PushSubscriptions::new());
        let enabled = Arc::new(Mutex::new(HashSet::new()));
        let result = subscribe(
            RecordingPushTransport {
                fail: false,
                applied: Arc::clone(&applied),
            },
            PushCapability::InProcess,
            SubscriptionHandle("none".to_string()),
            vec![CursorScope::Query(bifrost_types::QueryId("q1".to_string()))],
            Arc::clone(&subscriptions),
            Arc::clone(&enabled),
            Arc::new(Mutex::new(None)),
        )
        .await
        .expect("scope refusals are reported as outcomes");

        assert!(result.0.is_none());
        assert_eq!(result.1, vec![false]);
        assert!(subscriptions.scopes.lock().await.is_empty());
        assert!(enabled.lock().await.is_empty());
        assert!(applied.lock().expect("apply log").is_empty());
    }

    /// Reconfiguring the live data-type set must carry the last acknowledged
    /// RFC 8887 position onto the new `WebSocketPushEnable`. Sending `None`
    /// there abandons the position, so changes around the reconfigure are
    /// never replayed - the same outage window the reconnect fix closes.
    #[tokio::test]
    async fn reconfiguring_the_data_type_set_preserves_the_push_position() {
        let applied = Arc::new(StdMutex::new(Vec::new()));
        let subscriptions = Arc::new(PushSubscriptions::new());
        let enabled = Arc::new(Mutex::new([DataType::Email].into_iter().collect()));
        let push_state = Arc::new(Mutex::new(Some("push-7".into())));

        subscribe(
            RecordingPushTransport {
                fail: false,
                applied: Arc::clone(&applied),
            },
            PushCapability::InProcess,
            SubscriptionHandle("second".to_string()),
            vec![CursorScope::Type(ObjectType::Mailbox)],
            Arc::clone(&subscriptions),
            Arc::clone(&enabled),
            Arc::clone(&push_state),
        )
        .await
        .expect("reconfigure applies");

        assert_eq!(
            applied.lock().expect("apply log")[0].1.as_deref(),
            Some("push-7"),
            "the reconfigure frame must carry the live position"
        );
        assert_eq!(push_state.lock().await.as_deref(), Some("push-7"));
    }

    /// The other half: once the last subscription goes away the frame is a
    /// disable, the position it belonged to is retired, and a reconnect after
    /// that must NOT replay it. Retaining the value here would make the
    /// reconnect fix produce a wrong replay the original bug could not.
    #[tokio::test]
    async fn a_reconnect_after_the_last_unsubscribe_replays_no_stale_position() {
        let applied = Arc::new(StdMutex::new(Vec::new()));
        let handle = SubscriptionHandle("only".to_string());
        let subscriptions = test_subscriptions(HashMap::from([(
            handle.clone(),
            [CursorScope::Type(ObjectType::Email)].into_iter().collect(),
        )]));
        let enabled = Arc::new(Mutex::new([DataType::Email].into_iter().collect()));
        let push_state = Arc::new(Mutex::new(Some("push-7".into())));

        unsubscribe(
            RecordingPushTransport {
                fail: false,
                applied: Arc::clone(&applied),
            },
            handle,
            Arc::clone(&subscriptions),
            Arc::clone(&enabled),
            Arc::clone(&push_state),
        )
        .await
        .expect("unsubscribe applies");

        assert!(push_state.lock().await.is_none());

        let transport = RecordingPushTransport {
            fail: false,
            applied: Arc::clone(&applied),
        };
        reconcile_push_set(&transport, &subscriptions, &enabled, &push_state, true)
            .await
            .expect("re-enable succeeds");
        assert_eq!(
            applied.lock().expect("apply log")[1].1,
            None,
            "a reconnect after the subscription was retired must start cold"
        );
    }

    /// An orphaned handle retried against a newer instance is unknown there.
    /// Push state is per-connection, so that must delete nothing: the live
    /// subscription survives and no frame reaches the live socket.
    #[tokio::test]
    async fn unsubscribing_an_unknown_handle_leaves_live_subscriptions_intact() {
        let applied = Arc::new(StdMutex::new(Vec::new()));
        let live = SubscriptionHandle("live".to_string());
        let email: DataTypeSet = [DataType::Email].into_iter().collect();
        let subscriptions = test_subscriptions(HashMap::from([(
            live.clone(),
            [CursorScope::Type(ObjectType::Email)].into_iter().collect(),
        )]));
        let enabled = Arc::new(Mutex::new(email.clone()));
        let push_state = Arc::new(Mutex::new(Some("push-3".into())));

        unsubscribe(
            RecordingPushTransport {
                fail: false,
                applied: Arc::clone(&applied),
            },
            SubscriptionHandle("orphan-from-old-connection".to_string()),
            Arc::clone(&subscriptions),
            Arc::clone(&enabled),
            Arc::clone(&push_state),
        )
        .await
        .expect("unknown handle unsubscribes cleanly");

        assert!(subscriptions.scopes.lock().await.contains_key(&live));
        assert_eq!(*enabled.lock().await, email);
        assert_eq!(push_state.lock().await.as_deref(), Some("push-3"));
        assert!(
            applied.lock().expect("apply log").is_empty(),
            "a handle this instance never issued puts nothing on its socket"
        );
    }

    /// The replay is only as good as the capture. A frame carrying a
    /// `pushState` must move the cached position, a frame without one must
    /// leave it alone (RFC 8887 makes the property optional, and treating an
    /// absent one as "reset to cold" would throw the position away on the
    /// first server that omits it), and a `Group` reports its LAST member's
    /// position rather than its first.
    #[tokio::test]
    async fn the_reader_captures_the_latest_push_state_and_never_unsets_it() {
        let state = Arc::new(Mutex::new(None));

        remember_push_state(
            &state_change("u1", DataType::Email, "s1").decompose(),
            &state,
        )
        .await;
        assert!(state.lock().await.is_none(), "no pushState, nothing cached");

        let with_state = || {
            let mut object = state_change("u1", DataType::Email, "s1");
            if let PushObject::StateChange { push_state, .. } = &mut object {
                *push_state = Some("ps-1".into());
            }
            object
        };
        remember_push_state(&with_state().decompose(), &state).await;
        assert_eq!(state.lock().await.as_deref(), Some("ps-1"));

        remember_push_state(
            &state_change("u1", DataType::Email, "s2").decompose(),
            &state,
        )
        .await;
        assert_eq!(
            state.lock().await.as_deref(),
            Some("ps-1"),
            "a frame without a pushState must not clear the position"
        );

        let mut later = state_change("u1", DataType::Mailbox, "s3");
        if let PushObject::StateChange { push_state, .. } = &mut later {
            *push_state = Some("ps-2".into());
        }
        let group = PushObject::Group {
            entries: vec![with_state(), later],
        };
        remember_push_state(&group.decompose(), &state).await;
        assert_eq!(state.lock().await.as_deref(), Some("ps-2"));
    }

    #[tokio::test]
    async fn reconnect_replays_the_last_push_state() {
        let applied = Arc::new(StdMutex::new(Vec::new()));
        let transport = RecordingPushTransport {
            fail: false,
            applied: Arc::clone(&applied),
        };
        let enabled = Arc::new(Mutex::new([DataType::Email].into_iter().collect()));
        let state = Arc::new(Mutex::new(Some("push-7".into())));

        let subscriptions = test_subscriptions(HashMap::from([(
            SubscriptionHandle("live".into()),
            [CursorScope::Type(ObjectType::Email)].into_iter().collect(),
        )]));
        reconcile_push_set(&transport, &subscriptions, &enabled, &state, true)
            .await
            .expect("re-enable succeeds");

        assert_eq!(
            applied.lock().expect("apply log")[0].1.as_deref(),
            Some("push-7")
        );
    }

    #[tokio::test]
    async fn a_live_push_lane_changes_the_union_only_for_the_last_scope_of_a_type() {
        let primary = CursorScope::Type(ObjectType::Email);
        let mailbox = CursorScope::Type(ObjectType::Mailbox);
        let shared = foreign_scope("acct-foreign");
        let subscriptions = test_subscriptions(HashMap::from([
            (
                SubscriptionHandle("primary".into()),
                [primary.clone(), mailbox].into_iter().collect(),
            ),
            (
                SubscriptionHandle("shared".into()),
                [shared.clone()].into_iter().collect(),
            ),
        ]));
        let applied = Arc::new(StdMutex::new(Vec::new()));
        let mut lane = session(
            RecordingPushTransport {
                fail: false,
                applied: Arc::clone(&applied),
            },
            Arc::clone(&subscriptions),
            Arc::new(Mutex::new(HashSet::new())),
            Arc::new(Mutex::new(None)),
            CancellationToken::new(),
            ReconnectPolicy::default(),
            Arc::new(routing()),
            bifrost_types::LaneLease::new(),
            bifrost_types::SessionStop::never(),
        );
        assert!(matches!(lane.next().await, Some(E::Established)));
        subscriptions.set_withdrawn(&shared, true);
        assert!(futures::poll!(lane.next()).is_pending());
        assert_eq!(applied.lock().expect("apply log").len(), 1);

        subscriptions.set_withdrawn(&primary, true);
        assert!(futures::poll!(lane.next()).is_pending());
        assert_eq!(
            applied.lock().expect("apply log")[1].0,
            [DataType::Mailbox].into_iter().collect(),
        );

        subscriptions.set_withdrawn(&shared, false);
        assert!(futures::poll!(lane.next()).is_pending());
        assert_eq!(
            applied.lock().expect("apply log")[2].0,
            [DataType::Email, DataType::Mailbox].into_iter().collect(),
        );
    }

    #[test]
    fn the_enabled_data_type_union_spans_every_live_subscription() {
        let mut subscriptions: HashMap<SubscriptionHandle, HashSet<CursorScope>> = HashMap::new();
        subscriptions.insert(
            SubscriptionHandle("a".to_string()),
            [CursorScope::Type(ObjectType::Email)].into_iter().collect(),
        );
        subscriptions.insert(
            SubscriptionHandle("b".to_string()),
            [
                CursorScope::Type(ObjectType::Email),
                CursorScope::Type(ObjectType::Mailbox),
            ]
            .into_iter()
            .collect(),
        );

        let union = union_data_types(&subscriptions, &HashSet::new());
        assert_eq!(union.len(), 2);
        assert!(union.contains(&DataType::Email));
        assert!(union.contains(&DataType::Mailbox));

        // Dropping one handle leaves only the other's types, which is what
        // drives `apply_push_set` back down to a narrower subscription.
        subscriptions.remove(&SubscriptionHandle("b".to_string()));
        let union = union_data_types(&subscriptions, &HashSet::new());
        assert_eq!(union.len(), 1);
        assert!(union.contains(&DataType::Email));
    }

    #[tokio::test]
    async fn the_push_stream_ends_when_the_shutdown_token_is_cancelled() {
        for by_stop in [false, true] {
            let shutdown = CancellationToken::new();
            let (stopper, stop) = bifrost_types::SessionStop::pair();
            let mut events = session_over(
                SilentTransport {
                    pings: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                },
                ReconnectPolicy::default(),
                shutdown.clone(),
                stop,
            );
            assert!(matches!(events.next().await, Some(E::Established)));
            if by_stop {
                stopper.stop();
            } else {
                shutdown.cancel();
            }
            assert!(
                matches!(events.next().await, Some(E::Ended(End::Stopped))),
                "a live read loop must end on stop and on shutdown"
            );
            assert!(events.next().await.is_none());
        }
    }

    /// Which setup await the stub transport parks on forever.
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Hang {
        Handshake,
        Reenable,
    }

    /// Push transport whose chosen setup await never resolves.
    ///
    /// `entered` gains a permit the instant the reader parks inside the
    /// await under test, so a test cancels from *inside* that await
    /// rather than racing the spawn (a cancel that lands before the task
    /// runs would exit at the loop's top-of-iteration check and prove
    /// nothing).
    struct HangingTransport {
        hang: Hang,
        entered: Arc<tokio::sync::Semaphore>,
    }

    impl PushTransport for HangingTransport {
        type Stream = BoxedWsStream;

        fn connect_push(&self) -> impl Future<Output = crate::Result<Self::Stream>> + Send {
            let entered = Arc::clone(&self.entered);
            let hang = self.hang == Hang::Handshake;
            async move {
                if hang {
                    entered.add_permits(1);
                    std::future::pending::<()>().await;
                }
                // A connection that is up but silent: the reader must
                // reach its next await, not fall out of the read loop.
                let stream: Self::Stream = Box::pin(futures::stream::pending());
                Ok(stream)
            }
        }

        fn set_push_data_types(
            &self,
            _data_types: &DataTypeSet,
            _push_state: Option<PushState>,
        ) -> impl Future<Output = crate::Result<()>> + Send {
            let entered = Arc::clone(&self.entered);
            let hang = self.hang == Hang::Reenable;
            async move {
                if hang {
                    entered.add_permits(1);
                    std::future::pending::<()>().await;
                }
                Ok(())
            }
        }

        async fn ping_push(&self) -> crate::Result<()> {
            Ok(())
        }
    }

    /// Drive a session on a stub that hangs at `hang`, wait until it is
    /// parked in that await, then cancel the account shutdown and require
    /// the session to end `Stopped`.
    ///
    /// The `connect_timeout` is set far beyond the assertion window so
    /// cancellation is the only thing that can end the session; the outer
    /// bound only fires when the fix is absent.
    async fn assert_cancel_unblocks(hang: Hang) {
        let entered = Arc::new(tokio::sync::Semaphore::new(0));
        let shutdown = CancellationToken::new();
        let session = session_over(
            HangingTransport {
                hang,
                entered: Arc::clone(&entered),
            },
            ReconnectPolicy {
                initial: Duration::from_secs(3600),
                max: Duration::from_secs(3600),
                connect_timeout: Duration::from_secs(3600),
                keepalive: Duration::from_secs(3600),
            },
            shutdown.clone(),
            bifrost_types::SessionStop::never(),
        );
        let reader = tokio::spawn(session.collect::<Vec<_>>());

        let _permit = entered.acquire().await.expect("session reached the await");
        shutdown.cancel();

        let events = tokio::time::timeout(Duration::from_secs(5), reader)
            .await
            .expect("shutdown must drop the in-flight setup future, not wait on the network")
            .expect("session task panicked");
        assert!(
            matches!(events.as_slice(), [E::Ended(End::Stopped)]),
            "{events:?}"
        );
    }

    // `close()` cancels the shutdown token while a session may be parked
    // anywhere in its setup. The handshake has no protocol deadline, so a
    // cancel that only took effect between awaits would leave the session
    // and its client resources alive indefinitely.
    #[tokio::test]
    async fn a_shutdown_during_the_websocket_handshake_ends_the_reader() {
        assert_cancel_unblocks(Hang::Handshake).await;
    }

    // Same for the push re-enable that follows a successful handshake:
    // it awaits a WebSocket send holding the client's sink lock, so a
    // half-open socket parks the reader there just as indefinitely.
    #[tokio::test]
    async fn a_shutdown_during_the_push_re_enable_ends_the_reader() {
        assert_cancel_unblocks(Hang::Reenable).await;
    }

    /// Push transport whose handshake succeeds (silent but live stream)
    /// and whose re-enable fails immediately, counting attempts.
    struct FailingReenableTransport {
        attempts: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl PushTransport for FailingReenableTransport {
        type Stream = BoxedWsStream;

        async fn connect_push(&self) -> crate::Result<Self::Stream> {
            let stream: Self::Stream = Box::pin(futures::stream::pending());
            Ok(stream)
        }

        fn set_push_data_types(
            &self,
            _data_types: &DataTypeSet,
            _push_state: Option<PushState>,
        ) -> impl Future<Output = crate::Result<()>> + Send {
            let attempts = Arc::clone(&self.attempts);
            async move {
                attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                // The shape a fast re-enable failure really takes: the
                // link died between handshake and subscribe, and the
                // library refuses the frame on the closed stream.
                Err(crate::Error::WebSocketSend(
                    tokio_websockets::Error::AlreadyClosed,
                ))
            }
        }

        async fn ping_push(&self) -> crate::Result<()> {
            Ok(())
        }
    }

    // A re-enable that fails FAST (dead sink detected immediately) must
    // end the session before `Established`. Proceeding to the read loop
    // instead would announce coverage over a connection with no applied
    // subscription - a silent dead-push state the `connect_timeout` bound
    // cannot see. The session never retries; the engine owns the next one.
    #[tokio::test(start_paused = true)]
    async fn a_failed_push_re_enable_disconnects_instead_of_announcing_reconnected() {
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let events = all_events(FailingReenableTransport {
            attempts: Arc::clone(&attempts),
        })
        .await;
        assert!(
            matches!(events.as_slice(), [E::Failed(error)] if error.recovery().is_retryable()),
            "expected one retryable Failed and no Established, got {events:?}"
        );
        assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    /// Push transport that connects cleanly onto a permanently silent
    /// stream and counts pings, never answering one.
    struct SilentTransport {
        pings: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl PushTransport for SilentTransport {
        type Stream = BoxedWsStream;

        async fn connect_push(&self) -> crate::Result<Self::Stream> {
            let stream: Self::Stream = Box::pin(futures::stream::pending());
            Ok(stream)
        }

        async fn set_push_data_types(
            &self,
            _data_types: &DataTypeSet,
            _push_state: Option<PushState>,
        ) -> crate::Result<()> {
            Ok(())
        }

        async fn ping_push(&self) -> crate::Result<()> {
            self.pings.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }
    }

    // The read loop is where the reader spends its life, and a half-open
    // socket never errors and never closes there. Silence past the
    // keepalive must therefore provoke a ping, and an unanswered ping must
    // end the connection - otherwise push is dead for the life of the
    // account and the engine cannot tell it apart from a quiet mailbox.
    #[tokio::test(start_paused = true)]
    async fn a_silent_connection_is_pinged_and_dropped_when_the_pong_never_comes() {
        let pings = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let events: Vec<_> = session_over(
            SilentTransport {
                pings: Arc::clone(&pings),
            },
            ReconnectPolicy {
                initial: Duration::from_secs(1),
                max: Duration::from_secs(60),
                connect_timeout: Duration::from_secs(5),
                keepalive: Duration::from_secs(10),
            },
            CancellationToken::new(),
            bifrost_types::SessionStop::never(),
        )
        .collect()
        .await;
        assert!(
            matches!(events.as_slice(), [E::Established, E::Ended(End::Lost)]),
            "an unanswered keepalive must end the session Lost, got {events:?}"
        );
        assert_eq!(
            pings.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "the session must probe the silent link once rather than park on it"
        );
    }

    /// Push transport whose stream yields one non-terminal error right
    /// away - the shape of a server that rejects the push-enable frame,
    /// whose only failure signal is an asynchronous `RequestError` on the
    /// read stream. Records when each connect happened.
    ///
    /// Merely REACHING the read loop is not progress: if it counted as
    /// `Healthy`, the engine would reset the lane backoff on every
    /// session and a peer that only ever rejects would get a 1 Hz
    /// handshake storm (`a_session_that_reads_no_traffic_never_reports_healthy`).
    struct RejectingTransport {
        connects: Arc<std::sync::Mutex<Vec<tokio::time::Instant>>>,
    }

    impl PushTransport for RejectingTransport {
        type Stream = BoxedWsStream;

        async fn connect_push(&self) -> crate::Result<Self::Stream> {
            self.connects
                .lock()
                .expect("connect log")
                .push(tokio::time::Instant::now());
            let stream: Self::Stream = Box::pin(futures::stream::once(async {
                Err(crate::Error::WebSocketClosed)
            }));
            Ok(stream)
        }

        async fn set_push_data_types(
            &self,
            _data_types: &DataTypeSet,
            _push_state: Option<PushState>,
        ) -> crate::Result<()> {
            Ok(())
        }

        async fn ping_push(&self) -> crate::Result<()> {
            Ok(())
        }
    }

    include!("push_session_tests.rs");
}
