//! Push: the bounded invalidation ingress, the `InvalidationSink`
//! implementation, the reconciler and the engine-owned push lanes.
//!
//! Two push paths converge on one per-account [`PushIngress`]:
//! - In-process: the lane supervisor (`lanes`) drives every
//!   `Account::push_stream` session and hands its `Invalidated` items to
//!   the ingress.
//! - Out-of-process: the consumer holds an `Arc<dyn InvalidationSink>`
//!   (from `SyncEngine::invalidation_sink`) and calls `push` from its
//!   Pub/Sub or webhook receiver; invalidations enter the ingress and
//!   control events are acted on synchronously (`route_watch_event`).
//!
//! The reconciler drains the ingress into its work set and drives the
//! affected scopes. Output flows to the same broadcast as the
//! multiplexer's, so consumers see one unified `Change` stream.
pub mod health;
pub mod ingress;
pub mod reconciler;
pub mod subscription;
pub(crate) mod supervisor;
pub(crate) mod teardown;

use crate::cancel::{BoundaryRequest, BoundaryView};
use crate::delivery::{ChangeDelivery, EventScope, MultiplexerEvent};
use crate::engine::supervisor::{ReopenRequest, ReopenSender, Stamp};
use crate::recovery::RecoveryPlan;
use crate::throttle::ThrottleBucket;
use crate::{InvalidationSink, SinkPush, WatchEvent};
use bifrost_types::{AccountId, HintPayload, SyncEvent, Warning, WarningKind};
use dashmap::DashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::mpsc;

pub use ingress::{InvalidationIntent, PendingPush, PushHints, PushIngress};
pub use reconciler::{Reconciler, scopes_for_hint};
pub(crate) use subscription::RegisteredSubscription;
pub use subscription::SubscriptionRegistry;

/// What the sink needs of one attached account to act on a consumer push.
#[derive(Debug, Clone)]
pub struct SinkTarget {
    pub ingress: Arc<PushIngress>,
    pub delivery: Arc<ChangeDelivery>,
    pub reopen_tx: ReopenSender,
    pub throttles: Arc<ThrottleBucket>,
    /// The account's boundary, read synchronously (`peek`) before an engine
    /// directive is queued.
    pub boundary: BoundaryView,
}

/// What the sink needs to judge an attributed push: the attachment the
/// target was registered for, the slot's installed incarnation and the
/// cursor registry where scoped verdicts take their receipt stamps.
#[derive(Clone)]
pub(crate) struct SinkIdentity {
    pub(crate) attachment: u64,
    pub(crate) cursors: Arc<crate::cursor::CursorRegistry>,
    pub(crate) current: Arc<arc_swap::ArcSwap<crate::types::Incarnation>>,
}

impl std::fmt::Debug for SinkIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SinkIdentity")
            .field("attachment", &self.attachment)
            .field("generation", &self.current.load().generation())
            .finish()
    }
}

#[derive(Debug)]
struct Registered {
    target: SinkTarget,
    identity: SinkIdentity,
}

/// How an attributed push relates to the installed incarnation.
enum Attribution {
    /// Names the installed incarnation, whose generation stamps a directive.
    Current(crate::types::AccountGeneration),
    /// An earlier cutover of this attachment: wakes only.
    Earlier,
    /// Another attachment, or a cutover that was never installed: nothing.
    Foreign,
}

/// Engine-side `InvalidationSink` implementation.
///
/// `targets` is the registry of attached accounts: `attach` inserts,
/// `detach` removes. The coarsening counter is read by
/// [`InvalidationSinkInner::dropped`], and with the `metrics` feature is also
/// published as `bifrost_sync_push_dropped_total`.
#[derive(Debug)]
pub struct InvalidationSinkInner {
    targets: DashMap<AccountId, Registered>,
    coarsened: Arc<AtomicU64>,
}

impl InvalidationSinkInner {
    #[must_use]
    pub fn new() -> Self {
        Self {
            targets: DashMap::new(),
            coarsened: Arc::new(AtomicU64::new(0)),
        }
    }
    /// Route consumer pushes for `account` to `target`, replacing any
    /// earlier registration.
    pub(crate) fn register(&self, account: AccountId, target: SinkTarget, identity: SinkIdentity) {
        self.targets
            .insert(account, Registered { target, identity });
    }
    /// Stop routing pushes for `account` and close its ingress, so the
    /// reconciler finishes its sweep and returns.
    pub fn unregister(&self, account: &AccountId) {
        if let Some((_, registered)) = self.targets.remove(account) {
            registered.target.ingress.close();
        }
    }
    /// Stop admitting pushes for `account` without closing its ingress, and
    /// hand the ingress back for the caller to close once its reader has been
    /// told to stop. Detach calls this under its lifecycle reservation BEFORE
    /// the slot leaves the account map, so an account no longer listed as
    /// attached admits no consumer push: a call that already routed may still
    /// answer `Accepted`, one arriving after this answers `NotAttached`. Closing
    /// the ingress here instead would wake the reconciler for a final sweep
    /// before detach has stopped it. `DashMap::remove` waits for a routing call
    /// holding the entry, so none is mid-route when this returns.
    pub(crate) fn retire_route(&self, account: &AccountId) -> Option<Arc<PushIngress>> {
        self.targets
            .remove(account)
            .map(|(_, registered)| registered.target.ingress)
    }
    /// Number of distinct-hint coarsenings into a full reconcile. No
    /// reconciliation obligation is lost by a coarsening.
    #[must_use]
    pub fn dropped(&self) -> u64 {
        self.coarsened.load(Ordering::Relaxed)
    }
    /// An ingress counting its coarsenings on this sink's counter.
    #[must_use]
    pub fn new_ingress(&self, capacity: usize) -> Arc<PushIngress> {
        Arc::new(PushIngress::with_counter(
            capacity,
            Arc::clone(&self.coarsened),
        ))
    }
}
impl Default for InvalidationSinkInner {
    fn default() -> Self {
        Self::new()
    }
}
impl InvalidationSink for InvalidationSinkInner {
    fn push(&self, account: AccountId, event: WatchEvent) -> SinkPush {
        let outcome = match self.targets.get(&account) {
            Some(entry) => {
                route_watch_event(&entry.value().target, &account, event, Stamp::Unattributed)
            }
            None => SinkPush::NotAttached,
        };
        crate::telemetry::push_intake(&outcome);
        outcome
    }

    fn push_attributed(
        &self,
        account: AccountId,
        revision: crate::TopologyRevision,
        event: WatchEvent,
    ) -> SinkPush {
        let outcome = match self.targets.get(&account) {
            Some(entry) => {
                let Registered { target, identity } = entry.value();
                match attribute(identity, revision) {
                    Attribution::Current(generation) => {
                        let stamp = match &event {
                            WatchEvent::Terminated(error) => {
                                let scope = match error.recovery() {
                                    bifrost_types::RecoveryClass::Engine(directive) => {
                                        directive.target_scope()
                                    }
                                    _ => None,
                                };
                                Stamp::at_receipt(
                                    generation,
                                    &identity.cursors,
                                    scope.as_ref(),
                                    error,
                                )
                            }
                            _ => Stamp::Incarnation(generation),
                        };
                        route_watch_event(target, &account, event, stamp)
                    }
                    // A superseded watch's invalidation still reports a real
                    // change on this account: a user must not miss mail
                    // because the subscription that saw it predates a
                    // reconnect. Its hint was resolved against the retired
                    // topology, so it wakes a full reconcile rather than a
                    // narrow one. Its health, advice and terminations
                    // describe a connection that is gone and are dropped,
                    // throttles included.
                    Attribution::Earlier => match event {
                        WatchEvent::Invalidated { .. } | WatchEvent::Reconnected => {
                            target.ingress.invalidate_from_sink(&HintPayload::Unknown);
                            SinkPush::Accepted
                        }
                        _ => SinkPush::Superseded,
                    },
                    Attribution::Foreign => SinkPush::Superseded,
                }
            }
            None => SinkPush::NotAttached,
        };
        crate::telemetry::push_intake(&outcome);
        outcome
    }
}

/// One load of the installed incarnation is the admission point. Effects
/// admitted here may land just after a cutover that commits concurrently
/// (a throttle or warning, like the engine's own lanes); a queued directive
/// is still fenced, by its stamp, at the recovery listener.
fn attribute(identity: &SinkIdentity, revision: crate::TopologyRevision) -> Attribution {
    if revision.attachment() != identity.attachment {
        return Attribution::Foreign;
    }
    let installed = identity.current.load().generation();
    match revision.generation().cmp(&installed) {
        std::cmp::Ordering::Equal => Attribution::Current(installed),
        std::cmp::Ordering::Less => Attribution::Earlier,
        // Ahead of the installed incarnation cannot happen while revision
        // and generation move together; fail closed if it ever does.
        std::cmp::Ordering::Greater => Attribution::Foreign,
    }
}

pub(crate) fn broadcast(target: &SinkTarget, event: SyncEvent<bifrost_types::Change>) {
    // Push status is advisory; no cursor or acknowledgement depends on delivery.
    // Callers supply status events, never checkpoint-bearing data.
    let event = match event {
        SyncEvent::Warning(warning) => {
            target
                .delivery
                .publish_warning(EventScope::Account, warning);
            return;
        }
        event => event,
    };
    let _ = target.delivery.publish_unacked(MultiplexerEvent::unacked(
        EventScope::Account,
        Arc::new(event),
    ));
}

/// The single synchronous handler for a consumer-injected event. Nothing
/// control-shaped is stored: invalidations enter the bounded ingress,
/// warnings and terminal failures are broadcast at once, throttles are
/// recorded at once, and an engine directive is either queued on the reopen
/// channel or handed back as `Refused` (boundary not `Run`, or queue full).
/// Control events therefore overtake invalidations still pending in the
/// ingress, which nothing downstream depends on.
pub(crate) fn route_watch_event(
    target: &SinkTarget,
    account: &AccountId,
    event: WatchEvent,
    stamp: Stamp,
) -> SinkPush {
    match event {
        WatchEvent::Invalidated { hint } => target.ingress.invalidate_from_sink(&hint.payload),
        WatchEvent::Reconnected => target.ingress.invalidate_from_sink(&HintPayload::Unknown),
        WatchEvent::Disconnected => broadcast(
            target,
            SyncEvent::Warning(Warning::user_safe(
                WarningKind::Engine(bifrost_types::EngineNotice::PushDisconnected { lane: None }),
                "push transport disconnected",
            )),
        ),
        WatchEvent::Warning(warning) => broadcast(target, SyncEvent::Warning(warning)),
        WatchEvent::Terminated(error) => match crate::recovery::dispatch_stream_failure(
            error.clone(),
            &target.throttles,
            account,
        ) {
            RecoveryPlan::Engine(directive) => {
                if target.boundary.peek() != BoundaryRequest::Run {
                    return SinkPush::Refused(WatchEvent::Terminated(error));
                }
                // `push` sends `Stamp::Unattributed`: that door names no
                // instance, so the directive applies to whichever incarnation
                // is current when the listener reaches it, and sampling the
                // current generation here would label an event that may
                // predate a reattach with the replacement's identity.
                // `push_attributed` binds the account to the consumer's revision
                // and samples its scoped verdicts on receipt.
                return match target.reopen_tx.try_send(ReopenRequest::Recovery {
                    scope: directive.target_scope(),
                    error,
                    stamp,
                }) {
                    Ok(()) => SinkPush::Accepted,
                    Err(mpsc::error::TrySendError::Full(ReopenRequest::Recovery {
                        error, ..
                    })) => SinkPush::Refused(WatchEvent::Terminated(error)),
                    Err(_) => SinkPush::NotAttached,
                };
            }
            RecoveryPlan::Retry(_) | RecoveryPlan::Reconcile(_) => {
                // The injected watch owns its reconnect. Dispatch records the
                // structured failure and holds; warning is advisory because the
                // engine has no transport handle it could reopen here.
                broadcast(
                    target,
                    SyncEvent::Warning(
                        Warning::user_safe(
                            WarningKind::Engine(bifrost_types::EngineNotice::PushRetrying),
                            "push stream terminated with retryable recovery",
                        )
                        .with_error(error),
                    ),
                );
            }
            RecoveryPlan::Terminal(fatal) => {
                // Not `Terminated`: polling continues, so an account-scoped
                // termination would read as "account dead" to a consumer UI.
                broadcast(
                    target,
                    SyncEvent::Warning(
                        Warning::user_safe(
                            WarningKind::Engine(bifrost_types::EngineNotice::PushDegraded {
                                lane: None,
                            }),
                            "push watch failed; polling continues",
                        )
                        .with_error(fatal.into_inner()),
                    ),
                );
            }
        },
    }
    SinkPush::Accepted
}

#[must_use]
pub fn shared_sink() -> Arc<InvalidationSinkInner> {
    Arc::new(InvalidationSinkInner::new())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{cancel::Boundary, delivery::ChangesReceiver};
    use bifrost_types::{AccountError, AccountErrorBuilder, CursorScope, PrimaryCause, StateCause};
    fn setup() -> (
        InvalidationSinkInner,
        AccountId,
        SinkTarget,
        Boundary,
        mpsc::Receiver<ReopenRequest>,
        ChangesReceiver,
    ) {
        let (sink, account, target, boundary, reopen_rx, rx, _, _) = setup_attributed();
        (sink, account, target, boundary, reopen_rx, rx)
    }
    /// [`setup`] plus the registered identity: the slot's installed
    /// incarnation and the first topology revision of its attachment.
    #[allow(clippy::type_complexity)]
    fn setup_attributed() -> (
        InvalidationSinkInner,
        AccountId,
        SinkTarget,
        Boundary,
        mpsc::Receiver<ReopenRequest>,
        ChangesReceiver,
        SinkIdentity,
        crate::TopologyRevision,
    ) {
        let sink = InvalidationSinkInner::new();
        let account = AccountId("sink".into());
        let (boundary, view) = Boundary::new();
        let (reopen_tx, reopen_rx) = mpsc::channel(1);
        let delivery = Arc::new(ChangeDelivery::with_ring_capacity(8));
        let rx = delivery.observe();
        let target = SinkTarget {
            ingress: sink.new_ingress(1),
            delivery,
            reopen_tx: reopen_tx.into(),
            throttles: Arc::new(ThrottleBucket::new()),
            boundary: view,
        };
        let revision = crate::TopologyRevision::first();
        let stub: Arc<dyn bifrost_types::Account> =
            Arc::new(crate::test_common::StubAccount::new(Vec::new()));
        let identity = SinkIdentity {
            attachment: revision.attachment(),
            cursors: Arc::new(crate::cursor::CursorRegistry::new()),
            current: Arc::new(arc_swap::ArcSwap::from_pointee(
                crate::types::Incarnation::new(
                    stub,
                    crate::types::Incarnation::initial_generation(),
                ),
            )),
        };
        sink.register(account.clone(), target.clone(), identity.clone());
        (
            sink, account, target, boundary, reopen_rx, rx, identity, revision,
        )
    }
    /// Installs the next incarnation, as a committed cutover does, and
    /// returns the revision that cutover publishes.
    fn cut_over(
        identity: &SinkIdentity,
        revision: crate::TopologyRevision,
    ) -> crate::TopologyRevision {
        let installed = identity.current.load_full();
        identity
            .current
            .store(Arc::new(crate::types::Incarnation::new(
                Arc::clone(installed.account()),
                installed.replacement_generation(),
            )));
        revision.successor()
    }
    fn restart() -> AccountError {
        AccountErrorBuilder::new(PrimaryCause::State(StateCause::CapabilityChanged {
            delta: None,
        }))
        .try_build()
        .expect("restart")
    }
    #[test]
    fn sink_reconnected_requests_a_full_reconcile() {
        let (sink, account, target, _, _, _) = setup();
        assert!(matches!(
            sink.push(account, WatchEvent::Reconnected),
            SinkPush::Accepted
        ));
        assert!(matches!(
            target.ingress.take().intent,
            crate::push::InvalidationIntent::Full
        ));
    }
    #[test]
    fn sink_push_for_an_unknown_account_is_not_attached() {
        assert!(matches!(
            InvalidationSinkInner::new().push(AccountId("unknown".into()), WatchEvent::Reconnected),
            SinkPush::NotAttached
        ));
    }
    #[test]
    fn sink_engine_directive_is_refused_with_its_event_when_the_reopen_queue_is_full() {
        let (sink, account, _, _boundary, mut reopen, _) = setup();
        assert!(matches!(
            sink.push(account.clone(), WatchEvent::Terminated(restart())),
            SinkPush::Accepted
        ));
        let error = restart();
        let SinkPush::Refused(WatchEvent::Terminated(returned)) =
            sink.push(account, WatchEvent::Terminated(error.clone()))
        else {
            panic!("must return original event");
        };
        assert_eq!(returned.message_key(), error.message_key());
        assert!(reopen.try_recv().is_ok());
        assert!(reopen.try_recv().is_err());
    }
    /// The same saturation contract on the engine's own reopen queue, where
    /// the request is wrapped as it is enqueued: a full queue hands the
    /// original termination back, and a closed one reads as not attached.
    #[test]
    fn sink_on_the_engine_queue_refuses_when_full_and_is_not_attached_when_closed() {
        let (sink, account, mut target, _boundary, _, _, identity, _) = setup_attributed();
        let (engine_tx, mut engine_rx) =
            mpsc::channel::<crate::engine::supervisor::SupervisorRequest>(1);
        target.reopen_tx = ReopenSender::supervisor(engine_tx);
        sink.register(account.clone(), target, identity);
        assert!(matches!(
            sink.push(account.clone(), WatchEvent::Terminated(restart())),
            SinkPush::Accepted
        ));
        let error = restart();
        let SinkPush::Refused(WatchEvent::Terminated(returned)) =
            sink.push(account.clone(), WatchEvent::Terminated(error.clone()))
        else {
            panic!("a full engine queue must return the original event");
        };
        assert_eq!(returned.message_key(), error.message_key());
        assert!(matches!(
            engine_rx.try_recv(),
            Ok(crate::engine::supervisor::SupervisorRequest::Worker(
                ReopenRequest::Recovery {
                    stamp: Stamp::Unattributed,
                    ..
                }
            ))
        ));
        drop(engine_rx);
        assert!(matches!(
            sink.push(account, WatchEvent::Terminated(restart())),
            SinkPush::NotAttached
        ));
    }
    #[test]
    fn sink_engine_directive_is_refused_while_the_boundary_is_not_run() {
        let (sink, account, _, boundary, mut reopen, _) = setup();
        for request in [BoundaryRequest::Pause, BoundaryRequest::CheckpointNow] {
            boundary.set(request);
            assert!(matches!(
                sink.push(account.clone(), WatchEvent::Terminated(restart())),
                SinkPush::Refused(WatchEvent::Terminated(_))
            ));
            assert!(reopen.try_recv().is_err());
        }
        boundary.set(BoundaryRequest::Run);
        assert!(matches!(
            sink.push(account, WatchEvent::Terminated(restart())),
            SinkPush::Accepted
        ));
        assert!(reopen.try_recv().is_ok());
    }
    /// A terminal failure is acted on inside `push` itself: the broadcast
    /// carries a `PushDegraded` warning with the pushed error before `push`
    /// returns, never `Terminated` (polling continues), and nothing is stored
    /// for later - no ingress obligation, no reopen request.
    #[test]
    fn sink_terminal_is_broadcast_as_push_degraded_at_push_time() {
        let (sink, account, target, _, mut reopen, mut rx) = setup();
        let error = crate::test_common::unsupported(bifrost_types::AccountOperation::PushStream);
        assert!(error.recovery().is_terminal());
        assert!(matches!(
            sink.push(account, WatchEvent::Terminated(error.clone())),
            SinkPush::Accepted
        ));
        let event = rx.try_recv().expect("broadcast before push returned");
        let SyncEvent::Warning(warning) = event.event.as_ref() else {
            panic!("expected Warning, got {:?}", event.event);
        };
        assert_eq!(
            warning.kind,
            WarningKind::Engine(bifrost_types::EngineNotice::PushDegraded { lane: None })
        );
        let broadcast = warning.error.as_ref().expect("fatal error attached");
        assert_eq!(broadcast.message_key(), error.message_key());
        assert!(broadcast.recovery().is_terminal());
        assert!(rx.try_recv().is_err(), "exactly one broadcast");
        let pending = target.ingress.take();
        assert!(
            matches!(pending.intent, InvalidationIntent::Specific(hints) if hints.scopes.is_empty() && hints.memberships.is_empty())
        );
        assert!(reopen.try_recv().is_err());
    }
    #[test]
    fn sink_terminal_is_broadcast_account_scoped_keeping_its_attribution() {
        let (sink, account, _, _, _, mut rx) = setup();
        let error = crate::test_common::unsupported(bifrost_types::AccountOperation::PushStream)
            .into_builder()
            .scope(bifrost_types::ErrorScope::Cursor(CursorScope::Folder(
                bifrost_types::FolderId("folder".into()),
            )))
            .try_build()
            .expect("scoped error");
        assert!(matches!(
            sink.push(account, WatchEvent::Terminated(error)),
            SinkPush::Accepted
        ));
        let event = rx.try_recv().expect("immediate broadcast");
        assert_eq!(event.scope, EventScope::Account);
        let SyncEvent::Warning(warning) = event.event.as_ref() else {
            panic!("expected Warning, got {:?}", event.event);
        };
        assert_eq!(
            warning.scope,
            Some(bifrost_types::ErrorScope::Cursor(CursorScope::Folder(
                bifrost_types::FolderId("folder".into()),
            )))
        );
    }
    #[test]
    fn sink_warning_and_disconnect_are_broadcast_without_queueing() {
        let (sink, account, _, _, _, mut rx) = setup();
        assert!(matches!(
            sink.push(
                account.clone(),
                WatchEvent::Warning(Warning::user_safe(WarningKind::Other, "advice"))
            ),
            SinkPush::Accepted
        ));
        assert!(matches!(
            sink.push(account, WatchEvent::Disconnected),
            SinkPush::Accepted
        ));
        for _ in 0..2 {
            assert!(matches!(
                rx.try_recv().expect("immediate broadcast").event.as_ref(),
                SyncEvent::Warning(_)
            ));
        }
    }
    #[test]
    fn sink_never_blocks_on_a_full_queue_from_a_non_runtime_thread() {
        let (sink, account, _, _boundary, _reopen, _) = setup();
        std::thread::spawn(move || {
            assert!(matches!(
                sink.push(account.clone(), WatchEvent::Terminated(restart())),
                SinkPush::Accepted
            ));
            assert!(matches!(
                sink.push(account, WatchEvent::Terminated(restart())),
                SinkPush::Refused(_)
            ));
        })
        .join()
        .expect("non-runtime receiver returns");
    }
    #[tokio::test(start_paused = true)]
    async fn sink_retry_termination_records_its_throttle_at_push_time() {
        use bifrost_types::{RetryHint, ServerCause, ThrottleScope};
        let (sink, account, target, _, _, mut rx) = setup();
        let error = AccountErrorBuilder::new(PrimaryCause::Server(ServerCause::RateLimited {
            throttle: Default::default(),
            retry_hint: Some(RetryHint::After(std::time::Duration::from_secs(20))),
        }))
        .with_throttle(|throttle| throttle.scope = Some(ThrottleScope::Account))
        .try_build()
        .expect("throttle");
        assert!(matches!(
            sink.push(account.clone(), WatchEvent::Terminated(error)),
            SinkPush::Accepted
        ));
        assert_eq!(
            crate::throttle::account_throttle_wait(&target.throttles, &account),
            Some(std::time::Duration::from_secs(20))
        );
        assert!(matches!(
            rx.try_recv().expect("warning").event.as_ref(),
            SyncEvent::Warning(_)
        ));
    }
    fn folder_hint() -> WatchEvent {
        WatchEvent::Invalidated {
            hint: bifrost_types::InvalidationHint {
                source: bifrost_types::PushSource::GraphSubscription,
                payload: bifrost_types::HintPayload::SpecificCursorScope(CursorScope::Folder(
                    bifrost_types::FolderId("inbox".into()),
                )),
            },
        }
    }
    fn rate_limited() -> AccountError {
        use bifrost_types::{RetryHint, ServerCause, ThrottleScope};
        AccountErrorBuilder::new(PrimaryCause::Server(ServerCause::RateLimited {
            throttle: Default::default(),
            retry_hint: Some(RetryHint::After(std::time::Duration::from_secs(20))),
        }))
        .with_throttle(|throttle| throttle.scope = Some(ThrottleScope::Account))
        .try_build()
        .expect("throttle")
    }
    #[test]
    fn restored_scope_attributed_consumer_push_captures_a_scoped_verdict_on_receipt() {
        let (sink, account, _, _boundary, mut reopen, _, identity, revision) = setup_attributed();
        let scope = CursorScope::Folder(bifrost_types::FolderId("inbox".into()));
        let error = AccountErrorBuilder::new(PrimaryCause::State(StateCause::ScopeRevoked {
            scope: scope.clone(),
        }))
        .try_build()
        .unwrap();
        assert!(
            identity
                .cursors
                .put(crate::test_common::cursor_for(&scope, b"old"))
        );
        let received = Stamp::at_receipt(
            revision.generation(),
            &identity.cursors,
            Some(&scope),
            &error,
        );
        assert!(matches!(
            sink.push_attributed(account, revision, WatchEvent::Terminated(error.clone())),
            SinkPush::Accepted
        ));
        identity.cursors.delete(&scope);
        assert!(
            identity
                .cursors
                .put(crate::test_common::cursor_for(&scope, b"new"))
        );
        assert!(matches!(
            reopen.try_recv(),
            Ok(ReopenRequest::Recovery { scope: Some(found), stamp: stamp @ Stamp::Scope { .. }, .. })
                if found == scope && stamp == received
                    && stamp != Stamp::at_receipt(revision.generation(), &identity.cursors, Some(&scope), &error)
        ));
    }

    /// A current revision stamps the engine directive with the incarnation
    /// it names, before and after a cutover, so the recovery listener can
    /// decline it if a reattach commits before it is dispatched.
    /// Ablation: routing `push_attributed` with `Stamp::Unattributed` fails
    /// both matches.
    #[test]
    fn an_attributed_termination_is_stamped_with_its_revisions_incarnation() {
        let (sink, account, _, _boundary, mut reopen, _, identity, first) = setup_attributed();
        assert!(matches!(
            sink.push_attributed(account.clone(), first, WatchEvent::Terminated(restart())),
            SinkPush::Accepted
        ));
        assert!(matches!(
            reopen.try_recv(),
            Ok(ReopenRequest::Recovery { stamp: Stamp::Incarnation(generation), .. })
                if generation == first.generation()
        ));
        let second = cut_over(&identity, first);
        assert!(matches!(
            sink.push_attributed(account, second, WatchEvent::Terminated(restart())),
            SinkPush::Accepted
        ));
        assert!(matches!(
            reopen.try_recv(),
            Ok(ReopenRequest::Recovery { stamp: Stamp::Incarnation(generation), .. })
                if generation == second.generation() && generation != first.generation()
        ));
    }
    /// A watch bound to an earlier cutover of this attachment cannot restart,
    /// throttle or warn about the replacement; its invalidations and
    /// reconnects still wake a full reconcile, never the retired hint.
    /// Ablation: attributing an earlier revision as current queues the
    /// directive and records the throttle.
    #[tokio::test(start_paused = true)]
    async fn an_earlier_revision_only_wakes_a_full_reconcile() {
        let (sink, account, target, _boundary, mut reopen, mut rx, identity, first) =
            setup_attributed();
        let _second = cut_over(&identity, first);
        for event in [
            WatchEvent::Terminated(restart()),
            WatchEvent::Terminated(rate_limited()),
            WatchEvent::Disconnected,
            WatchEvent::Warning(Warning::user_safe(WarningKind::Other, "advice")),
        ] {
            assert!(matches!(
                sink.push_attributed(account.clone(), first, event),
                SinkPush::Superseded
            ));
        }
        assert!(reopen.try_recv().is_err(), "no directive queued");
        assert!(rx.try_recv().is_err(), "no warning broadcast");
        assert_eq!(
            crate::throttle::account_throttle_wait(&target.throttles, &account),
            None
        );
        for event in [folder_hint(), WatchEvent::Reconnected] {
            assert!(matches!(
                sink.push_attributed(account.clone(), first, event),
                SinkPush::Accepted
            ));
            assert!(matches!(
                target.ingress.take().intent,
                InvalidationIntent::Full
            ));
        }
    }
    /// Another attachment's revision, or one ahead of the installed
    /// incarnation, has no effect at all, invalidations included.
    #[test]
    fn a_foreign_or_future_revision_is_superseded_without_effect() {
        let (sink, account, target, _boundary, mut reopen, mut rx, _, first) = setup_attributed();
        let foreign = crate::TopologyRevision::first();
        for revision in [foreign, first.successor()] {
            for event in [
                WatchEvent::Terminated(restart()),
                folder_hint(),
                WatchEvent::Reconnected,
                WatchEvent::Disconnected,
            ] {
                assert!(matches!(
                    sink.push_attributed(account.clone(), revision, event),
                    SinkPush::Superseded
                ));
            }
        }
        assert!(reopen.try_recv().is_err());
        assert!(rx.try_recv().is_err());
        assert!(matches!(
            target.ingress.take().intent,
            InvalidationIntent::Specific(hints) if hints.scopes.is_empty() && hints.memberships.is_empty()
        ));
    }
}

#[cfg(test)]
mod supervisor_tests;
