//! Push reconciler task.
//!
//! One task per account. Drains bounded invalidation intent and retains
//! pending scopes across pauses and repairs, driving `changes_stream` against the current
//! cursor for each affected scope. Output flows to the multiplexer's
//! broadcast so consumers see a single unified `Change` stream.

use super::{InvalidationIntent, ingress::PushLinks};
use crate::engine::supervisor::{ReopenRequest, ReopenSender, Stamp};
use std::collections::HashSet;
use std::sync::Arc;

use bifrost_types::{Account, AccountId, CursorScope, HintPayload};
use tokio_util::sync::CancellationToken;
use tracing::Instrument as _;

use arc_swap::ArcSwap;

use crate::cancel::BoundaryView;
use crate::control::SyncControl;
use crate::cursor::CursorRegistry;
use crate::delivery::ChangeDelivery;
use crate::error::Error;
use crate::multiplexer::ChangesEvent;

pub struct Reconciler {
    pub account_id: AccountId,
    pub account: Arc<ArcSwap<crate::types::Incarnation>>,
    pub cursors: Arc<CursorRegistry>,
    /// The account's change delivery gate. The reconciler's drives publish
    /// checkpoints, and a published checkpoint has to know whether a NUMBERED
    /// receiver took delivery; warnings and terminations go on its raw sender.
    pub delivery: Arc<ChangeDelivery>,
    pub boundary: BoundaryView,
    pub shutdown: CancellationToken,
    pub control: SyncControl,
    pub reopen_tx: ReopenSender,
    /// Engine-wide throttle bucket. The reconciler honors account-wide
    /// deadlines before driving a hinted scope and records deadlines
    /// its own Retry outcomes carry.
    pub throttles: Arc<crate::throttle::ThrottleBucket>,
    pub scheduler: crate::scheduler::Scheduler,
    pub account_generation: tokio::sync::watch::Receiver<crate::types::AccountGeneration>,
    #[cfg(test)]
    pub(crate) attempts: Option<Arc<std::sync::atomic::AtomicUsize>>,
}

#[derive(Default)]
struct WorkSet {
    intent: InvalidationIntent<HashSet<CursorScope>>,
    hold: Option<GenerationHold>,
    links: PushLinks,
}

#[derive(Clone, Copy)]
struct GenerationHold {
    generation: crate::types::AccountGeneration,
    until: tokio::time::Instant,
}

impl WorkSet {
    fn merge(
        &mut self,
        (pending, links): (super::PendingPush, PushLinks),
        registry: &CursorRegistry,
        ingress: &super::PushIngress,
    ) -> bool {
        let contributed = match pending.intent {
            InvalidationIntent::Full => {
                self.intent = InvalidationIntent::Full;
                true
            }
            InvalidationIntent::Specific(hints) => {
                let hinted = !hints.scopes.is_empty() || !hints.memberships.is_empty();
                if let InvalidationIntent::Specific(scopes) = &mut self.intent {
                    let resolved = hints
                        .scopes
                        .into_iter()
                        .flat_map(|scope| {
                            scopes_for_hint(registry, &HintPayload::SpecificCursorScope(scope))
                        })
                        .chain(hints.memberships.into_iter().flat_map(|membership| {
                            scopes_for_hint(registry, &HintPayload::SpecificMembership(membership))
                        }));
                    let mut resolved = resolved.peekable();
                    let contributed = resolved.peek().is_some();
                    scopes.extend(resolved);
                    // An empty ingress must not re-bound a previously resolved full sweep.
                    if hinted && self.intent.bound(ingress.capacity(), HashSet::len) {
                        ingress.count_coarsening();
                    }
                    contributed
                } else {
                    hinted
                }
            }
        };
        if contributed {
            self.links.merge(links);
        }
        pending.closed
    }

    fn restore(&mut self, scope: CursorScope) {
        if let InvalidationIntent::Specific(scopes) = &mut self.intent {
            scopes.insert(scope);
        }
    }

    fn has_work(&self) -> bool {
        match &self.intent {
            InvalidationIntent::Full => true,
            InvalidationIntent::Specific(scopes) => !scopes.is_empty(),
        }
    }

    fn resolve_full(&mut self, registry: &CursorRegistry) {
        if matches!(self.intent, InvalidationIntent::Full) {
            self.intent = InvalidationIntent::Specific(registry.all_scopes().into_iter().collect());
        }
    }
}

impl Reconciler {
    /// Retain invalidation work across pause, checkpoint and account repair.
    /// Control events are handled synchronously by the sink.
    pub async fn run(mut self, ingress: Arc<super::PushIngress>) {
        let mut work = WorkSet::default();
        let mut deferred = HashSet::new();
        let mut closed = false;
        loop {
            while matches!(
                self.boundary.peek(),
                crate::cancel::BoundaryRequest::Pause
                    | crate::cancel::BoundaryRequest::CheckpointNow
            ) {
                tokio::select! {
                    () = self.shutdown.cancelled() => return,
                    changed = self.boundary.changed() => if changed.is_none() { return; },
                }
            }
            if self.shutdown.is_cancelled() {
                return;
            }
            closed |= work.merge(ingress.take_with_links(), &self.cursors, &ingress);
            if let Some(GenerationHold { generation, until }) = work.hold {
                let current = *self.account_generation.borrow_and_update();
                if generation != current || tokio::time::Instant::now() >= until {
                    work.hold = None;
                }
            }
            let ready: Vec<_> = deferred
                .iter()
                .filter(|scope| self.scope_hold(scope).is_none())
                .cloned()
                .collect();
            for scope in ready {
                deferred.remove(&scope);
                work.restore(scope);
            }
            if work.hold.is_none() && work.has_work() {
                work.resolve_full(&self.cursors);
                // One local span covers the coalesced sweep under the worker.
                // Spending links at dispatch bounds retention even when scope
                // retry timers keep work alive after this attempt.
                let span = std::mem::take(&mut work.links).reconcile_span();
                async {
                    if let Err(error) = self.drive_scopes(&mut work, &mut deferred).await {
                        tracing::warn!(target: "bifrost.sync.reconcile", %error, "push reconcile failed");
                    }
                }
                .instrument(span)
                .await;
                if closed {
                    return;
                }
                continue;
            }
            if closed {
                return;
            }
            let next_due = if work.hold.is_some() {
                None
            } else {
                self.next_deferred_due(&deferred)
            };
            let hold_wait = work.hold.map(|hold| {
                hold.until
                    .saturating_duration_since(tokio::time::Instant::now())
            });
            tokio::select! {
                () = self.shutdown.cancelled() => return,
                () = ingress.changed() => {},
                () = sleep_or_forever(next_due) => {},
                () = sleep_or_forever(hold_wait) => {},
                changed = self.account_generation.changed(), if work.hold.is_some() => {
                    if changed.is_err() { return; }
                }
                changed = self.boundary.changed() => if changed.is_none() { return; },
            }
        }
    }

    /// Declared throttle keys for one scope's drive.
    fn scope_keys(&self, scope: &CursorScope) -> Vec<bifrost_types::ThrottleKey> {
        crate::throttle::declared_keys(
            self.account.load_full().as_ref().as_ref(),
            &self.account_id,
            bifrost_types::ThrottleWork::Scope(scope),
        )
    }

    /// The shortest remaining hold across the deferred scopes, `None` when
    /// nothing is deferred. Zero when some deferred scope is already free.
    fn next_deferred_due(&self, deferred: &HashSet<CursorScope>) -> Option<std::time::Duration> {
        deferred
            .iter()
            .map(|scope| self.scope_hold(scope).unwrap_or_default())
            .min()
    }

    /// The longer of the scope's throttle-bucket hold and its own pending
    /// server wait (`CursorRegistry::scope_retry_not_before`). `None` when
    /// neither holds it.
    fn scope_hold(&self, scope: &CursorScope) -> Option<std::time::Duration> {
        let keys = self.scope_keys(scope);
        let bucket = crate::throttle::throttle_wait(&self.throttles, &self.account_id, &keys);
        let paced = self
            .cursors
            .scope_retry_not_before(scope)
            .map(|until| until.saturating_duration_since(tokio::time::Instant::now()));
        bucket.max(paced)
    }

    /// Drive each scope once, deferring any held by a scope-local throttle.
    /// Parking, deletion and every hold are re-checked here at DISPATCH, not
    /// when the scope was queued, so a scope deferred and then parked or
    /// deleted is never driven.
    async fn drive_scopes(
        &mut self,
        work: &mut WorkSet,
        deferred: &mut HashSet<CursorScope>,
    ) -> Result<(), Error> {
        let InvalidationIntent::Specific(scopes) = &work.intent else {
            return Ok(());
        };
        let scopes: Vec<_> = scopes.iter().cloned().collect();
        for scope in scopes {
            #[cfg(test)]
            if let Some(attempts) = &self.attempts {
                attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            if let InvalidationIntent::Specific(scopes) = &mut work.intent {
                scopes.remove(&scope);
            }
            // This dispatch speaks for any older deferral of the same scope:
            // drop it, so a fresh hint that drives the scope does not leave a
            // due entry behind for the timer to drive a second time. Every
            // path below that is held again re-inserts it.
            deferred.remove(&scope);
            // A successful scope restart or account replacement changes the
            // registry fence, invalidating the old incarnation's terminal state.
            if self.cursors.scope_is_parked(&scope) {
                tracing::debug!(
                    target: "bifrost.sync.reconcile",
                    account = ?self.account_id,
                    scope = ?scope,
                    "hinted scope is terminally parked; not re-driving it"
                );
                continue;
            }
            // Same reasoning as the poll loop's: the drive's own boundary arm
            // answers `Stop` and `Pause`, and this covers root cancellation
            // arriving before this account's detach publishes `Stop`.
            //
            // The reconciler has no entry in `ScopeTokens` - that map is the
            // POLL TASK's lifetime keyed by scope, and this task is a second
            // producer on the same lane - so scope deletion reaches a stalled
            // drive of ours through the registry instead: `with_drive` races
            // the drive against the scope's own liveness token, which
            // `CursorRegistry::delete` cancels as it drops the cursor. Without
            // that, a scope deleted while one of our drives was parked on a
            // wedged provider stream kept the scope's drive lease, and the
            // replacement incarnation waited on `claim_drive` forever.
            // Claim the scope lease before scheduler admission. Poll and push are
            // interchangeable producers for this cursor: queueing both for budget
            // would spend scarce permits waiting for the same lease and delay
            // unrelated scopes. Users expect one serialized drive per scope, with
            // other scopes still able to sync. The lease owner may wait for budget;
            // the other producer waits without a permit.
            let driven = tokio::select! {
                () = self.shutdown.cancelled() => return Ok(()),
                driven = self
                .cursors
                .with_drive_entry(&scope, |leased, registry_generation| {
                    let cursor = leased.cursor.clone();
                    let account_swap = Arc::clone(&self.account);
                    let scheduler = self.scheduler.clone();
                    let shutdown = self.shutdown.clone();
                    let cursors = Arc::clone(&self.cursors);
                    let delivery = Arc::clone(&self.delivery);
                    let boundary = self.boundary.clone();
                    let control = self.control.clone();
                    let scope = scope.clone();
                    let throttles = Arc::clone(&self.throttles);
                    let account_id = self.account_id.clone();
                    async move {
                        // A server wait a failed drive of this scope
                        // published (by either producer) holds this one.
                        if let Some(until) = cursors.scope_retry_not_before(&scope) {
                            return Err(crate::engine::drive_start::StartRefused::Held {
                                scope_local: true,
                                until,
                            });
                        }
                        let gate = crate::engine::drive_start::DriveStart {
                            current: &account_swap, control: &control, scheduler: &scheduler,
                            throttles: &throttles, account_id: &account_id, shutdown: &shutdown,
                        };
                        let admitted = match gate.admit_drive(
                            bifrost_types::ThrottleWork::Scope(&scope),
                            crate::scheduler::WorkKind::Sync,
                        ).await {
                            Ok(admitted) => admitted,
                            Err(refusal) => return Err(refusal),
                        };
                        // Sampled BEFORE the fence check, as the poll drive
                        // does: a delete and reinsertion since moves the
                        // fence, so a stamp never names the replacement.
                        let identity =
                            crate::engine::supervisor::scope_identity(&cursors, &scope);
                        let Some(identity) = identity else {
                            return Err(crate::engine::drive_start::StartRefused::Paused);
                        };
                        if cursors.drive_generation(&scope) != registry_generation {
                            return Err(crate::engine::drive_start::StartRefused::Paused);
                        }
                        let account_swap = &admitted.incarnation;
                        let account: &dyn Account = account_swap.as_ref().as_ref();
                        let final_keys = crate::throttle::declared_keys(
                            account, &account_id, bifrost_types::ThrottleWork::Scope(&scope),
                        );
                        let pace_cursors = Arc::clone(&cursors);
                        let pace_scope = scope.clone();
                        let outcome = crate::multiplexer::changes::drive_changes_stream_admitted(
                            account,
                            scope,
                            cursor,
                            cursors,
                            delivery,
                            boundary,
                            control.clone(),
                            registry_generation,
                            Some(crate::engine::drive_start::StreamAdmission {
                                scheduler: &scheduler,
                                account_id: &account_id,
                                control: &control,
                                permit: Some(admitted.permit),
                                kind: crate::scheduler::WorkKind::Sync,
                            }),
                            Some(leased),
                        )
                        .await;
                        // Publish a hinted server wait while the lease is
                        // still held, so the poller queued on it cannot slip
                        // a drive in before the server asked.
                        crate::multiplexer::pace_failed_drive(
                            &pace_cursors, &pace_scope, registry_generation, &outcome,
                        );
                        // The keys travel back with the outcome: whether a
                        // throttled drive's hint is kept is a question about
                        // THIS account's declaration, not the one computed
                        // before admission.
                        Ok((final_keys, (registry_generation, (account_swap.generation(), identity), outcome)))
                    }
                }) => driven,
            };
            use crate::cursor::DriveOutcome;
            let (keys, (drive_generation, (incarnation, identity), outcome)) = match driven {
                DriveOutcome::Retired => continue,
                DriveOutcome::Superseded => {
                    deferred.insert(scope);
                    continue;
                }
                DriveOutcome::Completed(Ok(driven)) => driven,
                DriveOutcome::Completed(Err(
                    crate::engine::drive_start::StartRefused::ShuttingDown,
                )) => return Ok(()),
                DriveOutcome::Completed(Err(crate::engine::drive_start::StartRefused::Paused)) => {
                    work.restore(scope);
                    return Ok(());
                }
                DriveOutcome::Completed(Err(crate::engine::drive_start::StartRefused::Held {
                    ..
                })) => {
                    deferred.insert(scope);
                    continue;
                }
            };
            let outcome = match outcome {
                Ok(outcome) => outcome,
                // An account error already carries a complete recovery
                // verdict. Surviving sibling scopes of a multi-scope hint
                // must not cost the failing scope its recovery: logging this
                // and moving on leaves its cursor installed, so push
                // re-terminates on every hint until a later poll hits the
                // same failure. Normalize onto the same path an
                // account-authored `Terminated` takes, exactly as the poll
                // loop's `handle_drive_outcome` does.
                Err(Error::Account(error)) => ChangesEvent::Terminated(error),
                // Engine-internal errors carry no recovery verdict and name
                // nothing to reset. Log and keep sweeping.
                Err(error) => {
                    tracing::warn!(
                        target: "bifrost.sync.reconcile",
                        account = ?self.account_id,
                        scope = ?scope,
                        error = %error,
                        "hinted scope drive failed; continuing remaining scopes"
                    );
                    continue;
                }
            };
            match outcome {
                ChangesEvent::Done
                | ChangesEvent::CaughtUp(_)
                | ChangesEvent::Deferred
                | ChangesEvent::Stopped => {}
                ChangesEvent::Paused => {
                    work.restore(scope);
                    return Ok(());
                }
                ChangesEvent::Terminated(error) => {
                    use crate::recovery::{RecoveryPlan, retry_delay};
                    let original = error.clone();
                    match crate::recovery::dispatch_stream_failure(
                        error,
                        &self.throttles,
                        &self.account_id,
                    ) {
                        // Retry and Reconcile both record their deadline - in
                        // the shared throttle bucket for a keyed throttle, on
                        // the scope's own pace (recorded inside the drive's
                        // lease) for any other server hint - and then SKIP this scope,
                        // continuing the sweep. The reconciler is one task for
                        // the whole account, so sleeping the delay out inline
                        // froze every other scope's push reconciliation for a
                        // provider `Retry-After` that named one scope - while
                        // the watch channel filled and coalesced behind it. The
                        // sleep was redundant anyway: every drive path consults
                        // the bucket (this sweep does so at the top of each
                        // scope, under a shutdown select), so the deadline is
                        // honored without a task-wide stall.
                        RecoveryPlan::Retry(advice) => {
                            tracing::debug!(
                                target: "bifrost.sync.reconcile",
                                account = ?self.account_id,
                                scope = ?scope,
                                delay_secs = retry_delay(
                                    &advice,
                                    std::time::SystemTime::now(),
                                    crate::recovery::HINTLESS_RETRY_WAIT,
                                ).as_secs(),
                                "hinted scope throttled; skipping it and continuing the sweep"
                            );
                            self.defer_if_held(&scope, &keys, deferred);
                            continue;
                        }
                        RecoveryPlan::Reconcile(advice) => {
                            tracing::debug!(
                                target: "bifrost.sync.reconcile",
                                account = ?self.account_id,
                                scope = ?scope,
                                delay_secs = crate::recovery::reconcile_delay(
                                    &advice,
                                    std::time::SystemTime::now(),
                                    crate::recovery::HINTLESS_RETRY_WAIT,
                                ).as_secs(),
                                "hinted scope deferred for reconcile; continuing the sweep"
                            );
                            self.defer_if_held(&scope, &keys, deferred);
                            continue;
                        }
                        RecoveryPlan::Engine(directive) => {
                            let directive_scope = directive.target_scope();
                            // `EngineDirective::target_scope` IS the blast radius:
                            // `Some(scope)` names a single scope to reset, so
                            // the rest of this hint's scopes are unaffected
                            // and must still be swept; `None` is account-wide
                            // (RestartAccount, SchemaIncompatible,
                            // OperatorOverrideRequired), and driving further
                            // scopes into a reset the engine is about to run
                            // wastes wire calls against cursors it is about
                            // to discard.
                            let account_wide = directive_scope.is_none();
                            // Nothing is held here: admission and activity
                            // ended inside the lease-protected closure, and
                            // the lease ended with `with_drive`. So
                            // a full channel behind a listener parked in
                            // `wait_until_running` stalls only this task and
                            // cannot keep a pause or `checkpoint_now` from
                            // draining. The shutdown arm is still needed:
                            // the listener drops its receiver only once it
                            // is back at `recv`, and while it is busy in a
                            // repair a bare send would leave this task a
                            // straggler until detach aborts it. A directive
                            // owed at shutdown is dropped; the reopen
                            // channel has no shutdown drain.
                            let stamp = Stamp::for_drive(
                                incarnation,
                                &scope,
                                identity,
                                drive_generation,
                                directive_scope.as_ref(),
                            );
                            let request = ReopenRequest::Recovery {
                                scope: directive_scope,
                                error: original,
                                stamp,
                            };
                            tokio::select! {
                                biased;
                                () = self.shutdown.cancelled() => return Ok(()),
                                _ = self.reopen_tx.send(request) => {}
                            }
                            if account_wide {
                                // Held against the generation the failing
                                // drive ran on, not the watch read after the
                                // send: a reattach landing during the send
                                // would otherwise be marked seen, and the
                                // remainder would sit out the full 30s
                                // fallback while the listener declines this
                                // now-stale request.
                                work.hold = Some(GenerationHold {
                                    generation: incarnation,
                                    until: tokio::time::Instant::now()
                                        + crate::recovery::REOPEN_WAIT,
                                });
                                return Ok(());
                            }
                            continue;
                        }
                        RecoveryPlan::Terminal(_) => {
                            if !self.cursors.park_scope_for_drive(&scope, drive_generation) {
                                deferred.insert(scope);
                            }
                            continue;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// After a throttled drive recorded its hold: keep the hint alive by
    /// deferring the scope, but ONLY when a hold now actually covers it.
    /// Deferring a scope that nothing holds (a retry carrying no hint, or one
    /// lifted to no key) would make it due immediately and re-drive the same
    /// failure in a tight loop; such a scope is skipped as it always was, and
    /// its poll loop picks the changes up at its own cadence.
    fn defer_if_held(
        &self,
        scope: &CursorScope,
        keys: &[bifrost_types::ThrottleKey],
        deferred: &mut HashSet<CursorScope>,
    ) {
        // The scope's own pending server wait counts as a hold: an
        // `Unavailable` hint records nothing in the bucket, and dropping the
        // scope here would let the next push hint drive it before the server
        // asked.
        if crate::throttle::throttle_wait(&self.throttles, &self.account_id, keys).is_some()
            || self.cursors.scope_retry_not_before(scope).is_some()
        {
            deferred.insert(scope.clone());
        }
    }
}

/// Sleep for `due`, or never when nothing is deferred.
async fn sleep_or_forever(due: Option<std::time::Duration>) {
    match due {
        Some(due) => tokio::time::sleep(due).await,
        None => std::future::pending().await,
    }
}

/// Enumerate the cursor scopes a hint covers.
///
/// - `SpecificCursorScope(s)` -> `vec![s]`
/// - `SpecificMembership(m)` -> registry's membership index
/// - `Unknown` -> every registered cursor scope.
///
/// The `SpecificMembership` arm has NO production producer today: every push
/// hint built in imap, jmap and graph is `Unknown` or `SpecificCursorScope`.
/// It is kept rather than removed because it is the correct routing for a
/// membership-shaped invalidation and the index it consults is maintained
/// anyway (`membership_to_cursor_scopes` is a live consumer), but do not read
/// this arm as evidence that the push path exercises the membership index -
/// it does not. Nothing is lost while it is unreachable: the `Unknown`
/// fallback is a full reconcile, which is strictly wider.
#[must_use]
pub fn scopes_for_hint(registry: &CursorRegistry, hint: &HintPayload) -> Vec<CursorScope> {
    match hint {
        HintPayload::SpecificCursorScope(s) => vec![s.clone()],
        HintPayload::SpecificMembership(m) => registry.scopes_for_membership(m),
        HintPayload::Unknown => registry.all_scopes(),
        // `HintPayload` is `#[non_exhaustive]`; fall back to a full
        // reconcile under uncertainty - that is the contract for
        // `Unknown` and the safest default for any new variant.
        _ => registry.all_scopes(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::push::{PendingPush, PushIngress};
    use bifrost_types::{FolderId, MembershipScope};
    use tracing::instrument::WithSubscriber as _;
    fn scope(name: &str) -> CursorScope {
        CursorScope::Folder(FolderId(name.into()))
    }
    struct Harness {
        ingress: Arc<PushIngress>,
        boundary: crate::cancel::Boundary,
        shutdown: CancellationToken,
        attempts: Arc<std::sync::atomic::AtomicUsize>,
        task: tokio::task::JoinHandle<()>,
    }
    impl Harness {
        fn new(parked: bool, missing: bool, refused: bool, worker: tracing::Span) -> Self {
            let account_id = AccountId("retained-work".into());
            let account: Arc<dyn Account> =
                Arc::new(crate::test_common::StubAccount::new(vec![scope("one")]));
            let cursors = Arc::new(CursorRegistry::new());
            if !missing {
                cursors.put(crate::test_common::cursor_for(&scope("one"), b"live"));
            }
            let (boundary, view) = crate::cancel::Boundary::new();
            let (priority, _) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
            let (bandwidth, _) = tokio::sync::watch::channel(None);
            let control =
                SyncControl::new(account_id.clone(), boundary.clone(), priority, bandwidth);
            let (reopen_tx, _) = tokio::sync::mpsc::channel::<ReopenRequest>(8);
            let gate =
                crate::scheduler::BudgetGate::new(crate::scheduler::ConcurrencyBudget::default());
            gate.register(account_id.clone());
            let scheduler =
                crate::scheduler::Scheduler::new(crate::types::SchedulerConfig::default(), gate);
            if refused {
                scheduler.budget().forget(&account_id);
            }
            if parked {
                cursors
                    .park_scope_for_drive(&scope("one"), cursors.drive_generation(&scope("one")));
            }
            let ingress = Arc::new(PushIngress::new(4));
            let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let shutdown = CancellationToken::new();
            let reconciler = Reconciler {
                account_id,
                account: Arc::new(ArcSwap::from_pointee(crate::types::Incarnation::new(
                    account,
                    crate::types::Incarnation::initial_generation(),
                ))),
                cursors,
                delivery: Arc::new(ChangeDelivery::with_ring_capacity(8)),
                boundary: view,
                shutdown: shutdown.clone(),
                control,
                reopen_tx: reopen_tx.into(),
                throttles: Arc::new(crate::throttle::ThrottleBucket::new()),
                scheduler,
                account_generation: tokio::sync::watch::channel(
                    crate::types::Incarnation::initial_generation(),
                )
                .1,
                attempts: Some(Arc::clone(&attempts)),
            };
            let task = tokio::spawn(
                reconciler
                    .run(Arc::clone(&ingress))
                    .instrument(worker)
                    .with_current_subscriber(),
            );
            Self {
                ingress,
                boundary,
                shutdown,
                attempts,
                task,
            }
        }
        fn attempts(&self) -> usize {
            self.attempts.load(std::sync::atomic::Ordering::SeqCst)
        }
        async fn settle(&self) {
            for _ in 0..100 {
                tokio::task::yield_now().await;
            }
        }
        async fn close(self) {
            self.shutdown.cancel();
            self.task.await.expect("reconciler joins");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn coalesced_reconcile_links_distinct_webhooks_once_and_caps_the_batch() {
        use std::sync::Mutex;
        use tracing::span::Id;
        use tracing_subscriber::{Layer, Registry, layer::Context, prelude::*};

        #[derive(Clone, Default)]
        struct Links(Arc<Mutex<Vec<Id>>>);

        impl Layer<Registry> for Links {
            fn on_follows_from(&self, span: &Id, from: &Id, context: Context<'_, Registry>) {
                let reconcile = context.span(span).unwrap();
                assert_eq!(reconcile.name(), "bifrost.sync.push.reconcile");
                let worker = reconcile.parent().unwrap();
                assert_eq!(worker.name(), "bifrost.sync.worker");
                assert_eq!(worker.parent().unwrap().name(), "test_attachment");
                self.0.lock().unwrap().push(from.clone());
            }
        }

        let links = Links::default();
        let _subscriber = tracing::subscriber::set_default(Registry::default().with(links.clone()));
        let attachment = tracing::info_span!("test_attachment");
        let worker = tracing::info_span!(parent: &attachment, "bifrost.sync.worker");
        let harness = Harness::new(false, false, false, worker);
        harness.boundary.set(crate::cancel::BoundaryRequest::Pause);
        let mut expected = Vec::new();
        for i in 0..12 {
            let webhook = tracing::info_span!("webhook", i);
            webhook.in_scope(|| {
                for _ in 0..2 {
                    harness.ingress.invalidate_from_sink(&HintPayload::Unknown);
                }
            });
            if i < 8 {
                expected.push(webhook.id().unwrap());
            }
        }
        harness.boundary.set(crate::cancel::BoundaryRequest::Run);
        harness.settle().await;
        assert_eq!(harness.attempts(), 1);
        assert_eq!(*links.0.lock().unwrap(), expected);

        harness.ingress.request_full();
        harness.settle().await;
        assert_eq!(harness.attempts(), 2);
        assert_eq!(*links.0.lock().unwrap(), expected);
        harness.close().await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_held_checkpoint_now_allows_at_most_one_drive_attempt() {
        let harness = Harness::new(false, false, false, tracing::Span::none());
        harness
            .boundary
            .set(crate::cancel::BoundaryRequest::CheckpointNow);
        harness.ingress.request_full();
        harness.settle().await;
        assert!(
            harness.attempts() <= 1,
            "checkpointing must not spin at admission"
        );
        harness.boundary.set(crate::cancel::BoundaryRequest::Run);
        harness.settle().await;
        assert_eq!(harness.attempts(), 1);
        harness.close().await;
    }

    #[tokio::test(start_paused = true)]
    async fn undispatchable_scopes_are_discharged_without_spinning() {
        for (parked, missing, refused) in [
            (true, false, false),
            (false, true, false),
            (false, false, true),
        ] {
            let harness = Harness::new(parked, missing, refused, tracing::Span::none());
            harness
                .ingress
                .invalidate(&HintPayload::SpecificCursorScope(scope("one")));
            harness.settle().await;
            assert_eq!(harness.attempts(), 1);
            harness.settle().await;
            assert_eq!(harness.attempts(), 1);
            harness.close().await;
        }
    }

    #[test]
    fn a_membership_hint_resolves_to_its_scopes_at_merge_time() {
        let registry = CursorRegistry::new();
        let membership = MembershipScope::Folder(FolderId("folder".into()));
        let ingress = PushIngress::new(4);
        ingress.invalidate(&HintPayload::SpecificMembership(membership.clone()));
        registry.link_membership(membership, scope("one"));
        let mut work = WorkSet::default();
        work.merge(ingress.take_with_links(), &registry, &ingress);
        assert!(
            matches!(&work.intent, InvalidationIntent::Specific(scopes) if *scopes == HashSet::from([scope("one")]))
        );
    }

    #[test]
    fn the_work_set_coarsens_on_merge_but_not_on_its_own_full_resolution() {
        let registry = CursorRegistry::new();
        let ingress = PushIngress::new(1);
        let mut work = WorkSet::default();
        for name in ["one", "two"] {
            let pending = PendingPush {
                intent: InvalidationIntent::Specific(super::super::PushHints {
                    scopes: HashSet::from([scope(name)]),
                    ..Default::default()
                }),
                ..PendingPush::default()
            };
            work.merge((pending, PushLinks::default()), &registry, &ingress);
        }
        assert!(matches!(work.intent, InvalidationIntent::Full));
        assert_eq!(ingress.coarsened(), 1);
        work.intent = InvalidationIntent::Specific(HashSet::from([scope("one"), scope("two")]));
        work.merge(
            (PendingPush::default(), PushLinks::default()),
            &registry,
            &ingress,
        );
        assert!(matches!(&work.intent, InvalidationIntent::Specific(scopes) if scopes.len() == 2));
        assert_eq!(ingress.coarsened(), 1);
    }
}
