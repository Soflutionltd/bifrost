//! Per-account multiplexer.
//!
//! One task per account drives:
//! - `changes_stream(cursor)` for each known scope,
//! - the adaptive NOOP/STATUS poll cadence per scope,
//! - `scope_lifecycle_stream()` for scope creation / rename / deletion,
//! - inventory fusion for `EstablishViaInventory` scopes (the
//!   inventory's terminal `Done` carries the cursor, which the
//!   multiplexer registers exactly once).
//!
//! Output is a unified `SyncEvent<Change>` stream on the account's
//! broadcast channel.

pub(crate) mod changes;
mod deletions;
#[cfg(test)]
mod disturbance_tests;
#[cfg(test)]
mod drive_tests;
pub(crate) mod fusion;
mod lifecycle;
pub mod poll;
use crate::cursor::membership::membership_to_cursor_scopes;
use crate::cursor::membership::membership_to_deleted_scopes;
use lifecycle::LifecycleWorker;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use arc_swap::ArcSwap;
#[cfg(test)]
use bifrost_types::SyncEvent;
use bifrost_types::{
    Account, AccountError, AccountId, ChangeCursor, Checkpoint, CursorScope, ScopeLifecycle,
};
use futures::stream::StreamExt;
#[cfg(test)]
use tokio::sync::broadcast;
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;
use tracing::Instrument as _;

use crate::cancel::BoundaryView;
use crate::control::SyncControl;
use crate::cursor::CursorRegistry;
use crate::error::Error;
use crate::types::MultiplexerConfig;

pub(crate) use crate::delivery::{ChangeDelivery, EventScope, MultiplexerEvent, PagePublisher};
pub(crate) use changes::ChangesEvent;
#[cfg(test)]
pub(crate) use changes::drive_changes_stream;
pub(crate) use deletions::{DeletionMark, PendingDeletions, Revalidation};
pub(crate) use fusion::{FusionOutcome, InventoryFusion};
pub use poll::{AdaptiveCadence, PollSchedule};

/// Handle the engine stashes in the per-account slot for the
/// multiplexer task. Cancellation is rooted in the slot's shutdown
/// token; explicit shutdown shuts the task down between two
/// `boundary.peek()` calls.
#[derive(Debug)]
pub struct MultiplexerHandle {
    pub cancel: CancellationToken,
}

use crate::engine::supervisor::{ReopenRequest, ReopenSender, Stamp};

/// Ownership stamp for a spawned poll task; only the token owner mints it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ScopeTokenGeneration(u64);

impl ScopeTokenGeneration {
    fn mint() -> Self {
        Self(SCOPE_TOKEN_GENERATION.fetch_add(1, Ordering::Relaxed))
    }
}

/// A per-scope poll task's cancellation token, tagged with the
/// identity of the task that owns it.
///
/// The generation is what makes cleanup safe. A task removing its
/// entry by key alone can evict a SUCCESSOR's token: task A exits
/// naturally while its scope is momentarily absent from the registry
/// (mid-`restart_scope_admitted`), the 1s scan in `Multiplexer::run` sees a
/// re-established cursor with no live token and spawns task B, and
/// A's cleanup then deletes B's entry. The next scan sees no token and
/// spawns C, leaving B and C polling the same scope forever - doubled
/// wire traffic, doubled broadcasts, and two concurrent producers on
/// one lane+scope, which is exactly what `SyncControl`'s checkpoint
/// supersession assumes cannot happen.
#[derive(Debug, Clone)]
pub struct ScopeToken {
    generation: ScopeTokenGeneration,
    token: CancellationToken,
    ownership: Option<crate::cursor::PollOwnership>,
    wake: mpsc::Sender<ScopeWake>,
}

impl ScopeToken {
    fn is_cancelled(&self) -> bool {
        self.token.is_cancelled()
    }

    fn cancel(&self) {
        self.token.cancel();
    }
}

/// A hint is only valid for the account and scope that received it.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ScopeWake {
    account: crate::types::AccountGeneration,
    ownership: Option<crate::cursor::PollOwnership>,
    pub(crate) epoch: crate::cursor::LifecycleEpoch,
}

impl ScopeWake {
    fn is_current(
        self,
        account: &crate::types::Incarnation,
        cursors: &CursorRegistry,
        scope: &CursorScope,
    ) -> bool {
        self.account == account.generation()
            && self.ownership == cursors.poll_registration(scope).map(|(owner, _)| owner)
            && self.epoch == cursors.lifecycle_epoch(scope)
    }

    pub(crate) fn capture(
        cursors: &CursorRegistry,
        scope: &CursorScope,
        account: crate::types::AccountGeneration,
    ) -> Self {
        Self {
            account,
            ownership: cursors.poll_registration(scope).map(|(owner, _)| owner),
            epoch: cursors.lifecycle_epoch(scope),
        }
    }

    pub(crate) fn enqueue(self, tokens: &ScopeTokens, scope: &CursorScope) {
        let entries = tokens.lock().expect("poisoned");
        if let Some(entry) = entries.get(scope)
            && entry.ownership == self.ownership
            && !entry.is_cancelled()
        {
            // A full mailbox already owes this poll an early turn.
            let _ = entry.wake.try_send(self);
        }
    }
}

/// Per-scope poll tokens, keyed by the scope the task polls.
pub type ScopeTokens = Arc<StdMutex<HashMap<CursorScope, ScopeToken>>>;

/// Monotonic source of `ScopeToken::generation`. Process-wide rather
/// than per-multiplexer: the value only has to be unique, and threading
/// another `Arc` through the poll-spawn argument list buys nothing.
static SCOPE_TOKEN_GENERATION: AtomicU64 = AtomicU64::new(0);

/// Multiplexer task state. Constructed in `engine::attach` and run on
/// a `tokio::spawn`.
pub struct Multiplexer {
    pub account_id: AccountId,
    pub account: Arc<ArcSwap<crate::types::Incarnation>>,
    pub account_generation: watch::Receiver<crate::types::AccountGeneration>,
    pub cursors: Arc<CursorRegistry>,
    pub config: MultiplexerConfig,
    pub boundary: BoundaryView,
    /// The account's change delivery gate: the broadcast sender plus the
    /// numbering of the receivers that may acknowledge. Every checkpoint the
    /// poll loop publishes goes through it, so "did a numbered receiver take
    /// delivery" is decided under its lock rather than read off a count.
    pub delivery: Arc<ChangeDelivery>,
    pub control: SyncControl,
    pub shutdown: CancellationToken,
    pub reopen_tx: ReopenSender,
    /// Per-scope cancellation tokens keyed by membership-id so
    /// `ScopeLifecycle::Deleted` can stop the matching poll task.
    pub scope_tokens: ScopeTokens,
    /// Engine-wide throttle bucket. Poll tasks consult it before each
    /// drive so a tenant- or account-wide `Retry-After` recorded by one
    /// scope (or a sibling account) pauses the others; the Retry arm
    /// records deadlines it observes.
    pub throttles: Arc<crate::throttle::ThrottleBucket>,
    pub scheduler: crate::scheduler::Scheduler,
}

impl Multiplexer {
    /// Apply the adaptive cadence rule to a scope: halve on change,
    /// double after five consecutive no-change ticks, clamped to
    /// `[poll_min, poll_max]`. Pure function; tested below.
    #[must_use]
    pub fn updated_cadence(
        cur: AdaptiveCadence,
        seen_change: bool,
        min: Duration,
        max: Duration,
    ) -> AdaptiveCadence {
        if seen_change {
            AdaptiveCadence {
                interval: (cur.interval / 2).max(min),
                no_change_streak: 0,
            }
        } else {
            let new_streak = cur.no_change_streak.saturating_add(1);
            let interval = if new_streak >= 5 {
                cur.interval.saturating_mul(2).min(max)
            } else {
                cur.interval
            };
            AdaptiveCadence {
                interval,
                no_change_streak: if new_streak >= 5 { 0 } else { new_streak },
            }
        }
    }

    /// Replace a cursor, unless its change lane has a pending or owed retirement.
    pub fn register_cursor(
        &self,
        cursor: ChangeCursor,
        generation: crate::LaneGeneration,
    ) -> Result<(), Error> {
        self.cursors.bind_retirement_control(&self.control);
        if self.cursors.put_with_generation(cursor, generation) {
            Ok(())
        } else {
            Err(Error::LaneRetirementPending)
        }
    }

    /// Run the multiplexer loop until the shutdown token is cancelled.
    ///
    /// Spawns per-scope poll tasks (each driving
    /// `changes_stream(cursor)` with adaptive cadence) and a single
    /// `scope_lifecycle_stream` task. New scopes added at runtime get
    /// their own poll task via `ScopeLifecycle::Created`; deleted
    /// scopes have their per-scope cancellation token tripped and the
    /// cursor entry dropped from the registry.
    pub async fn run(self) {
        self.cursors.bind_retirement_control(&self.control);
        let Self {
            account_id,
            account,
            mut account_generation,
            cursors,
            config,
            boundary,
            delivery,
            control,
            shutdown,
            reopen_tx,
            scope_tokens,
            throttles,
            scheduler,
        } = self;

        let mut wake_generation = *account_generation.borrow_and_update();
        let initial = account.load_full();
        let mut wakes = (initial.generation() == wake_generation)
            .then(|| initial.as_ref().as_ref().scope_wakes())
            .flatten();
        drop(initial);

        // Snapshot the known scopes from the registry; the engine has
        // populated it via `establish_one` before spawning us.
        spawn_missing_scope_polls(
            account_id.clone(),
            Arc::clone(&account),
            Arc::clone(&cursors),
            config,
            boundary.clone(),
            Arc::clone(&delivery),
            control.clone(),
            shutdown.clone(),
            reopen_tx.clone(),
            Arc::clone(&scope_tokens),
            Arc::clone(&throttles),
            scheduler.clone(),
        );

        // Drive scope_lifecycle in the background. `Created` asks the
        // engine to establish a cursor; the scan loop below notices it
        // and starts polling. `Deleted` cancels and drops the matching
        // scope; `Renamed` is delete+create across ids, and only the
        // establish-if-absent half on an unchanged id.
        // Own the reader before awaiting: dropping the multiplexer aborts a
        // lifecycle send parked behind a busy supervisor as well as its stream.
        let _lifecycle_guard = AbortOnDrop(tokio::spawn(
            LifecycleWorker {
                account: Arc::clone(&account),
                shutdown: shutdown.clone(),
                cursors: Arc::clone(&cursors),
                control: control.clone(),
                tokens: Arc::clone(&scope_tokens),
                reopen: reopen_tx.clone(),
                changes: Arc::clone(&delivery),
                generation: account_generation.clone(),
                throttles: Arc::clone(&throttles),
                account_id: account_id.clone(),
                boundary: boundary.clone(),
            }
            .run()
            .in_current_span(),
        ));

        // Park until shutdown while periodically noticing cursors
        // established by deferred inventory or lifecycle recovery.
        let mut scan = tokio::time::interval(Duration::from_secs(1));
        loop {
            tokio::select! {
                () = shutdown.cancelled() => break,
                Ok(()) = account_generation.changed() => {
                    wake_generation = *account_generation.borrow_and_update();
                    let installed = account.load_full();
                    wakes = (installed.generation() == wake_generation)
                        .then(|| installed.as_ref().as_ref().scope_wakes())
                        .flatten();
                }
                hint = async {
                    match &mut wakes {
                        Some(stream) => stream.next().await,
                        None => std::future::pending().await,
                    }
                } => {
                    match hint {
                        Some(scope) if account.load().generation() == wake_generation => {
                            ScopeWake::capture(&cursors, &scope, wake_generation)
                                .enqueue(&scope_tokens, &scope);
                        }
                        Some(_) => {}
                        None => wakes = None,
                    }
                    continue;
                }
                _ = scan.tick() => {}
            }
            spawn_missing_scope_polls(
                account_id.clone(),
                Arc::clone(&account),
                Arc::clone(&cursors),
                config,
                boundary.clone(),
                Arc::clone(&delivery),
                control.clone(),
                shutdown.clone(),
                reopen_tx.clone(),
                Arc::clone(&scope_tokens),
                Arc::clone(&throttles),
                scheduler.clone(),
            );
        }

        // Cancel every tracked scope token so per-scope polls exit
        // cleanly. Tokens are dropped as part of the map clear.
        let drained: Vec<ScopeToken> = {
            let mut g = scope_tokens.lock().expect("poisoned");
            g.drain().map(|(_, t)| t).collect()
        };
        for token in drained {
            token.cancel();
        }
        // `_lifecycle_guard` drops here and aborts the lifecycle reader.
    }

    /// Apply an inventory-fusion `Done`: only the terminal `Done` of
    /// an `EstablishViaInventory` scope carries the cursor that should
    /// be registered. Mid-inventory `Batch` checkpoints are ignored.
    pub fn fuse_inventory_done(
        &self,
        scope: &CursorScope,
        done: Option<Checkpoint>,
        generation: crate::LaneGeneration,
    ) -> Result<(), Error> {
        match done {
            Some(Checkpoint::Change(c)) if &c.scope == scope => {
                // This cursor was just minted by Account, not decoded from disk.
                crate::engine_errors::classify_envelope(
                    &c,
                    crate::engine_errors::CursorOrigin::Fresh,
                    bifrost_types::AccountOperation::SyncInventory,
                    scope,
                )
                .map_err(Error::Account)?;
                self.register_cursor(c, generation)
            }
            Some(Checkpoint::Change(cursor)) => Err(Error::CursorScopeMismatch {
                expected: scope.clone(),
                actual: cursor.scope,
            }),
            Some(Checkpoint::Backfill(_)) | Some(_) => Err(Error::InventoryCheckpointUnsupported),
            None => Err(Error::InventoryCheckpointMissing),
        }
    }
}

/// Spawn one polling task for a single scope and track its
/// cancellation token in `scope_tokens` so lifecycle events can stop
/// it later.
#[allow(clippy::too_many_arguments)]
fn spawn_and_track_scope_poll(
    account_id: AccountId,
    account: Arc<ArcSwap<crate::types::Incarnation>>,
    cursors: Arc<CursorRegistry>,
    config: MultiplexerConfig,
    boundary: BoundaryView,
    delivery: Arc<ChangeDelivery>,
    control: SyncControl,
    shutdown: CancellationToken,
    reopen_tx: ReopenSender,
    scope_tokens: ScopeTokens,
    throttles: Arc<crate::throttle::ThrottleBucket>,
    scheduler: crate::scheduler::Scheduler,
    scope: CursorScope,
) {
    let Some((ownership, lifetime)) = cursors.poll_registration(&scope) else {
        return;
    };
    let scope_cancel = lifetime.child_token();
    let generation = ScopeTokenGeneration::mint();
    let (wake, wake_rx) = mpsc::channel(1);
    scope_tokens.lock().expect("poisoned").insert(
        scope.clone(),
        ScopeToken {
            generation,
            token: scope_cancel.clone(),
            ownership: Some(ownership),
            wake,
        },
    );
    let cleanup_tokens = Arc::clone(&scope_tokens);
    let cleanup_scope = scope.clone();
    // One span per scope poll task, a child of whichever worker spawned it,
    // so every change request it makes names its folder.
    let span = tracing::info_span!(
        target: "bifrost.sync.changes",
        "bifrost.sync.changes",
        scope = ?scope,
    );
    tokio::spawn(tracing::Instrument::instrument(
        async move {
            spawn_scope_poll_inner(
                account_id,
                account,
                cursors,
                config,
                boundary,
                delivery,
                control,
                shutdown,
                (scope_cancel, ownership),
                reopen_tx,
                throttles,
                scheduler,
                scope,
                wake_rx,
            )
            .await;
            // Parking belongs to the registry. Task cleanup only retires this
            // task's registration, and can never remove a successor's entry.
            retire_scope_token(&cleanup_tokens, &cleanup_scope, generation);
        },
        span,
    ));
}

/// Drop an exiting poll task's registration, by identity.
///
/// Removing by key alone is what produces the duplicate-poll
/// interleaving described on [`ScopeToken`]: the entry under this scope
/// may already belong to a successor spawned by the 1s scan while this
/// task was on its way out, and evicting it leaves that successor
/// untracked, so the next scan spawns a second live poll for the same
/// scope.
fn retire_scope_token(tokens: &ScopeTokens, scope: &CursorScope, generation: ScopeTokenGeneration) {
    let mut g = tokens.lock().expect("poisoned");
    if matches!(g.get(scope), Some(entry) if entry.generation == generation) {
        g.remove(scope);
    }
}

/// Account replacement also retires retained scopes' old poll tasks, including
/// a task stalled inside the old provider stream. The task's fence is ownership
/// bookkeeping only; terminal state belongs entirely to the registry.
fn retire_stale_scope_token(tokens: &ScopeTokens, cursors: &CursorRegistry, scope: &CursorScope) {
    let mut entries = tokens.lock().expect("poisoned");
    let current = cursors.poll_registration(scope).map(|(owner, _)| owner);
    if entries
        .get(scope)
        .is_some_and(|entry| entry.ownership.is_some_and(|owner| Some(owner) != current))
        && let Some(entry) = entries.remove(scope)
    {
        entry.cancel();
    }
}

pub(crate) fn cancel_scope_token(tokens: &ScopeTokens, scope: &CursorScope) {
    let current = tokens.lock().expect("poisoned").get(scope).cloned();
    if let Some(entry) = current {
        entry.token.cancel();
        retire_scope_token(tokens, scope, entry.generation);
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_missing_scope_polls(
    account_id: AccountId,
    account: Arc<ArcSwap<crate::types::Incarnation>>,
    cursors: Arc<CursorRegistry>,
    config: MultiplexerConfig,
    boundary: BoundaryView,
    delivery: Arc<ChangeDelivery>,
    control: SyncControl,
    shutdown: CancellationToken,
    reopen_tx: ReopenSender,
    scope_tokens: ScopeTokens,
    throttles: Arc<crate::throttle::ThrottleBucket>,
    scheduler: crate::scheduler::Scheduler,
) {
    for scope in cursors.all_scopes() {
        retire_stale_scope_token(&scope_tokens, &cursors, &scope);
        if cursors.scope_is_parked(&scope) {
            continue;
        }
        let should_spawn = {
            let mut g = scope_tokens.lock().expect("poisoned");
            match g.get(&scope) {
                Some(token) if !token.is_cancelled() => false,
                Some(_) => {
                    g.remove(&scope);
                    true
                }
                None => true,
            }
        };
        if should_spawn {
            spawn_and_track_scope_poll(
                account_id.clone(),
                Arc::clone(&account),
                Arc::clone(&cursors),
                config,
                boundary.clone(),
                Arc::clone(&delivery),
                control.clone(),
                shutdown.clone(),
                reopen_tx.clone(),
                Arc::clone(&scope_tokens),
                Arc::clone(&throttles),
                scheduler.clone(),
                scope,
            );
        }
    }
}

/// Per-scope poll loop. Drives `changes_stream(cursor)` and sleeps
/// for the scope's adaptive cadence between passes. Stream-end
/// recovery actions are propagated to the engine via `ReopenRequest`
/// with the originating `AccountError`.
#[allow(clippy::too_many_arguments)]
async fn spawn_scope_poll_inner(
    account_id: AccountId,
    account: Arc<ArcSwap<crate::types::Incarnation>>,
    cursors: Arc<CursorRegistry>,
    config: MultiplexerConfig,
    mut boundary: BoundaryView,
    delivery: Arc<ChangeDelivery>,
    control: SyncControl,
    shutdown: CancellationToken,
    (scope_cancel, ownership): (CancellationToken, crate::cursor::PollOwnership),
    reopen_tx: ReopenSender,
    throttles: Arc<crate::throttle::ThrottleBucket>,
    scheduler: crate::scheduler::Scheduler,
    scope: CursorScope,
    mut wake_rx: mpsc::Receiver<ScopeWake>,
) -> PollExit {
    let mut cadence = AdaptiveCadence {
        interval: config.poll_initial,
        no_change_streak: 0,
    };
    let mut early_wake: Option<ScopeWake> = None;
    let mut next_poll = tokio::time::Instant::now();
    loop {
        if shutdown.is_cancelled()
            || scope_cancel.is_cancelled()
            || !cursors.poll_is_current(&scope, ownership)
        {
            return PollExit::Retire;
        }
        // If the boundary is asking us to pause, park here until it
        // changes back to Run (or Stop / Shutdown trips).
        if matches!(boundary.peek(), crate::cancel::BoundaryRequest::Pause) {
            // Park until the request changes.
            loop {
                tokio::select! {
                    () = shutdown.cancelled() => return PollExit::Retire,
                    () = scope_cancel.cancelled() => return PollExit::Retire,
                    next = boundary.changed() => {
                        match next {
                            None => return PollExit::Retire,
                            Some(crate::cancel::BoundaryRequest::Pause) => continue,
                            Some(_) => break,
                        }
                    }
                }
            }
        }
        tokio::select! {
            () = scope_cancel.cancelled() => return PollExit::Retire,
            running = control.wait_until_running(&shutdown) => {
                if !running { return PollExit::Retire; }
            }
        }
        // The drive's OWN boundary arm answers `Stop` and `Pause`, which is
        // what a detach publishes. This outer select answers the two signals
        // the boundary cannot carry: scope deletion or restart, which cancels
        // `scope_cancel` while the ACCOUNT boundary stays `Run`, and root
        // cancellation, which lands before this account's own detach writes
        // `Stop`. The generation fence stops the stale publication but does not
        // release the lease, so without a cancellation arm a stalled drive
        // keeps it and the replacement incarnation waits behind it on
        // `claim_drive` indefinitely. The registry's own per-scope token inside
        // `with_drive` is the general answer to that (it covers the restart
        // paths and the reconciler, neither of which has an entry in
        // `ScopeTokens`); this arm remains because it also retires the poll
        // task itself, which the registry knows nothing about.
        //
        // Before the stream opens, cancellation drops lease/admission waits.
        // During the drive it cuts only at the stream poll: a select cannot
        // destroy a branch mid-poll, so synchronous page registration and
        // broadcast cannot be split. Dropping the future releases the lease,
        // scheduler permit, activity guard and stream.
        // Claim the scope lease before scheduler admission. Poll and push are
        // interchangeable producers for this cursor: queueing both for budget
        // would spend scarce permits waiting for the same lease and delay
        // unrelated scopes. Users expect one serialized drive per scope, with
        // other scopes still able to sync. The lease owner may wait for budget;
        // the other producer waits without a permit.
        // A turn already due covers any hint received before it starts.
        let _ = wake_rx.try_recv();
        let requested = early_wake.take();
        let driven = tokio::select! {
            () = shutdown.cancelled() => return PollExit::Retire,
            () = scope_cancel.cancelled() => return PollExit::Retire,
            driven = cursors
            .with_drive_entry(&scope, |leased, registry_generation| {
                let cursor = leased.cursor.clone();
                let pre_advance_state = cursor.server_state.bytes.clone();
                let account = Arc::clone(&account);
                let scheduler = scheduler.clone();
                let shutdown = shutdown.clone();
                let drive_cursors = Arc::clone(&cursors);
                let advance_cursors = Arc::clone(&cursors);
                let advance_scope = scope.clone();
                let scope = scope.clone();
                let delivery = Arc::clone(&delivery);
                let boundary = boundary.clone();
                let control = control.clone();
                let throttles = Arc::clone(&throttles);
                let account_id = account_id.clone();
                async move {
                    // A server wait the last failed drive of this scope
                    // published (by either producer) holds this one too.
                    if let Some(until) = drive_cursors.scope_retry_not_before(&scope) {
                        return Err(crate::engine::drive_start::StartRefused::Held {
                            scope_local: true,
                            until,
                        });
                    }
                    let gate = crate::engine::drive_start::DriveStart {
                        current: &account, control: &control, scheduler: &scheduler,
                        throttles: &throttles, account_id: &account_id, shutdown: &shutdown,
                    };
                    let admitted = match gate.admit_drive(
                        bifrost_types::ThrottleWork::Scope(&scope),
                        crate::scheduler::WorkKind::Sync,
                    ).await {
                        Ok(admitted) => admitted,
                        Err(refusal) => return Err(refusal),
                    };
                    // The scope identity a directive from this drive is
                    // stamped with, read BEFORE the fence check below: a
                    // delete and reinsertion since moves the fence, so a
                    // sample that names the replacement never drives.
                    let identity = crate::engine::supervisor::scope_identity(&drive_cursors, &scope);
                    // The registry checked its generation before invoking us.
                    // Admission can wait, so check it again before the wire.
                    let Some(identity) = identity else {
                        return Ok(None);
                    };
                    if !drive_cursors.poll_is_current(&scope, ownership)
                        || drive_cursors.drive_generation(&scope) != registry_generation
                        || requested.is_some_and(|wake| {
                            !wake.is_current(&admitted.incarnation, &drive_cursors, &scope)
                        })
                    {
                        return Ok(None);
                    }
                    let acc_arc = &admitted.incarnation;
                    let acc: &dyn Account = acc_arc.as_ref().as_ref();
                    let outcome = crate::multiplexer::changes::drive_changes_stream_admitted(
                        acc,
                        scope,
                        cursor,
                        drive_cursors,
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
                    // Publish a hinted server wait while the lease is still
                    // held, so the push reconciler queued on it cannot slip
                    // a drive in before the server asked.
                    pace_failed_drive(&advance_cursors, &advance_scope, registry_generation, &outcome);
                    // Read the post-drive cursor while the lease is still
                    // held. The lease no longer covers the tail of the poll
                    // iteration, so a push reconcile can advance this scope
                    // the instant we return; comparing out there would credit
                    // this drive with the reconciler's progress and hold the
                    // cadence at `poll_min` on a scope this loop never moved.
                    let advanced = advance_cursors
                        .snapshot(&advance_scope)
                        .is_some_and(|c| c.server_state.bytes != pre_advance_state);
                    Ok(Some((advanced, outcome, (acc_arc.generation(), identity), registry_generation)))
                }
            }) => driven,
        };
        let driven = match driven {
            crate::cursor::DriveOutcome::Completed(driven) => driven,
            crate::cursor::DriveOutcome::Retired => return PollExit::Retire,
            crate::cursor::DriveOutcome::Superseded => continue,
        };
        let (advanced, outcome, generation, drive_generation) = match driven {
            Ok(Some(driven)) => driven,
            Ok(None) if requested.is_some() => {
                early_wake = wait_for_poll(
                    &mut wake_rx,
                    &account,
                    &cursors,
                    &scope,
                    &shutdown,
                    &scope_cancel,
                    next_poll,
                )
                .await;
                continue;
            }
            Ok(None) => continue,
            Err(crate::engine::drive_start::StartRefused::ShuttingDown) => return PollExit::Retire,
            Err(crate::engine::drive_start::StartRefused::Paused) => {
                early_wake = requested;
                continue;
            }
            Err(crate::engine::drive_start::StartRefused::Held { until, .. }) => {
                tokio::select! {
                    () = shutdown.cancelled() => return PollExit::Retire,
                    () = scope_cancel.cancelled() => return PollExit::Retire,
                    () = tokio::time::sleep_until(until) => {}
                }
                early_wake = requested;
                continue;
            }
        };
        let recovered = handle_drive_outcome(
            &scope,
            outcome,
            advanced,
            (generation.0, generation.1, drive_generation),
            &reopen_tx,
            &account_id,
            &throttles,
            &shutdown,
            &scope_cancel,
        )
        .await;

        cadence = Multiplexer::updated_cadence(
            cadence,
            recovered.advanced,
            config.poll_min,
            config.poll_max,
        );
        if let Some(exit) = recovered.exit {
            if exit != PollExit::Park || cursors.park_scope_for_drive(&scope, drive_generation) {
                return exit;
            }
            // Replacement won the verdict race. A deletion cancels this
            // poll's lifetime even if a successor cursor is already present.
            if scope_cancel.is_cancelled() || !cursors.poll_is_current(&scope, ownership) {
                return PollExit::Retire;
            }
            continue;
        }
        if matches!(
            boundary.peek(),
            crate::cancel::BoundaryRequest::CheckpointNow
        ) {
            loop {
                tokio::select! {
                    () = shutdown.cancelled() => return PollExit::Retire,
                    () = scope_cancel.cancelled() => return PollExit::Retire,
                    next = boundary.changed() => {
                        match next {
                            None | Some(crate::cancel::BoundaryRequest::Stop) => {
                                return PollExit::Retire;
                            }
                            Some(crate::cancel::BoundaryRequest::CheckpointNow) => continue,
                            Some(crate::cancel::BoundaryRequest::Pause) => break,
                            Some(crate::cancel::BoundaryRequest::Run) => break,
                        }
                    }
                }
            }
            if matches!(boundary.peek(), crate::cancel::BoundaryRequest::Pause) {
                continue;
            }
        }
        next_poll = tokio::time::Instant::now() + cadence.interval;
        early_wake = wait_for_poll(
            &mut wake_rx,
            &account,
            &cursors,
            &scope,
            &shutdown,
            &scope_cancel,
            next_poll,
        )
        .await;
    }
}

/// Record the server wait a failed scope drive carried on the scope itself,
/// for every producer to honour (`CursorRegistry::pace_scope_for_drive`).
/// Must run while the drive still holds the scope lease.
pub(crate) fn pace_failed_drive(
    cursors: &CursorRegistry,
    scope: &CursorScope,
    generation: crate::cursor::DriveGeneration,
    outcome: &Result<ChangesEvent, Error>,
) {
    let error = match outcome {
        Ok(ChangesEvent::Terminated(error)) | Err(Error::Account(error)) => error,
        _ => return,
    };
    if let Some(until) = crate::recovery::scope_retry_deadline(error) {
        cursors.pace_scope_for_drive(scope, generation, until);
    }
}

async fn wait_for_poll(
    wakes: &mut mpsc::Receiver<ScopeWake>,
    account: &ArcSwap<crate::types::Incarnation>,
    cursors: &CursorRegistry,
    scope: &CursorScope,
    shutdown: &CancellationToken,
    scope_cancel: &CancellationToken,
    deadline: tokio::time::Instant,
) -> Option<ScopeWake> {
    loop {
        tokio::select! {
            biased;
            () = shutdown.cancelled() => return None,
            () = scope_cancel.cancelled() => return None,
            () = tokio::time::sleep_until(deadline) => return None,
            Some(wake) = wakes.recv() => {
                if wake.is_current(&account.load(), cursors, scope) {
                    return Some(wake);
                }
            }
        }
    }
}

/// Aborts its task when dropped, unlike `JoinHandle`, which detaches it.
struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Whether the poll loop retired normally or reached a terminal verdict.
/// The loop installs a terminal verdict in the registry under the failing
/// drive's generation before returning. Task ownership always retires.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PollExit {
    Retire,
    Park,
}

struct DriveRecovery {
    advanced: bool,
    exit: Option<PollExit>,
}

/// A recovery delay cut short by detach or scope deletion. The scope is left
/// RETIRED, never parked: shutdown and deletion do not issue terminal verdicts.
fn retired() -> DriveRecovery {
    DriveRecovery {
        advanced: false,
        exit: Some(PollExit::Retire),
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_drive_outcome(
    scope: &CursorScope,
    outcome: Result<ChangesEvent, Error>,
    // `advanced`: whether this drive moved the scope's cursor, measured by
    // the caller while it still held the drive lease. Deliberately not
    // re-read here - the lease is already released by the time this runs, so
    // a concurrent push reconcile could be credited to this drive.
    advanced: bool,
    // The generation of the incarnation the drive ran against, and the
    // driven scope's lifecycle epoch and registry incarnation, stamped on any
    // engine directive so the listener declines it once that account or that
    // cursor is gone (`Stamp::for_drive`).
    generation: (
        crate::types::AccountGeneration,
        (
            crate::cursor::LifecycleEpoch,
            crate::cursor::ScopeIncarnation,
        ),
        crate::cursor::DriveGeneration,
    ),
    reopen_tx: &ReopenSender,
    account_id: &AccountId,
    throttles: &crate::throttle::ThrottleBucket,
    // Detach and scope deletion must interrupt a recovery delay, not wait it
    // out. A provider `Retry-After` of minutes otherwise kept a deleted scope
    // or a detaching account parked for the full hint, and detach then burned
    // toward `detach_timeout` and aborted the task instead of draining it.
    shutdown: &CancellationToken,
    scope_cancel: &CancellationToken,
) -> DriveRecovery {
    // Account errors already carry the complete recovery verdict. Normalize
    // them onto the same path as an account-authored Terminated event instead
    // of letting the generic engine-error arm silently choose "retry".
    let outcome = match outcome {
        Err(Error::Account(error)) => Ok(ChangesEvent::Terminated(error)),
        other => other,
    };
    match outcome {
        Ok(ChangesEvent::CaughtUp(frontier)) => {
            tracing::trace!(
                target: "bifrost.sync.changes",
                scope = ?scope,
                covered_through = ?frontier.covered_through(),
                "live continuation certified"
            );
            DriveRecovery {
                advanced,
                exit: None,
            }
        }
        Ok(ChangesEvent::Done) => DriveRecovery {
            advanced,
            exit: None,
        },
        Ok(ChangesEvent::Deferred) => DriveRecovery {
            advanced: false,
            exit: None,
        },
        Ok(ChangesEvent::Stopped) => DriveRecovery {
            advanced: false,
            exit: Some(PollExit::Retire),
        },
        // Pause is a temporary park; the poll loop's boundary check picks it
        // up at the top of the next iteration.
        Ok(ChangesEvent::Paused) => DriveRecovery {
            advanced,
            exit: None,
        },
        Ok(ChangesEvent::Terminated(error)) => {
            use crate::recovery::{RecoveryPlan, retry_delay};
            // Dispatch via `dispatch_stream_failure` so the closed `RecoveryPlan`
            // drives the branch. Retry and reconcile keep the poll
            // loop alive; engine directives hand off to the reopen
            // listener carrying the original account error; terminal
            // errors stop the loop (the broadcast already carried the
            // terminating event). The account error needs to ride
            // along on the engine directive arm; we clone it before
            // planning.
            let original = error.clone();
            match crate::recovery::dispatch_stream_failure(error, throttles, account_id) {
                RecoveryPlan::Retry(advice) => {
                    // Share any provider-documented throttle deadline
                    // with sibling scopes (and, via tenant/provider
                    // keys, sibling accounts) before sleeping it off
                    // locally.
                    let delay = retry_delay(
                        &advice,
                        std::time::SystemTime::now(),
                        crate::recovery::HINTLESS_RETRY_WAIT,
                    );
                    tokio::select! {
                        () = shutdown.cancelled() => return retired(),
                        () = scope_cancel.cancelled() => return retired(),
                        () = tokio::time::sleep(delay) => {}
                    }
                    DriveRecovery {
                        advanced: false,
                        exit: None,
                    }
                }
                RecoveryPlan::Reconcile(advice) => {
                    // A read stream's reconcile collapses to "rerun
                    // this scope soon". Sleep briefly so we do not
                    // hot-spin, then re-enter the poll loop. The
                    // mutation-side `Reconcile` actions (CheckTarget /
                    // DedupeByClientId) drive through the mutation
                    // pipeline; the change-stream side does not have a
                    // per-item lane to dedupe.
                    let delay = crate::recovery::reconcile_delay(
                        &advice,
                        std::time::SystemTime::now(),
                        crate::recovery::HINTLESS_RETRY_WAIT,
                    );
                    tokio::select! {
                        () = shutdown.cancelled() => return retired(),
                        () = scope_cancel.cancelled() => return retired(),
                        () = tokio::time::sleep(delay) => {}
                    }
                    DriveRecovery {
                        advanced: false,
                        exit: None,
                    }
                }
                RecoveryPlan::Engine(directive) => {
                    let directive_scope = directive.target_scope();
                    let account_wide = directive_scope.is_none();
                    let stamp = Stamp::for_drive(
                        generation.0,
                        scope,
                        generation.1,
                        generation.2,
                        directive_scope.as_ref(),
                    );
                    let request = ReopenRequest::Recovery {
                        scope: directive_scope,
                        error: original,
                        stamp,
                    };
                    // Nothing is held here: admission, lease and activity
                    // ended inside the caller's lease-protected drive. Per-scope poll tasks are not detach workers -
                    // nobody holds their handles - so a bare send against a
                    // full channel behind a busy listener (which keeps its
                    // receiver while inside a repair) would outlive detach
                    // until the listener died. Shutdown wins and the owed
                    // directive is dropped; the reopen channel has no
                    // shutdown drain. The scope token is deliberately NOT
                    // selected: the directive may be account-wide, and a
                    // deleted scope does not revoke it.
                    tokio::select! {
                        biased;
                        () = shutdown.cancelled() => return retired(),
                        _ = reopen_tx.send(request) => {}
                    }
                    if account_wide {
                        // Match the reconciler's bounded handoff: avoid driving
                        // the old account while its directive is being handled.
                        tokio::select! {
                            () = shutdown.cancelled() => return retired(),
                            () = scope_cancel.cancelled() => return retired(),
                            () = tokio::time::sleep(crate::recovery::REOPEN_WAIT) => {}
                        }
                    }
                    DriveRecovery {
                        advanced: false,
                        exit: None,
                    }
                }
                RecoveryPlan::Terminal(fatal) => {
                    let err = fatal.as_ref();
                    let view = err.telemetry_fields();
                    tracing::warn!(
                        target: "bifrost.sync.changes",
                        account = ?account_id,
                        scope = ?scope,
                        kind = view.kind_discriminant,
                        message_key = view.message_key,
                        recovery = view.recovery_discriminant,
                        operation = ?view.operation,
                        "changes stream terminated with terminal recovery"
                    );
                    // Park, not retire: retiring the token would let the 1s
                    // scan respawn this poll against a cursor whose provider
                    // just said "nothing left to try", turning a terminal
                    // error into a once-per-second re-drive that
                    // re-broadcasts `Terminated` forever.
                    DriveRecovery {
                        advanced: false,
                        exit: Some(PollExit::Park),
                    }
                }
            }
        }
        Err(err) => {
            tracing::warn!(
                target: "bifrost.sync.changes",
                account = ?account_id,
                scope = ?scope,
                error = %err,
                "drive_changes_stream errored"
            );
            DriveRecovery {
                advanced: false,
                exit: None,
            }
        }
    }
}

/// Take a provider-deleted scope out of service in memory: revoke its
/// obligations (lifecycle epoch), revoke its fence-guarded producers (scope
/// fence), and only THEN drop its registry entry, if any. The order is the
/// point: a fusion finalizing before the fence raise put a cursor the delete
/// below removes; one finalizing after it fails `put_if`. The epoch moves before
/// the fence so a caller that reads the fence and then checks the epoch either
/// sees the deletion in the epoch or holds a fence the deletion has since moved.
/// Both deletion front ends (the multiplexer and the reopen listener) call this,
/// so the sequence is written in exactly one place; a quarantine
/// (`disable_scope`) retires a scope through it too.
pub(crate) fn retire_deleted_scope(
    cursors: &CursorRegistry,
    control: &SyncControl,
    scope: &CursorScope,
) {
    cursors.bump_lifecycle_epoch(scope);
    control.raise_scope_fence(scope);
    cursors.delete(scope);
}

#[cfg(test)]
mod tests;
