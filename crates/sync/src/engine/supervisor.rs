//! The account's serial recovery and scope-lifecycle supervisor.

use super::*;
use futures::FutureExt as _;
use std::collections::VecDeque;
use std::sync::{Mutex, MutexGuard};

/// What a public worker (the multiplexer, its lifecycle observer, the push
/// reconciler, the consumer push sink) asks of the account's reopen
/// listener. A worker assembled outside the engine hands these to whatever
/// receiver its [`ReopenSender`] was built from.
///
/// The engine's own parked obligations (re-establishing a scope at a recorded
/// lifecycle epoch, re-running a declined schema reset) travel on the same
/// queue, so the listener sees one FIFO, but they are a crate-private request
/// kind: their epochs and reset counts mean nothing outside the engine, and no
/// public worker raises them. `ScopeCreated` and `ScopeDeleted` are not engine
/// plumbing in that sense and stay here: the public `Multiplexer` emits them,
/// they carry only a scope, and a consumer driving a multiplexer on its own
/// channel needs them to learn of provider folder creation and deletion.
///
/// `#[non_exhaustive]` is deliberate and stays: the enum is `pub` and
/// re-exported from `lib.rs`, so new request kinds must not break
/// downstream matches. Adjudicated during the error-model close-out -
/// do not re-raise.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum ReopenRequest {
    /// Account error observed at a stream terminus (poll drive, lifecycle
    /// stream, push lane, push reconciler drive, consumer push sink), or
    /// raised by a mutation campaign or a cold-start walk.
    ///
    /// `scope` is `Option<CursorScope>`: scope-bound directives
    /// (`Engine(RestartScope)`, `Engine(DowngradeCapabilityForScope)`,
    /// `Engine(DowngradeStrategy)` with `ErrorScope::Cursor`) carry
    /// `Some(scope)`. Account-wide directives (`RestartAccount`,
    /// `SchemaIncompatible`, `OperatorOverrideRequired`) carry `None`.
    /// Workers must not paper over an account-wide directive with the
    /// worker's own scope - passing `Some(arbitrary_scope)` would mask the
    /// directive's account-wide intent.
    Recovery {
        scope: Option<CursorScope>,
        error: AccountError,
        stamp: Stamp,
    },
    /// A provider lifecycle event deleted this scope's folder. The engine
    /// must purge the scope's durable rows - the change cursor AND the
    /// backfill rows, completion marker included. The consumer plausibly
    /// purged the folder's data on `Deleted`, so a completion marker
    /// surviving into a folder recreated under the same id would skip the
    /// new incarnation's entire cold-start walk: data invisibility, not
    /// just a leaked row.
    ScopeDeleted { scope: CursorScope },
    /// A provider lifecycle event created this scope's folder. The engine
    /// establishes it unless it is already registered: a reattach whose
    /// discovery ran while this request was queued may have established it on
    /// the replacement already, and that cursor must not be reset. Not fenced
    /// by account generation, since it states a fact about the server rather
    /// than about the connection that observed it.
    ScopeCreated { scope: CursorScope },
}

/// Which account incarnation a [`ReopenRequest::Recovery`] is about.
///
/// The type states the dispatch contract, not where the request came from:
/// it cannot certify that an unattributed request really was a consumer
/// injection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Stamp {
    /// The generation of the incarnation ([`crate::Incarnation`]) whose
    /// operation failed. The request is declined, under the reopen lock and
    /// before any effect, once a reattach has installed a different
    /// incarnation: a directive about the retired connection must not
    /// restart, reset or disable its replacement, and the replacement's own
    /// workers raise it again if the fault persists. Every engine producer
    /// stamps this way. A push lane is the one producer whose stamp can lag
    /// its account during a cutover: it reads the generation watch before
    /// loading the incarnation, so its stamp is never newer than the account
    /// it ran on, and a lagging stamp only gets the request declined and
    /// raised again by the restarted lanes.
    Incarnation(crate::types::AccountGeneration),
    /// [`Self::Incarnation`], plus the request scope as the failed operation
    /// found it: registered under `incarnation`, at lifecycle `epoch`. Raised
    /// by a poll or push-reconcile drive whose scoped directive targets the
    /// scope it drove, sampled inside the drive before its fence check
    /// ([`Self::for_drive`]).
    ///
    /// A scoped directive (`RestartScope`, `DisableScope`,
    /// `DowngradeCapabilityForScope`) for that scope is declined, under the
    /// reopen lock and before any effect, unless the registry still holds
    /// that incarnation at that epoch; a restart rechecks both under the
    /// scope's establishment owner before it deletes anything, and its
    /// continuation keeps the stamped epoch. A restart also consumes the
    /// stamped drive generation under the registry write lock. The account generation alone
    /// cannot tell a cursor from its replacement: a quarantine queued behind
    /// an establish-if-absent that restored the scope would otherwise delete
    /// the fresh cursor. Limit: a provider deletion whose epoch bump preceded
    /// the drive's sample but whose registry delete had not landed when the
    /// directive dispatched pairs the new epoch with the retiring cursor and
    /// passes.
    ///
    /// A scoped verdict from outside a cursor drive samples the current
    /// incarnation on receipt ([`Self::at_receipt`]) with no `drive`. The
    /// sample bounds the window from receipt to dispatch.
    Scope {
        generation: crate::types::AccountGeneration,
        incarnation: crate::cursor::ScopeIncarnation,
        epoch: crate::cursor::LifecycleEpoch,
        drive: Option<crate::cursor::DriveGeneration>,
    },
    /// A scoped verdict received while its target was cursorless.
    VacantScope {
        generation: crate::types::AccountGeneration,
        epoch: crate::cursor::LifecycleEpoch,
        fence: crate::cursor::ScopeDriveGeneration,
    },
    /// Names no incarnation; acts on whichever is current when the listener
    /// reaches it. The engine leaves only a consumer-injected
    /// `InvalidationSink::push` termination unattributed, since the
    /// consumer's watch is not one of the engine's connections and the push
    /// names no instance.
    Unattributed,
}

impl Stamp {
    fn expected_generation(self) -> Option<crate::types::AccountGeneration> {
        match self {
            Self::Incarnation(generation)
            | Self::Scope { generation, .. }
            | Self::VacantScope { generation, .. } => Some(generation),
            Self::Unattributed => None,
        }
    }

    /// The stamp for a drive of `driven` on account `generation` whose
    /// directive targets `target`: [`Self::Scope`] with `identity` (sampled by
    /// [`scope_identity`]) when the directive is about the driven scope, else
    /// [`Self::Incarnation`].
    pub(crate) fn for_drive(
        generation: crate::types::AccountGeneration,
        driven: &CursorScope,
        identity: (
            crate::cursor::LifecycleEpoch,
            crate::cursor::ScopeIncarnation,
        ),
        drive: crate::cursor::DriveGeneration,
        target: Option<&CursorScope>,
    ) -> Self {
        match target {
            Some(target) if target == driven => Self::Scope {
                generation,
                incarnation: identity.1,
                epoch: identity.0,
                drive: Some(drive),
            },
            _ => Self::Incarnation(generation),
        }
    }

    /// The stamp for a verdict on account `generation` that reaches the
    /// engine from an operation that did not drive the scope it names (a push
    /// lane's unit refusal, a bulk campaign's classified outcome): request
    /// `scope` and the directive's target agree, sample the registration or
    /// vacancy now. Other verdicts carry only [`Self::Incarnation`].
    ///
    /// An enterprise Outlook user whose shared folder came back expects it
    /// to keep syncing: a `DisableScope` queued before a re-establishment
    /// must not quarantine the fresh cursor. Declining a stale verdict is
    /// safe, because the restored cursor's own poll reports a revocation
    /// that still holds, stamped with its own drive. What the sample cannot
    /// fence is a replacement between the provider's observation and
    /// receipt. IMAP attaches the scope stamp it sampled before its request.
    pub(crate) fn at_receipt(
        generation: crate::types::AccountGeneration,
        cursors: &crate::cursor::CursorRegistry,
        scope: Option<&CursorScope>,
        error: &bifrost_types::AccountError,
    ) -> Self {
        let target = match error.recovery() {
            bifrost_types::RecoveryClass::Engine(directive) => directive.target_scope(),
            _ => None,
        };
        match (scope, target) {
            (Some(scope), Some(target)) if *scope == target => {
                Self::for_scope(generation, cursors, scope, cursors.lifecycle_epoch(scope))
            }
            _ => Self::Incarnation(generation),
        }
    }

    pub(crate) fn for_scope(
        generation: crate::types::AccountGeneration,
        cursors: &crate::cursor::CursorRegistry,
        scope: &CursorScope,
        epoch: crate::cursor::LifecycleEpoch,
    ) -> Self {
        let (incarnation, fence) = cursors.scope_registration(scope);
        match incarnation {
            Some(incarnation) => Self::Scope {
                generation,
                incarnation,
                epoch,
                drive: None,
            },
            None => Self::VacantScope {
                generation,
                epoch,
                fence,
            },
        }
    }

    pub(super) fn apply(
        self,
        recovery: &mut super::recovery::RecoveryContext<'_>,
        scope: Option<&CursorScope>,
    ) {
        use super::recovery::ScopePresence;
        recovery.expected_generation = self.expected_generation();
        let Some(scope) = scope else { return };
        let (epoch, presence) = match self {
            Self::Scope {
                incarnation,
                epoch,
                drive,
                ..
            } => {
                recovery.failed_drive = drive;
                (epoch, ScopePresence::Registered(incarnation))
            }
            Self::VacantScope { epoch, fence, .. } => (epoch, ScopePresence::Vacant(fence)),
            _ => return,
        };
        recovery.attributed = Some((scope.clone(), epoch));
        recovery.scope_presence = Some(presence);
    }
}

/// Sample `scope`'s lifecycle epoch, then its registry incarnation; `None`
/// when it has no registered cursor. A drive reads this before its post-
/// admission fence check: a deletion bumps the scope's drive generation, so a
/// sample that crossed a delete and reinsertion fails that check and the drive
/// is skipped, and the stamp never names the replacement.
pub(crate) fn scope_identity(
    cursors: &crate::cursor::CursorRegistry,
    scope: &CursorScope,
) -> Option<(
    crate::cursor::LifecycleEpoch,
    crate::cursor::ScopeIncarnation,
)> {
    let epoch = cursors.lifecycle_epoch(scope);
    current_scope_incarnation(cursors, scope).map(|incarnation| (epoch, incarnation))
}

/// The registry incarnation `scope` holds now, `None` when it has no cursor.
pub(crate) fn current_scope_incarnation(
    cursors: &crate::cursor::CursorRegistry,
    scope: &CursorScope,
) -> Option<crate::cursor::ScopeIncarnation> {
    cursors.scope_registration(scope).0
}

/// One item on the account's reopen queue: a public worker's request, or one
/// of the engine's own parked obligations. The supervisor serializes both
/// ingress routes. Provider creates and deletes share the lifecycle FIFO.
#[derive(Debug)]
pub(crate) enum SupervisorRequest {
    Worker(ReopenRequest),
    /// The engine's own lifecycle reader's [`ReopenRequest::ScopeDeleted`],
    /// carrying the deletion's pending mark, which the arm releases once the
    /// deletion is handled. Until then every fresh establishment of the scope
    /// declines (see [`crate::multiplexer::PendingDeletions`]). The retirement
    /// op records that the writer already owns the durable obligation.
    Deletion {
        scope: CursorScope,
        mark: crate::multiplexer::DeletionMark,
        retirement: Option<crate::RetirementOp>,
    },
    /// Establish `scope` unless it is already registered or a provider
    /// deletion moved its lifecycle epoch past `epoch` since the obligation
    /// was recorded. Raised by the deferred inventory worker when its row
    /// must be handed to the listener for classification or repair. Unlike a
    /// provider `ScopeCreated`, which reads the epoch at dispatch, this keeps
    /// the epoch it was recorded at, so a deletion dispatched in between
    /// cancels it.
    EstablishIfAbsent {
        scope: CursorScope,
        epoch: crate::cursor::LifecycleEpoch,
        generation: Option<crate::types::AccountGeneration>,
        repair: super::recovery::ScopeRepair,
        /// A clear that committed after this observation served its reset.
        observed_reset: ResetCount,
    },
    /// Wake for a parked scope repair: claim `revision` from
    /// [`super::DeferredScopeRepairs`] and, if it still owns the scope, act on
    /// its obligation as [`Self::EstablishIfAbsent`] would. Claimed here, under
    /// the reopen lock, so a quarantine, deletion or newer obligation that
    /// lands while the wake is queued revokes it.
    ParkedRepair {
        scope: CursorScope,
        revision: u64,
    },
    /// Wake for an account-wide schema reset that was declined under a pause
    /// or exhausted its retry budget. Carries nothing: the listener claims
    /// the obligation from [`super::DeferredSchemaReset`] under the reopen
    /// lock, where its reset count and incarnation are judged (a reset
    /// committed since only establishes the owed scopes; an observation of a
    /// replaced incarnation is discarded).
    SchemaReset,
    /// A deferred inventory walk whose scope's fence moved after it was
    /// admitted: the reset or repair that moved it may not owe the cursorless
    /// scope. Under the reopen lock: dropped for a replaced incarnation (the
    /// replacement's discovery owns the scope); yielded to a parked
    /// obligation that already owns the scope at `epoch`; joined to a pending
    /// account clear, which would otherwise undo a scope restart run before
    /// it; else the `Restart` of [`Self::EstablishIfAbsent`]. A moved fence
    /// cannot say whether a clear committed or a restart condemned the row,
    /// so the fallback resets: a spare re-walk of one folder, never a resume
    /// of a condemned position.
    ///
    /// `walked_fence` is set by a walk whose recovery was declined while its
    /// fence still held (a directive naming another scope): nothing has
    /// condemned the row, so when the scope's fence still equals it under the
    /// lock the establishment resumes the walk's acknowledged progress rather
    /// than resetting it. A fence moved by then falls back to `Restart`.
    SupersededWalk {
        scope: CursorScope,
        epoch: crate::cursor::LifecycleEpoch,
        generation: crate::types::AccountGeneration,
        walked_fence: Option<crate::cursor::ScopeFence>,
    },
}

impl From<ReopenRequest> for SupervisorRequest {
    fn from(request: ReopenRequest) -> Self {
        Self::Worker(request)
    }
}

type StampedRequest = (SupervisorRequest, ResetCount);

#[derive(Clone, Debug, PartialEq, Eq)]
struct LifecycleRecoveryKey {
    generation: crate::types::AccountGeneration,
    observed_reset: ResetCount,
    directive: bifrost_types::EngineDirective,
}

#[derive(Debug, Default)]
struct LifecycleQueue {
    entries: VecDeque<(StampedRequest, Option<LifecycleRecoveryKey>)>,
    recoveries: Vec<LifecycleRecoveryKey>,
}

/// Attachment-owned ingress. A stalled store must not leave a folder the
/// provider deleted visible to the user. The reader can keep retiring scopes
/// even when the supervisor has no capacity to stage another dispatch.
pub(crate) struct LifecycleInbox {
    reset: Arc<DeferredSchemaReset>,
    queue: Mutex<Option<LifecycleQueue>>,
    ready: tokio::sync::Notify,
}

impl std::fmt::Debug for LifecycleInbox {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LifecycleInbox").finish_non_exhaustive()
    }
}

impl LifecycleInbox {
    pub(crate) fn new(reset: Arc<DeferredSchemaReset>) -> Self {
        Self {
            reset,
            queue: Mutex::new(Some(LifecycleQueue::default())),
            ready: tokio::sync::Notify::new(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Option<LifecycleQueue>> {
        self.queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn push(&self, request: StampedRequest, key: Option<LifecycleRecoveryKey>) -> Result<(), ()> {
        let mut guard = self.lock();
        let queue = guard.as_mut().ok_or(())?;
        if let Some(key) = &key {
            if queue.recoveries.contains(key) {
                return Ok(());
            }
            queue.recoveries.push(key.clone());
        }
        queue.entries.push_back((request, key));
        self.ready.notify_one();
        Ok(())
    }

    pub(crate) fn pop(&self) -> Option<StampedRequest> {
        let mut guard = self.lock();
        let queue = guard.as_mut()?;
        let (request, key) = queue.entries.pop_front()?;
        if let Some(key) = key {
            queue.recoveries.retain(|pending| *pending != key);
        }
        Some(request)
    }
}

struct CloseLifecycleInbox(Arc<LifecycleInbox>);

impl Drop for CloseLifecycleInbox {
    fn drop(&mut self) {
        let queue = self.0.lock().take();
        drop(queue);
    }
}

/// Where a public worker sends its [`ReopenRequest`]s.
///
/// Built from a plain `mpsc::Sender<ReopenRequest>` by a consumer assembling
/// a worker outside the engine, who then reads the requests off the matching
/// receiver. Inside an attached account it feeds the engine's reopen queue,
/// which also carries the engine's private obligations; the request is
/// wrapped only once capacity is reserved, so a full or closed queue hands
/// the original request back exactly as `mpsc::Sender` does.
#[derive(Debug, Clone)]
pub struct ReopenSender {
    route: Route,
    lifecycle: Option<(
        Arc<LifecycleInbox>,
        Arc<crate::multiplexer::PendingDeletions>,
    )>,
}

#[derive(Debug, Clone)]
enum Route {
    Worker(mpsc::Sender<ReopenRequest>),
    Supervisor(mpsc::Sender<SupervisorRequest>),
}

impl From<mpsc::Sender<ReopenRequest>> for ReopenSender {
    fn from(sender: mpsc::Sender<ReopenRequest>) -> Self {
        Self {
            route: Route::Worker(sender),
            lifecycle: None,
        }
    }
}

impl ReopenSender {
    pub(crate) fn supervisor(sender: mpsc::Sender<SupervisorRequest>) -> Self {
        Self {
            route: Route::Supervisor(sender),
            lifecycle: None,
        }
    }

    pub(crate) fn with_lifecycle(
        mut self,
        inbox: Arc<LifecycleInbox>,
        deletions: Arc<crate::multiplexer::PendingDeletions>,
    ) -> Self {
        self.lifecycle = Some((inbox, deletions));
        self
    }

    /// Mark a deletion before moving its scope epoch.
    pub(crate) fn mark_deletion(
        &self,
        scope: &CursorScope,
    ) -> Option<crate::multiplexer::DeletionMark> {
        self.lifecycle
            .as_ref()
            .map(|(_, deletions)| deletions.mark(scope.clone()))
    }

    pub(crate) fn observed_lifecycle_reset(&self) -> Option<ResetCount> {
        self.lifecycle
            .as_ref()
            .map(|(inbox, _)| inbox.reset.completed())
    }

    pub(crate) async fn send_lifecycle_recovery(
        &self,
        error: AccountError,
        generation: crate::types::AccountGeneration,
        observed_reset: Option<ResetCount>,
    ) -> Result<(), ()> {
        let key = match (
            observed_reset,
            crate::recovery::plan_recovery(error.clone()),
        ) {
            (Some(observed_reset), crate::recovery::RecoveryPlan::Engine(directive)) => {
                Some(LifecycleRecoveryKey {
                    generation,
                    observed_reset,
                    directive,
                })
            }
            _ => None,
        };
        self.send_lifecycle(
            ReopenRequest::Recovery {
                scope: None,
                error,
                stamp: Stamp::Incarnation(generation),
            },
            key,
        )
        .await
    }

    pub(crate) async fn send_creation(&self, scope: CursorScope) -> Result<(), ()> {
        self.send_lifecycle(ReopenRequest::ScopeCreated { scope }, None)
            .await
    }

    async fn send_lifecycle(
        &self,
        request: ReopenRequest,
        key: Option<LifecycleRecoveryKey>,
    ) -> Result<(), ()> {
        if let Some((inbox, _)) = &self.lifecycle {
            let observed = key
                .as_ref()
                .map_or_else(|| inbox.reset.completed(), |key| key.observed_reset);
            inbox.push((SupervisorRequest::Worker(request), observed), key)
        } else {
            self.send(request).await.map_err(|_| ())
        }
    }

    pub(crate) async fn send_deletion(
        &self,
        scope: CursorScope,
        mark: Option<crate::multiplexer::DeletionMark>,
        retirement: Option<crate::RetirementOp>,
    ) -> Result<(), ()> {
        if let (Some((inbox, _)), Some(mark)) = (&self.lifecycle, mark) {
            inbox.push(
                (
                    SupervisorRequest::Deletion {
                        scope,
                        mark,
                        retirement,
                    },
                    inbox.reset.completed(),
                ),
                None,
            )
        } else {
            self.send(ReopenRequest::ScopeDeleted { scope })
                .await
                .map_err(|_| ())
        }
    }

    /// Wait for capacity, then enqueue `request`; `Err` hands it back when
    /// the receiver is gone. Cancelling the future drops the request, as
    /// `mpsc::Sender::send` does.
    pub async fn send(
        &self,
        request: ReopenRequest,
    ) -> Result<(), mpsc::error::SendError<ReopenRequest>> {
        match &self.route {
            Route::Worker(sender) => sender.send(request).await,
            Route::Supervisor(sender) => match sender.reserve().await {
                Ok(permit) => {
                    permit.send(SupervisorRequest::Worker(request));
                    Ok(())
                }
                Err(_) => Err(mpsc::error::SendError(request)),
            },
        }
    }

    /// Enqueue `request` without waiting; `Full` and `Closed` hand it back.
    pub fn try_send(
        &self,
        request: ReopenRequest,
    ) -> Result<(), mpsc::error::TrySendError<ReopenRequest>> {
        match &self.route {
            Route::Worker(sender) => sender.try_send(request),
            Route::Supervisor(sender) => match sender.try_reserve() {
                Ok(permit) => {
                    permit.send(SupervisorRequest::Worker(request));
                    Ok(())
                }
                Err(mpsc::error::TrySendError::Full(())) => {
                    Err(mpsc::error::TrySendError::Full(request))
                }
                Err(mpsc::error::TrySendError::Closed(())) => {
                    Err(mpsc::error::TrySendError::Closed(request))
                }
            },
        }
    }
}

/// Alternate ready routes. Only pop lifecycle entries when a dispatch is
/// available, so no staging capacity or cancellation can lose their marks.
pub(super) fn run(
    reopen_ctx: SlotContext,
    reopen_rx: mpsc::Receiver<SupervisorRequest>,
) -> impl Future<Output = ()> {
    // Arm cleanup before the first poll: the reader can enqueue before this
    // task starts, and detach can abort the task before it is first polled.
    let close_inbox = CloseLifecycleInbox(Arc::clone(&reopen_ctx.lifecycle_inbox));
    async move {
        let _close_inbox = close_inbox;
        run_listener(reopen_ctx, reopen_rx).await;
    }
}

async fn run_listener(reopen_ctx: SlotContext, mut reopen_rx: mpsc::Receiver<SupervisorRequest>) {
    let inbox = &reopen_ctx.lifecycle_inbox;
    let mut queued = VecDeque::new();
    let mut lifecycle_last = false;
    // Discovery revalidations whose deletions have cleared take turns with
    // requests: at most one batch between two requests, so neither starves
    // the other, and a request waiting behind a batch waits for one only.
    let mut revalidated_last = false;
    loop {
        if reopen_ctx.shutdown.is_cancelled() {
            return;
        }
        if !revalidated_last {
            let runnable = reopen_ctx.pending_deletions.take_runnable();
            if !runnable.is_empty() {
                revalidated_last = true;
                receive_during_dispatch(
                    &mut reopen_rx,
                    &mut queued,
                    || reopen_ctx.deferred_schema_reset.completed(),
                    revalidate_discovery(&reopen_ctx, runnable).boxed(),
                )
                .await;
                continue;
            }
        }
        let mut take_worker = || {
            queued.pop_front().or_else(|| {
                reopen_rx
                    .try_recv()
                    .ok()
                    .map(|req| (req, reopen_ctx.deferred_schema_reset.completed()))
            })
        };
        let (req, observed) = if !lifecycle_last && let Some(entry) = inbox.pop() {
            lifecycle_last = true;
            entry
        } else if let Some(entry) = take_worker() {
            lifecycle_last = false;
            entry
        } else if let Some(entry) = inbox.pop() {
            lifecycle_last = true;
            entry
        } else {
            tokio::select! {
                biased;
                () = reopen_ctx.shutdown.cancelled() => return,
                req = reopen_rx.recv() => match req {
                    Some(req) => {
                        lifecycle_last = false;
                        (req, reopen_ctx.deferred_schema_reset.completed())
                    }
                    None => return,
                },
                () = inbox.ready.notified() => continue,
                () = reopen_ctx.pending_deletions.runnable() => {
                    revalidated_last = false;
                    continue;
                }
            }
        };
        revalidated_last = false;
        if reopen_ctx.shutdown.is_cancelled() {
            return;
        }
        receive_during_dispatch(
            &mut reopen_rx,
            &mut queued,
            || reopen_ctx.deferred_schema_reset.completed(),
            dispatch(&reopen_ctx, req, observed).boxed(),
        )
        .await;
    }
}

/// Keep receiving while a repair awaits provider work. A schema clear can
/// commit before re-establishment finishes: a new failure after that boundary
/// must get its own reset, as users expect a refreshed folder to recover too.
/// Staging is bounded by the channel capacity and preserves FIFO order.
/// The listener boxes actions here so its task type need not expand their
/// reopen and re-establishment state machines.
async fn receive_during_dispatch(
    requests: &mut mpsc::Receiver<SupervisorRequest>,
    queued: &mut std::collections::VecDeque<(SupervisorRequest, ResetCount)>,
    epoch: impl Fn() -> ResetCount,
    action: impl std::future::Future<Output = ()>,
) {
    tokio::pin!(action);
    let capacity = requests.max_capacity();
    let mut closed = false;
    loop {
        tokio::select! {
            biased;
            request = requests.recv(), if !closed && queued.len() < capacity => {
                match request {
                    Some(request) => queued.push_back((request, epoch())),
                    None => closed = true,
                }
            },
            () = &mut action => return,
        }
    }
}

async fn recover(
    ctx: &AccountSlot,
    scope: Option<CursorScope>,
    error: AccountError,
    stamp: Stamp,
    observed: ResetCount,
) {
    let writer = ctx.writer();
    let mut recovery = ctx.recovery(&writer);
    stamp.apply(&mut recovery, scope.as_ref());
    recovery.observed_schema_reset = Some(observed);
    let followup = handle_account_error(&recovery, scope, error).await;
    ctx.park_followup(followup);
}

/// Act on a recorded establishment obligation; the caller holds the reopen
/// lock. A stamped incarnation that has been replaced declines it, since the
/// replacement's own discovery owns the scope now.
async fn establish_obligation(
    reopen_ctx: &SlotContext,
    scope: CursorScope,
    epoch: crate::cursor::LifecycleEpoch,
    generation: Option<crate::types::AccountGeneration>,
    repair: super::recovery::ScopeRepair,
) {
    if generation.is_some_and(|generation| generation != reopen_ctx.current.load().generation()) {
        return;
    }
    let writer = reopen_ctx.writer();
    let mut recovery = reopen_ctx.recovery(&writer);
    if generation.is_none() {
        recovery.unbound_establishment = Some(scope.clone());
    }
    let followup = match repair {
        super::recovery::ScopeRepair::Restart => {
            super::recovery::establish_if_absent(&recovery, scope, epoch).await
        }
        _ => super::recovery::establish_without_reset(&recovery, scope, epoch, repair).await,
    };
    match followup {
        // `ParkScope` is a pause or shutdown decline (capacity misses park
        // themselves), so the retry waits for the account to run and keeps
        // its original binding.
        RecoveryFollowUp::ParkScope { scope, epoch } => {
            reopen_ctx
                .deferred_repairs
                .park_until_run(scope, epoch, generation, repair, reopen_ctx);
        }
        other => reopen_ctx.park_followup(other),
    }
}

pub(super) async fn dispatch(
    reopen_ctx: &SlotContext,
    req: SupervisorRequest,
    observed: ResetCount,
) {
    match req {
        SupervisorRequest::Worker(ReopenRequest::Recovery {
            scope,
            error,
            stamp,
        }) => {
            recover(reopen_ctx, scope, error, stamp, observed).await;
        }
        // The establishment and reset arms take the reopen lock here, like
        // every other scope repair; recovery takes it inside the handler.
        SupervisorRequest::EstablishIfAbsent {
            scope,
            epoch,
            generation,
            repair,
            observed_reset,
        } => {
            let _guard = reopen_ctx.reopen_lock.lock().await;
            let repair = if reopen_ctx.deferred_schema_reset.completed() > observed_reset {
                // The clear paid the old reset. Let its parked retry finish
                // the folder if it has one, keeping any pages already shown.
                if reopen_ctx.deferred_repairs.owns(
                    &scope,
                    epoch,
                    reopen_ctx.current.load().generation(),
                ) {
                    return;
                }
                super::recovery::ScopeRepair::AfterSchemaReset
            } else {
                repair
            };
            establish_obligation(reopen_ctx, scope, epoch, generation, repair).await;
        }
        SupervisorRequest::ParkedRepair { scope, revision } => {
            let _guard = reopen_ctx.reopen_lock.lock().await;
            // Yield to an account clear still pending for this incarnation
            // (parked during the pause both wakes waited out). Establishing
            // first would serve the old row until the clear re-walks the
            // folder. The entry stays in the scope table behind a fresh
            // `Run` wake rather than joining the clear's owed map, so it
            // keeps its own incarnation binding: the clear takes it when it
            // commits, and a clear observation a reattach discards leaves it
            // exactly as it was. The reset's task is armed whenever a clear is
            // pending, and once its wake is in the queue no re-armed wake
            // overtakes it, so the clear runs first eventually (a re-arm may
            // win the race to the queue more than once before that). A wake
            // of a replaced incarnation is not yielded; its claim declines it.
            // The one-shot establishments yield in the shared establishment
            // bodies instead (`clear_pending` in the scoped recovery module).
            let installed = reopen_ctx.current.load().generation();
            if reopen_ctx.deferred_schema_reset.clear_pending(installed)
                && reopen_ctx
                    .deferred_repairs
                    .owns_revision(&scope, revision, installed)
            {
                reopen_ctx
                    .deferred_repairs
                    .rearm(&scope, revision, reopen_ctx);
                return;
            }
            let Some(stamp) = reopen_ctx.deferred_repairs.claim(&scope, revision) else {
                return;
            };
            establish_obligation(
                reopen_ctx,
                scope,
                stamp.epoch,
                stamp.generation,
                stamp.repair,
            )
            .await;
        }
        // The epoch is read here, under the lock, not by the multiplexer: a
        // deletion queued ahead of this request has bumped it by now. One
        // queued behind it has already been retired locally by the reader,
        // whose pending mark `establish_if_absent` declines on, so the
        // deleted folder is not established in the meantime.
        SupervisorRequest::Worker(ReopenRequest::ScopeCreated { scope }) => {
            let _guard = reopen_ctx.reopen_lock.lock().await;
            // A folder a topology cut proved absent: its consumer ignores the
            // folder's edges until a marker lists it again, so the return is
            // a fresh discovery and its marker first (`revalidate_discovery`).
            if reopen_ctx.delivery.publication_barred(&scope) {
                reopen_ctx.pending_deletions.owe_return(scope);
                return;
            }
            let epoch = reopen_ctx.cursors.lifecycle_epoch(&scope);
            establish_obligation(
                reopen_ctx,
                scope,
                epoch,
                None,
                super::recovery::ScopeRepair::Restart,
            )
            .await;
        }
        SupervisorRequest::SchemaReset => {
            let writer = reopen_ctx.writer();
            let recovery = reopen_ctx.recovery(&writer);
            let _guard = reopen_ctx.reopen_lock.lock().await;
            let followup = super::recovery::run_claimed_schema_reset(&recovery).await;
            reopen_ctx.park_followup(followup);
        }
        SupervisorRequest::SupersededWalk {
            scope,
            epoch,
            generation,
            walked_fence,
        } => {
            let _guard = reopen_ctx.reopen_lock.lock().await;
            if !reopen_ctx.walk_scope_unowned(&scope, epoch, generation) {
                return;
            }
            // Chosen under the lock, after the ownership checks: a reset or
            // repair that moved the fence while the request queued may have
            // condemned the row.
            let repair = if walked_fence
                .is_some_and(|fence| reopen_ctx.coverage.scope_fence(&scope) == fence)
            {
                super::recovery::ScopeRepair::Resume
            } else {
                super::recovery::ScopeRepair::Restart
            };
            establish_obligation(reopen_ctx, scope, epoch, Some(generation), repair).await;
        }
        SupervisorRequest::Worker(ReopenRequest::ScopeDeleted { scope }) => {
            handle_deletion(reopen_ctx, scope, None, None).await;
        }
        SupervisorRequest::Deletion {
            scope,
            mark,
            retirement,
        } => {
            handle_deletion(reopen_ctx, scope, Some(mark), retirement).await;
        }
    }
}

/// Retire and purge a provider-deleted scope, then release the deletion's
/// pending `mark` while still holding the reopen lock, so no establishment
/// dispatched after this one can precede the deletion it marks.
async fn handle_deletion(
    reopen_ctx: &SlotContext,
    scope: CursorScope,
    mark: Option<crate::multiplexer::DeletionMark>,
    retirement: Option<crate::RetirementOp>,
) {
    // Keep retirement and its writer delete inside the same topology
    // transaction as reattach. Otherwise a replacement can establish
    // between them and lose its newly earned cursor to this delete.
    let guard = reopen_ctx.reopen_lock.lock().await;
    // A repair or schema reset parked for this
    // scope under a pause must not establish it
    // after resume: the folder it was for is
    // gone.
    reopen_ctx.deferred_repairs.unpark(&scope);
    reopen_ctx.deferred_schema_reset.unpark_scope(&scope);
    // A cursor here was established after the deletion was raised:
    // by a consumer-assembled reader's unmarked deletion, or by an
    // establishment that passed its last mark check just before the
    // mark was taken. Retire it
    // exactly as the multiplexer retires a
    // registered scope - epoch, fence, then
    // registry, then the poll token - before
    // purging its rows, or the rows would be
    // deleted out from under a live cursor for
    // a folder that no longer exists. The
    // retirement runs unconditionally: this
    // second epoch bump and fence raise is what
    // revokes an establishment still in flight
    // for the scope.
    let registered = reopen_ctx.cursors.snapshot(&scope).is_some();
    crate::multiplexer::retire_deleted_scope(&reopen_ctx.cursors, &reopen_ctx.control, &scope);
    if registered {
        crate::multiplexer::cancel_scope_token(&reopen_ctx.scope_tokens, &scope);
    }
    // Lifecycle ingress already registered the durable obligation. Running
    // the legacy unconditional purge here could retire a replacement lane.
    if retirement.is_none() {
        let writer = reopen_ctx.writer();
        if let Err(error) = writer.reset_scope_for_deletion(scope.clone()).await {
            tracing::warn!(
                target: "bifrost.sync.changes",
                account = ?reopen_ctx.account_id,
                scope = ?scope,
                error = %error,
                "failed to purge durable rows for a provider-deleted scope"
            );
        }
    }
    drop(mark);
    drop(guard);
}

/// Act on reattach discovery revalidations whose scopes' deletions have all
/// cleared (see [`crate::multiplexer::PendingDeletions::owe_revalidation`]).
///
/// A replacement's discovery listed these scopes while a provider deletion of
/// each was pending, so it established nothing for them: the listing may be
/// stale, and establishing a deleted folder publishes inventory the queued
/// deletion's purge cannot take back from a consumer that already dropped the
/// folder. But the listing may also show a folder recreated since, which no
/// lifecycle event will report again to the replacement's reader. An
/// enterprise user who recreated a folder expects it to fill in, and one who
/// deleted it expects it to stay gone, so the provider is asked again once
/// the deletions are handled.
///
/// Under the reopen lock, so no cutover moves the account between the
/// generation check, the provider read and the establishment. Each obligation
/// is bound to the incarnation whose discovery owed it: a later replacement's
/// own discovery owns the scope. The scope's deletion revision, claimed with
/// the obligation, says whether a deletion was raised at any point since,
/// even one whose request was dropped unhandled; such an observation is
/// invalid and the obligation is owed again, runnable once that deletion
/// clears. An epoch moved with no deletion raised is another retirement (a
/// quarantine) that owns the scope's lifecycle, and ends the obligation.
///
/// The provider read is bounded by the close budget, since it holds the
/// listener and every deletion queued behind it; a read that fails or does
/// not answer is retried on the capacity recheck, judged against the epoch
/// this attempt sampled unless a deletion is raised meanwhile, so a
/// quarantine during the delay is not undone. What the establishment
/// itself awaits is the scoped repair path's, unbounded as everywhere else
/// that path runs.
pub(super) async fn revalidate_discovery(
    reopen_ctx: &SlotContext,
    batch: Vec<crate::multiplexer::Revalidation>,
) {
    let deletions = &reopen_ctx.pending_deletions;
    let _guard = tokio::select! {
        biased;
        () = reopen_ctx.shutdown.cancelled() => return,
        guard = reopen_ctx.reopen_lock.lock() => guard,
    };
    let delivery = &reopen_ctx.delivery;
    let incarnation = reopen_ctx.current.load_full();
    let demand = delivery.topology_demand().is_some();
    let recheck_at = tokio::time::Instant::now() + super::recovery::CAPACITY_RECHECK;
    let mut deferred = false;
    let mut live = Vec::new();
    for mut owed in batch {
        // A revalidation another incarnation's discovery owed is that
        // incarnation's; its other reasons are not.
        if owed
            .generation
            .is_some_and(|generation| generation != incarnation.generation())
        {
            owed.generation = None;
        }
        // The removal proof is wanted only while an account rebaseline is
        // outstanding and a consumer may hold the scope (some discovery
        // bound it), and only until an acknowledgement proves it.
        if owed.cut {
            let wanted = demand && delivery.ever_bound(&owed.scope);
            match delivery.absence(&owed.scope) {
                _ if !wanted => owed.cut = false,
                Some(crate::delivery::AbsenceState::Proven) => owed.cut = false,
                // The current marker carries the proof: wait for its
                // acknowledgement (reissue keeps it held) without asking the
                // provider, unless another reason needs a read anyway.
                Some(crate::delivery::AbsenceState::Awaiting)
                    if owed.generation.is_none() && !owed.returning =>
                {
                    deletions.defer(owed, recheck_at);
                    deferred = true;
                    continue;
                }
                _ => {}
            }
        }
        if owed.generation.is_none() && !owed.cut && !owed.returning {
            continue;
        }
        let epoch = reopen_ctx.cursors.lifecycle_epoch(&owed.scope);
        if deletions.pending(&owed.scope) || deletions.revision(&owed.scope) != owed.revision {
            deletions.reowe(owed);
            continue;
        }
        // A retry whose scope was retired since its failed read with no
        // deletion raised: a quarantine owns the lifecycle now.
        if owed.epoch.is_some_and(|before| before != epoch) {
            // Except a creation of a barred scope: a retirement (a cutover
            // proving it absent, say) moves the epoch without answering
            // whether the folder came back. The return stays owed.
            if !(owed.returning && delivery.publication_barred(&owed.scope)) {
                continue;
            }
            owed.epoch = None;
        }
        // A plain revalidation of a registered scope has nothing to do.
        if !owed.cut && !owed.returning && reopen_ctx.cursors.snapshot(&owed.scope).is_some() {
            continue;
        }
        live.push((owed, epoch));
    }
    if deferred {
        wake_at(reopen_ctx, recheck_at);
    }
    if live.is_empty() {
        return;
    }
    // Sampled before the read: a scope the read newly lists is established
    // at the epoch it had then, so a quarantine during the read is not undone,
    // and a cut's commit refuses if a deletion of any scope it changes was
    // raised meanwhile.
    let deletion_seen = deletions.snapshot();
    let epochs_before = reopen_ctx.cursors.lifecycle_epochs();
    let read = tokio::select! {
        biased;
        () = reopen_ctx.shutdown.cancelled() => return,
        read = tokio::time::timeout(
            reopen_ctx.close_wait,
            super::attach::discover_topology_from(incarnation.as_ref().as_ref()),
        ) => read,
    };
    let (discovered, evidence) = match read {
        Ok(Ok((scopes, evidence))) => (scopes.into_iter().collect::<HashSet<_>>(), evidence),
        failed => {
            tracing::warn!(
                target: "bifrost.sync.changes",
                account = ?reopen_ctx.account_id,
                failure = ?failed.map(Result::err),
                "could not rediscover folders after a deletion or creation; retrying on \
                 the capacity recheck"
            );
            for (owed, epoch) in live {
                deletions.retry(owed, recheck_at, epoch);
            }
            wake_at(reopen_ctx, recheck_at);
            return;
        }
    };
    let installed = delivery.topology_evidence();
    let absent: HashSet<CursorScope> = delivery.absent_under(&evidence).into_iter().collect();
    let listed = |scope: &CursorScope| evidence.binding(scope).is_some();
    // A cut is owed when the read proves a wanted removal, or lists a scope
    // a cut barred (its return needs the listing marker first).
    let install = live.iter().any(|(owed, _)| {
        (owed.cut && absent.contains(&owed.scope))
            || (listed(&owed.scope) && delivery.publication_barred(&owed.scope))
    });
    let mut committed = None;
    if install {
        committed = commit_topology_cut(
            reopen_ctx,
            &incarnation,
            evidence.clone(),
            &installed,
            &live,
            &deletion_seen,
        )
        .await;
        if committed.is_none() {
            // A deletion raced the cut, a replacement is staging, the
            // attachment is closing, or the store did not answer the prepare
            // within its budget: nothing changed; look again later. Paced from
            // now, not from before the read: a prepare that spent its whole
            // budget would otherwise re-defer to an instant already past and
            // repeat the discovery and the lock hold at once.
            let recheck_at = tokio::time::Instant::now() + super::recovery::CAPACITY_RECHECK;
            for (owed, _) in live {
                deletions.defer(owed, recheck_at);
            }
            wake_at(reopen_ctx, recheck_at);
            return;
        }
    }
    // Scopes the committed cut newly lists with no cursor get retryable
    // establishment after its marker, through the same checks as any
    // creation (a pending deletion, a moved epoch, a bar declines it).
    let (newly_listed, activation) = committed.unwrap_or_default();
    let mut after_activation = Vec::new();
    for scope in newly_listed {
        if live.iter().any(|(owed, _)| owed.scope == scope)
            || reopen_ctx.cursors.snapshot(&scope).is_some()
        {
            continue;
        }
        let epoch = epochs_before.get(&scope).copied().unwrap_or_default();
        if activation.is_some() {
            after_activation.push((scope, epoch));
        } else {
            establish_obligation(
                reopen_ctx,
                scope,
                epoch,
                None,
                super::recovery::ScopeRepair::Restart,
            )
            .await;
        }
    }
    for (mut owed, epoch) in live {
        if deletions.revision(&owed.scope) != owed.revision {
            deletions.reowe(owed);
            continue;
        }
        if owed.cut && absent.contains(&owed.scope) {
            // Proven at the marker; the proof is discharged by its
            // acknowledgement, which the next recheck reads.
            owed.generation = None;
            owed.returning = false;
            deletions.defer(owed, recheck_at);
            wake_at(reopen_ctx, recheck_at);
            continue;
        }
        // A creation of a scope still barred that this read does not list in
        // a namespace (an `Unknown` omission, or an unclassified sighting the
        // bar declines to establish): the consumer ignores the folder's
        // edges until a marker lists it, and the read did not answer whether
        // it came back. An Outlook user who recreated a folder expects it to
        // fill in once the provider can say where it lives, so the return
        // stays owed with a discovery backoff; a listing
        // install lifts the bar and ends it. A provider that never binds the
        // folder keeps it unavailable, as the bar's listing rule requires.
        if owed.returning && !listed(&owed.scope) && delivery.publication_barred(&owed.scope) {
            owed.generation = None;
            let retry_at =
                deletions.defer_unclassified_return(owed, super::recovery::CAPACITY_RECHECK);
            wake_at(reopen_ctx, retry_at);
            continue;
        }
        if !discovered.contains(&owed.scope) {
            // Neither proven absent nor listed: a removal proof still wanted
            // (`Unknown` under its binding: an incomplete namespace) is
            // retried; a revalidation or return of an unlisted scope ends.
            if owed.cut {
                owed.generation = None;
                owed.returning = false;
                deletions.defer(owed, recheck_at);
                wake_at(reopen_ctx, recheck_at);
            }
            continue;
        }
        if reopen_ctx.cursors.lifecycle_epoch(&owed.scope) != epoch {
            continue;
        }
        // Listed: a folder recreated since its deletion (or a stale listing,
        // which the provider deletion stream will retire again). An Outlook
        // user who recreated a folder expects it to fill in.
        if activation.is_some() {
            after_activation.push((owed.scope, epoch));
            continue;
        }
        establish_obligation(
            reopen_ctx,
            owed.scope.clone(),
            epoch,
            None,
            super::recovery::ScopeRepair::Restart,
        )
        .await;
        // A deletion raised during the establishment declined it, or will
        // retire what it installed: look again once that one clears.
        if deletions.revision(&owed.scope) != owed.revision {
            deletions.reowe(owed);
        }
    }
    if let Some(activation) = activation {
        let slot = Arc::clone(reopen_ctx);
        let generation = incarnation.generation();
        tokio::spawn(async move {
            // Outlook users expect the folder to fill in once local storage
            // answers, while reconnects and deletions remain available.
            // Detach cancels the wait and releases the cloned writer handle.
            let result = tokio::select! {
                biased;
                () = slot.shutdown.cancelled() => return,
                result = activation => result,
            };
            report_topology_activation(result, &slot.account_id);
            let _guard = tokio::select! {
                biased;
                () = slot.shutdown.cancelled() => return,
                guard = slot.reopen_lock.lock() => guard,
            };
            for (scope, epoch) in after_activation {
                if !deletion_seen.touched_since(&scope, &slot.pending_deletions)
                    && slot.walk_scope_unowned(&scope, epoch, generation)
                {
                    slot.deferred_repairs.park_until_run(
                        scope,
                        epoch,
                        Some(generation),
                        super::recovery::ScopeRepair::Restart,
                        &slot,
                    );
                }
            }
        });
    }
}

/// Wake the listener at `at` for a deferred recheck.
fn wake_at(reopen_ctx: &SlotContext, at: tokio::time::Instant) {
    let deletions = Arc::clone(&reopen_ctx.pending_deletions);
    let shutdown = reopen_ctx.shutdown.clone();
    tokio::spawn(async move {
        tokio::select! {
            () = shutdown.cancelled() => {}
            () = tokio::time::sleep_until(at) => deletions.wake(),
        }
    });
}

/// Commit a targeted topology cut of `evidence` on the live incarnation; the
/// caller holds the reopen lock. Answers the scopes the cut newly lists (for
/// establishment after its marker) and an activation still in flight, or
/// `None` when it changed nothing.
///
/// A provider deletion retires a folder's cursor and purges its rows, but
/// tells a consumer's numbered projection nothing: only an acknowledged
/// destructive Topology marker on evidence that makes the folder absent
/// certifies the consumer committed its removal, and until then the
/// folder's child and gap demands hold the account rebaseline (an Outlook
/// user who deleted a folder expects the account to settle, not to wait for
/// the next reconnect). So the deletion owes a fresh discovery and a new
/// marker on the SAME incarnation. No account swap, no registry generation
/// bump (that would stale every continuation and every End already
/// delivered), no `ViewState.topology` change.
///
/// The transition opens in a writer turn only now, after the read decided an
/// install is owed: an acknowledgement already queued lands first, later
/// ones answer stale until the install, and a recheck that installs nothing
/// never stales the marker a consumer is still acknowledging.
///
/// One critical section, registry write lock then delivery lock then the
/// held deletion state: the transition is still this one, the incarnation is
/// the one read, no deletion of a scope whose admission changes was raised
/// since the pre-read snapshot; then every scope the evidence proves absent
/// is retired (fence, epoch, registry) with its both-lane purge registered
/// atomically (refused before anything moves once detach sealed retirement),
/// every open non-completing rebaseline terminal is voided, the absences are
/// stamped and barred, and the marker goes out.
async fn commit_topology_cut(
    reopen_ctx: &SlotContext,
    incarnation: &Arc<crate::types::Incarnation>,
    evidence: bifrost_types::TopologyEvidence,
    installed: &bifrost_types::TopologyEvidence,
    live: &[(
        crate::multiplexer::Revalidation,
        crate::cursor::LifecycleEpoch,
    )],
    deletion_seen: &crate::multiplexer::DeletionSnapshot,
) -> Option<(Vec<CursorScope>, Option<TopologyActivation>)> {
    let delivery = &reopen_ctx.delivery;
    let transition = crate::delivery::next_transition_id();
    let _transition = crate::delivery::TransitionGuard {
        delivery: Arc::clone(delivery),
        id: transition,
    };
    // A late prepare cannot begin a transition after the guard has ended
    // it. A stalled prepare leaves the cut uncommitted for a paced retry.
    let writer = reopen_ctx.writer().bounded(reopen_ctx.reopen_step_wait);
    if let Err(error) = writer.prepare_topology(Some(transition), &evidence).await {
        tracing::warn!(
            target: "bifrost.sync.reopen",
            account = ?reopen_ctx.account_id,
            error = %error,
            "could not record topology listings before publication"
        );
        return None;
    }
    let newly_listed: Vec<CursorScope> = evidence
        .namespaces
        .iter()
        .flat_map(|namespace| namespace.discovered.iter())
        .filter(|scope| installed.binding(scope).is_none())
        .cloned()
        .collect();
    let mut retirement = None;
    let mut retired = Vec::new();
    let cut = reopen_ctx.cursors.cut_topology(|registry| {
        delivery.cut_topology(evidence, transition, |absent| {
            let held = reopen_ctx.pending_deletions.hold();
            if reopen_ctx.current.load().generation() != incarnation.generation() {
                return false;
            }
            let touched = absent
                .iter()
                .chain(&newly_listed)
                .chain(live.iter().map(|(owed, _)| &owed.scope))
                .any(|scope| held.touched_since(deletion_seen, scope));
            if touched {
                return false;
            }
            if absent.is_empty() {
                return true;
            }
            let admitted = reopen_ctx.control.retire_in_cut(absent, || {
                for scope in absent {
                    // Epoch first: an establishment in flight is revoked by
                    // it, and its sends by the fence.
                    registry.retire(scope);
                    reopen_ctx.control.raise_scope_fence(scope);
                }
                true
            });
            match admitted {
                Ok(op) => {
                    retirement = op;
                    retired = absent.to_vec();
                    true
                }
                Err(()) => false,
            }
        })
    });
    cut.as_ref()?;
    if let Some(op) = retirement {
        reopen_ctx
            .control
            .start_retirement(op, &retired, &crate::PurgeLane::ALL);
    }
    for scope in &retired {
        crate::multiplexer::cancel_scope_token(&reopen_ctx.scope_tokens, scope);
    }
    // Keep the same exchange alive across the timeout, including if it
    // was still waiting for queue capacity. Activation reconciles the then
    // current evidence without moving a fence.
    let writer = reopen_ctx.writer();
    let mut activation = async move { writer.activate_topology().await }.boxed();
    let activation = match tokio::time::timeout(reopen_ctx.reopen_step_wait, &mut activation).await
    {
        Ok(result) => {
            report_topology_activation(result, &reopen_ctx.account_id);
            None
        }
        Err(_) => {
            tracing::warn!(
                target: "bifrost.sync.reopen",
                account = ?reopen_ctx.account_id,
                "topology activation exceeded the reopen step budget; finishing in the background"
            );
            Some(activation)
        }
    };
    tracing::info!(
        target: "bifrost.sync.reopen",
        account = ?reopen_ctx.account_id,
        absent = retired.len(),
        listed = newly_listed.len(),
        "installed a topology cut on the live incarnation"
    );
    Some((newly_listed, activation))
}

type TopologyActivation = futures::future::BoxFuture<'static, Result<(), Error>>;

fn report_topology_activation(result: Result<(), Error>, account: &AccountId) {
    if let Err(error) = result {
        tracing::warn!(
            target: "bifrost.sync.reopen",
            ?account,
            %error,
            "could not record a topology cut's rebaseline children"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn lifecycle_recovery_keeps_its_ingress_epoch_and_coalesces_retries() {
        use bifrost_types::{AccountErrorBuilder, AccountOperation, PrimaryCause, StateCause};

        let reset = Arc::new(DeferredSchemaReset::default());
        let inbox = Arc::new(LifecycleInbox::new(Arc::clone(&reset)));
        let (tx, _rx) = mpsc::channel(1);
        let reader =
            ReopenSender::supervisor(tx).with_lifecycle(Arc::clone(&inbox), Arc::default());
        let schema = AccountErrorBuilder::new(PrimaryCause::State(StateCause::SchemaIncompatible))
            .operation(AccountOperation::SyncChanges)
            .try_build()
            .unwrap();
        let generation = crate::types::Incarnation::initial_generation();
        let before_clear = reader.observed_lifecycle_reset();
        reader
            .send_lifecycle_recovery(schema.clone(), generation, before_clear)
            .await
            .unwrap();
        reset.reset_completed();
        // An observation can be forwarded after a concurrent clear commits.
        reader
            .send_lifecycle_recovery(schema.clone(), generation, before_clear)
            .await
            .unwrap();
        assert_eq!(inbox.lock().as_ref().unwrap().entries.len(), 1);
        let after_clear = reader.observed_lifecycle_reset();
        reader
            .send_lifecycle_recovery(schema.clone(), generation, after_clear)
            .await
            .unwrap();
        reader
            .send_lifecycle_recovery(schema, generation.successor(), after_clear)
            .await
            .unwrap();
        drop(reader);

        let (old, old_reset) = inbox.pop().unwrap();
        assert!(matches!(
            old,
            SupervisorRequest::Worker(ReopenRequest::Recovery { .. })
        ));
        assert_eq!(old_reset, ResetCount::for_test(0));
        assert_eq!(inbox.pop().unwrap().1, ResetCount::for_test(1));
        let (replacement, replacement_reset) = inbox.pop().unwrap();
        assert!(matches!(
            replacement,
            SupervisorRequest::Worker(ReopenRequest::Recovery { stamp: Stamp::Incarnation(found), .. })
                if found == generation.successor()
        ));
        assert_eq!(replacement_reset, ResetCount::for_test(1));
        assert!(inbox.pop().is_none());
    }

    #[tokio::test]
    async fn failures_received_after_clear_get_a_new_epoch_before_dispatch_returns() {
        let epoch = std::cell::Cell::new(ResetCount::for_test(0));
        let (tx, mut rx) = mpsc::channel(2);
        let mut queued = std::collections::VecDeque::new();
        let mut step = 0;
        let action = std::future::poll_fn(|cx| {
            match step {
                0 => {
                    tx.try_send(SupervisorRequest::from(ReopenRequest::ScopeCreated {
                        scope: CursorScope::Account,
                    }))
                    .expect("pre-reset duplicate");
                }
                1 => {
                    epoch.set(ResetCount::for_test(1));
                    tx.try_send(SupervisorRequest::from(ReopenRequest::ScopeCreated {
                        scope: CursorScope::Account,
                    }))
                    .expect("post-reset failure");
                }
                _ => return std::task::Poll::Ready(()),
            }
            step += 1;
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        });
        receive_during_dispatch(&mut rx, &mut queued, || epoch.get(), action).await;
        assert_eq!(queued.len(), 2);
        assert_eq!(
            queued.pop_front().expect("duplicate").1,
            ResetCount::for_test(0)
        );
        assert_eq!(
            queued.pop_front().expect("new failure").1,
            ResetCount::for_test(1)
        );
    }
}
