//! Replacement open, staged cutover and account restart.

use super::*;

/// Why no replacement connection was opened.
pub(in crate::engine) enum ReplacementOpen {
    /// The boundary left `Run` before activity could be registered. Nothing
    /// was opened, so there is nothing to close.
    Paused,
    /// The slot is being torn down: its shutdown token was cancelled either
    /// before the open started or while it was in flight. A replacement opened
    /// inside that window has no owner - `detach` has already closed the handle
    /// it knew about and removed the slot - so `open_replacement` closes the
    /// replacement itself and reports this rather than swapping it into an
    /// orphaned slot, where nothing would ever close it.
    Detached,
    /// The wait for the reopen lock ran past `reopen_step_wait`: another
    /// holder (a reconnect, a repair, or either of them parked on a stalled
    /// checkpoint store) owns the account. Nothing was admitted or opened.
    Busy,
    Failed(AccountError),
}

/// Open a replacement connection with the account's activity registration
/// already held.
///
/// The guard must span the open itself, not just the reattach that follows
/// it. `pause` reports quiescence as soon as the active count reaches zero,
/// so registering after `factory.open()` returns would let a pause observe an
/// idle account while a replacement connection is being established in the
/// background - the opposite of what the quiescence contract promises. The
/// guard is returned so the caller can hand it to `reattach_account` and keep
/// the whole reopen inside one activity registration.
///
/// Both consumer-driven reattach and restart register activity, take the
/// reopen lock, then take scheduler budget, matching scoped recovery's lock
/// order. A hold found before or after queued admission releases all those
/// owners before waiting. Neither retains the lock while waiting for resume.
pub(in crate::engine) async fn open_replacement(
    ctx: &RecoveryContext<'_>,
) -> Result<(OwnedMutexGuard<()>, SyncActivityGuard, Replacement), ReplacementOpen> {
    let gate = crate::engine::drive_start::DriveStart {
        current: &ctx.current,
        control: &ctx.control,
        scheduler: &ctx.scheduler,
        throttles: &ctx.throttles,
        account_id: &ctx.account_id,
        shutdown: &ctx.shutdown,
    };
    loop {
        let activity = ctx
            .control
            .begin_activity()
            .ok_or(ReplacementOpen::Paused)?;
        let mut boundary = ctx.control.drive_boundary();
        if boundary.peek() != BoundaryRequest::Run {
            return Err(ReplacementOpen::Paused);
        }
        // The lock wait alone is bounded, by `reopen_step_wait`, before any
        // admission, open or writer request. A holder may legitimately hold
        // the lock without bound (a repair's fence-moving writer wait under a
        // stalled checkpoint store never times out), so a reconnect queued
        // behind it answers `Busy` rather than hanging: an enterprise user who
        // clicks reconnect on a stuck account expects an answer, not a spinner.
        // Each uninterrupted wait gets a fresh budget; a pause or a provider
        // hold that releases the lock starts the next wait anew. Shutdown and
        // the boundary stay ahead of the deadline, so their outcomes win a tie.
        let reopen_guard = tokio::select! {
            biased;
            () = ctx.shutdown.cancelled() => return Err(ReplacementOpen::Detached),
            _ = boundary.changed() => return Err(ReplacementOpen::Paused),
            guard = tokio::time::timeout(
                ctx.reopen_step_wait,
                Arc::clone(&ctx.reopen_lock).lock_owned(),
            ) => match guard {
                Ok(guard) => guard,
                Err(_) => return Err(ReplacementOpen::Busy),
            },
        };
        // Lock before budget, matching scope recovery. A factory open has no
        // scope declaration yet; establishment asks the replacement itself.
        let admitted = match gate
            .admit_recovery(crate::scheduler::WorkKind::Sync, None, |_| Vec::new())
            .await
        {
            Ok(admitted) => admitted,
            Err(crate::engine::drive_start::StartRefused::Paused) => {
                return Err(ReplacementOpen::Paused);
            }
            Err(crate::engine::drive_start::StartRefused::ShuttingDown) => {
                return Err(ReplacementOpen::Detached);
            }
            Err(crate::engine::drive_start::StartRefused::Held { until, .. }) => {
                drop(reopen_guard);
                drop(activity);
                tokio::select! {
                    () = ctx.shutdown.cancelled() => return Err(ReplacementOpen::Detached),
                    () = tokio::time::sleep_until(until) => {}
                }
                continue;
            }
        };
        drop(activity);
        let result = open_replacement_admitted(ctx, reopen_guard, admitted.activity).await;
        drop(admitted.permit);
        return result;
    }
}

pub(in crate::engine) async fn open_replacement_admitted(
    ctx: &RecoveryContext<'_>,
    reopen_guard: OwnedMutexGuard<()>,
    activity: SyncActivityGuard,
) -> Result<(OwnedMutexGuard<()>, SyncActivityGuard, Replacement), ReplacementOpen> {
    // Detach does not wait for consumer-driven activity, so nothing excludes a
    // `SyncEngine::reattach` that registered its activity just before detach
    // flipped the boundary to `Stop`. The slot's shutdown token is the one
    // thing that observes the teardown from here, so it is consulted on both
    // sides of the open: before, to avoid spending a connection at all, and
    // after, because detach can remove the slot and close the old handle while
    // the open is in flight. A reattach that then completes without touching
    // the closed writer channel would swap the replacement into an orphaned
    // slot and close the already-closed previous handle, leaking the
    // replacement connection for the life of the process.
    if ctx.shutdown.is_cancelled() {
        return Err(ReplacementOpen::Detached);
    }
    if let Some(budget) = ctx.bandwidth_budget.as_ref() {
        ctx.control.apply_bandwidth_budget(budget);
    }
    // Raced against detach and the reopen step budget. Abandoning the open
    // drops its future right here, while the reopen guard is still held, so
    // whatever per-account state it recorded before the drop (JMAP's refusal
    // history) is ordered ahead of a later `forget_account`, which
    // `remove_account` runs under the same lock, exactly as a failed open's
    // is. `AccountFactory::open` makes the rest a contract: work a dropped
    // open leaves behind retires itself and publishes or removes no factory
    // state for the id. The call itself is inside the raced block, since a
    // factory may do synchronous work before it returns the future. A server
    // that hangs the open costs one budget and a retryable timeout: an
    // enterprise user expects a retry and then an error, not a frozen account
    // whose reopen listener never frees.
    let opened = tokio::select! {
        biased;
        () = ctx.shutdown.cancelled() => return Err(ReplacementOpen::Detached),
        opened = tokio::time::timeout(
            ctx.reopen_step_wait,
            async { ctx.factory.open(ctx.account_id.clone()).await },
        ) => opened,
    };
    let opened = opened.unwrap_or_else(|_| {
        Err(crate::engine_errors::reopen_step_timeout(
            bifrost_types::AccountOperation::Discover,
            bifrost_types::ErrorScope::Account,
            "the replacement account did not open within the reopen step budget",
        ))
    });
    match opened {
        Ok(next) => {
            // Owned by the guard from this synchronous step on, so nothing
            // below, and nothing between here and `reattach_account`'s first
            // poll, can drop the connection without closing it.
            let OpenedAccount {
                account,
                skipped_scopes,
            } = next;
            // Classified like the attach-time account: engine calls run as
            // `Live` unless the engine installed another class.
            let account = bifrost_types::ClassedAccount::wrap(account);
            let mut guard = ReattachGuard::new(ctx, account);
            if ctx.shutdown.is_cancelled() {
                // Close what we opened. Best-effort, exactly like every other
                // abort path here: the alternative is an owner-less connection.
                // Through the guard, so a drop parked in this close owes it
                // again rather than abandoning it.
                let _ = guard
                    .close_owed(
                        ctx.close_wait,
                        "replacement account close failed after a detach raced the open",
                    )
                    .await;
                return Err(ReplacementOpen::Detached);
            }
            Ok((
                reopen_guard,
                activity,
                Replacement {
                    guard,
                    skipped_scopes,
                },
            ))
        }
        // Dropping `activity` here is the point: the failed open registered
        // no lasting work, so quiescence must not stay blocked on it.
        Err(error) => Err(ReplacementOpen::Failed(error)),
    }
}

/// A freshly opened replacement connection and the guard that owns it.
///
/// The guard is part of the value rather than built by the consumer, so a
/// `Replacement` dropped anywhere, before `reattach_account` is polled included,
/// closes the connection it holds. See [`ReattachGuard`].
pub(in crate::engine) struct Replacement {
    guard: ReattachGuard,
    skipped_scopes: Vec<SkippedScope>,
}

/// Swap in a replacement connection. `activity` is the registration taken
/// before the connection was opened; holding it here keeps
/// the open and the swap inside one uninterrupted non-quiescent window.
pub(in crate::engine) async fn reattach_account(
    ctx: &RecoveryContext<'_>,
    lock: OwnedMutexGuard<()>,
    activity: SyncActivityGuard,
    replacement: Replacement,
) -> Result<CommittedReattach, Error> {
    reattach_phased(
        ctx,
        &mut Some(lock),
        activity,
        replacement,
        &mut RepairPacing::default(),
        RecreateFault::Abort,
        None,
    )
    .await
    .map_err(|failure| failure.error)
}

pub(in crate::engine) struct CommittedReattach {
    installed: Restarted,
    ready: tokio::sync::oneshot::Receiver<RepairPacing>,
    tail: tokio::task::JoinHandle<()>,
}

impl CommittedReattach {
    pub(in crate::engine) async fn answer(self) -> Result<(), Error> {
        self.ready
            .await
            .map(|_| ())
            .map_err(|_| Error::ShuttingDown)
    }
}

/// How a reopen answers a failed recreate ask (the ask for the push coverage
/// the user already had).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::engine) enum RecreateFault {
    /// Abort and let the caller retry: an outage gets its retry rather than a
    /// silently degraded commit. Every attempt but a restart's last. An ask
    /// that never started because an earlier one holds the account's ask slot
    /// degrades under either variant: it is no outage of the replacement.
    Abort,
    /// Commit with that coverage polled and owed to the next reopen, and warn
    /// the consumer once the cutover has committed. `restart_account`'s final
    /// budgeted attempt: the only alternative left there is pausing an account
    /// whose replacement opened, discovered and established, and an enterprise
    /// user whose live updates fail still expects mail to keep arriving.
    Degrade,
}

#[cfg(test)]
pub(in crate::engine) async fn reattach_account_paced(
    ctx: &RecoveryContext<'_>,
    lock: OwnedMutexGuard<()>,
    activity: SyncActivityGuard,
    replacement: Replacement,
    pacing: &mut RepairPacing,
    on_recreate_fault: RecreateFault,
) -> Result<(), Error> {
    reattach_watching(
        ctx,
        lock,
        activity,
        replacement,
        pacing,
        on_recreate_fault,
        None,
    )
    .await
    .map(|_| ())
}

/// [`reattach_account_paced`], reporting what the cutover did with `watch`:
/// the incarnation of the cursor the swap left registered for it, when this
/// attempt either carried a live cursor the swap kept or established the
/// cursor the swap admitted, and `None` for any other disposition (absent
/// from discovery, skipped, left cursorless, refused, or overlaid by a live
/// cursor this attempt did not stage).
///
/// Read in the swap's own synchronous step, under the reopen lock, after the
/// registry's write lock is released. An admitted scope's establishment owner
/// is still held by this attempt, so no other establishment can install it in
/// between. A carried scope has no owner held: what fences a later
/// replacement of its cursor is that every one needs the cursor gone first,
/// and every path that removes it outside the reopen lock (a provider
/// retirement) bumps the lifecycle epoch before it does, which declines a
/// caller attributed to the epoch it sampled. The value is therefore safe
/// evidence for such a fenced caller, not an exact record of the registry at
/// the swap.
#[cfg(test)]
pub(in crate::engine) async fn reattach_watching(
    ctx: &RecoveryContext<'_>,
    lock: OwnedMutexGuard<()>,
    activity: SyncActivityGuard,
    replacement: Replacement,
    pacing: &mut RepairPacing,
    on_recreate_fault: RecreateFault,
    watch: Option<&CursorScope>,
) -> Result<Option<crate::cursor::ScopeIncarnation>, Error> {
    let committed = reattach_phased(
        ctx,
        &mut Some(lock),
        activity,
        replacement,
        pacing,
        on_recreate_fault,
        watch,
    )
    .await
    .map_err(|failure| failure.error)?;
    *pacing = committed.ready.await.map_err(|_| Error::ShuttingDown)?;
    committed.tail.await.expect("committed reconnect tail");
    Ok(committed.installed.watched)
}

/// The step of a reattach whose failure `restart_account` reports on its own
/// terms at exhaustion, rather than as an establishment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::engine) enum AbortPhase {
    /// Reading the replacement's topology or memberships failed.
    Discovery,
    /// The previous account's push teardown blocked the swap: a provider
    /// refusal of a live handle's delete, or deletes the close budget left
    /// unanswered.
    OldPushTeardown,
    /// The RECREATE ask failed the attempt: a provider fault, no answer
    /// within the close budget, or a panic in its provider call.
    PushRecreate,
}

/// A failed reattach, with the step that failed when it is one of the
/// [`AbortPhase`]s.
pub(in crate::engine) struct ReattachFailure {
    pub(in crate::engine) error: Error,
    pub(in crate::engine) phase: Option<AbortPhase>,
}

/// A reattach's wait for a scope's establishment owner, bounded by the reopen
/// step budget. Preemption cancels the holder's walk, but a holder parked on
/// the account writer (a deferred-attach worker's ledger read) does not
/// observe it, so under a stalled checkpoint store this wait is the writer's
/// stall reached by another route: it fails the attempt with the same
/// retryable store error the attempt's bounded writer handle answers.
pub(in crate::engine) async fn acquire_owner_bounded(
    ctx: &RecoveryContext<'_>,
    owner: Arc<crate::cursor::lineage::EstablishmentOwner>,
) -> Result<tokio::sync::OwnedMutexGuard<()>, Error> {
    tokio::select! {
        biased;
        () = ctx.shutdown.cancelled() => Err(Error::ShuttingDown),
        owner = tokio::time::timeout(ctx.reopen_step_wait, owner.acquire_preempting()) => {
            owner.map_err(|_| crate::engine::writer::writer_stall_error())
        }
    }
}

/// Stage and commit a replacement, returning the failed step on abort so
/// restart can classify exhaustion.
async fn reattach_phased(
    ctx: &RecoveryContext<'_>,
    lock: &mut Option<OwnedMutexGuard<()>>,
    activity: SyncActivityGuard,
    replacement: Replacement,
    pacing: &mut RepairPacing,
    on_recreate_fault: RecreateFault,
    watch: Option<&CursorScope>,
) -> Result<CommittedReattach, ReattachFailure> {
    let mut abort_phase: Option<AbortPhase> = None;
    let phase = &mut abort_phase;
    pacing.local_deadline = None;
    pacing.failed_keys.clear();
    pacing.observed = false;
    let admitted = ctx.control.admitted_by(&activity);
    let Replacement {
        mut guard,
        skipped_scopes: next_skips,
    } = replacement;
    let next = Arc::clone(&guard.account);
    ctx.control.apply_priority_to(next.as_ref());
    ctx.control.apply_bandwidth_cap_to(next.as_ref());

    let result = async {
        // Every scope's deletion state, read BEFORE the provider lists the
        // scopes. A scope whose deletion was pending then, or raised at any
        // point after (pending at discovery, raised mid-attempt, or raised
        // and dropped unhandled before this attempt reached the scope), is
        // owed a revalidation at the cutover: this discovery cannot tell a
        // stale listing from a folder recreated since. See
        // `PendingDeletions::owe_revalidation`.
        let deletion_seen = ctx.pending_deletions.snapshot();
        // A detach ends the wait: discovery only reads the replacement, which
        // the abort path closes, and nothing it produced has been staged yet.
        // Bounded by the reopen step budget: a provider that never answers
        // fails the attempt with a retryable timeout rather than holding the
        // reopen listener while the slot stays attached. Nothing is staged
        // yet, so the ordinary abort (closing the replacement) is all it owes.
        let (discovered, evidence) = tokio::select! {
            biased;
            () = ctx.shutdown.cancelled() => return Err(Error::ShuttingDown),
            discovered = tokio::time::timeout(
                ctx.reopen_step_wait,
                discover_topology_from(next.as_ref()),
            ) => discovered.unwrap_or_else(|_| {
                Err(Error::Account(crate::engine_errors::reopen_step_timeout(
                    bifrost_types::AccountOperation::Discover,
                    bifrost_types::ErrorScope::Account,
                    "the replacement's topology discovery did not answer within the reopen step budget",
                )))
            }),
        }
        .inspect_err(|_| *phase = Some(AbortPhase::Discovery))?;
        // Every writer exchange before the cutover goes through this bounded
        // handle, and every owner wait is bounded alike
        // (`acquire_owner_bounded`): under a stalled checkpoint store the
        // attempt fails with a retryable store error, the abort settles what
        // it staged, and the old generation stays installed. An enterprise
        // user whose store hangs mid-reconnect expects a retry and then an
        // error, not a frozen account. Only requests with a settlement for a
        // late landing go through it; see `WriterHandle::bounded`.
        let writer = ctx.writer.bounded(ctx.reopen_step_wait);
        // From here every topology acknowledgement is stale until this
        // attempt commits (the cutover installs the new discovery) or ends
        // (the guard reissues the old one). Opened in a writer turn, so an
        // acknowledgement already queued is written before staging reads any
        // lane: an absence it settles cannot condemn a row this discovery
        // establishes. Armed before the send, so a cancelled send ends it.
        let transition = crate::delivery::next_transition_id();
        let _transition = crate::delivery::TransitionGuard {
            delivery: Arc::clone(&ctx.delivery),
            id: transition,
        };
        writer
            .prepare_topology(Some(transition), &evidence)
            .await?;
        let staged = Arc::new(CursorRegistry::new());
        // The replacement's discovery is the account model from the cutover
        // on, including scopes left without a cursor below.
        staged.note_discovered(&discovered);
        let mut newly_established = Vec::new();
        // Cursorless scopes this replacement owes a parked obligation, each
        // with the establishment owner held until the swap: a capacity miss,
        // a walk that reached no reader, or a condemned row whose purge has
        // not committed. Published after the cutover under the installed
        // generation; an abort drops them and leaves the live attachment's
        // own obligations (and the slot's purge records) alone.
        let mut staged_waits = Vec::new();
        // The establishment owner of every scope this reattach established,
        // held until the attempt ends - past the cutover that makes its staged
        // cursors live, or past the abort that discards them. Released between
        // its establishment and the cutover, a scope's owner could pass to the
        // deferred-attach worker, which (finding no live cursor) would walk the
        // scope again and could begin a newer lineage under a staged cursor
        // this reattach then installs. Nothing this attempt awaits while
        // holding them waits on an establishment owner.
        let mut held_owners = Vec::new();
        // Walking establishments deferred behind the cutover marker, with the
        // epoch and fence they were decided under.
        let mut deferred_walks: Vec<(
            CursorScope,
            crate::cursor::LifecycleEpoch,
            crate::cursor::ScopeFence,
        )> = Vec::new();
        // Each scope once: discovery is provider output and may repeat one,
        // and a second establishment of a scope whose owner this attempt
        // already holds would wait on itself under the reopen lock.
        let mut visited = HashSet::new();
        // How the cutover admits each staged cursor, checked under the live
        // registry's write lock (`replace_topology_admitting`), since a
        // provider deletion or a quarantine retires a scope without the reopen
        // lock this attempt holds. A CARRIED scope copied a live cursor, and
        // keeps the live registry's cursor only while there still is one: the
        // copy itself is never reinstalled, so a retirement that deleted the
        // live cursor after the copy cannot be undone by the swap (an epoch
        // read beside the copy can already show the retirement's bump while
        // the copy still holds its cursor). An ESTABLISHED scope keeps its
        // staged cursor only while its lifecycle epoch is the one read before
        // its establishment began.
        let mut carried: HashSet<CursorScope> = HashSet::new();
        let mut carried_with_owner = HashSet::new();
        let mut established_at: HashMap<CursorScope, crate::cursor::LifecycleEpoch> =
            HashMap::new();
        let barred_unlisted = |scope: &CursorScope| {
            evidence.binding(scope).is_none() && ctx.delivery.publication_barred(scope)
        };

        for scope in &discovered {
            if !visited.insert(scope.clone()) {
                continue;
            }
            if let Some(existing) = ctx.cursors.snapshot_registered(scope) {
                staged.put_registered(existing);
                carried.insert(scope.clone());
                continue;
            }
            // A scope barred by attach, a cut or an earlier cutover needs a
            // marker that lists it in a namespace. This install lifts the
            // bar if it lists the scope. An unclassified
            // sighting lists nothing, so the consumer still ignores the
            // scope's edges after this marker: establish nothing for it. Bars
            // move only under the reopen lock this attempt holds, so the
            // check is exact; final admission repeats it.
            if barred_unlisted(scope) {
                continue;
            }
            let epoch = ctx.cursors.lifecycle_epoch(scope);
            // After the epoch sample, as every fresh establishment reads the
            // mark: a mark taken after this read is followed by its epoch
            // bump, which the rechecks below see. A scope whose deletion is
            // pending is not established, staged or waited on: the folder
            // is known deleted, and what a walk published for it now could
            // not be taken back from a consumer that already dropped it.
            // The cutover owes it a revalidation however its deletion ends.
            if ctx.pending_deletions.pending(scope) {
                continue;
            }
            if next.defer_establishment(scope) {
                // Stabilize the cursorless decision against the old deferred
                // inventory worker until the topology is installed. If it
                // finished first, carry its cursor through the swap.
                let owner = ctx.coverage.establishment_owner(scope);
                let owner = acquire_owner_bounded(ctx, owner).await?;
                if let Some(existing) = ctx.cursors.snapshot_registered(scope) {
                    staged.put_registered(existing);
                    carried.insert(scope.clone());
                } else if ctx.cursors.lifecycle_epoch(scope) == epoch {
                    staged_waits.push((scope.clone(), epoch, owner, StagedWait::Capacity));
                }
                continue;
            }
            // A row a restart condemned and could not purge must not be read
            // as this replacement's resume position. Stage the restart instead.
            if ctx.deferred_repairs.owes_purge(scope, epoch) {
                let owner = ctx.coverage.establishment_owner(scope);
                let owner = acquire_owner_bounded(ctx, owner).await?;
                if ctx.cursors.lifecycle_epoch(scope) == epoch {
                    staged_waits.push((scope.clone(), epoch, owner, StagedWait::Purge));
                }
                continue;
            }
            // A scope absent from the live registry may still have a durable
            // cursor - a prior session persisted it, this session's account
            // never discovered it, and the replacement discovers it again.
            // `run_establish` resumes from that row without writing, and
            // reports the origin itself so a resumed row can never be
            // counted as created here - an aborted swap would otherwise
            // delete a legitimately persisted cursor. The origin comes from
            // run_establish's own single store read, not a separate
            // pre-check: a pre-check both races that read and, if it
            // swallowed a store error as "no row", would misclassify a
            // preexisting row as freshly created.
            //
            // The resume read claims a still-provisional row for this attempt
            // (see `WriterRequest::GetChangeCursor`), so the abort or commit
            // owed for it is armed BEFORE the read, synchronously: a drop
            // parked inside `run_establish` after the claim must still settle
            // the row, or it would stay owned by an attempt that never
            // settles it. An abort with nothing owned is a no-op.
            guard.rollback_owed = true;
            let mut walk_fence = ctx.coverage.scope_fence(scope);
            // The fence first, then the epoch, as the retry below reads them:
            // a retirement bumps the epoch before it raises the fence, so a
            // deletion landing between the epoch read above and this fence
            // read is caught here, rather than walking under its fence with
            // the epoch it retired.
            if ctx.cursors.lifecycle_epoch(scope) != epoch {
                continue;
            }
            let mut result = Err(Error::Superseded);
            let mut purge = PurgeEvidence::None;
            // Twice at most. This attempt holds the reopen lock, so no reset
            // or provider deletion can move the scope's fence meanwhile; what
            // can is a lineage begin by the deferred-attach walk this
            // establishment preempted. That walk released the scope with no
            // cursor (it would be live otherwise, and is checked below), and
            // its own recovery is stamped with the incarnation this cutover
            // retires, so nothing else would establish the scope: walk it
            // again under the fence the begin moved.
            for _ in 0..2 {
                result = run_establish(
                    &ctx.account_id,
                    next.as_ref(),
                    scope.clone(),
                    Arc::clone(&staged),
                    &writer,
                    Arc::clone(&ctx.delivery),
                    &admitted,
                    Arc::clone(&ctx.coverage),
                    false,
                    &ctx.shutdown,
                    Some(crate::engine::writer::ReattachClaim {
                        attempt: guard.attempt,
                        epoch,
                    }),
                    ctx,
                    pacing,
                    &mut walk_fence,
                    epoch,
                    &mut purge,
                    crate::engine::establish::WalkPolicy::DeferToCutover,
                    None,
                )
                .await;
                if !matches!(result, Err(Error::Superseded))
                    || ctx.cursors.snapshot(scope).is_some()
                {
                    break;
                }
                // The fence first, then the epoch: a retirement bumps the
                // epoch before it raises the fence, so a fence read here that
                // already carries a deletion's raise is caught by the epoch
                // check after it, and the retry never walks under it.
                let fence = ctx.coverage.scope_fence(scope);
                if ctx.cursors.lifecycle_epoch(scope) != epoch {
                    break;
                }
                walk_fence = fence;
            }
            // The walk's own condemnation of the row it read. A committed
            // purge settles any record; a failed one is recorded on the slot at
            // once, so an abort of this attempt does not lose it, and the
            // scope is staged for its restart rather than failing the attempt.
            match purge {
                PurgeEvidence::None => {}
                PurgeEvidence::Committed => ctx.deferred_repairs.discharge_purge(scope, epoch),
                PurgeEvidence::Failed(op) => {
                    if ctx.cursors.lifecycle_epoch(scope) == epoch {
                        ctx.deferred_repairs.record_purge(scope.clone(), epoch, op);
                    }
                    result = Err(Error::InventoryUndelivered);
                }
                // A lane retirement refused the read's authority (the resume
                // read itself, or a lineage begin finding it stale): staged
                // below as a capacity wait, a `Resume` that condemns nothing,
                // like a walk that reached no reader. A reset this walk
                // committed first is served all the same.
                PurgeEvidence::Deferred { reset } => {
                    if reset {
                        ctx.deferred_repairs.discharge_purge(scope, epoch);
                    }
                    result = Err(Error::InventoryUndelivered);
                }
                // The stored row is unreadable. A replacement must not clear
                // it (see `run_establish`), and failing the attempt spends
                // the account's restart budget on a row no retry can read.
                // Staged as a capacity wait like a deferral: the live resume
                // that wakes for it after the cutover reads the row again
                // under its own owner and escalates it to the schema clear on
                // the incarnation then live, so no verdict outlives the read
                // that made it. Two such scopes are one clear: the first
                // wake's clear takes the other's park.
                PurgeEvidence::Unreadable => result = Err(Error::InventoryUndelivered),
            }
            // A writer exchange overran its bound: the store is stalled, and
            // the whole attempt fails with the store error rather than
            // staging this scope (a stall can surface as purge evidence) and
            // waiting out the bound again on every later scope.
            if writer.stalled() {
                return Err(crate::engine::writer::writer_stall_error());
            }
            // A walk that reached no reader, or whose row awaits its purge, is
            // not a failed replacement: stage its obligation with the scope's
            // owner, as a capacity miss is staged. Failing the attempt would
            // spend the account restart budget and could pause the account
            // with `RetryBudgetExhausted` because no consumer had subscribed
            // yet, and skipping it would leave the scope with no owner.
            if matches!(result, Err(Error::InventoryUndelivered)) {
                let owner = ctx.coverage.establishment_owner(scope);
                let owner = acquire_owner_bounded(ctx, owner).await?;
                if ctx.cursors.lifecycle_epoch(scope) != epoch {
                    continue;
                }
                if matches!(purge, PurgeEvidence::Failed(_)) {
                    staged_waits.push((scope.clone(), epoch, owner, StagedWait::Purge));
                } else if matches!(
                    purge,
                    PurgeEvidence::Deferred { .. } | PurgeEvidence::Unreadable
                ) && ctx.cursors.snapshot_registered(scope).is_none()
                {
                    staged_waits.push((scope.clone(), epoch, owner, StagedWait::Capacity));
                } else if let Some(existing) = ctx.cursors.snapshot_registered(scope) {
                    // The old deferred-attach worker installed the scope while
                    // the owner was free: carry its cursor through the swap.
                    staged.put_registered(existing);
                    carried.insert(scope.clone());
                    carried_with_owner.insert(scope.clone());
                    held_owners.push(owner);
                } else {
                    staged_waits.push((scope.clone(), epoch, owner, StagedWait::Reader));
                }
                continue;
            }
            match (reattach_scope_step(&result), result) {
                (_, Ok(established)) if established.deferred => {
                    // A walking establishment runs behind the cutover's
                    // Topology marker (see `WalkPolicy`). The owner is held
                    // to the cutover so the old attach worker cannot walk
                    // the scope against the replacement meanwhile; the
                    // worker spawned after the commit rereads the lane under
                    // its own owner.
                    deferred_walks.push((scope.clone(), epoch, walk_fence));
                    held_owners.push(established.owner);
                }
                (_, Ok(established)) => {
                    established_at.insert(scope.clone(), epoch);
                    // Only a fresh `Ready` cursor is written here. A cursor a
                    // walk produced becomes durable through the consumer's
                    // acknowledgement of the walk's terminal page, as on
                    // every establishment path: see `Established::insert_generation`.
                    if let Some(generation) = established.insert_generation
                        && let Some(cursor) = staged.snapshot(scope)
                    {
                        // The lineage the cursor was established under, read
                        // while that establishment still owned the scope,
                        // rides the insert, which the writer refuses if
                        // another establishment has begun a newer one since.
                        newly_established.push((cursor, established.lineage, epoch, generation));
                    }
                    held_owners.push(established.owner);
                }
                (ReattachScopeStep::Skip, Err(error)) => {
                    // The establishment this one waited on (the deferred
                    // attach worker, which owned the scope first) may have
                    // installed it, moving its fence with a lineage begin.
                    // Carry that live cursor into the staged topology, or the
                    // cutover would drop a healthy scope nothing re-establishes.
                    if let Some(existing) = ctx.cursors.snapshot_registered(scope) {
                        staged.put_registered(existing);
                        carried.insert(scope.clone());
                        continue;
                    }
                    tracing::warn!(
                        target: "bifrost.sync.reopen",
                        account = ?&ctx.account_id,
                        scope = ?scope,
                        error = %error,
                        "scope-local establishment failure or superseded scope during reopen; \
                         skipping scope"
                    );
                }
                (_, Err(error)) => return Err(error),
            }
        }

        // Slot keys can survive a native selection change. Hold the old
        // establishment owner while replacing its demand so an old repair
        // cannot use the new demand before its publication fence is raised.
        let mut selection_resets = HashMap::new();
        let mut selection_owners = Vec::new();
        let mut reset_fences = Vec::new();
        for scope in &visited {
            if !staged
                .snapshot(scope)
                .is_some_and(|cursor| next.cursor_selection_changed(&cursor))
            {
                continue;
            }
            if carried.contains(scope) && !carried_with_owner.contains(scope) {
                let owner = ctx.coverage.establishment_owner(scope);
                selection_owners.push(acquire_owner_bounded(ctx, owner).await?);
            }
            let fence = ctx.coverage.scope_fence(scope);
            let epoch = ctx.cursors.lifecycle_epoch(scope);
            reset_fences.push((scope.clone(), fence));
            selection_resets.insert(scope.clone(), epoch);
        }
        // The demands are this attempt's staged state: armed before the
        // request is queued, so a drop while it waits still rolls them back.
        if !reset_fences.is_empty() {
            guard.rollback_owed = true;
        }
        writer
            .prepare_selection_resets(guard.attempt, reset_fences)
            .await?;

        pacing.observed = false;
        pacing.failed_keys.clear();
        // A detach ends the membership read too: it links only into the
        // staged registry, which this abort discards, so a partial index is
        // never installed. The check after it catches a detach that began as
        // the read finished. Stop either way before asking the replacement
        // for push or touching the old account's subscriptions; the cutover's
        // sealed check below is what makes the refusal exact.
        //
        // Bounded by the reopen step budget like discovery. Unlike discovery
        // it fails after durable staging (selection demands, claimed
        // provisional rows), so a timeout or a failed read takes the same
        // explicit bounded rollback the shutdown branch does, posted while the
        // lock is held, rather than leaving it to the guard's drop.
        let linked = tokio::select! {
            biased;
            () = ctx.shutdown.cancelled() => None,
            linked = tokio::time::timeout(
                ctx.reopen_step_wait,
                link_discovered_memberships(next.as_ref(), &staged),
            ) => Some(linked.unwrap_or_else(|_| {
                Err(Error::Account(crate::engine_errors::reopen_step_timeout(
                    bifrost_types::AccountOperation::Discover,
                    bifrost_types::ErrorScope::Account,
                    "the replacement's membership read did not answer within the reopen step budget",
                )))
            })),
        };
        if let Some(Err(error)) = linked {
            *phase = Some(AbortPhase::Discovery);
            rollback_reattach_inserts(ctx, &mut guard).await;
            return Err(error);
        }
        if ctx.shutdown.is_cancelled() {
            rollback_reattach_inserts(ctx, &mut guard).await;
            return Err(Error::ShuttingDown);
        }

        let discovered_set: HashSet<_> = discovered.iter().cloned().collect();
        let vanished: Vec<_> = ctx
            .cursors
            .all_scopes()
            .into_iter()
            .filter(|scope| !discovered_set.contains(scope))
            .collect();

        // Push is recreated from the consumer's INTENT (every scope a
        // successful `subscribe_push` asked for, until `unsubscribe_push`),
        // not from what the old handles happened to cover, so a scope missing
        // from one reopen's discovery, or refused once, is asked for again
        // when it can be. The registry's row swap at the cutover never writes
        // intent, so an abort leaves it as it was. Intent survives a
        // replacement with no push lanes too; it is simply not asked there.
        //
        // A cursorless folder cannot use a push slot. Keep its intent for
        // later establishment so a sibling already syncing gets the slot now.
        let push_ready: HashSet<_> = staged
            .all_scopes()
            .into_iter()
            .filter(|scope| {
                !selection_resets.contains_key(scope)
                    && !barred_unlisted(scope)
                    && !ctx.pending_deletions.pending(scope)
                    && if carried.contains(scope) {
                        ctx.cursors.snapshot(scope).is_some()
                    } else {
                        established_at.get(scope).is_none_or(|epoch| {
                            ctx.cursors.lifecycle_epoch(scope) == *epoch
                        })
                    }
            })
            .collect();
        let previous_subscriptions = ctx.subscriptions.snapshot();
        let next_has_push = !bifrost_types::effective_push_lanes(next.as_ref()).is_empty();
        // What the recreate ask named, and what it could not restore under
        // `RecreateFault::Degrade`: the registry settles its coverage debt
        // from these at the cutover, and only there.
        let mut asked: Vec<CursorScope> = Vec::new();
        let mut newly_owed: Vec<CursorScope> = Vec::new();
        // Published only after the cutover commits: an abort later in this
        // attempt must not report a fallback that never happened. The error
        // is the provider's fault, absent when the ask never answered.
        let mut degraded = false;
        let mut degraded_error: Option<AccountError> = None;
        // What a committed attempt re-asks between reopens, and when: the
        // owed coverage no earlier than the hold the RECREATE ask met (or a
        // backoff when it met none), and a RETRY ask a hold withheld or
        // refused at that hold's end. See `super::readmit`.
        let mut owed_not_before: Option<tokio::time::Instant> = None;
        let mut retry_held: Option<(Vec<CursorScope>, tokio::time::Instant)> = None;
        if next_has_push {
            let (prior, mut retry) = push_asks(
                &previous_subscriptions,
                &ctx.subscriptions.owed(),
                &ctx.subscriptions.intent(),
                &discovered_set,
            );
            // Retain the order of old coverage even if some folders have to
            // establish later. A cursorless folder does not gate ready ones.
            let (recreate, deferred_coverage): (Vec<_>, Vec<_>) =
                prior.into_iter().partition(|scope| push_ready.contains(scope));
            retry.retain(|scope| push_ready.contains(scope));
            // RECREATE: the coverage the user had, in the order the old rows
            // held it, so a bounded provider budget keeps admitting the scopes
            // that held it. A whole-request fault here aborts and retries the
            // reopen, as a transient outage should. That includes an `Err`
            // attributed to one scope: the contract reserves `Err` for whole
            // requests rolled back, and an attribution is neither a verdict
            // that the scope is ineligible nor a guarantee the call left no
            // live subscription, so retrying the siblings without it could
            // commit degraded push for an operational fault or leak an
            // unowned watch.
            //
            // Except on a restart's final budgeted attempt
            // (`RecreateFault::Degrade`): a push fault that outlived every
            // earlier attempt would otherwise pause an account whose
            // replacement opened, discovered and established. That attempt
            // commits with the whole intent polled, the recreate scopes owed
            // to the next reopen's recreate ask, and a `PushDegraded` warning
            // carrying the fault. `AccountClosed` still aborts: it says the
            // replacement itself is unusable. The RETRY ask is skipped then,
            // so never-covered scopes cannot take a bounded provider budget
            // ahead of the owed coverage, nor spend a hold just recorded.
            //
            // Neither ask STARTS once detach has sealed the slot: a provider
            // subscription created after the account departed is only
            // cleanup. An ask is never cancelled either, since a dropped call
            // may have created a subscription it never returned: each runs on
            // its own task (`super::ask`), the guard owns it from the spawn,
            // and this attempt only WAITS for it, within the close budget,
            // because it holds the reopen lock. An ask that does not answer in
            // time stays with the guard: on an abort its retirement settles it
            // and deletes what it created on the still-open replacement before
            // closing it, and past a commit its late handle is deleted on the
            // installed replacement. A late answer is never adopted; its
            // scopes stay intent and the next reopen asks again.
            if !recreate.is_empty() {
                if ctx.shutdown.is_cancelled() {
                    unwind_replacement_subscriptions(ctx.slot, next.as_ref(), &mut guard, pacing).await;
                    return Err(Error::ShuttingDown);
                }
                asked.clone_from(&recreate);
                match ask_replacement(ctx, &mut guard, &next, &recreate).await {
                    AskOutcome::Answered(Ok(()), _) => {}
                    AskOutcome::Answered(Err(error), Some(hold))
                        if hold > tokio::time::Instant::now()
                            && error.kind() != &bifrost_types::AccountErrorKind::AccountClosed =>
                    {
                        // A refusal that names a server wait (a throttled
                        // registration, a budget, a `Retry-After`, a
                        // synthesized throttle hold included) degrades on
                        // EVERY attempt, like an ask a pending hold withheld
                        // (`Held`, below): it is the same evidence learned one
                        // call later, and says nothing about the replacement.
                        // Aborting would hand the wait to repair pacing, whose
                        // allowance a long push hold exhausts, pausing an
                        // account whose mail could sync: an enterprise user
                        // expects mail to keep arriving while live updates
                        // wait. A push-only hold therefore never counts against
                        // the account repair allowance. Not recorded into
                        // pacing either (`record_holds` sets the repair-local
                        // deadline a later teardown abort would inherit): the
                        // ask task already wrote the hold into the throttle
                        // bucket, where account-wide and shared-budget keys
                        // still pace the work that spends them. The coverage
                        // is re-asked once the hold ends (`super::readmit`).
                        // `AccountClosed` still aborts: the replacement itself
                        // is unusable.
                        tracing::warn!(
                            target: "bifrost.sync.reopen",
                            account = ?&ctx.account_id,
                            error = %error,
                            "push request for previous coverage was refused with a server wait \
                             during reopen; continuing without it, re-asked once the wait ends"
                        );
                        newly_owed.clone_from(&recreate);
                        owed_not_before = Some(hold);
                        degraded = true;
                        degraded_error = Some(error);
                    }
                    AskOutcome::Answered(Err(error), _)
                        if on_recreate_fault == RecreateFault::Degrade
                            && error.kind() != &bifrost_types::AccountErrorKind::AccountClosed =>
                    {
                        // Nothing for repair pacing: the ask task wrote the
                        // throttle evidence into the bucket, and this attempt
                        // goes on to commit.
                        tracing::warn!(
                            target: "bifrost.sync.reopen",
                            account = ?&ctx.account_id,
                            error = %error,
                            "push request for previous coverage failed on the final reopen \
                             attempt; continuing without it, so a commit leaves push polled \
                             and owed to the next reopen"
                        );
                        newly_owed.clone_from(&recreate);
                        owed_not_before = Some(super::readmit::backoff_deadline());
                        degraded = true;
                        degraded_error = Some(error);
                    }
                    AskOutcome::Answered(Err(error), hold) => {
                        // An exhaustion on it names the push restore, not an
                        // establishment; a terminal fault (a closed
                        // replacement) is still reported as authored.
                        *phase = Some(AbortPhase::PushRecreate);
                        // The returned error is observed, but its timing is
                        // the deadline the ask task anchored and wrote into
                        // the bucket, never the hint resolved again here: a
                        // relative hint resolved late would charge an already
                        // elapsed push wait to the repair allowance afresh.
                        pacing.observed = true;
                        pacing.local_deadline = pacing.local_deadline.max(hold);
                        unwind_replacement_subscriptions(ctx.slot, next.as_ref(), &mut guard, pacing)
                            .await;
                        return Err(Error::Account(error));
                    }
                    AskOutcome::Stalled(_) if ctx.shutdown.is_cancelled() => {
                        // The wait ended on detach; the guard owns any ask.
                        unwind_replacement_subscriptions(ctx.slot, next.as_ref(), &mut guard, pacing)
                            .await;
                        return Err(Error::ShuttingDown);
                    }
                    AskOutcome::Stalled(stall)
                        if on_recreate_fault == RecreateFault::Degrade
                            || matches!(
                                stall,
                                crate::PushAskStall::Backpressure
                                    | crate::PushAskStall::Held { .. }
                            ) =>
                    {
                        // The final attempt treats an ask that did not answer
                        // like a push fault: an enterprise user whose live
                        // updates are stuck still expects mail to keep
                        // arriving.
                        //
                        // An ask that could not START behind an earlier one
                        // degrades on EVERY attempt, the public reattach
                        // included. It says nothing about the replacement, and
                        // only the earlier ask's settlement frees the slot,
                        // which no reopen hastens: aborting threw away a
                        // replacement that opened, discovered and established,
                        // and a one-attempt public reattach would fail every
                        // time until that ask answered. Aborting early restart
                        // attempts instead was rejected too: it spends the
                        // budget before old-side teardown ever runs, so a
                        // first teardown refusal lands on the final attempt
                        // and pauses the account where an earlier attempt
                        // would have carried it as an orphan.
                        //
                        // An ask withheld by a pending hold on its
                        // registration (`Held`) degrades on every attempt for
                        // the same reason: the hold says nothing about the
                        // replacement. Waiting it out here would hold the
                        // reopen lock for the server's wait, and aborting so
                        // repair pacing waits it would stop mail recovery and
                        // spend the restart budget and repair allowance on a
                        // push-only budget. An enterprise user expects mail to
                        // keep arriving through a reconnect while live updates
                        // wait. The owed scopes are asked again once the hold
                        // ends (`super::readmit`).
                        tracing::warn!(
                            target: "bifrost.sync.reopen",
                            account = ?&ctx.account_id,
                            stall = ?stall,
                            "push request for previous coverage was not answered or not sent \
                             during reopen; continuing without it, so a commit leaves push \
                             polled and owed to the next reopen"
                        );
                        newly_owed.clone_from(&recreate);
                        owed_not_before = Some(match stall {
                            crate::PushAskStall::Held { wait } => {
                                tokio::time::Instant::now() + wait
                            }
                            _ => super::readmit::backoff_deadline(),
                        });
                        degraded = true;
                    }
                    AskOutcome::Stalled(stall) => {
                        *phase = Some(AbortPhase::PushRecreate);
                        unwind_replacement_subscriptions(ctx.slot, next.as_ref(), &mut guard, pacing)
                            .await;
                        return Err(Error::PushSubscribeStalled {
                            account: ctx.account_id.clone(),
                            stall,
                        });
                    }
                }
            }
            // RETRY: the rest of the intent, which held no push on the old
            // instance (refused, missing from its discovery, or left only on
            // an orphan). Asked after, so it never displaces recreated
            // coverage, and best effort. Graph reports standing per-scope
            // refusals as a handle-less `Ok` when none subscribe, and returns
            // `Err` for a whole-request fault. A scope that had no push before
            // must not cost the account its reopen. It
            // stays in intent, polled, for the next reopen. Its wait is bounded
            // like the RECREATE ask's, and an ask that does not answer stays
            // with the guard the same way; here it does not abort. A pending
            // hold on its own declared keys withholds it like the RECREATE
            // ask. It is skipped whenever RECREATE degraded, even when RETRY
            // would spend a different budget: that is a coverage-ordering
            // choice (prior coverage leads, and distinct throttle keys say
            // nothing about provider subscription capacity), not evidence
            // that RETRY was itself held.
            // Skipped behind a degraded RECREATE, the RETRY scopes are
            // re-admitted after the owed coverage, never dropped: an earlier
            // generation's re-admission of them retires with this cutover.
            if !retry.is_empty() && degraded {
                retry_held = Some((
                    retry.clone(),
                    owed_not_before.unwrap_or_else(super::readmit::backoff_deadline),
                ));
            }
            if !retry.is_empty() && !degraded {
                if ctx.shutdown.is_cancelled() {
                    unwind_replacement_subscriptions(ctx.slot, next.as_ref(), &mut guard, pacing).await;
                    return Err(Error::ShuttingDown);
                }
                match ask_replacement(ctx, &mut guard, &next, &retry).await {
                    AskOutcome::Stalled(_) if ctx.shutdown.is_cancelled() => {
                        // The wait ended on detach: stop before any durable
                        // write. The guard owns the ask.
                        unwind_replacement_subscriptions(ctx.slot, next.as_ref(), &mut guard, pacing)
                            .await;
                        return Err(Error::ShuttingDown);
                    }
                    AskOutcome::Stalled(stall) => {
                        // A committed attempt re-asks: at a pending hold's
                        // end, else after a backoff. A busy slot included: it
                        // may be an earlier generation's re-admission ask,
                        // whose task this cutover retires, so nothing else
                        // would carry these scopes until the next reopen.
                        let not_before = match stall {
                            crate::PushAskStall::Held { wait } => {
                                tokio::time::Instant::now() + wait
                            }
                            _ => super::readmit::backoff_deadline(),
                        };
                        retry_held = Some((retry.clone(), not_before));
                        tracing::warn!(
                            target: "bifrost.sync.reopen",
                            account = ?&ctx.account_id,
                            stall = ?stall,
                            "push request for scopes without prior coverage was not answered \
                             or not sent during reopen; retaining polling coverage pending re-admission"
                        );
                    }
                    AskOutcome::Answered(Ok(()), _) => {}
                    AskOutcome::Answered(Err(error), hold) => {
                        // Not recorded into repair pacing: the ask task wrote
                        // its holds into the throttle bucket, and a push-only
                        // hold must not become the repair-local deadline a
                        // later abort of this attempt would wait. A refusal
                        // naming a server wait is re-asked once it ends.
                        if let Some(hold) = hold.filter(|hold| *hold > tokio::time::Instant::now()) {
                            retry_held = Some((retry.clone(), hold));
                        } else if super::readmit::definitive(&error) {
                            guard.push_refused.extend(retry.iter().cloned());
                        } else {
                            retry_held = Some((retry.clone(), super::readmit::backoff_deadline()));
                        }
                        tracing::warn!(
                            target: "bifrost.sync.reopen",
                            account = ?&ctx.account_id,
                            error = %error,
                            "push request for scopes without prior coverage failed during \
                             reopen; retaining polling coverage"
                        );
                    }
                }
            }
            newly_owed.extend(deferred_coverage);
        }

        // Persist the freshly created cursors while the old account and its
        // push subscriptions are still completely intact. Only rows whose
        // scope had no stored cursor before this reattach are written here,
        // so the abort path below can compensate by plain deletion without
        // ever touching preexisting durable state. Vanished-scope rows are
        // deliberately NOT deleted yet: the old account's ack writer may
        // still be persisting checkpoints for them, and a delete now would
        // need a snapshot-and-restore on abort that races that writer.
        // Their deletion happens after the cutover, where an abort can no
        // longer occur.
        // Through the account's single writer, NOT `ctx.store` directly. A
        // direct write races the ack writer, which is concurrently persisting
        // acknowledged checkpoints - including ones this very reattach caused,
        // because `run_establish` hands `changes_tx` to `InventoryFusion` and a
        // replacement inventory pass broadcasts checkpoint-bearing batches
        // before the cutover. The writer also marks these scopes provisional so
        // an abort deletes only rows no acknowledgement has claimed.
        //
        // The compensation is owed from BEFORE the first insert, synchronously,
        // so a drop parked inside an insert (whose request may already be
        // queued) still rolls back.
        if !newly_established.is_empty() {
            guard.rollback_owed = true;
        }
        let attempt = guard.attempt;
        // Bounded: the inserts share ONE deadline of the close budget, like
        // the old-handle teardown, because this attempt holds the reopen lock
        // and a stalled checkpoint store would otherwise hold the reopen
        // listener, detach's lock wait and `restart_account`'s retries. An
        // insert abandoned mid-wait is either not yet in the writer's queue
        // (never applied) or queued ahead of this abort's rollback (applied,
        // then deleted by it); either way its row is born with its purge
        // mark, so the worst a late one costs is a re-establishment.
        let insert_deadline = tokio::time::Instant::now() + ctx.close_wait;
        let durable_result = async {
            // Each insert is refused if the scope's lineage moved on since the
            // cursor was staged. Within this attachment nothing can move it
            // between the insert and the cutover: this attempt still holds the
            // scope's establishment owner (`held_owners`). Should a lineage be
            // retired under a staged cursor anyway, the cursor still cuts over,
            // its live drive announces a generation the gate no longer admits,
            // publishes nothing, and asks for the restart that walks it afresh.
            for (cursor, lineage, epoch, generation) in &newly_established {
                // Skip scopes retired since establishment. If retirement
                // lands after this check, cutover checks the epoch again and
                // the writer checks it before pardoning the row. The insert
                // writes the provisional row and its change-lane purge mark
                // atomically. If the process exits with the mark still owed,
                // the next attachment's read purges the row before resuming.
                if ctx.cursors.lifecycle_epoch(&cursor.scope) != *epoch {
                    continue;
                }
                // The row is born under the depth-0 position of the chain the
                // staged cursor starts (`cursor::chain`), so the live chain
                // descends from the row the commit promotes. An insert that
                // keeps another row leaves the chain rootless, which only
                // costs a saved receipt its adoption.
                let birth_tag = staged
                    .snapshot_registered(&cursor.scope)
                    .filter(|entry| &entry.cursor == cursor)
                    .and_then(|entry| entry.chain)
                    .filter(|chain| chain.depth() == 0 && chain.root.is_none())
                    .map(|chain| chain.tag);
                tokio::time::timeout_at(
                    insert_deadline,
                    ctx.writer.reattach_insert_at(
                        attempt,
                        *epoch,
                        cursor.clone(),
                        *lineage,
                        *generation,
                        birth_tag,
                    ),
                )
                .await
                .map_err(|_| {
                    Error::CheckpointStore(
                        "the account writer did not answer a reopen's provisional insert \
                         within the close budget"
                            .to_owned(),
                    )
                })??;
            }
            Ok::<(), Error>(())
        }
        .await;
        if let Err(error) = durable_result {
            // Subscriptions first, as on every other abort: an abandoned ask
            // hands the replacement to its retirement here, which a stalled
            // writer rollback must not hold up.
            unwind_replacement_subscriptions(ctx.slot, next.as_ref(), &mut guard, pacing).await;
            rollback_reattach_inserts(ctx, &mut guard).await;
            return Err(error);
        }

        // The replacement's capabilities, read ONCE and here: the accessor is
        // provider code, and every provider call that can panic must run while
        // an unwind still aborts cleanly. Here the old account and its push
        // subscriptions are intact and the guard owns the replacement's
        // handles; read after the old handles are retired, a panic would leave
        // the old account installed with its push torn down, and read after
        // the swap it would leave a half-published cutover.
        let next_capabilities = next.capabilities().clone();

        // Accounts such as Graph retain server-side subscription ids after a
        // failed delete so the same handle can retry. Tear old handles down
        // before swapping and closing their account: otherwise a vanished
        // record would lose the only retry path and leak a server subscription.
        let previous = ctx.current.load_full();
        let mut carried_unconfirmed = Vec::new();
        // The first refusal of a handle not yet known to be unreachable. The
        // pass does NOT stop at it: every remaining record is still torn down
        // and every refusal is flagged, so the retry meets no first-time
        // failure and the whole reopen costs at most one aborted attempt no
        // matter how many subscriptions the consumer holds. Stopping at the
        // first refusal made N failing records cost N + 1 attempts, and the
        // account-wide retry budget is three.
        //
        // Accepted gap: a handle deleted here stops delivering at once, and if a
        // later refusal aborts the pass its record stays `torn_down` until the
        // retry recreates it on the replacement, so that subscription delivers
        // nothing for the span between the two attempts. Closing it by
        // resubscribing on the old account was rejected: an abort here usually
        // means the old connection is failing, so the resubscribe would
        // likely fail too, and a success would mint a handle the retry must
        // then tear down again, moving the hole instead of closing it. The cost
        // is bounded, and the old account stays installed and syncing through
        // its ordinary change streams until the retry commits. If the budget is
        // exhausted the account pauses and the records stay `torn_down` and
        // `desired`, recreated by whichever reopen next commits.
        let mut first_refusal: Option<AccountError> = None;
        // Detach may begin during the asks above or any delete below. The old
        // subscriptions it has not reached yet are left to it - plain detach
        // keeps them for queue-for-later delivery, and the old account may
        // already be closed - rather than deleted for a cutover that will be
        // refused. A delete already in flight when detach begins is the one
        // this cannot take back.
        let mut detached = false;
        // Bounded: the whole pass shares ONE deadline of `ctx.close_wait`, as
        // the replacement unwind does, because it runs under the reopen lock
        // and a provider whose `push_unsubscribe` never answers would
        // otherwise hold the reattach, detach's wait for that lock and
        // `restart_account`'s retries. Computed here, so the first delete
        // always gets the whole budget.
        //
        // Only a `Live` row with no pending delete hold blocks the swap.
        // A delete that is refused without a hold, times out or panics is
        // marked unconfirmed, and a row the deadline leaves untried is
        // marked `LiveTeardownDeferred`. Both keep
        // the consumer's desire, and the pass aborts (with the provider's
        // refusal when there was one, else `PushTeardownUnconfirmed`). A stall
        // therefore costs one aborted attempt however many handles it holds
        // up, as N refusals do. Every other row is carried as an orphan when
        // it fails or goes untried, so the retry commits.
        //
        // Deferred rows go first, then `Live`, then the rows whose delete
        // already failed, registry order within each class: a row that never
        // got an attempt on the account that minted it gets the retry's first
        // claim on the budget. That is a priority, not a guarantee: deletes
        // ahead of a deferred row can spend the retry's budget too, and the
        // row then crosses the swap as an orphan never tried on its own
        // account (the orphan retry contract in `reference/sync/page-loss.md` covers
        // what a later instance can do with it). Guaranteeing every handle an
        // original-account attempt would need a cleanup lifetime outside the
        // reopen lock or a commit policy that waits on the provider.
        let deadline = tokio::time::Instant::now() + ctx.close_wait;
        let service = ctx.subscriptions.teardown(&ctx.account_id, &ctx.throttles);
        // Live rows whose delete timed out, panicked or never started.
        let mut unanswered = 0usize;
        let mut ordered: Vec<&RegisteredSubscription> = previous_subscriptions
            .iter()
            // A torn-down row was deleted server-side by an earlier attempt
            // that then aborted; the record is only the consumer's desire,
            // which the recreation above has honoured. Deleting it again is an
            // unknown-handle error on a strict provider.
            .filter(|record| !record.torn_down())
            .collect();
        ordered.sort_by_key(|record| {
            if record.teardown_deferred() {
                0
            } else if record.teardown_unconfirmed() {
                2
            } else {
                1
            }
        });
        for record in ordered {
            if ctx.shutdown.is_cancelled() {
                detached = true;
                break;
            }
            let blocking = record.state == crate::push::subscription::SubscriptionState::Live;
            let now = tokio::time::Instant::now();
            if record.teardown_hold().is_some_and(|until| until > now) {
                carried_unconfirmed.push(record.clone().into_orphan());
                continue;
            }
            if now >= deadline {
                if blocking {
                    ctx.subscriptions.mark_deferred(&record.handle);
                    unanswered += 1;
                } else {
                    // A deferred row keeps its state in the installed
                    // registry should this pass abort for another row.
                    carried_unconfirmed.push(record.clone().into_orphan());
                }
                continue;
            }
            // A carried orphan is retried on the current account instance,
            // which may differ from the one that minted it. IMAP and JMAP
            // ignore unknown random handles. Graph webhook handles can still
            // reach server rows, and an unknown EWS handle is a no-op. See
            // the orphan retry contract in `reference/sync/page-loss.md`.
            let caught = crate::engine::within_caught(deadline - now, || {
                service.delete(previous.as_ref().as_ref(), &record.handle)
            })
            .await;
            let teardown = match caught {
                crate::engine::Caught::Answered(teardown) => teardown,
                crate::engine::Caught::TimedOut | crate::engine::Caught::Panicked => {
                    tracing::warn!(
                        target: "bifrost.sync.reopen",
                        account = ?&ctx.account_id,
                        timeout = ?ctx.close_wait,
                        "old push subscription teardown did not answer in time"
                    );
                    // The delete may have landed or may still serve the
                    // installed account: keep the desire, record the failure.
                    ctx.subscriptions.mark_unconfirmed(&record.handle);
                    if blocking {
                        unanswered += 1;
                    } else {
                        carried_unconfirmed.push(record.clone().into_orphan());
                    }
                    continue;
                }
            };
            service.settle_registered(record, &teardown);
            if let Err(refusal) = &teardown
                && let Some(until) = refusal
                    .local_deadline
                    .filter(|until| *until > tokio::time::Instant::now())
            {
                // The replacement has already had its chance to register.
                // Enterprise users expect mail recovery to proceed while
                // the old handle waits for permission to delete. Keep the
                // wait on that handle; shared throttle evidence was recorded
                // by the delete and continues to pace work that spends it.
                let mut orphan = record.clone().into_orphan();
                orphan.state = crate::push::subscription::SubscriptionState::OrphanHeld(until);
                carried_unconfirmed.push(orphan);
                continue;
            }
            match teardown {
                Ok(()) => {}
                Err(refusal) if !blocking => {
                    // Its teardown already failed once, or the bound already
                    // aborted one pass for it. The handle may belong to a
                    // connection that is long gone, so this failure must not
                    // block the swap; keep carrying it so the next reopen or
                    // an `unsubscribe_push` call can try again.
                    //
                    // Carried as an ORPHAN even when it was `desired`: the loop
                    // above has already recreated a desired record on the
                    // replacement, and that new record is where the desire
                    // lives now (or deliberately dropped it, when its scopes
                    // vanished or the replacement has no push, exactly as for
                    // a record with a confirmed teardown). Carrying the desire
                    // here as well would make the next reopen subscribe twice.
                    tracing::warn!(
                        target: "bifrost.sync.reopen",
                        account = ?&ctx.account_id,
                        error = %refusal.error,
                        "carrying push subscription whose teardown is still unconfirmed"
                    );
                    carried_unconfirmed.push(record.clone().into_orphan());
                }
                Err(refusal) => {
                    // Still live and wanted on the old account, which stays
                    // installed if this pass aborts: flag it so the retry
                    // carries it instead of aborting on it again.
                    first_refusal.get_or_insert(refusal.error);
                }
            }
        }
        // A refused cutover (here or at the seal below) loses coverage the
        // same way the refused registry install further down does: an old
        // handle deleted before detach began, and the replacement's handles
        // deleted by this unwind. The accepted inconsistency recorded there
        // covers it, for the same reason.
        if detached {
            unwind_replacement_subscriptions(ctx.slot, next.as_ref(), &mut guard, pacing).await;
            rollback_reattach_inserts(ctx, &mut guard).await;
            return Err(Error::ShuttingDown);
        }
        if let Some(error) = first_refusal {
            // The replacement's own subscriptions must not be stranded by this
            // unwind: `Account::close()` deliberately does not delete
            // server-side subscriptions, so any handle whose teardown did not
            // succeed stays in the registry - on whichever side it was
            // created - and is retried later.
            *phase = Some(AbortPhase::OldPushTeardown);
            unwind_replacement_subscriptions(ctx.slot, next.as_ref(), &mut guard, pacing).await;
            rollback_reattach_inserts(ctx, &mut guard).await;
            return Err(Error::Account(error));
        }
        if unanswered > 0 {
            *phase = Some(AbortPhase::OldPushTeardown);
            // No provider answer explains this abort: the bound above ran out
            // on a live row. The old account stays installed and syncing, the
            // rows keep their desire, and the retry carries them.
            unwind_replacement_subscriptions(ctx.slot, next.as_ref(), &mut guard, pacing).await;
            rollback_reattach_inserts(ctx, &mut guard).await;
            return Err(Error::PushTeardownUnconfirmed {
                account: ctx.account_id.clone(),
                known: unanswered,
            });
        }
        let mut watched = None;
        // The scopes the cutover proved absent with their both-lane
        // retirement owned, and whether that purge falls to the tail.
        let mut cutover_absent: Vec<CursorScope> = Vec::new();
        let mut cutover_purge_in_tail = false;
        // Take the final old-handle snapshot immediately before cutover.
        // replace_from advances the registry generation atomically with the
        // topology swap, so an old stream that finishes later cannot write a
        // cursor minted by the retired connection into this new topology.
        // The replacement is installed together with its generation, so a
        // worker that loads it can never pair it with the retiring one.
        let cutover = {
            let mut viewed = ctx
                .viewed_scopes
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            // Under the cutover seal: detach sets it before it can load
            // `current`, so either this swap lands first and detach closes the
            // replacement while this attempt closes the old account, or detach
            // sealed first and nothing is swapped. Held only across the swap
            // and the guard's close-obligation transfer.
            let sealed = ctx
                .cutover_sealed
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if *sealed {
                None
            } else {
                let installed_generation = ctx.current.load().generation().successor();
                // Every scope the retiring incarnation may still produce for
                // that this discovery does not list: its old discovery, its
                // registered cursors (`vanished`). Read before the registry
                // write lock below, which `all_scopes` would need.
                let omitted: HashSet<CursorScope> = viewed
                    .topology
                    .discovered
                    .iter()
                    .chain(&vanished)
                    .filter(|scope| !discovered_set.contains(*scope))
                    .cloned()
                    .collect();
                // The established scopes whose staged cursor wins the swap: kept,
                // and not displaced by a live cursor the swap overlays. Only their
                // rows are promoted by the commit; every other row this attempt
                // owns (a refused scope's, or one it claimed and then installed
                // nothing for) is deleted there.
                let admitted = std::cell::RefCell::new(HashSet::new());
                let mut previous = None;
                let mut cutover_retirement = None;
                // The account swap, the drive-generation bump, the fence
                // raise of every omitted or retargeted scope and the Topology
                // marker form one critical section under the registry write lock (registry
                // then delivery, the live path's order). A drive cannot pair
                // the replacement with the retired registry; a send of an
                // omitted scope that loses the delivery lock to the marker
                // sees the raised fence and is refused, so nothing the retiring
                // incarnation produces for those scopes can follow the
                // marker; a new drive needs the bumped generation and so
                // publishes after the marker.
                let refused = ctx.cursors.replace_topology_committing(
                    &staged,
                    |scope, live_has_cursor| {
                        if selection_resets.contains_key(scope) || barred_unlisted(scope) {
                            false
                        } else if carried.contains(scope) {
                            live_has_cursor
                        } else if let Some(epoch) = established_at.get(scope) {
                            let keep = ctx.cursors.lifecycle_epoch(scope) == *epoch;
                            if keep && !live_has_cursor {
                                admitted.borrow_mut().insert(scope.clone());
                            }
                            keep
                        } else {
                            true
                        }
                    },
                    |_| {
                        let successor = ctx.current.load().replace_selection(
                            Arc::clone(&next),
                            installed_generation,
                            !selection_resets.is_empty(),
                        );
                        let retired = ctx.current.swap(Arc::new(successor));
                        // A reconnect owns the installed account and its
                        // admitted cursors from the swap. If later cutover
                        // work unwinds, cleanup owes the old account's close
                        // and must preserve the replacement's cursor rows.
                        guard.swapped(Arc::clone(retired.account()));
                        guard.admitted = admitted.take();
                        previous = Some(retired);
                        let attempt = guard.attempt.durable_id();
                        // From the swap, this attempt's staged demands are the
                        // replacement's to sweep. Before it, none is: an End
                        // the retiring view swept would consume an id this
                        // attempt's abort must still undo.
                        ctx.coverage.mark_rebaseline_cut(attempt);
                        #[cfg(test)]
                        tests::panic_after_swap_if_armed();
                        for scope in omitted.iter().chain(selection_resets.keys()) {
                            ctx.control.raise_scope_fence(scope);
                        }
                        for (scope, epoch) in &selection_resets {
                            if ctx.cursors.lifecycle_epoch(scope) == *epoch {
                                ctx.coverage
                                    .fence_staged_rebaseline_cutover(attempt, scope, true);
                            }
                        }
                        // Only replacement cursors and cursorless scopes handed
                        // to replacement establishment can confirm by a later
                        // row write. Carried cursors still describe the old row.
                        for scope in &guard.admitted {
                            ctx.coverage
                                .fence_staged_rebaseline_cutover(attempt, scope, false);
                        }
                        for (scope, epoch, fence) in &mut deferred_walks {
                            if ctx.cursors.lifecycle_epoch(scope) == *epoch
                                && let Some(cut) = ctx
                                    .coverage
                                    .fence_staged_rebaseline_cutover(attempt, scope, false)
                            {
                                *fence = cut;
                            }
                        }
                        for (scope, epoch, ..) in &staged_waits {
                            if ctx.cursors.lifecycle_epoch(scope) == *epoch {
                                ctx.coverage
                                    .fence_staged_rebaseline_cutover(attempt, scope, false);
                            }
                        }
                        // Every scope an earlier discovery bound that this
                        // one makes authoritatively absent is gone exactly as
                        // a targeted cut makes it gone: epoch (revoking an
                        // establishment or deferred work in flight, cursorless
                        // ones included) and fence first, unconditionally;
                        // then its both-lane purge registered in the same
                        // critical section, and the scope barred. A
                        // `reset_scope_for_disable` would keep its backfill
                        // and completion marker, so a creation after the
                        // marker could resume a walk the consumer's projection
                        // no longer holds. The registry swap above already
                        // dropped any cursor: an absent scope is not staged.
                        let (absent, retired) =
                            ctx.delivery
                                .cutover_topology(evidence.clone(), |absent| {
                                    for scope in absent {
                                        ctx.cursors.bump_lifecycle_epoch(scope);
                                        ctx.control.raise_scope_fence(scope);
                                    }
                                    // Refused only once the writer sealed
                                    // retirement admission on its way out;
                                    // a sealed writer accepts no new
                                    // topology acknowledgement, so the bar
                                    // goes unstamped and no verdict on this
                                    // marker can record the removal.
                                    match ctx.control.retire_in_cut(absent, || true) {
                                        Ok(op) => {
                                            cutover_retirement = op;
                                            true
                                        }
                                        Err(()) => false,
                                    }
                                });
                        if retired {
                            cutover_absent = absent;
                        }
                        // The rest of `vanished` is what the tail disables:
                        // its change row is condemned from here, with no
                        // purge mark, exactly as a quarantine condemns it
                        // (`SyncControl::condemn_change_exposure`), still
                        // under the registry write lock the swap holds. The
                        // tail's disable runs after the reconnect answer, so
                        // without this a row announced earlier stays in
                        // `pause` until it gets there, and one whose delete
                        // fails is announced again by the value form.
                        for scope in &vanished {
                            if !cutover_absent.contains(scope) {
                                ctx.control.condemn_change_exposure(scope);
                            }
                        }
                    },
                );
                // Before the first await after the swap, as the cut starts its
                // own. A standalone control registers nothing (`Ok(None)`):
                // the tail then purges both lanes through the writer.
                match cutover_retirement.take() {
                    Some(op) => {
                        ctx.control
                            .start_retirement(op, &cutover_absent, &crate::PurgeLane::ALL);
                    }
                    None => cutover_purge_in_tail = !cutover_absent.is_empty(),
                }
                for scope in &cutover_absent {
                    crate::multiplexer::cancel_scope_token(&ctx.scope_tokens, scope);
                }
                let previous = previous.expect("the commit hook runs once");
                drop(sealed);
                // See `reattach_watching`.
                watched = watch.and_then(|scope| {
                    let kept_carry = carried.contains(scope) && !refused.contains(scope);
                    if kept_carry || guard.admitted.contains(scope) {
                        crate::engine::supervisor::current_scope_incarnation(&ctx.cursors, scope)
                    } else {
                        None
                    }
                });
                let refused: Vec<_> = refused
                    .into_iter()
                    .filter(|scope| !selection_resets.contains_key(scope))
                    .collect();
                for scope in &refused {
                    tracing::info!(
                        target: "bifrost.sync.reopen",
                        account = ?&ctx.account_id,
                        scope = ?scope,
                        "scope retired during reopen; its staged cursor was not installed"
                    );
                }
                // A reopened mailbox name can name a different folder. Let the
                // consumer assert interest after seeing the replacement topology.
                // The topology snapshot moves in the same critical section, so
                // a view decided against the old one is refused from here on.
                viewed.scopes.clear();
                let revision = viewed.topology.revision.successor();
                viewed.topology = crate::AccountTopology {
                    revision,
                    discovered: discovered.clone(),
                    evidence,
                    vanished: vanished.clone(),
                    refused: refused.clone(),
                    skipped: next_skips.clone(),
                };
                Some((installed_generation, previous, revision))
            }
        };
        // Detach sealed the slot first: it owns the installed account's close,
        // and this attempt unwinds as an abort, its guard closing the
        // replacement. The rollback of its provisional rows is a writer
        // request, so it is best-effort once detach has stopped the writer.
        let Some((installed_generation, previous, revision)) = cutover else {
            unwind_replacement_subscriptions(ctx.slot, next.as_ref(), &mut guard, pacing).await;
            rollback_reattach_inserts(ctx, &mut guard).await;
            return Err(Error::ShuttingDown);
        };
        // An enterprise user expects priority and bandwidth policy changes
        // made during reconnect to carry over to the replacement. Requests
        // admitted between the swap and these setters use the earlier policy.
        // Run provider code outside the cutover locks. The cap's write
        // authority is checked inside the budget, so a detached attempt
        // cannot overwrite a fresh attachment's policy.
        if !ctx.shutdown.is_cancelled() {
            for (name, apply) in [
                ("priority", crate::SyncControl::apply_priority_to as fn(&crate::SyncControl, &dyn Account)),
                ("bandwidth cap", crate::SyncControl::apply_bandwidth_cap_to),
            ] {
                if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    apply(&ctx.control, next.as_ref());
                }))
                .is_err()
                {
                    tracing::warn!(
                        target: "bifrost.sync.reopen",
                        account = ?&ctx.account_id,
                        control = name,
                        "the replacement's control setter panicked at cutover"
                    );
                }
            }
        }
        // The restart belongs to the installed generation, even if the
        // caller drops reattach before its asynchronous cleanup finishes.
        for (scope, epoch) in selection_resets {
            if ctx.cursors.lifecycle_epoch(&scope) == epoch {
                ctx.deferred_repairs.park_until_run(
                    scope,
                    epoch,
                    Some(installed_generation),
                    crate::engine::recovery::ScopeRepair::Restart,
                    ctx.slot,
                );
            }
        }
        drop(selection_owners);
        {
            let mut capabilities = match ctx.capabilities.write() {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };
            // A mail user expects account affordances to follow renegotiation.
            // Only committed cutover has both authoritative snapshots.
            let delta = bifrost_types::CapabilityDelta::between(&capabilities, &next_capabilities);
            *capabilities = next_capabilities;
            if !delta.is_empty() {
                ctx.control
                    .publish_control(AccountControl::CapabilitiesChanged(delta));
            }
        }
        // The commit exit of the replacement-subscription guard. The registry
        // is handed CLONES while the guard keeps the originals, and the guard
        // lets go only once `replace` has accepted them, so at no instant -
        // across an await, a drop, or a panic anywhere in the cutover above -
        // is a replacement handle held by neither.
        //
        // Sealed against detach like every registry write (see
        // `SubscriptionRegistry::replace`). A refusal means detach cancelled the
        // slot after this reattach's last shutdown check and has taken, or will
        // take, the registry: the replacement's handles are live on the account
        // that just became current and nothing will ever hold them. The guard
        // still owns them, so a drop from here on still deletes them; the unwind
        // that settles them runs at the end, after every step that publishes the
        // cutover. The carried orphans name the PREVIOUS connection's handles and
        // are dropped as detach drops stranded records, which its own take logs.
        //
        // Accepted inconsistency (ruled 2026-10-04): plain detach deliberately
        // leaves server-side subscriptions alive for queue-for-later delivery,
        // and this race deletes the consumer's. It differs only for a provider
        // whose subscription outlives `Account::close()` (Graph's close deletes
        // its webhook rows, JMAP and IMAP push die with the connection), and
        // the alternative is live subscriptions no handle anywhere names: the
        // old handles were already torn down above. The reattach still returns
        // `Ok`, since the swap committed before detach ended the account.
        let installed_subscriptions: Vec<RegisteredSubscription> = guard
            .live
            .iter()
            .cloned()
            .chain(carried_unconfirmed)
            .collect();
        let refused_install =
            match ctx
                .subscriptions
                .replace(installed_subscriptions, &asked, &newly_owed)
            {
                Ok(()) => {
                    ctx.subscriptions.note_push_refusals(
                        guard.push_refused.iter().filter_map(|scope| {
                            Some((scope.clone(), ctx.cursors.push_incarnation(scope)?))
                        }),
                    );
                    drop(guard.disarm());
                    // Armed here, as the registry accepts the debt and before
                    // any await of the cutover tail, so a public reattach
                    // future dropped after the commit cannot strand it.
                    let mut batches = Vec::new();
                    if !newly_owed.is_empty()
                        && let Some(not_before) = owed_not_before
                    {
                        batches.push(super::readmit::Batch::owed(not_before));
                    }
                    if let Some((scopes, not_before)) = retry_held.take() {
                        batches.push(super::readmit::Batch::retry(scopes, not_before));
                    }
                    // RECREATE and RETRY run serially. An unanswered RECREATE
                    // skips RETRY, so the first batch always owns the one
                    // timed-out ask, if any. The guard still owns its answer.
                    if let Some(batch) = batches.first_mut() {
                        batch.late_hold = guard.asks.first_mut().and_then(super::ask::PushAsk::take_late_hold);
                    }
                    super::readmit::arm(ctx.slot, installed_generation, batches);
                    0
                }
                Err(refused) => {
                    // Detach owns the slot: nobody is left to warn.
                    degraded = false;
                    // Every desired record is a clone of one the guard still owns.
                    // The carried orphans are not counted in the registry's
                    // stranded tally: each is a clone of a row the refused
                    // `replace` left in place, so a `detach_with_teardown` takes
                    // and retries the original.
                    refused.iter().filter(|record| !record.desired()).count()
                }
            };
        // Past the swap: an ask this attempt stopped waiting for runs on the
        // installed account, which nothing here closes. Its late handle is
        // deleted there, never adopted.
        guard.release_installed_asks();
        // The replacement open's skip lane supersedes the previous
        // one: a healed namespace disappears from it, a still-degraded
        // one reappears with a fresh classification.
        log_open_skips(&ctx.account_id, &next_skips, "reopen");
        {
            let mut skips = ctx
                .open_skips
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            *skips = next_skips;
        }
        let retiring_generation = previous.generation();
        ctx.account_generation_tx.send_replace(installed_generation);
        // Every committed replacement, not only one whose capabilities moved:
        // the cutover cleared the view, and a user keeping a folder open
        // through a reconnect expects it to keep refreshing, which needs the
        // consumer to assert the view again against this topology. The
        // snapshot was installed under the view lock above, so `topology()`
        // already answers this revision.
        ctx.control
            .publish_control(AccountControl::Replaced(revision));
        if degraded {
            let warning = bifrost_types::Warning::user_safe(
                bifrost_types::WarningKind::Engine(bifrost_types::EngineNotice::PushDegraded {
                    lane: None,
                }),
                "push could not be restored after reconnecting; polling continues",
            );
            crate::engine::recovery::broadcast_warning(
                &ctx.delivery,
                None,
                match degraded_error {
                    Some(error) => warning.with_error(error),
                    None => warning,
                },
            );
        }

        // The replacement now owns these scopes. Users keep their last
        // committed listing while capacity is scarce. The retry can resume
        // a stored position and owns no establishment resources while parked.
        // A reader wait resumes the walk's row (inheriting an unserved
        // restart still pending for the scope), and a purge wait is the
        // restart its record owes. Each is published only while the scope is
        // still at the epoch it was staged under and still cursorless.
        for (scope, epoch, owner, wait) in staged_waits {
            drop(owner);
            if ctx.cursors.lifecycle_epoch(&scope) != epoch
                || ctx.cursors.snapshot(&scope).is_some()
            {
                continue;
            }
            match wait {
                StagedWait::Capacity => ctx.deferred_repairs.park_capacity(
                    scope,
                    epoch,
                    Some(installed_generation),
                    crate::engine::recovery::ScopeRepair::Resume,
                    ctx.slot,
                ),
                StagedWait::Reader => ctx.deferred_repairs.park_reader(
                    scope,
                    epoch,
                    crate::engine::recovery::ScopeRepair::Resume,
                    true,
                    Some(installed_generation),
                    ctx.slot,
                ),
                StagedWait::Purge => ctx.deferred_repairs.park_capacity(
                    scope,
                    epoch,
                    Some(installed_generation),
                    crate::engine::recovery::ScopeRepair::Restart,
                    ctx.slot,
                ),
            }
        }
        // Discovery revalidations, owed to the incarnation just installed and
        // runnable once the scope's deletions have cleared. Still under the
        // reopen lock, so no deletion handler has run since the swap. A scope
        // discovery skipped for a pending mark is among them: its mark was
        // pending at the snapshot or taken after it.
        for scope in visited {
            if deletion_seen.touched_since(&scope, &ctx.pending_deletions) {
                ctx.pending_deletions
                    .owe_revalidation(scope, installed_generation);
            }
        }

        // Past the last abort point, so the rows this reattach inserted are now
        // ordinary durable state. Leaving them marked provisional would let a
        // LATER reattach's abort delete cursors belonging to this one, which
        // succeeded. Deliberately after the generation bump: this is a channel
        // send, and the lifecycle reader is waiting on that watch to resubscribe
        // to the replacement handle - no await belongs between the topology swap
        // and the bump that publishes it.
        //
        // Only the scopes the cutover installed (`guard.admitted`) are
        // promoted; the commit deletes every other row this attempt owns, so
        // it never promotes a cursor of a deleted or quarantined scope.
        if !deferred_walks.is_empty()
            && let Some(slot) = ctx.slot.self_ref.upgrade()
        {
            let fallback: Vec<_> = deferred_walks
                .iter()
                .cloned()
                .map(|(scope, epoch, fence)| crate::engine::DeferredInventory {
                    lane_generations: crate::ScopeGenerations::default(),
                    kind: crate::engine::DeferredKind::Start(scope),
                    fence,
                    epoch,
                })
                .collect();
            guard.deferred_start = Some(Box::new(move || {
                spawn_committed_walks(&slot, fallback, installed_generation);
            }));
        }
        Ok((Restarted { generation: installed_generation, watched },
            retiring_generation, refused_install, deferred_walks, cutover_absent,
            cutover_purge_in_tail, vanished, held_owners))
    }
    .await;

    let error = match result {
        Ok((
            installed,
            retiring_generation,
            refused_install,
            deferred_walks,
            cutover_absent,
            cutover_purge_in_tail,
            vanished,
            held_owners,
        )) => {
            // The swap and this handoff run in the same poll. Once users see
            // the replacement, dropping reconnect must leave its retirement
            // and fence-moving resets owned by the engine.
            let slot = ctx.slot.self_ref.upgrade().expect("live account slot");
            let writer = ctx.writer.clone();
            let lock = lock.take().expect("reattach owns reopen lock");
            let mut pacing = std::mem::take(pacing);
            let (answer, ready) = tokio::sync::oneshot::channel();
            let installed_generation = installed.generation;
            let tail = tokio::spawn(tracing::Instrument::in_current_span(
                bifrost_types::TraceContext::capture(async move {
                    let _lock = lock;
                    let _activity = activity;
                    let _held_owners = held_owners;
                    let weak = writer.weak_for_cutover();
                    commit_reattach_inserts(&slot.recovery(&writer), &mut guard).await;
                    guard.release_writer();
                    drop(writer);
                    retire_previous_account(
                        &slot,
                        next.as_ref(),
                        &mut guard,
                        &mut pacing,
                        retiring_generation,
                        refused_install,
                    )
                    .await;

                    // A late activation reconciles the evidence installed when
                    // the writer runs it, just like a topology acknowledgement.
                    if let Err(error) = weak.activate_after_cutover(&slot).await
                        && !matches!(error, Error::ShuttingDown)
                    {
                        tracing::warn!(
                            target: "bifrost.sync.reopen",
                            account = ?slot.account_id,
                            error = %error,
                            "could not record the replacement discovery's rebaseline children"
                        );
                    }

                    // The walks deferred behind the marker, now that the commit has
                    // ordered every provisional verdict this attempt owed: each item
                    // rereads its lane under its owner before walking. A scope retired
                    // since its staging, or installed by another path, is skipped.
                    guard.deferred_start = None;
                    let walks: Vec<_> = deferred_walks
                        .into_iter()
                        .filter(|(scope, epoch, _)| {
                            slot.cursors.lifecycle_epoch(scope) == *epoch
                                && slot.cursors.snapshot(scope).is_none()
                        })
                        .map(|(scope, epoch, fence)| crate::engine::DeferredInventory {
                            lane_generations: crate::ScopeGenerations::default(),
                            kind: crate::engine::DeferredKind::Start(scope),
                            fence,
                            epoch,
                        })
                        .collect();
                    spawn_committed_walks(&slot, walks, installed_generation);

                    drop(guard);
                    let _ = answer.send(pacing);

                    // Only standalone controls purge proven absences here. The
                    // normal cutover registered their two-lane purge at the swap.
                    use crate::engine::writer::ScopeReset;
                    let disabled = vanished
                        .into_iter()
                        .filter(|scope| !cutover_absent.contains(scope))
                        .map(|scope| (scope, ScopeReset::Disable));
                    let deleted = cutover_absent
                        .iter()
                        .filter(|_| cutover_purge_in_tail)
                        .cloned()
                        .map(|scope| (scope, ScopeReset::Deletion));
                    for (scope, kind) in deleted.chain(disabled) {
                        match weak.reset_after_cutover(&slot, scope.clone(), kind).await {
                            Ok(Ok(())) => {}
                            Err(_) => break,
                            Ok(Err(error)) => tracing::warn!(
                                target: "bifrost.sync.reopen",
                                account = ?slot.account_id,
                                scope = ?scope,
                                error = %error,
                                "failed to reset a vanished scope after reconnect"
                            ),
                        }
                    }
                }),
            ));
            return Ok(CommittedReattach {
                installed,
                ready,
                tail,
            });
        }
        Err(error) => error,
    };

    if let Error::Account(account_error) | Error::EstablishCursorTerminated(account_error) = &error
        && !pacing.observed
        && abort_phase != Some(AbortPhase::OldPushTeardown)
    {
        pacing.observe(ctx, account_error);
    }
    let deadline = guard
        .close_owed(
            ctx.close_wait,
            "replacement account close failed while unwinding reopen",
        )
        .await;
    pacing.local_deadline = pacing.local_deadline.max(deadline);
    Err(ReattachFailure {
        error,
        phase: abort_phase,
    })
}

// Retirement needs no writer. Close the previous connection before
// activation and resets, even when the checkpoint store has stalled.
async fn retire_previous_account(
    slot: &AccountSlot,
    next: &dyn Account,
    guard: &mut ReattachGuard,
    pacing: &mut RepairPacing,
    retiring_generation: crate::types::AccountGeneration,
    refused_install: usize,
) {
    // A refused registry install leaves the replacement handles in the
    // guard. Tear them down after publishing the committed replacement.
    if !guard.live.is_empty() || refused_install > 0 {
        tracing::warn!(
            target: "bifrost.sync.reopen",
            account = ?slot.account_id,
            handles = guard.live.len(),
            carried_orphans = refused_install,
            "slot detached during reattach; tearing down the replacement's push subscriptions"
        );
    }
    unwind_replacement_subscriptions(slot, next, guard, pacing).await;

    let mut retired = slot.push_retired_tx.subscribe();
    let drained = async {
        while *retired.borrow_and_update() <= retiring_generation {
            if retired.changed().await.is_err() {
                break;
            }
        }
    };
    if tokio::time::timeout(slot.push_drain_wait, drained)
        .await
        .is_err()
    {
        tracing::warn!(
            target: "bifrost.sync.recovery",
            account = ?slot.account_id,
            retiring_generation = ?retiring_generation,
            "push lanes did not drain within the bound; closing the old account anyway"
        );
    }
    let deadline = guard
        .close_owed(slot.close_wait, "old account close failed during reopen")
        .await;
    pacing.local_deadline = pacing.local_deadline.max(deadline);
}

fn spawn_committed_walks(
    slot: &Arc<AccountSlot>,
    walks: Vec<crate::engine::DeferredInventory>,
    generation: crate::types::AccountGeneration,
) {
    let sealed = slot
        .cutover_sealed
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if !*sealed && !walks.is_empty() {
        crate::engine::attach::spawn_deferred_walks(slot, walks, generation);
    }
}

pub(in crate::engine) fn accepted_push_scopes(
    result: &bifrost_types::PushSubscription,
) -> Vec<CursorScope> {
    result
        .outcomes()
        .succeeded()
        .iter()
        .map(|success| success.output.clone())
        .collect()
}

/// Split the consumer's push intent into a reopen's two asks, each limited to
/// scopes eligible in the replacement. RECREATE is every scope a `desired` row
/// holds as accepted, in row order (first occurrence), the
/// coverage the user had; an orphan's scopes are not coverage, and a `desired`
/// row stays one whatever its teardown state, since an earlier aborted
/// attempt may have torn its handle down already. The registry's owed coverage
/// (scopes an earlier degraded reopen committed without restoring) follows the
/// rows in its own order: still coverage the user had, behind coverage that is
/// live now. RETRY is the rest of the intent, in first-request order.
fn push_asks(
    rows: &[RegisteredSubscription],
    owed: &[CursorScope],
    intent: &[CursorScope],
    discovered: &HashSet<CursorScope>,
) -> (Vec<CursorScope>, Vec<CursorScope>) {
    let mut recreate: Vec<CursorScope> = Vec::new();
    for scope in rows
        .iter()
        .filter(|row| row.desired())
        .flat_map(|row| row.scopes.iter())
        .chain(owed)
    {
        if discovered.contains(scope) && !recreate.contains(scope) {
            recreate.push(scope.clone());
        }
    }
    let retry = intent
        .iter()
        .filter(|scope| discovered.contains(*scope) && !recreate.contains(*scope))
        .cloned()
        .collect();
    (recreate, retry)
}

/// How a reattach's bounded wait on one replacement push ask ended.
enum AskOutcome {
    /// The ask answered in time; a handle it returned is already the guard's.
    /// The deadline is the latest hold a refusal recorded, anchored when the
    /// ask task observed it.
    Answered(Result<(), AccountError>, Option<tokio::time::Instant>),
    /// No answer to use: the ask did not answer within the close budget (or
    /// the wait ended on detach) and stays with the guard, its provider call
    /// panicked, or it never started behind an earlier ask.
    Stalled(crate::PushAskStall),
}

/// Ask the replacement for push on `scopes`, waiting at most the close budget.
///
/// The guard owns the ask from its spawn, in the same synchronous step, so a
/// drop of this future mid-wait leaves it with the guard's retirement, which
/// closes the replacement only after the ask settled. An answer taken in time
/// hands its handle to the guard in the same poll, carrying the debt unit the
/// ask's own unit converted into when it answered.
async fn ask_replacement(
    ctx: &RecoveryContext<'_>,
    guard: &mut ReattachGuard,
    next: &Arc<dyn Account>,
    scopes: &[CursorScope],
) -> AskOutcome {
    // Admitted like the consumer's `subscribe_push`: refused while a hold is
    // pending on a key the REPLACEMENT declares for this registration (it is
    // the issuer, so its routing decides what the ask spends). Repair pacing
    // waited only the scope keys and the account-wide hold before the
    // replacement opened, so a budget held since then by a sibling account,
    // this account's polling or a late refusal is read here, and the ask is
    // not sent into it. Computed before admission so only the synchronous
    // bucket lookup runs under the admission lock.
    let declared = crate::throttle::declared_keys(
        next.as_ref(),
        &ctx.account_id,
        bifrost_types::ThrottleWork::PushRegistration(scopes),
    );
    let ask = match super::ask::PushAsk::spawn_unless_held(
        &guard.ask_ctx,
        Arc::clone(next),
        scopes.to_vec(),
        || crate::throttle::throttle_wait(&ctx.throttles, &ctx.account_id, &declared),
    ) {
        Ok(ask) => ask,
        Err(crate::push::subscription::NotAdmitted::Busy) => {
            return AskOutcome::Stalled(crate::PushAskStall::Backpressure);
        }
        Err(crate::push::subscription::NotAdmitted::Held(wait)) => {
            return AskOutcome::Stalled(crate::PushAskStall::Held { wait });
        }
    };
    guard.asks.push(ask);
    let waited = guard
        .asks
        .last_mut()
        .expect("the ask was just pushed")
        .wait(ctx.close_wait, &ctx.shutdown)
        .await;
    match waited {
        super::ask::Waited::Answered(answer) => {
            drop(guard.asks.pop());
            let hold = answer.hold();
            let result = answer.take();
            AskOutcome::Answered(
                result.map(|result| {
                    guard
                        .push_refused
                        .extend(super::readmit::suppressed_scopes(scopes, &result).cloned());
                    if let Some(handle) = result.handle().cloned() {
                        guard.adopt(RegisteredSubscription {
                            handle,
                            scopes: accepted_push_scopes(&result),
                            state: crate::push::subscription::SubscriptionState::Live,
                        });
                    }
                }),
                hold,
            )
        }
        super::ask::Waited::Unanswered => AskOutcome::Stalled(crate::PushAskStall::TimedOut),
        super::ask::Waited::Lost => {
            drop(guard.asks.pop());
            AskOutcome::Stalled(crate::PushAskStall::Panicked)
        }
    }
}

/// Restart the whole account with exponential backoff and a retry
/// budget. After three consecutive failed attempts - a `factory.open`
/// failure or a replacement that could not be swapped in, an old-side push
/// teardown failure included - the account is paused with
/// `PauseReason::RetryBudgetExhausted`. The final attempt runs under
/// `RecreateFault::Degrade`, so a push fault on its recreate ask does not by
/// itself fail it: it commits with push polled. A push refusal naming a server
/// wait degrades on every attempt and never reaches pacing; a pacing wait that
/// exhausts its allowance on other holds, or any other abort, can still pause.
/// Its final error preserves terminal
/// and existing operator-attention classifications; retry, reconcile, and
/// other engine-action classifications become operator attention because no
/// automatic action remains.
///
/// Returns the generation of the replacement it swapped in, read under the
/// reopen guard its cutover ran under. `None` covers the exhausted budget (the
/// account is now paused), a stale request, a detach, and shutdown. Every
/// give-up rechecks staleness under the reopen lock first, so a request whose
/// account was replaced while it waited or retried declines without pausing
/// the replacement; a caller
/// must not run follow-up repairs against an account that did not restart.
/// A caller that retakes the reopen lock later compares the current
/// generation with this one: a later replacement (another directive's restart,
/// a deferred walk's inline recovery) owns the account by then, whether or not
/// the request was stamped.
pub(in crate::engine) async fn restart_account(
    ctx: &RecoveryContext<'_>,
) -> Option<crate::types::AccountGeneration> {
    restart_account_watching(ctx, None)
        .await
        .map(|restarted| restarted.generation)
}

/// An account restart that installed its replacement.
pub(in crate::engine) struct Restarted {
    /// The generation the restart installed, read under its cutover's guard.
    pub(in crate::engine) generation: crate::types::AccountGeneration,
    /// Incarnation of the watched scope carried or established by this cutover.
    pub(in crate::engine) watched: Option<crate::cursor::ScopeIncarnation>,
}

/// [`restart_account`], reporting the cutover's disposition of `watch`.
pub(in crate::engine) async fn restart_account_watching(
    ctx: &RecoveryContext<'_>,
    watch: Option<&CursorScope>,
) -> Option<Restarted> {
    let restarted = restart_account_attempts(ctx, watch).await;
    crate::telemetry::reopened(if restarted.is_some() {
        "installed"
    } else {
        "not_installed"
    });
    restarted
}

async fn restart_account_attempts(
    ctx: &RecoveryContext<'_>,
    watch: Option<&CursorScope>,
) -> Option<Restarted> {
    let mut backoff = crate::backoff::ReconnectBackoff::new(REOPEN_BACKOFF);
    let mut last_error: Option<(AccountError, RestartExhaustion)> = None;
    let mut attempt = 0;
    let mut pacing = RepairPacing::default();
    // The incarnation this request is against: its stamp, or for an
    // unstamped request the one installed when the listener took it on. Only
    // a successful cutover of this function's own attempts changes the
    // generation, and that returns at once, so a later change means another
    // replacement (an explicit reattach, another directive's restart) owns
    // the account and this request is satisfied rather than failed.
    let baseline = ctx
        .expected_generation
        .unwrap_or_else(|| ctx.current.load().generation());
    // A replacement already installed since the baseline declines the request
    // before it waits on anything: a stale request must not wait out a pause,
    // a backoff or a throttle hold on the serial listener. Read without the
    // reopen lock, which is sound for a decline only: the generation never
    // returns to the baseline once it moves, so a stale read stays stale.
    // Only the generation is read here; the attribution and presence checks
    // are not monotone (`ScopePresence::Absent` can become satisfied again)
    // and stay under the lock below. A supersession landing while a wait is
    // running ends that wait too: every wait before the lock is raced
    // against it through `unless_replaced`.
    let replaced = || ctx.current.load().generation() != baseline;
    'restart: while attempt < REOPEN_RETRY_BUDGET.0 {
        if replaced() {
            return None;
        }
        // A consumer pause is a quiescence boundary. Keep this recovery
        // request queued until resume instead of opening a replacement while
        // the account has promised to be idle. A replacement installed
        // during the pause declines it: the pause stays in force, and resume
        // does not carry a restart of an incarnation that is gone.
        if !unless_replaced(ctx, baseline, ctx.control.wait_until_running(&ctx.shutdown)).await? {
            return None;
        }
        if attempt > 0 && pacing.local_deadline.is_none() {
            let sleep_for = backoff.record_failure(crate::backoff::jitter_seed());
            if !unless_replaced(
                ctx,
                baseline,
                sleep_unless_shutdown(sleep_for, &ctx.shutdown),
            )
            .await?
            {
                return None;
            }
        }
        if replaced() {
            return None;
        }
        if let Err(error) = unless_replaced(ctx, baseline, pacing.wait(ctx, None, None)).await? {
            if matches!(error, Error::WaitBudgetExhausted) {
                give_up(ctx, baseline, GiveUp::WaitBudget).await;
            }
            return None;
        }
        let Some(activity) = ctx.control.begin_activity() else {
            continue;
        };
        let mut boundary = ctx.control.drive_boundary();
        if boundary.peek() != BoundaryRequest::Run {
            continue 'restart;
        }
        // Queued here, the restart can see another cutover take the lock
        // first, swap and publish, then run its tail with the lock still
        // held; the race declines as soon as the publication lands.
        let locking = async {
            tokio::select! {
                biased;
                () = ctx.shutdown.cancelled() => None,
                _ = boundary.changed() => Some(None),
                guard = Arc::clone(&ctx.reopen_lock).lock_owned() => Some(Some(guard)),
            }
        };
        let reopen_guard = match unless_replaced(ctx, baseline, locking).await? {
            None => return None,
            Some(None) => continue 'restart,
            Some(Some(guard)) => guard,
        };
        // A failure attributed to a scope lifecycle that has since ended (a
        // deferred walk whose scope was deleted or quarantined) must not
        // replace the account: the replacement would rediscover the scope.
        if superseded(ctx, baseline) {
            return None;
        }
        let gate = crate::engine::drive_start::DriveStart {
            current: &ctx.current,
            control: &ctx.control,
            scheduler: &ctx.scheduler,
            throttles: &ctx.throttles,
            account_id: &ctx.account_id,
            shutdown: &ctx.shutdown,
        };
        // The reopen lock is another internal wait. Release every owner before
        // paying a hold; the next pass charges it to RepairPacing's allowance.
        if !pacing.pending_wait(ctx, None, None).is_zero() {
            drop(reopen_guard);
            drop(activity);
            continue;
        }
        // Every recovery path orders reopen lock before scheduler budget.
        // Taking a permit first can deadlock against a scoped repair that
        // owns this lock and is queued for that same one-permit budget.
        let admitted = match gate
            .admit_recovery(crate::scheduler::WorkKind::Sync, None, |_| {
                pacing.failed_keys.clone()
            })
            .await
        {
            Ok(admitted) => admitted,
            Err(crate::engine::drive_start::StartRefused::ShuttingDown) => return None,
            Err(_) => {
                drop(reopen_guard);
                drop(activity);
                continue;
            }
        };
        drop(activity);
        let crate::engine::drive_start::RecoveryAdmission { activity, permit } = admitted;
        // The previous attempt's holds have been paid. Failures from this
        // open start a new local deadline set, including a hintless failure.
        pacing.local_deadline = None;
        pacing.observed = false;
        let opened = open_replacement_admitted(ctx, reopen_guard, activity).await;
        drop(permit);
        match opened {
            // A pause won the race between the wait above and the activity
            // registration, and nothing was opened. Loop back through the
            // boundary wait instead of spending an attempt on it.
            Err(ReplacementOpen::Paused) => continue,
            // The slot is being torn down. Nothing to restart, and the
            // replacement (if one was opened at all) has already been closed.
            Err(ReplacementOpen::Detached) => return None,
            // Only `open_replacement`'s own lock wait answers `Busy`; the
            // restart took the lock above and opens through the admitted path.
            Err(ReplacementOpen::Busy) => {
                unreachable!("an admitted open holds the reopen lock already")
            }
            Ok((reopen_guard, activity, next)) => {
                let mut reopen_guard = Some(reopen_guard);
                // The last budgeted attempt does not let a push fault on
                // the recreate ask pause the account; see `RecreateFault`.
                let on_recreate_fault = if attempt.saturating_add(1) >= REOPEN_RETRY_BUDGET.0 {
                    RecreateFault::Degrade
                } else {
                    RecreateFault::Abort
                };
                match reattach_phased(
                    ctx,
                    &mut reopen_guard,
                    activity,
                    next,
                    &mut pacing,
                    on_recreate_fault,
                    watch,
                )
                .await
                {
                    Ok(committed) => {
                        tokio::select! {
                            biased;
                            () = ctx.shutdown.cancelled() => return None,
                            outcome = committed.tail => {
                                if let Err(error) = outcome {
                                    tracing::error!(account = ?ctx.account_id, %error, "committed reconnect tail failed");
                                }
                            }
                        }
                        return Some(committed.installed);
                    }
                    // Keep any pacing hold and report exhaustion against the
                    // step that blocked the swap. An enterprise operator needs
                    // to know whether to investigate the replacement's folder
                    // and membership listing or the provider's push service.
                    Err(ReattachFailure {
                        error,
                        phase: Some(phase),
                    }) => {
                        tracing::warn!(
                            target: "bifrost.sync.changes",
                            account = ?&ctx.account_id,
                            attempt,
                            phase = ?phase,
                            error = %error,
                            "RestartAccount: a reattach step blocked the replacement"
                        );
                        let exhaustion = RestartExhaustion::of(phase);
                        last_error = Some(match error {
                            // The provider's own refusal: kept, so a terminal
                            // or operator-attention verdict survives as
                            // authored.
                            Error::Account(error) => (error, exhaustion),
                            _ => (exhaustion.error(), exhaustion),
                        });
                        attempt = attempt.saturating_add(1);
                    }
                    Err(ReattachFailure {
                        error: Error::Account(error) | Error::EstablishCursorTerminated(error),
                        phase: None,
                    }) => {
                        tracing::warn!(
                            target: "bifrost.sync.changes",
                            account = ?&ctx.account_id,
                            attempt,
                            kind = ?error.kind(),
                            message_key = error.message_key(),
                            "RestartAccount: replacement attach failed"
                        );
                        last_error = Some((error, RestartExhaustion::ESTABLISH));
                        attempt = attempt.saturating_add(1);
                    }
                    // Detach won the cutover; the slot is going away.
                    Err(ReattachFailure {
                        error: Error::ShuttingDown,
                        ..
                    }) => return None,
                    Err(ReattachFailure {
                        error: Error::WaitBudgetExhausted,
                        ..
                    }) => {
                        // Still under this attempt's reopen guard.
                        if !superseded(ctx, baseline) {
                            warn_wait_budget(ctx, CursorScope::Account);
                            retain_walked_scope(ctx);
                            engine_pause(ctx, PauseReason::RetryBudgetExhausted);
                        }
                        return None;
                    }
                    Err(ReattachFailure { error, .. }) => {
                        pacing.local_deadline = None;
                        tracing::warn!(
                            target: "bifrost.sync.changes",
                            account = ?&ctx.account_id,
                            attempt,
                            error = %error,
                            "RestartAccount: replacement attach failed"
                        );
                        // An operator needs to investigate local sync storage
                        // when it blocks a reconnect.
                        let exhaustion = if matches!(error, Error::CheckpointStore(_)) {
                            RestartExhaustion::CHECKPOINT_STORE
                        } else {
                            RestartExhaustion::ESTABLISH
                        };
                        last_error = Some((exhaustion.error(), exhaustion));
                        attempt = attempt.saturating_add(1);
                    }
                }
            }
            Err(ReplacementOpen::Failed(err)) => {
                tracing::warn!(
                    target: "bifrost.sync.changes",
                    account = ?&ctx.account_id,
                    attempt,
                    kind = ?err.kind(),
                    message_key = err.message_key(),
                    "RestartAccount: factory.open failed"
                );
                pacing.failed_keys.clear();
                pacing.observe(ctx, &err);
                last_error = Some((err, RestartExhaustion::OPEN));
                attempt = attempt.saturating_add(1);
            }
        }
    }
    // Account-wide budget exhausted: the retry and engine-action classes no
    // longer describe work the engine will perform. Preserve terminal and
    // existing operator-attention errors, and classify every other last error
    // as operator attention before pausing all scopes with the account.
    give_up(ctx, baseline, GiveUp::RetryBudget(last_error)).await;
    None
}

/// The restart's request no longer names the installed account or a live
/// scope lifecycle. Called under the reopen lock, which every cutover holds,
/// so the generation read cannot straddle a swap. A scope retirement does not
/// take that lock; one landing between this check and the effect it guards is
/// the same residual every stale check under the lock carries.
fn superseded(ctx: &RecoveryContext<'_>, baseline: crate::types::AccountGeneration) -> bool {
    let replaced = ctx.current.load().generation() != baseline;
    if replaced {
        tracing::debug!(
            target: "bifrost.sync.recovery",
            account = ?&ctx.account_id,
            "declining account restart: another replacement owns the account"
        );
    }
    replaced
        || stale_generation(ctx)
        || stale_attribution(ctx, &bifrost_types::EngineDirective::RestartAccount)
}

/// Run `wait` unless another replacement takes the account off `baseline`
/// first, in which case the wait is dropped and `None` returned. Every wait
/// it wraps is cancel-safe here: a dropped wait owns nothing shared, and the
/// restart that dropped it ends, discarding its pacing state.
///
/// Woken by the account generation's publication, which the cutover sends
/// after its swap with no await between them, and decided by the installed
/// generation, not the published one: an unstamped baseline sampled between
/// a swap and its publication already names the new incarnation, and the
/// published value would still read as moved. The check runs before the
/// first await, so a swap that preceded the subscription is not missed.
/// Residual: a panic unwinding between the swap and the publication leaves a
/// waiter that already checked unwoken; a timed wait still ends on its clock,
/// but the pause wait stays parked until resume, shutdown or a later
/// publication.
async fn unless_replaced<F: std::future::Future>(
    ctx: &RecoveryContext<'_>,
    baseline: crate::types::AccountGeneration,
    wait: F,
) -> Option<F::Output> {
    let mut published = ctx.account_generation_tx.subscribe();
    let lands = async {
        if published
            .wait_for(|_| ctx.current.load().generation() != baseline)
            .await
            .is_err()
        {
            // The slot owns the sender for as long as a restart can run.
            std::future::pending::<()>().await;
        }
    };
    tokio::select! {
        biased;
        () = lands => None,
        output = wait => Some(output),
    }
}

/// Give up a restart whose wait allowance or retry budget ran out: report the
/// exhaustion and pause the account, unless the request has been superseded
/// meanwhile, in which case the account that replaced it is left running. The
/// check and every effect run under the reopen lock, so no replacement lands
/// between them. A request that became stale is a request the engine no
/// longer owes, not a failure the user needs to resume from.
async fn give_up(
    ctx: &RecoveryContext<'_>,
    baseline: crate::types::AccountGeneration,
    why: GiveUp,
) {
    let locking = async {
        tokio::select! {
            biased;
            () = ctx.shutdown.cancelled() => None,
            guard = ctx.reopen_lock.lock() => Some(guard),
        }
    };
    // A replacement holding the lock ahead of this give-up declines it as
    // soon as it publishes, rather than after its tail releases the lock.
    let Some(Some(_reopen_guard)) = unless_replaced(ctx, baseline, locking).await else {
        return;
    };
    if superseded(ctx, baseline) {
        return;
    }
    match why {
        GiveUp::RetryBudget(None) => {}
        GiveUp::RetryBudget(Some((err, exhaustion))) => broadcast_terminated(
            &ctx.delivery,
            EventScope::Account,
            crate::engine_errors::recovery_exhaustion_error_as(
                err,
                CursorScope::Account,
                exhaustion.operation,
                exhaustion.reason,
            ),
        ),
        GiveUp::WaitBudget => warn_wait_budget(ctx, CursorScope::Account),
    }
    // A deferred walk's restart keeps its cursorless scope for resume; see
    // `retain_walked_scope`.
    retain_walked_scope(ctx);
    engine_pause(ctx, PauseReason::RetryBudgetExhausted);
}

/// Why [`restart_account`] is giving up.
enum GiveUp {
    /// A pacing wait exhausted its allowance before the next attempt.
    WaitBudget,
    /// Every budgeted attempt failed; the last failure, when there was one,
    /// with the terms its exhaustion is reported in.
    RetryBudget(Option<(AccountError, RestartExhaustion)>),
}

/// The operation and operator reason a restart's exhaustion names when its
/// last failure carries no verdict of its own (a retryable or engine-action
/// error): the step that kept failing, so an operator is sent to the right
/// place. A terminal or operator-attention error is reported as authored.
#[derive(Debug, Clone)]
struct RestartExhaustion {
    operation: Option<bifrost_types::AccountOperation>,
    reason: bifrost_types::OperatorOverrideReason,
}

impl RestartExhaustion {
    // A failed factory open leaves the account disconnected. Use the same
    // operation as its timeout so the operator can investigate the connection.
    const OPEN: Self = Self {
        operation: Some(bifrost_types::AccountOperation::Discover),
        reason: bifrost_types::OperatorOverrideReason::AccountOpenRetryBudgetExhausted,
    };

    const ESTABLISH: Self = Self {
        operation: Some(bifrost_types::AccountOperation::EstablishCursor),
        reason: bifrost_types::OperatorOverrideReason::EstablishRetryBudgetExhausted,
    };

    const CHECKPOINT_STORE: Self = Self {
        operation: None,
        reason: bifrost_types::OperatorOverrideReason::CheckpointStoreRetryBudgetExhausted,
    };

    const fn of(phase: AbortPhase) -> Self {
        match phase {
            AbortPhase::Discovery => Self {
                operation: Some(bifrost_types::AccountOperation::Discover),
                reason: bifrost_types::OperatorOverrideReason::AccountDiscoveryRetryBudgetExhausted,
            },
            AbortPhase::OldPushTeardown => Self {
                operation: Some(bifrost_types::AccountOperation::PushUnsubscribe),
                reason: bifrost_types::OperatorOverrideReason::PushTeardownRetryBudgetExhausted,
            },
            AbortPhase::PushRecreate => Self {
                operation: Some(bifrost_types::AccountOperation::PushSubscribe),
                reason: bifrost_types::OperatorOverrideReason::PushRecreateRetryBudgetExhausted,
            },
        }
    }

    /// The exhaustion error itself, for a failure with no provider error.
    fn error(&self) -> AccountError {
        crate::engine_errors::exhaustion_error(
            CursorScope::Account,
            self.operation,
            self.reason.clone(),
        )
    }
}

/// The obligation a reattach stages for a cursorless scope, published after
/// its cutover under the installed generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StagedWait {
    /// The replacement declined establishment for capacity.
    Capacity,
    /// The replacement's walk reached no numbered receiver.
    Reader,
    /// The scope's row is condemned and its purge has not committed.
    Purge,
}

/// What a reattach does with one scope's establishment result.
#[derive(Debug, PartialEq, Eq)]
pub(in crate::engine) enum ReattachScopeStep {
    /// Established; stage it.
    Keep,
    /// Leave the scope out of the staged registry and carry on.
    Skip,
    /// Fail the whole reattach attempt.
    Fail,
}

/// Classify one scope's establishment during a reattach.
///
/// `Superseded` is a skip, not a failure: a reattach holds the reopen lock, so
/// the only producer of a moved fence is a provider deletion, and its queued
/// `ScopeDeleted` owns the follow-up. Failing the attempt instead would make a
/// deletion racing a reattach cost a full reattach retry, and enough of them
/// would exhaust the reopen budget and pause the account.
pub(in crate::engine) fn reattach_scope_step<T>(result: &Result<T, Error>) -> ReattachScopeStep {
    match result {
        Ok(_) => ReattachScopeStep::Keep,
        Err(Error::Superseded) => ReattachScopeStep::Skip,
        Err(Error::Account(error)) if scope_local_establish_failure(error) => {
            ReattachScopeStep::Skip
        }
        Err(_) => ReattachScopeStep::Fail,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_common::{StubAccount, StubFactory};
    use futures::FutureExt;
    use std::{cell::Cell, panic::AssertUnwindSafe, sync::atomic::Ordering};

    thread_local! {
        static PANIC_AFTER_SWAP: Cell<bool> = const { Cell::new(false) };
    }

    pub(super) fn panic_after_swap_if_armed() {
        assert!(!PANIC_AFTER_SWAP.replace(false), "injected cutover panic");
    }

    #[tokio::test(start_paused = true)]
    async fn account_restart_exhaustion_names_the_stalled_checkpoint_store() {
        use crate::engine::writer::{WriterHandle, WriterRequest};
        use bifrost_types::{EngineDirective, OperatorOverrideReason, SyncEvent};

        let initial = Arc::new(StubAccount::new(vec![]));
        let replacements: Vec<_> = (0..REOPEN_RETRY_BUDGET.0)
            .map(|_| Arc::new(StubAccount::new(vec![])))
            .collect();
        let engine = SyncEngine::builder(Arc::new(crate::InMemoryCheckpointStore::new()))
            .build()
            .expect("engine");
        let id = AccountId("stalled-checkpoint-store".into());
        engine
            .attach(
                id.clone(),
                Arc::new(StubFactory::queue(
                    std::iter::once(initial)
                        .chain(replacements.iter().cloned())
                        .collect(),
                )),
            )
            .await
            .expect("attach");
        let slot = Arc::clone(engine.accounts.get(&id).expect("slot").value());
        let generation = slot.current.load().generation();
        let (tx, mut requests) = tokio::sync::mpsc::channel(16);
        let writer = WriterHandle::new(tx);
        let ctx = slot.recovery(&writer);
        let mut changes = ctx.delivery.observe();

        // Keep the request channel open and its replies unanswered through
        // every attempt. Paused time drives the writer and retry deadlines.
        assert!(restart_account_attempts(&ctx, None).await.is_none());
        assert_eq!(slot.current.load().generation(), generation);
        for replacement in replacements {
            assert_eq!(replacement.discover_calls.load(Ordering::SeqCst), 1);
            assert!(matches!(
                requests.try_recv().expect("bounded writer exchange"),
                WriterRequest::PrepareTopology { .. }
            ));
        }

        let event = changes.try_recv().expect("account exhaustion event");
        assert_eq!(event.scope, EventScope::Account);
        let SyncEvent::Terminated(error) = event.event.as_ref() else {
            panic!("exhaustion publishes a termination");
        };
        assert_eq!(error.operation(), None);
        assert_eq!(
            error.recovery(),
            &bifrost_types::RecoveryClass::Engine(EngineDirective::OperatorOverrideRequired {
                reason: OperatorOverrideReason::CheckpointStoreRetryBudgetExhausted,
            })
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_panic_in_the_commit_hook_preserves_the_admitted_cursor() {
        let scope = CursorScope::Folder(bifrost_types::FolderId("new-folder".into()));
        let retired = Arc::new(StubAccount::new(vec![]));
        let replacement = Arc::new(StubAccount::new(vec![scope.clone()]));
        let store = Arc::new(crate::InMemoryCheckpointStore::new());
        let engine = SyncEngine::builder(store).build().expect("engine");
        let id = AccountId("panicking-cutover".into());
        engine
            .attach(
                id.clone(),
                Arc::new(StubFactory::queue(vec![
                    Arc::clone(&retired),
                    Arc::clone(&replacement),
                ])),
            )
            .await
            .expect("attach");
        let slot = Arc::clone(engine.accounts.get(&id).expect("slot").value());
        let generation = slot.current.load().generation();
        PANIC_AFTER_SWAP.set(true);
        let panic = AssertUnwindSafe(engine.reattach(&id)).catch_unwind().await;
        assert_eq!(
            panic
                .expect_err("commit hook must unwind")
                .downcast_ref::<&str>(),
            Some(&"injected cutover panic"),
        );
        assert_eq!(slot.current.load().generation(), generation.successor());

        // This writer turn follows the verdict enqueued by the unwinding guard.
        let cursor = slot
            .writer()
            .get_change_cursor(scope, None)
            .await
            .expect("read");
        assert!(cursor.is_some(), "the admitted row must survive the unwind");

        // The hook panicked under the registry write lock. Check retirement
        // directly without driving the poisoned registry again.
        for _ in 0..100 {
            if retired.close_returned.load(Ordering::SeqCst) != 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(retired.close_returned.load(Ordering::SeqCst), 1);
        assert_eq!(replacement.close_returned.load(Ordering::SeqCst), 0);
    }
}
