//! Scope restart, establish-if-absent and quarantine.

use super::{pacing::*, *};
use crate::engine::attach::link_discovered_memberships_at;
use crate::engine::establish::{PurgeEvidence, finish_classified_restart, run_establish};

/// The `EstablishIfAbsent` arm, called under the reopen lock: establish
/// `scope` unless it is registered or a provider deletion moved its lifecycle
/// epoch past `epoch`.
///
/// It restarts rather than merely establishing. The obligation may come from a
/// declined `RestartScope` of a cursorless scope - a deferred inventory whose
/// stored resume cursor was rejected, say - whose durable row is exactly what
/// must go; establishing over it would resume the row the directive condemned.
///
/// The epoch is checked twice. Before anything moves, so a deleted or
/// registered scope is not reset at all; and again AFTER the walk fence is
/// read, which is what makes the fence trustworthy: a deletion bumps the epoch
/// before it raises the fence (`retire_deleted_scope`), so a deletion that
/// passes the second check raised its fence after the read, and every install
/// of the establishment then refuses.
pub(crate) async fn establish_if_absent(
    ctx: &RecoveryContext<'_>,
    scope: CursorScope,
    epoch: crate::cursor::LifecycleEpoch,
) -> RecoveryFollowUp {
    // A registered scope is left alone even with a purge record. A failed
    // reset's record is owed only on a cursorless scope whose fence that
    // reset raised, and every installer since consults the record under the
    // scope's owner before reading the row. A parked `Restart`'s record is
    // written under the owner too (`condemn_absent`), so no deferred walk
    // installs after it; one that installed first leaves the record behind,
    // inert while the scope is registered and discharged by its next
    // committed restart.
    if ctx.cursors.lifecycle_epoch(&scope) != epoch
        || ctx.cursors.snapshot(&scope).is_some()
        || deletion_pending(ctx, &scope)
    {
        return RecoveryFollowUp::None;
    }
    if clear_pending(ctx) {
        return park_declined_restart(ctx, scope, epoch, Condemn::Record).await;
    }
    if defer_scope_establishment(ctx, &scope, epoch, ScopeRepair::Restart).await {
        return RecoveryFollowUp::None;
    }
    let Some(activity) = begin_scope_repair(ctx, &scope) else {
        return park_declined_restart(ctx, scope, epoch, Condemn::Record).await;
    };
    // The scope's establishment owner, preempting a deferred-attach walk, from
    // the absence decision through the reset or the recorded failure: without
    // it a walk could install the condemned row while this read or reset is
    // in flight, and a failed purge would then be owed on a live cursor.
    // Released before anything below establishes, which takes it again.
    let Some(owner) = scope_owner(ctx, &scope).await else {
        return RecoveryFollowUp::None;
    };
    // The multiplexer retires a deleted folder (moving its epoch) before the
    // supervisor's deletion gets the reopen lock, so the epoch is rechecked
    // under the owner, and again after the read's retries below.
    if ctx.cursors.snapshot(&scope).is_some() || ctx.cursors.lifecycle_epoch(&scope) != epoch {
        return RecoveryFollowUp::None;
    }
    let existing_op = ctx.deferred_repairs.retirement_op(&scope, epoch);
    if existing_op.is_none() {
        // A returning folder can still own a row absent from attach discovery.
        // Read and classify it before deletion: an unreadable identity requires an
        // account migration, including sibling completion markers, for the user to
        // see all reminted objects.
        let mut read_backoff = crate::backoff::ReconnectBackoff::new(REOPEN_BACKOFF);
        let mut read_attempt = 0;
        let stored = loop {
            let stored = ctx.writer.get_change_cursor(scope.clone(), None).await;
            if matches!(&stored, Err(error) if !matches!(error, Error::SchemaIncompatible))
                && read_attempt + 1 < REOPEN_RETRY_BUDGET.0
            {
                read_attempt += 1;
                let delay = read_backoff.record_failure(crate::backoff::jitter_seed());
                if !sleep_unless_shutdown(delay, &ctx.shutdown).await {
                    return RecoveryFollowUp::None;
                }
                continue;
            }
            break stored;
        };
        if ctx.cursors.lifecycle_epoch(&scope) != epoch {
            return RecoveryFollowUp::None;
        }
        let incompatible = match stored {
            Err(Error::SchemaIncompatible) => true,
            Ok(Some(cursor)) => crate::engine_errors::classify_envelope(
                &cursor,
                crate::engine_errors::CursorOrigin::Stored,
                bifrost_types::AccountOperation::EstablishCursor,
                &scope,
            )
            .is_err(),
            Ok(None) => false,
            Err(error) => {
                tracing::warn!(target: "bifrost.sync.changes", account = ?ctx.account_id,
                    scope = ?scope, error = %error, "cannot classify stored scope before restart");
                // The read only classifies the row; it never supplies a resume
                // position. The restart is still owed, on the capacity recheck so
                // a running store failure does not spin.
                let generation = ctx.establishment_generation(&scope);
                ctx.deferred_repairs
                    .owe_purge(scope, epoch, generation, ctx.slot);
                return RecoveryFollowUp::None;
            }
        };
        if incompatible {
            preserve_lifecycle_for_clear(ctx, &scope, epoch, ScopeRepair::Restart);
            drop(owner);
            return Box::pin(super::schema::handle_schema_incompatible(
                ctx,
                HashMap::from([(scope, epoch)]),
            ))
            .await;
        }
    }
    let op = existing_op.or_else(|| ctx.control.reserve_classified_restart(&scope, || {}));
    let purged = finish_restart_purge(ctx, &scope, epoch, op).await;
    drop(owner);
    if !purged {
        return RecoveryFollowUp::None;
    }
    let walk_fence = ctx.coverage.scope_fence(&scope);
    if ctx.cursors.lifecycle_epoch(&scope) != epoch {
        return RecoveryFollowUp::None;
    }
    let admitted = ctx.control.admitted_by(&activity);
    re_establish_scope_with_backoff(
        ctx,
        scope,
        &admitted,
        walk_fence,
        Continuation::restart(epoch, true),
    )
    .await;
    RecoveryFollowUp::None
}

// Keep lifecycle evidence in the scope table until the clear commits. An
// exhausted clear can outlive its connection, but its discovery map cannot.
fn preserve_lifecycle_for_clear(
    ctx: &RecoveryContext<'_>,
    scope: &CursorScope,
    epoch: crate::cursor::LifecycleEpoch,
    repair: ScopeRepair,
) {
    if ctx.establishment_generation(scope).is_none() {
        ctx.deferred_repairs
            .park_capacity(scope.clone(), epoch, None, repair, ctx.slot);
    }
}

/// Whether an account schema clear is pending for the installed incarnation,
/// so a cursorless establishment about to run yields to it rather than walk
/// ahead of the queued `SchemaReset` wake.
///
/// Establishing first costs a walk the clear then throws away, and shows the
/// folder's old row until the clear re-walks it; an enterprise user whose
/// account is being rebuilt expects each folder to fill in once, from the
/// rebuilt state. Every one-shot establishment (`ScopeCreated`, discovery
/// revalidation, a recorded `EstablishIfAbsent`, a superseded walk's
/// `Restart` fallback) funnels through [`establish_if_absent`] or
/// [`establish_without_reset`], which yield here exactly as they decline a
/// pause: a `Restart` records its condemnation under the scope's owner
/// ([`park_declined_restart`]) and parks in the scope table with the binding
/// a pause decline gets, so a reattach that discards the clear's observation
/// leaves the obligation on its own wake. A clear that commits takes it
/// (`take_for_clear`, at commit, so an exhausted clear leaves it parked).
/// The clear's own post-commit establishment never reaches this check: the
/// commit has already made the clear no longer pending.
fn clear_pending(ctx: &RecoveryContext<'_>) -> bool {
    ctx.deferred_schema_reset
        .clear_pending(ctx.current.load().generation())
}

/// Whether the lifecycle reader has raised a deletion of `scope` that the
/// reopen listener has not handled yet. Every fresh establishment checks it
/// after sampling the epoch it acts at, and declines while it holds: the
/// folder is known deleted, and an epoch comparison cannot tell whether the
/// deletion that moved the epoch was the last one queued. A deletion marked
/// after the check bumps the epoch after it too, which the establishment's
/// own later epoch rechecks see. An enqueued deletion's mark is released only
/// by the listener, which runs one request at a time under the reopen lock
/// every caller holds; one refused or cancelled before enqueue is released by
/// the reader, and that deletion never reaches the listener at all.
///
/// A scope a topology cut barred declines the same way
/// ([`AccountSlot::establishment_blocked`]).
pub(super) fn deletion_pending(ctx: &RecoveryContext<'_>, scope: &CursorScope) -> bool {
    ctx.slot.establishment_blocked(scope)
}

/// Take `scope`'s establishment owner, preempting a deferred-attach walk as
/// every recovery path under the reopen lock does; `None` on shutdown.
pub(super) async fn scope_owner(
    ctx: &RecoveryContext<'_>,
    scope: &CursorScope,
) -> Option<tokio::sync::OwnedMutexGuard<()>> {
    let owner = ctx.coverage.establishment_owner(scope);
    tokio::select! {
        biased;
        () = ctx.shutdown.cancelled() => None,
        owner = owner.acquire_preempting() => Some(owner),
    }
}

/// Run a restart's durable reset. On success the scope's purge record and the
/// wake retrying it are discharged; on failure the restart does NOT walk: the
/// condemned row may still be there, and a walk would resume it or install it
/// as Ready. The purge stays owed instead ([`DeferredScopeRepairs::owe_purge`]).
async fn finish_restart_purge(
    ctx: &RecoveryContext<'_>,
    scope: &CursorScope,
    epoch: crate::cursor::LifecycleEpoch,
    op: Option<crate::RetirementOp>,
) -> bool {
    match finish_classified_restart(&ctx.control, ctx.writer, scope, op).await {
        Ok(()) => {
            ctx.deferred_repairs.discharge_purge(scope, epoch);
            true
        }
        Err(err) => {
            tracing::warn!(
                target: "bifrost.sync.changes",
                account = ?&ctx.account_id,
                scope = ?scope,
                error = %err,
                "scope restart: durable scope reset failed; the restart stays owed"
            );
            // A deletion that landed during the reset owns the scope now.
            if ctx.cursors.lifecycle_epoch(scope) == epoch {
                ctx.deferred_repairs.record_purge(scope.clone(), epoch, op);
                ctx.deferred_repairs.owe_purge(
                    scope.clone(),
                    epoch,
                    ctx.establishment_generation(scope),
                    ctx.slot,
                );
            }
            false
        }
    }
}

/// Continue an establishment postponed before its first attempt or after a
/// committed clear. Any stored position earned in the meantime remains usable.
pub(in crate::engine) async fn establish_without_reset(
    ctx: &RecoveryContext<'_>,
    scope: CursorScope,
    epoch: crate::cursor::LifecycleEpoch,
    repair: ScopeRepair,
) -> RecoveryFollowUp {
    // A row condemned by a restart whose purge has not committed must not be
    // read without a reset, whichever obligation reaches the scope first.
    if ctx.deferred_repairs.owes_purge(&scope, epoch) {
        return establish_if_absent(ctx, scope, epoch).await;
    }
    let walk_fence = ctx.coverage.scope_fence(&scope);
    if ctx.cursors.lifecycle_epoch(&scope) != epoch
        || ctx.cursors.snapshot(&scope).is_some()
        || deletion_pending(ctx, &scope)
    {
        return RecoveryFollowUp::None;
    }
    if clear_pending(ctx) {
        return RecoveryFollowUp::ParkScope { scope, epoch };
    }
    if defer_scope_establishment(ctx, &scope, epoch, repair).await {
        return RecoveryFollowUp::None;
    }
    let Some(activity) = ctx.control.begin_activity() else {
        return RecoveryFollowUp::ParkScope { scope, epoch };
    };
    let admitted = ctx.control.admitted_by(&activity);
    let origin = match repair {
        ScopeRepair::AfterSchemaReset => Origin::AfterSchemaReset,
        // A `Restart` is dispatched to `establish_if_absent`, never here; were
        // one to arrive, it did not reset anything, so it is still owed.
        ScopeRepair::Restart => Origin::Restart { reset: false },
        ScopeRepair::Resume => Origin::Resume,
    };
    re_establish_scope_inner(
        ctx,
        scope,
        &admitted,
        walk_fence,
        Continuation { epoch, origin },
    )
    .await;
    RecoveryFollowUp::None
}

/// Where a scope establishment came from, which decides what a walk that
/// reached no reader still owes when it parks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::engine) enum Origin {
    /// A restart; `reset` is whether a durable reset of it is known to have
    /// committed. A restart whose own reset fails does not walk, so
    /// `false` comes only from an obligation
    /// established without one.
    Restart { reset: bool },
    /// Continue from whatever stored position exists.
    Resume,
    /// Establishment owed by a committed schema clear: may not clear again.
    AfterSchemaReset,
}

/// The lifecycle epoch an establishment was entered under, read BEFORE any
/// awaited reset so a deletion landing during the reset is not mistaken for
/// the lifecycle the repair belongs to, plus its [`Origin`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::engine) struct Continuation {
    pub(in crate::engine) epoch: crate::cursor::LifecycleEpoch,
    pub(in crate::engine) origin: Origin,
}

impl Continuation {
    pub(in crate::engine) fn restart(epoch: crate::cursor::LifecycleEpoch, reset: bool) -> Self {
        Self {
            epoch,
            origin: Origin::Restart { reset },
        }
    }

    /// The repair a reader-gated park re-offers. After a committed reset the
    /// row is the walk's own and is resumed, keeping any page a consumer
    /// acknowledged; resetting again would discard it.
    ///
    /// Only a reset known to have committed counts as evidence: the repair's
    /// own, or one `run_establish` reports through
    /// [`PurgeEvidence::Committed`]. A moved scope fence proves nothing (it
    /// is adopted even when the store write failed). Without evidence the
    /// restart stays owed: a spare reset re-walks inventory, while resuming a
    /// condemned row would serve the user state the restart exists to
    /// discard.
    fn reader_repair(self) -> ScopeRepair {
        match self.origin {
            Origin::Restart { reset: false } => ScopeRepair::Restart,
            Origin::Restart { reset: true } | Origin::Resume => ScopeRepair::Resume,
            Origin::AfterSchemaReset => ScopeRepair::AfterSchemaReset,
        }
    }
}

/// A cursorless scope has no poll task to retry a capacity miss. Record
/// its obligation before any reset or admission. With a cursor the normal
/// poll can retry and will request recovery when the provider is ready.
pub(super) async fn defer_scope_establishment(
    ctx: &RecoveryContext<'_>,
    scope: &CursorScope,
    epoch: crate::cursor::LifecycleEpoch,
    repair: ScopeRepair,
) -> bool {
    defer_or_park(ctx, scope, epoch, repair, Condemn::Record)
        .await
        .is_some()
}

/// How a declined `Restart` condemns its cursorless scope's row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Condemn {
    /// The slot record only. The establishment family (`ScopeCreated`,
    /// discovery revalidation, recorded obligations) classifies the row
    /// before it resets: an unreadable row there is the evidence an account
    /// schema reset needs, so nothing durable is cut before that read. Losing
    /// the record at detach leaves the successor where a folder created while
    /// detached leaves it: discovery reads, classifies and resumes the row.
    Record,
    /// A directive restart (`RestartScope`, a capability or strategy
    /// downgrade's restart). Its admitted path cuts the row without a
    /// classification read, so a capacity decline that the account's running
    /// state admits cuts it the same way now and defers only the walk; see
    /// [`condemn_absent`].
    Directive,
}

/// [`defer_scope_establishment`], also answering whether a deferral left the
/// scope's obligation parked: `None` when there is capacity and the caller
/// proceeds, `Some(false)` when it must stop with nothing parked (a
/// registered scope the poll retries, a walk that installed first, a
/// deletion since), `Some(true)` when the capacity park holds it.
pub(super) async fn defer_or_park(
    ctx: &RecoveryContext<'_>,
    scope: &CursorScope,
    epoch: crate::cursor::LifecycleEpoch,
    repair: ScopeRepair,
    condemn: Condemn,
) -> Option<bool> {
    let current = ctx.current.load_full();
    if !current.defer_establishment(scope) {
        return None;
    }
    let parked = ctx.cursors.snapshot(scope).is_none()
        && (repair != ScopeRepair::Restart
            || condemn_absent(ctx, scope, epoch, None, condemn).await);
    if parked {
        ctx.deferred_repairs.park_capacity(
            scope.clone(),
            epoch,
            ctx.establishment_generation(scope),
            repair,
            ctx.slot,
        );
    }
    Some(parked)
}

/// The epoch a repair of `scope` acts at: the attributed one when the request
/// names this scope (validated under the reopen lock against the failure's
/// own lifecycle), else the current one.
pub(super) fn repair_epoch(
    ctx: &RecoveryContext<'_>,
    scope: &CursorScope,
) -> crate::cursor::LifecycleEpoch {
    match &ctx.attributed {
        Some((attributed, epoch)) if attributed == scope => *epoch,
        _ => ctx.cursors.lifecycle_epoch(scope),
    }
}

/// Whether the request's attribution of `scope` no longer holds: its epoch
/// moved, or its observed cursor incarnation or vacancy no longer holds.
/// Rechecked where a repair is about to delete or condemn, since provider
/// deletion can retire a scope outside the reopen lock.
///
/// A deferred walk's verdict also carries the coverage fence it walked under
/// (`attributed_fence`), which dispatch checks in [`stale_attribution`]. It is
/// checked again here, under the owner: a lineage begin can move the fence
/// while the scope stays vacant at the same drive generation, and a verdict
/// about the superseded lineage must not condemn or reset the new one. As at
/// dispatch, a loss for the fence alone raises the producer's `superseded`
/// flag so the walk hands the still-cursorless scope on rather than leaving
/// it with no wakeup.
pub(super) fn attribution_lost(ctx: &RecoveryContext<'_>, scope: &CursorScope) -> bool {
    let Some((attributed, epoch)) = &ctx.attributed else {
        return false;
    };
    if attributed != scope {
        return false;
    }
    if ctx.cursors.lifecycle_epoch(scope) != *epoch
        || ctx
            .scope_presence
            .is_some_and(|presence| presence.lost(&ctx.cursors, scope))
    {
        return true;
    }
    let superseded = ctx
        .attributed_fence
        .is_some_and(|fence| ctx.coverage.scope_fence(scope) != fence);
    if superseded && let Some(flag) = ctx.superseded {
        flag.store(true, std::sync::atomic::Ordering::Relaxed);
    }
    superseded
}

/// Record a declined restart's condemnation of `scope`'s row at `epoch`
/// while holding the scope's establishment owner, preempting a
/// deferred-attach walk; returns whether the scope is still cursorless at
/// `epoch`, so the caller should park the `Restart`.
///
/// Parking a restart used to take no owner. A deferred walk already past its
/// `owes_purge` check, holding the owner preemptibly, could then install its
/// cursor (possibly resumed from the condemned row) after the record landed,
/// and the parked wake found the scope registered and exited. Under the owner
/// a walk is either finished, its install visible here, or stopped before
/// installing; a walk that takes the owner afterwards consults the record
/// first and hands the scope back to recovery.
///
/// The record is kept even when a walk installed first: it is inert while the
/// scope is registered and costs at most one spare reset if the scope becomes
/// cursorless again at this epoch, never a resume of a condemned row. A
/// restart whose scope was installed before this decision is not parked, and
/// not run either: a scope-attributed verdict carries the vacancy it was
/// raised against, and every path (dispatch's `stale_attribution`, this
/// function, `restart_scope_admitted`) declines it once a cursor holds the
/// scope. Ruled by the yardstick: an enterprise user whose folder started
/// syncing again expects it to keep syncing, not to be emptied by a verdict
/// about the walk that preceded it. The install could in principle descend
/// from the rejected row (it won before the purge record existed, and an
/// equal fence or a non-deleting lineage bootstrap cannot prove otherwise),
/// but no path is known that installs a row a walk's verdict still needs
/// reset; a provider rejection of the position reproduces on the registered
/// cursor's poll, which raises its own, registered-attributed restart.
/// Re-raise only with such a descendant demonstrated; lineage provenance
/// carried from fusion and the registry to this decision is the fix then.
///
/// `Condemn::Directive` with the account running makes the condemnation
/// durable before parking: under the owner and an activity guard (so a pause
/// either refused the guard and sees no cut, or waits for the cut), the
/// restart's classified retirement is reserved and started, exactly as the
/// admitted restart starts it, and its op rides the record. The parked wake
/// then settles that op without a classification read, and a detach before
/// it leaves the op to the writer's drain and the successor's ledger, so the
/// next attachment does not resume a row the provider rejected. An
/// enterprise user whose folder position the server rejected expects the
/// wrong position gone, not served back after a restart of the client. A
/// paused account writes only a restart intent, leaving its cursor untouched.
/// An op the slot already holds at this epoch is reused, never a
/// second one minted. A sealed or standalone control reserves no op; the
/// record is then memory only, as before.
///
/// The owner is taken without admission and without waiting for `Run`, so a
/// pause cannot hold it, and `scope_owner` gives up on shutdown.
///
/// `fence`, when given, is the walk fence a continuation last held: a fence
/// moved by the time the owner is held (a deletion, quarantine or clear owns
/// the scope now) writes no record either.
async fn condemn_absent(
    ctx: &RecoveryContext<'_>,
    scope: &CursorScope,
    epoch: crate::cursor::LifecycleEpoch,
    fence: Option<&crate::cursor::ScopeFence>,
    condemn: Condemn,
) -> bool {
    // Taken before the owner, the order every establishment keeps.
    let activity = match condemn {
        Condemn::Directive => ctx.control.begin_activity(),
        Condemn::Record => None,
    };
    let Some(owner) = scope_owner(ctx, scope).await else {
        return false;
    };
    let intent_fence = ctx.coverage.scope_fence(scope);
    // A deletion or quarantine since owns the scope; its epoch makes any
    // record inert, so none is written. Nor is one written once the request's
    // own attribution is lost (the incarnation it was about was replaced while
    // this waited for the owner): whoever replaced it owns the scope now.
    if ctx.cursors.lifecycle_epoch(scope) != epoch
        || attribution_lost(ctx, scope)
        || deletion_pending(ctx, scope)
        || fence.is_some_and(|fence| ctx.coverage.scope_fence(scope) != *fence)
    {
        return false;
    }
    let absent = ctx.cursors.snapshot(scope).is_none();
    let existing_op = ctx.deferred_repairs.retirement_op(scope, epoch);
    let op = if absent && activity.is_some() {
        let op = existing_op.or_else(|| ctx.control.reserve_classified_restart(scope, || {}));
        if let Some(op) = op {
            ctx.control.start_retirement(
                op,
                std::slice::from_ref(scope),
                &[crate::PurgeLane::Change],
            );
        }
        op
    } else {
        None
    };
    ctx.deferred_repairs.record_purge(scope.clone(), epoch, op);
    if absent
        && activity.is_none()
        && existing_op.is_none()
        && matches!(condemn, Condemn::Directive)
        && let Err(error) = ctx
            .writer
            .record_restart_intent(scope.clone(), intent_fence)
            .await
        && !matches!(error, Error::Superseded)
    {
        tracing::warn!(target: "bifrost.sync.changes", account = ?ctx.account_id,
            scope = ?scope, error = %error, "could not persist paused directive restart intent");
    }
    drop(owner);
    drop(activity);
    absent
}

/// A pause declined a restart of a cursorless scope: hand it back for the
/// listener to park, with its condemnation recorded under the owner
/// ([`condemn_absent`]). `None` when a walk installed the scope first, a
/// deletion moved its epoch, or the engine is shutting down.
pub(super) async fn park_declined_restart(
    ctx: &RecoveryContext<'_>,
    scope: CursorScope,
    epoch: crate::cursor::LifecycleEpoch,
    condemn: Condemn,
) -> RecoveryFollowUp {
    if condemn_absent(ctx, &scope, epoch, None, condemn).await {
        RecoveryFollowUp::ParkScope { scope, epoch }
    } else {
        RecoveryFollowUp::None
    }
}

/// Register the activity a scope repair runs under, or decline the repair.
///
/// A repair deletes the scope's cursor and then re-establishes it, and the
/// establishment is refused on a paused account. A pause landing between the
/// two used to strand the scope for good: the cursor was gone, the
/// establishment returned `Paused`, and the multiplexer only polls scopes still
/// in the cursor registry, so nothing ever raised the directive again.
///
/// The repair must not wait for `Run` instead. The dispatch holds the reopen
/// lock, and a consumer can hold the account paused indefinitely; a wait here
/// would hang `unsubscribe_push`, which needs that lock, for the whole pause
/// (the same reason `RestartAccount` takes no lock in the dispatch). So a
/// refused registration means: do nothing at all, and let the still-registered
/// failing cursor re-raise the directive after resume.
///
/// Once this returns a guard the pause waits for the repair rather than landing
/// inside it. The guard has to be held from before the delete, and the
/// establishment underneath runs on [`SyncControl::admitted_by`] this guard, not
/// on a second registration a mid-repair pause would refuse.
pub(in crate::engine) fn begin_scope_repair(
    ctx: &RecoveryContext<'_>,
    scope: &CursorScope,
) -> Option<SyncActivityGuard> {
    let activity = ctx.control.begin_activity();
    if activity.is_none() {
        tracing::debug!(
            target: "bifrost.sync.changes",
            account = ?&ctx.account_id,
            scope = ?scope,
            "scope repair deferred: the account is paused; a registered failing cursor \
             raises the directive again after resume, and a cursorless scope is parked"
        );
    }
    activity
}

/// Restart a single scope, under an activity [`begin_scope_repair`] admitted,
/// with exponential backoff and a retry budget. After three consecutive
/// re-establishment failures the scope is abandoned, a
/// `SyncEvent::Terminated(last_error)` is broadcast for that scope, and the
/// operator is alerted via `EngineNotice::EstablishRetryBudgetExhausted`. The
/// other scopes keep running. (sync-D6, sync-D7) A budget that ends on the
/// checkpoint store parks the scope's repair instead, and an attempt whose own
/// committed reset returned before walking earns one extra pass (see
/// `re_establish_scope_inner`).
///
/// `epoch` is the one the caller's admission checks ran at
/// ([`repair_epoch`]), never a fresh read: for an unattributed request a
/// provider deletion that bumped the epoch after those checks would otherwise
/// be adopted, and the post-reset check below would pass against it.
pub(in crate::engine) async fn restart_scope_admitted(
    ctx: &RecoveryContext<'_>,
    scope: CursorScope,
    epoch: crate::cursor::LifecycleEpoch,
    activity: &SyncActivityGuard,
    announce: impl FnOnce(&CursorScope),
) {
    // Hold the establishment owner through retirement so a deferred attach
    // walk cannot take ownership of the scope during its reset.
    let Some(owner) = scope_owner(ctx, &scope).await else {
        return;
    };
    // The request's own authority is checked last here, under the owner and
    // before the delete; the delete consumes it, and the continuation runs on
    // the epoch and fence it established. A deletion or quarantine since the
    // admission owns the scope, attributed or not.
    if attribution_lost(ctx, &scope)
        || ctx.cursors.lifecycle_epoch(&scope) != epoch
        || deletion_pending(ctx, &scope)
    {
        return;
    }
    // A cursorless scope whose condemnation an earlier directive already cut
    // (a capacity decline, see `condemn_absent`) finishes that op rather than
    // minting a second one for the same row. A registered scope always takes
    // the authority check and registry cut below: an op from the slot record
    // may have settled since, and a replacement installed after it is not
    // what that op retired.
    let reused = ctx
        .cursors
        .snapshot(&scope)
        .is_none()
        .then(|| ctx.deferred_repairs.retirement_op(&scope, epoch))
        .flatten();
    let op = if let Some(op) = reused {
        Some(op)
    } else {
        let Some(op) = ctx
            .cursors
            .retire_for_restart(&scope, ctx.failed_drive, &ctx.control)
        else {
            // The provider rejected the old cursor. Give the replacement its own
            // drive and act only if that drive raises a verdict of its own.
            return;
        };
        op
    };
    announce(&scope);
    let purged = finish_restart_purge(ctx, &scope, epoch, op).await;
    drop(owner);
    if !purged {
        return;
    }
    // Fence BEFORE the epoch, as `establish_if_absent` reads them: a deletion
    // landing during the reset owns the scope, and one passing this check
    // raised its fence after the read, so every install refuses.
    let walk_fence = ctx.coverage.scope_fence(&scope);
    if ctx.cursors.lifecycle_epoch(&scope) != epoch {
        return;
    }
    let admitted = ctx.control.admitted_by(activity);
    re_establish_scope_with_backoff(
        ctx,
        scope,
        &admitted,
        walk_fence,
        Continuation::restart(epoch, true),
    )
    .await;
}

/// The reopen lock does not serialize deferred inventory installs. Check the
/// failed walk or drive again under the scope owner so a shared folder a user
/// just regained keeps its fresh cursor.
pub(super) async fn quarantine_attributed(
    ctx: &RecoveryContext<'_>,
    scope: CursorScope,
    error: AccountError,
) {
    let Some(_owner) = scope_owner(ctx, &scope).await else {
        return;
    };
    if !stale_attribution(ctx, &EngineDirective::DisableScope(scope.clone())) {
        disable_scope(ctx, scope, error).await;
    }
}

/// Quarantine a single scope: delete its in-memory and durable cursor and
/// drop it from the membership index (`CursorRegistry::delete` does both),
/// then broadcast a scoped operator warning. The per-scope poll loop
/// self-terminates on its next iteration when `cursors.snapshot(scope)`
/// returns `None` (the self-drain check in the multiplexer). Unlike
/// `restart_scope_admitted`, there is NO re-establishment, NO pause, and NO
/// account-wide escalation. The scope stays disabled until discovery on a
/// full account reopen or an establish-if-absent from a provider lifecycle
/// event establishes it again. It is also withdrawn from push coverage until
/// then. Siblings are untouched.
pub(in crate::engine) async fn disable_scope(
    ctx: &RecoveryContext<'_>,
    scope: CursorScope,
    error: AccountError,
) {
    // Retired exactly as a provider deletion retires a scope: epoch, fence,
    // then registry. The epoch is what makes the quarantine stick. Every
    // obligation recorded for the scope carries the epoch it was recorded at
    // (a deferred attach item, a queued establish-if-absent, a parked repair,
    // a parked schema reset's owed entry, an in-flight establishment about to
    // park for a reader), and each is checked under the reopen lock before it
    // acts; a quarantine that moved no epoch let any of them establish the
    // scope again. Re-enabling reads the epoch afresh: a provider `Created`
    // at dispatch, reattach discovery per scope. The fence is raised before
    // the registry delete so an establishment past its epoch check cannot
    // install between the two.
    //
    // Unlike a deletion, the cut also condemns the change row's exposure: the
    // reset below deletes the row but owes no purge mark, so until an
    // establishment installs the scope again no door (the value-form
    // `record_checkpoint` included) announces that row to `pause`, whether
    // the reset is still queued or its delete failed and the row survives.
    // Re-enabling is the only point the row becomes reportable again: an
    // enterprise user expects a folder that stopped syncing to report no
    // resume position until it is back in service with one the engine
    // accepted. A durable retirement mark was refused for this: it would
    // purge the row a rediscovery is meant to resume from.
    ctx.cursors.retire_out_of_service(&scope, &ctx.control);
    ctx.deferred_repairs.unpark(&scope);
    ctx.deferred_schema_reset.unpark_scope(&scope);
    // The quarantined scope leaves live push coverage too: an enterprise user
    // whose access to a shared folder was revoked expects the client to stop
    // watching it, and expects push to resume when access returns. The
    // registry row stays as it is, because it records what the consumer
    // asked for; withdrawal changes eligibility on this account instance
    // only, and `re_establish_scope_inner` restores it on the next live
    // cursor. Every caller holds the reopen lock with the incarnation pinned,
    // so `current` is the instance the directive was raised against.
    ctx.current.load_full().push_withdraw_scope(&scope);
    if let Err(err) = ctx.writer.reset_scope_for_disable(scope.clone()).await {
        tracing::warn!(
            target: "bifrost.sync.changes",
            account = ?&ctx.account_id,
            scope = ?scope,
            error = %err,
            "DisableScope: durable scope reset failed"
        );
    }
    // Report the quarantine itself. Providers can disable a scope when its
    // owner disappears from discovery, so the user should not be told an
    // administrator revoked access. The attached error carries the cause.
    broadcast_warning(
        &ctx.delivery,
        Some(scope.clone()),
        bifrost_types::Warning::user_safe(
            bifrost_types::WarningKind::Engine(bifrost_types::EngineNotice::ScopeDisabled),
            "Sync disabled for this scope",
        )
        .with_scope(ErrorScope::Cursor(scope.clone()))
        .with_error(error)
        .with_protocol_detail(DiagnosticText::support_only(format!("{scope:?}"))),
    );
}

/// `control` is what the establishment registers its own activity on: the
/// account's plain control for a caller holding no registration, or the handle
/// [`SyncControl::admitted_by`] a registration the caller already holds, so a
/// pause that lands mid-repair cannot refuse the nested one. It is also what
/// the inventory walk under the establishment publishes its checkpoints
/// through, which is why it is passed whole rather than dropped.
pub(in crate::engine) async fn re_establish_scope_with_backoff(
    ctx: &RecoveryContext<'_>,
    scope: CursorScope,
    control: &SyncControl,
    walk_fence: crate::cursor::ScopeFence,
    continuation: Continuation,
) {
    re_establish_scope_inner(ctx, scope, control, walk_fence, continuation).await;
}

pub(super) async fn re_establish_scope_after_schema_reset(
    ctx: &RecoveryContext<'_>,
    scope: CursorScope,
    control: &SyncControl,
    walk_fence: crate::cursor::ScopeFence,
    epoch: crate::cursor::LifecycleEpoch,
) {
    let continuation = Continuation {
        epoch,
        origin: Origin::AfterSchemaReset,
    };
    re_establish_scope_inner(ctx, scope, control, walk_fence, continuation).await;
}

/// Hand a cursorless scope whose walk reached no numbered receiver to a
/// reader-gated park (see [`DeferredScopeRepairs::park_reader`]) instead of
/// spending the retry budget on it.
///
/// Only while the scope is still the one this repair was entered for: still
/// cursorless (an attach walk or another repair may have installed one), at
/// the entry epoch, and behind the fence the walk last held. A provider
/// deletion bumps the epoch and raises the fence without the reopen lock, so
/// either moving means the folder is going away, and the queued `ScopeDeleted`
/// settles it; parking would revive it.
fn park_for_reader(
    ctx: &RecoveryContext<'_>,
    scope: CursorScope,
    walk_fence: &crate::cursor::ScopeFence,
    continuation: Continuation,
) {
    if ctx.cursors.snapshot(&scope).is_some()
        || ctx.cursors.lifecycle_epoch(&scope) != continuation.epoch
        || ctx.coverage.scope_fence(&scope) != *walk_fence
    {
        return;
    }
    tracing::debug!(
        target: "bifrost.sync.changes",
        account = ?&ctx.account_id,
        scope = ?scope,
        "scope establishment reached no reader; parked until one subscribes"
    );
    let generation = ctx.establishment_generation(&scope);
    ctx.deferred_repairs.park_reader(
        scope,
        continuation.epoch,
        continuation.reader_repair(),
        continuation.origin == Origin::Resume,
        generation,
        ctx.slot,
    );
}

/// Park the repair a continuation would re-offer, after its attempts ran out
/// on the checkpoint store (`not_before` `None`: the capacity recheck) or its
/// throttle wait allowance ran out on a provider hold (`not_before` the
/// hold's observed end, see [`DeferredScopeRepairs::park_hold`]); `false`
/// when the scope is no longer this repair's to park (a cursor installed, a
/// deletion or quarantine moved its epoch or fence, a deletion is pending).
/// An owed restart's condemnation is recorded under the scope's owner first
/// ([`condemn_absent`], which repeats the fence check under the owner).
async fn park_for_retry(
    ctx: &RecoveryContext<'_>,
    scope: &CursorScope,
    walk_fence: &crate::cursor::ScopeFence,
    continuation: Continuation,
    not_before: Option<tokio::time::Instant>,
) -> bool {
    if ctx.cursors.snapshot(scope).is_some()
        || ctx.cursors.lifecycle_epoch(scope) != continuation.epoch
        || ctx.coverage.scope_fence(scope) != *walk_fence
        || deletion_pending(ctx, scope)
    {
        return false;
    }
    let repair = continuation.reader_repair();
    if repair == ScopeRepair::Restart
        && !condemn_absent(
            ctx,
            scope,
            continuation.epoch,
            Some(walk_fence),
            Condemn::Record,
        )
        .await
    {
        return false;
    }
    let generation = ctx.establishment_generation(scope);
    if let Some(not_before) = not_before {
        tracing::debug!(
            target: "bifrost.sync.changes",
            account = ?&ctx.account_id,
            scope = ?scope,
            "scope re-establishment: a provider hold outlasted the wait allowance; parked \
             until the hold ends"
        );
        ctx.deferred_repairs.park_hold(
            scope.clone(),
            continuation.epoch,
            generation,
            repair,
            not_before,
            ctx.slot,
        );
    } else {
        tracing::warn!(
            target: "bifrost.sync.changes",
            account = ?&ctx.account_id,
            scope = ?scope,
            "scope re-establishment: retries spent on the checkpoint store; parked for the \
             capacity recheck"
        );
        ctx.deferred_repairs.park_capacity(
            scope.clone(),
            continuation.epoch,
            generation,
            repair,
            ctx.slot,
        );
    }
    true
}

async fn re_establish_scope_inner(
    ctx: &RecoveryContext<'_>,
    scope: CursorScope,
    control: &SyncControl,
    walk_fence: crate::cursor::ScopeFence,
    continuation: Continuation,
) {
    let allow_schema_reset = continuation.origin != Origin::AfterSchemaReset;
    let mut continuation = continuation;
    // Carried across attempts: an attempt whose walk began a scope lineage
    // moved the fence itself, and the retry continues under the moved one.
    let mut walk_fence = walk_fence;
    let mut backoff = crate::backoff::ReconnectBackoff::new(REOPEN_BACKOFF);
    let mut last_account_error: Option<AccountError> = None;
    let mut pacing = RepairPacing::default();
    let mut budget = REOPEN_RETRY_BUDGET.0;
    // Granted once, below, to an attempt whose own reset committed and
    // handed back a restart before any fresh establishment ran.
    let mut extended = false;
    // Whether the latest attempt failed on the checkpoint store.
    let mut store_failed = false;
    let mut attempt = 0;
    while attempt < budget {
        let this_attempt = attempt;
        attempt += 1;
        let attempt = this_attempt;
        store_failed = false;
        if attempt > 0 && pacing.local_deadline.is_none() {
            let sleep_for = backoff.record_failure(crate::backoff::jitter_seed());
            if !sleep_unless_shutdown(sleep_for, &ctx.shutdown).await {
                return;
            }
        }
        let (topology_generation, acc_arc) = ctx
            .cursors
            .topology_generation_with(|| ctx.current.load_full());
        let acc: &dyn Account = acc_arc.as_ref().as_ref();
        let mut purge = PurgeEvidence::None;
        let mut failed_scope = None;
        let result = run_establish(
            &ctx.account_id,
            acc,
            scope.clone(),
            Arc::clone(&ctx.cursors),
            ctx.writer,
            Arc::clone(&ctx.delivery),
            control,
            Arc::clone(&ctx.coverage),
            true,
            &ctx.shutdown,
            None,
            ctx,
            &mut pacing,
            &mut walk_fence,
            continuation.epoch,
            &mut purge,
            crate::engine::establish::WalkPolicy::Walk,
            Some(&mut failed_scope),
        )
        .await;
        match purge {
            // An unreadable stored row: the schema directive the result
            // carries is dispatched below, under this repair's own rules.
            // Parked as a deferral instead, it would meet the same row on
            // every wake.
            PurgeEvidence::None | PurgeEvidence::Unreadable => {}
            // This walk condemned the row it read and the purge committed:
            // a reader park after it resumes the walk's own row rather than
            // owing (or inheriting) another reset.
            PurgeEvidence::Committed => {
                ctx.deferred_repairs
                    .discharge_purge(&scope, continuation.epoch);
                if continuation.origin != Origin::AfterSchemaReset {
                    continuation.origin = Origin::Restart { reset: true };
                }
                // A condemned lineage or a resumed walk's own restart request
                // resets and returns before the fresh walk it asks for. On the
                // last attempt that left the scope emptied, its condemnation
                // discharged and nothing owning it: the restart was served
                // and never walked. One extra pass runs the walk; it cannot
                // repeat, since the emptied scope resumes nothing.
                let restart_requested = matches!(
                    &result,
                    Err(Error::Account(error) | Error::EstablishCursorTerminated(error))
                        if matches!(
                            error.recovery(),
                            bifrost_types::RecoveryClass::Engine(
                                EngineDirective::RestartScope(restart)
                            ) if *restart == scope
                        )
                );
                if restart_requested && !extended {
                    extended = true;
                    budget += 1;
                }
            }
            // The walk condemned its row and could not purge it: a retry
            // would read it again. The purge stays owed instead.
            PurgeEvidence::Failed(op) => {
                if ctx.cursors.lifecycle_epoch(&scope) == continuation.epoch {
                    ctx.deferred_repairs
                        .record_purge(scope.clone(), continuation.epoch, op);
                    let generation = ctx.establishment_generation(&scope);
                    ctx.deferred_repairs
                        .owe_purge(scope, continuation.epoch, generation, ctx.slot);
                }
                return;
            }
            // A lane retirement refused the read's authority (a backfill
            // retirement, a change retirement the writer is finishing, or a
            // stale lineage begin). The row is not condemned by it anew: an
            // op the ledger owes keeps it gated until it lands. Park the same repair this continuation would
            // re-offer (an owed restart stays owed, a resume stays a resume;
            // after this call's own committed reset, a resume of the emptied
            // row) on the capacity recheck, spending no retry budget.
            PurgeEvidence::Deferred { reset } => {
                if reset {
                    ctx.deferred_repairs
                        .discharge_purge(&scope, continuation.epoch);
                    if continuation.origin != Origin::AfterSchemaReset {
                        continuation.origin = Origin::Restart { reset: true };
                    }
                }
                if ctx.cursors.lifecycle_epoch(&scope) == continuation.epoch
                    && ctx.cursors.snapshot(&scope).is_none()
                {
                    let generation = ctx.establishment_generation(&scope);
                    ctx.deferred_repairs.park_capacity(
                        scope,
                        continuation.epoch,
                        generation,
                        continuation.reader_repair(),
                        ctx.slot,
                    );
                }
                return;
            }
        }
        // A failure from a walk that crossed a provider deletion or a
        // quarantine is about the retired lifecycle: it must not disable the
        // scope, seed a schema clear, or announce exhaustion for the new one.
        if result.is_err() && ctx.cursors.lifecycle_epoch(&scope) != continuation.epoch {
            return;
        }
        match result {
            Ok(_) => {
                // Only a committed live cursor rejoins push: `Ok` also covers
                // an establishment that ended with no cursor at all.
                if ctx.cursors.snapshot(&scope).is_some() {
                    acc.push_restore_scope(&scope);
                }
                if let Err(err) =
                    link_discovered_memberships_at(acc, &ctx.cursors, topology_generation).await
                {
                    if let Error::Account(error) = &err {
                        pacing.observe(ctx, error);
                    }
                    tracing::warn!(
                        target: "bifrost.sync.changes",
                        account = ?&ctx.account_id,
                        scope = ?scope,
                        error = %err,
                        "scope re-establishment: membership refresh failed"
                    );
                }
                return;
            }
            Err(Error::Paused | Error::ShuttingDown | Error::Superseded) => return,
            Err(Error::Account(err) | Error::EstablishCursorTerminated(err)) => {
                tracing::warn!(
                    target: "bifrost.sync.changes",
                    account = ?&ctx.account_id,
                    scope = ?scope,
                    attempt,
                    kind = ?err.kind(),
                    message_key = err.message_key(),
                    "scope re-establishment failed"
                );
                // Dispatch the classified error through `dispatch_stream_failure`
                // instead of blind-retrying every class three times: a
                // scope-quarantine directive names its own action, and
                // a terminal class cannot be repaired by another
                // attempt - breaking out lands in the exhaustion tail
                // below, which broadcasts `Terminated` plus the
                // operator warning exactly as a spent budget would.
                use crate::recovery::RecoveryPlan;
                match crate::recovery::dispatch_stream_failure(
                    err.clone(),
                    &ctx.throttles,
                    &ctx.account_id,
                ) {
                    // Only this scope's own quarantine: the walk's epoch says
                    // nothing about another scope named in its error, which is
                    // treated as an ordinary failed attempt.
                    RecoveryPlan::Engine(EngineDirective::DisableScope(quarantined))
                        if quarantined == scope =>
                    {
                        if let Some(stamp) = failed_scope {
                            // This verdict belongs to the repair just run,
                            // with its own scope identity.
                            let mut failed = ctx.slot.recovery(ctx.writer);
                            stamp.apply(&mut failed, Some(&quarantined));
                            quarantine_attributed(&failed, quarantined, err).await;
                        }
                        return;
                    }
                    RecoveryPlan::Engine(EngineDirective::SchemaIncompatible) => {
                        if !allow_schema_reset {
                            // A fresh establishment rejected after the account
                            // clear cannot be repaired by recursively clearing it.
                            last_account_error = Some(err);
                            break;
                        }
                        // This is an account migration, not another attempt at
                        // the same unreadable per-scope row. Box the recursive
                        // establishment edge; the account clear precedes it.
                        // The entry epoch, checked above, not a fresh read.
                        preserve_lifecycle_for_clear(
                            ctx,
                            &scope,
                            continuation.epoch,
                            continuation.reader_repair(),
                        );
                        let followup = Box::pin(super::schema::handle_schema_incompatible(
                            ctx,
                            HashMap::from([(scope, continuation.epoch)]),
                        ))
                        .await;
                        ctx.park_followup(followup);
                        return;
                    }
                    RecoveryPlan::Terminal(_) => {
                        last_account_error = Some(err);
                        break;
                    }
                    _ => {
                        last_account_error = Some(err);
                    }
                }
            }
            Err(Error::InventoryUndelivered) => {
                park_for_reader(ctx, scope, &walk_fence, continuation);
                return;
            }
            // A provider hold outlasted the cumulative wait allowance. Not a
            // failed attempt and never a termination: the scope is parked
            // until the observed hold ends, so the folder fills in once the
            // throttle lifts (see `DeferredScopeRepairs::park_hold`). The
            // hold is read for the pinned account and scope this attempt
            // paced against.
            Err(Error::WaitBudgetExhausted) => {
                let not_before =
                    tokio::time::Instant::now() + pacing.pending_wait(ctx, Some(acc), Some(&scope));
                warn_wait_budget(ctx, scope.clone());
                park_for_retry(ctx, &scope, &walk_fence, continuation, Some(not_before)).await;
                return;
            }
            Err(err) => {
                tracing::warn!(
                    target: "bifrost.sync.changes",
                    account = ?&ctx.account_id,
                    scope = ?scope,
                    attempt,
                    error = %err,
                    "scope re-establishment failed (engine error)"
                );
                store_failed = matches!(err, Error::CheckpointStore(_));
                // Engine-level errors (EstablishCursorFailed,
                // CheckpointStore, ...) carry no AccountError of their
                // own. Synthesize one so a budget exhausted entirely on
                // engine-level failures still broadcasts
                // SyncEvent::Terminated, per the documented contract,
                // rather than emitting only the operator warning.
                last_account_error = Some(crate::engine_errors::establish_failure_error(
                    scope.clone(),
                    bifrost_types::AccountOperation::EstablishCursor,
                ));
            }
        }
    }
    // A budget that ran out on the local checkpoint store says nothing about
    // the provider or the folder: an enterprise user whose disk hiccupped
    // expects the folder to come back once it recovers, not to stay empty
    // until the next restart. The scope is cursorless here and nothing else
    // owns it, so its repair is parked on the capacity recheck (a store that
    // stays down is retried at that pace, not spun on), as
    // `establish_if_absent` owes its restart after a final read failure.
    // Provider failures keep the documented termination below.
    if store_failed && park_for_retry(ctx, &scope, &walk_fence, continuation, None).await {
        return;
    }
    // Budget exhausted for this scope. A retry or reconciliation verdict no
    // longer describes an action the engine will take, so publish an
    // operator-attention error instead. Preserve provider errors already
    // classified terminal and existing operator-attention errors. The account
    // continues running for sibling scopes; only this scope stays
    // unestablished.
    let warning_error = last_account_error.clone();
    if let Some(err) = last_account_error {
        broadcast_terminated(
            &ctx.delivery,
            EventScope::Cursor(scope.clone()),
            crate::engine_errors::recovery_exhaustion_error(
                err,
                scope.clone(),
                bifrost_types::AccountOperation::EstablishCursor,
            ),
        );
    }
    broadcast_warning(
        &ctx.delivery,
        Some(scope.clone()),
        bifrost_types::Warning::user_safe(
            bifrost_types::WarningKind::Engine(
                bifrost_types::EngineNotice::EstablishRetryBudgetExhausted,
            ),
            "scope re-establishment retry budget exhausted",
        )
        .with_scope(ErrorScope::Cursor(scope.clone()))
        .with_optional_error(warning_error)
        .with_protocol_detail(DiagnosticText::support_only(format!(
            "scope: {scope:?}; attempts: {}",
            REOPEN_RETRY_BUDGET.0
        ))),
    );
}
