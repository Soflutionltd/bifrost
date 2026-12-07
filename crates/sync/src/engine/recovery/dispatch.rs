//! Project recovery plans into engine actions.

use super::{schema::handle_schema_incompatible, scoped::*, *};
use crate::engine::reattach::{Restarted, restart_account, restart_account_watching};

/// Dispatch an `AccountError` to the engine's recovery machinery.
///
/// Projects already dispatched failures through `plan_recovery` so `RecoveryPlan`
/// drives the dispatch. The `scope` argument is the worker's
/// convenience-suggested scope: scope-bound directives use the
/// directive's own scope when present; account-wide directives ignore
/// it.
///
/// Returns the obligation the caller must park because nothing else will raise
/// it again: a repair of a cursorless scope declined under a pause (a lifecycle
/// `Created` scope, or a deferred inventory scope, has no failing cursor for the
/// poll to re-raise the directive from - see [`DeferredScopeRepairs`]), or an
/// account schema reset that was declined under a pause or exhausted its retry
/// budget, with the scopes it owes re-establishment (see
/// [`DeferredSchemaReset`]). Every other outcome is [`RecoveryFollowUp::None`].
/// A directive dispatched under the reopen lock parks its own follow-up before
/// releasing it, and returns `None`.
pub(crate) async fn handle_account_error(
    ctx: &RecoveryContext<'_>,
    scope: Option<CursorScope>,
    error: AccountError,
) -> RecoveryFollowUp {
    use crate::recovery::RecoveryPlan;
    // The originating drive, push lane, or deferred-inventory owner already
    // recorded throttle and telemetry effects. Repeating dispatch here moves
    // relative hold deadlines forward just because the listener was queued.
    let plan = crate::recovery::plan_recovery(error.clone());
    let mut deferred = RecoveryFollowUp::None;
    match plan {
        RecoveryPlan::Retry(advice) => {
            // The reopen listener is a serialization point for real
            // engine directives. Never sleep here: no failed operation is retried
            // after such a sleep, and blocking this task would hold
            // RestartScope / RestartAccount requests behind an inert
            // provider Retry-After delay.
            tracing::debug!(
                target: "bifrost.sync.recovery",
                account = ?&ctx.account_id,
                scope = ?scope,
                retry = ?advice,
                "retry recovery reached reopen listener; caller owns the retry"
            );
        }
        RecoveryPlan::Reconcile(advice) => {
            // The poll loop / push reconciler perform the actual probe;
            // if we reach this branch via the reopen listener their
            // next pass owns the reconcile. Surface the actions for
            // telemetry so dropped guidance is visible.
            log_reconcile_advice(ctx, scope.as_ref(), &error, &advice);
        }
        RecoveryPlan::Engine(directive) => {
            // Every directive except `RestartAccount` is a bounded,
            // scope-local repair that must not interleave with a
            // connection swap, so it takes the serialization lock here.
            // RestartScope and SchemaIncompatible deliberately retain the
            // guard across their retry backoff. Releasing it during a sleep
            // would let a reopen replace the account and registry topology
            // halfway through the delete-then-establish transaction, or let
            // a second recovery establish the same scope concurrently. The
            // queueing cost is bounded by the three-attempt budget and is the
            // price of keeping recovery transitions serial.
            //
            // `RestartAccount` must NOT take it here. It waits for the
            // boundary to read `Run` before each attempt, and that wait is
            // unbounded: a consumer can pause and hold the account idle
            // indefinitely. Holding the lock across it made
            // `unsubscribe_push` - which needs the same lock - hang for
            // the entire pause, so push teardown was unavailable exactly
            // when a consumer was trying to detach cleanly. The lock it
            // does need is taken in `restart_account`'s admitted open loop,
            // spanning only the open and the swap. Reintroducing an acquisition
            // here deadlocks against that one rather than silently regressing.
            //
            // `DowngradeStrategy` restarts the account too, so the same
            // holds: taking the lock here made its `restart_account` wait
            // forever on the restart loop's acquisition of this very
            // (non-reentrant) mutex, hanging recovery on the first strategy
            // downgrade. Its trailing scope restart takes the lock itself.
            let _reopen_guard = match directive {
                EngineDirective::RestartAccount | EngineDirective::DowngradeStrategy(_) => None,
                _ => Some(ctx.reopen_lock.lock().await),
            };
            if _reopen_guard.is_some()
                && (stale_generation(ctx) || stale_attribution(ctx, &directive))
            {
                return RecoveryFollowUp::None;
            }
            let followup = handle_engine_directive(ctx, scope, directive, error).await;
            if _reopen_guard.is_some() {
                // Parked while the lock is still held, so a schema clear that
                // takes parked obligations under the same lock cannot run
                // between this decision and its parking and miss it.
                ctx.park_followup(followup);
            } else {
                deferred = followup;
            }
        }
        RecoveryPlan::Terminal(fatal) => {
            // Deferred inventory returns FusionOutcome::Terminated only after
            // fusion (including forward_inventory_batch) publishes the error.
            // Other producers send only Engine directives here. Publishing a
            // terminal again would duplicate the consumer's notification.
            // Keep this entry effect-free for terminal advice. Emit a
            // `TelemetryView` structured log so dashboards pivot on
            // stable fields rather than `?debug` text.
            let err = fatal.as_ref();
            let view = err.telemetry_fields();
            tracing::warn!(
                target: "bifrost.sync.changes",
                account = ?&ctx.account_id,
                scope = ?scope,
                kind = view.kind_discriminant,
                message_key = view.message_key,
                recovery = view.recovery_discriminant,
                provider = ?view.provider,
                protocol = ?view.protocol,
                status = ?view.status,
                operation = ?view.operation,
                "terminal recovery; engine takes no automated action"
            );
        }
    }
    deferred
}

fn log_reconcile_advice(
    ctx: &RecoveryContext<'_>,
    scope: Option<&CursorScope>,
    error: &AccountError,
    advice: &ReconcileAdvice,
) {
    let actions: Vec<&'static str> = advice
        .guidance
        .actions
        .iter()
        .map(|a| match a {
            ReconcileAction::CheckTarget => "check-target",
            ReconcileAction::DedupeByClientId => "dedupe-by-client-id",
            ReconcileAction::ObserveOnly => "observe-only",
            // `ReconcileAction` is `#[non_exhaustive]`; new variants
            // are surfaced as a stable tag so dashboards don't lose
            // signal silently.
            _ => "unknown",
        })
        .collect();
    tracing::warn!(
        target: "bifrost.sync.changes",
        account = ?&ctx.account_id,
        scope = ?scope,
        kind = ?error.kind(),
        message_key = error.message_key(),
        reason = ?advice.reason,
        actions = ?actions,
        "reconcile recovery reached reopen listener"
    );
}

async fn handle_engine_directive(
    ctx: &RecoveryContext<'_>,
    fallback_scope: Option<CursorScope>,
    directive: EngineDirective,
    error: AccountError,
) -> RecoveryFollowUp {
    // The scope of a declined repair that nothing will raise again; see
    // `handle_account_error`.
    let mut deferred = RecoveryFollowUp::None;
    // Every current directive has an explicit dispatch arm. The required
    // non-exhaustive fallback makes a future variant visible in logs until a
    // human gives it an intentional engine action.
    match directive {
        EngineDirective::RestartScope(directive_scope) => {
            // Pass the directive's own scope to broadcast_warning so
            // the multiplexer event's `scope` matches the affected
            // scope - not the worker-suggested fallback. (sync-N4)
            deferred = repair_or_park(ctx, directive_scope, None).await;
        }
        EngineDirective::DowngradeCapabilityForScope(directive_scope) => {
            // The `RestartScope` repair, announced once the engine has taken
            // the failure on: when the repair is admitted, or when a cursorless
            // scope's obligation is parked (capacity or pause), since such a
            // scope has no poll to raise the directive, and its warning, again.
            // A registered scope declined or deferred is not announced: its
            // poll re-raises the directive and the repair that runs then
            // announces it, so one downgrade is not reported twice.
            let warning = bifrost_types::Warning::user_safe(
                bifrost_types::WarningKind::Engine(
                    bifrost_types::EngineNotice::ScopeCapabilityDowngraded,
                ),
                format!("scope capability downgraded: {directive_scope:?}"),
            )
            .with_scope(ErrorScope::Cursor(directive_scope.clone()))
            .with_error(error.clone())
            .with_protocol_detail(DiagnosticText::support_only(format!("{directive_scope:?}")));
            deferred = repair_or_park(ctx, directive_scope, Some(warning)).await;
        }
        EngineDirective::RestartAccount => {
            restart_account(ctx).await;
        }
        EngineDirective::DowngradeStrategy(downgrade) => {
            // A request already stale is declined before `restart_account`,
            // which pays pacing holds before its own check: a stale request
            // there could exhaust the wait budget and pause the account that
            // replaced the one it was raised against, and holds up the serial
            // listener meanwhile. The lock is released again for the
            // restart's independently admitted loop.
            //
            // The lifecycle of the scope the downgrade is about is sampled
            // under the same guard (epoch first, as a drive samples it): its
            // epoch, and its incarnation when registered. A quarantine or
            // restart dispatched under the lock lands either before the
            // sample, which then names what it left, or after it, which the
            // tail's checks see. See `tail_context`.
            //
            // The account the restart targets is pinned under the same guard:
            // the stamp's, or for an unstamped request the one installed now.
            // `restart_account` reads an unstamped request's target when it
            // starts, after this guard is released, so an explicit reattach
            // landing in between would have made it restart the replacement
            // while the tail still carried a scope sample from the account it
            // replaced. Pinned, that reattach supersedes the request instead.
            let (sampled, pinned) = {
                let _reopen_guard = ctx.reopen_lock.lock().await;
                if stale_generation(ctx) || stale_attribution(ctx, &EngineDirective::RestartAccount)
                {
                    return RecoveryFollowUp::None;
                }
                let pinned = RecoveryContext {
                    slot: ctx.slot,
                    writer: ctx.writer,
                    expected_generation: Some(
                        ctx.expected_generation
                            .unwrap_or_else(|| ctx.current.load().generation()),
                    ),
                    attributed: ctx.attributed.clone(),
                    scope_presence: ctx.scope_presence,
                    failed_drive: ctx.failed_drive,
                    attributed_fence: ctx.attributed_fence,
                    observed_schema_reset: ctx.observed_schema_reset,
                    superseded: ctx.superseded,
                };
                let sampled = match error.scope() {
                    Some(ErrorScope::Cursor(scoped)) => {
                        let epoch = ctx.cursors.lifecycle_epoch(scoped);
                        Some((
                            epoch,
                            crate::engine::supervisor::current_scope_incarnation(
                                &ctx.cursors,
                                scoped,
                            ),
                        ))
                    }
                    _ => None,
                };
                (sampled, pinned)
            };
            // Only an account that actually restarted gets the warning and the
            // scope repair. `restart_account` declines a stale request (by
            // generation and attribution, under its own lock) and gives up
            // after an exhausted budget, pausing the account; the user is told
            // about a downgrade only when the engine took it on, so neither
            // outcome announces one. The scope restart deletes the scope's
            // cursor before it re-establishes; after an exhausted budget the
            // account is paused, the establishment is refused, and the deleted
            // scope would stay gone after resume.
            // The tail below keeps the request's own context: its authority is
            // the generation this restart installed, not the pinned one the
            // restart itself replaced.
            let watch = match error.scope() {
                Some(ErrorScope::Cursor(scoped)) => Some(scoped),
                _ => None,
            };
            let Some(Restarted {
                generation: installed,
                watched: cutover,
            }) = restart_account_watching(&pinned, watch).await
            else {
                return RecoveryFollowUp::None;
            };
            // Route the warning to the scope the downgrade is actually
            // about: the originating error's cursor scope when it names
            // one (the same signal the immediate re-establish below
            // keys on), else the worker's suggestion, else account. Sent
            // before the tail can decline: the account change it reports
            // has happened either way.
            let warning_scope = match error.scope() {
                Some(ErrorScope::Cursor(scoped)) => Some(scoped.clone()),
                _ => fallback_scope.clone(),
            };
            broadcast_warning(
                &ctx.delivery,
                warning_scope,
                bifrost_types::Warning::user_safe(
                    bifrost_types::WarningKind::StrategyDowngraded,
                    format!("downgraded sync strategy: {downgrade:?}"),
                )
                .with_strategy_downgrade(downgrade)
                .with_error(error.clone())
                .with_protocol_detail(DiagnosticText::support_only(format!("{downgrade:?}"))),
            );
            // If the originating error was scoped to a cursor, also
            // re-establish that scope so the downgrade takes effect
            // immediately rather than at the next poll.
            // The dispatch took no lock for this directive (see there); the
            // scope restart needs the same serialization every other scope
            // repair runs under, so it takes it now that the account restart
            // has released it. It is the `RestartScope` repair exactly, capacity
            // deferral and pause decline included: a pause landing between the
            // account restart and this repair declines it without touching the
            // scope. A scope the replacement left registered needs nothing more,
            // since the repair only brings forward what its next poll under the
            // downgraded account does anyway; one it left cursorless has no poll
            // to re-raise anything, so its restart is parked, under this guard
            // as every directive dispatched under the lock parks its own.
            if let Some(ErrorScope::Cursor(scoped)) = error.scope() {
                let _reopen_guard = ctx.reopen_lock.lock().await;
                let tail = tail_context(ctx, scoped, sampled, cutover);
                // Anything but the replacement this request installed means a
                // later restart owns the account now (another directive's, or
                // a deferred walk's inline recovery). Compared with what the
                // restart reported, not with a successor of the stamp, so an
                // unattributed consumer injection is fenced the same way.
                let tail = tail.filter(|tail| {
                    ctx.current.load().generation() == installed
                        && !stale_attribution(tail, &EngineDirective::RestartScope(scoped.clone()))
                });
                let Some(tail) = tail else {
                    tracing::debug!(
                        target: "bifrost.sync.recovery",
                        account = ?&ctx.account_id,
                        "declining stale scope repair after strategy downgrade"
                    );
                    return RecoveryFollowUp::None;
                };
                let followup = repair_or_park(&tail, scoped.clone(), None).await;
                ctx.park_followup(followup);
            }
        }
        EngineDirective::SchemaIncompatible => {
            let mut extra = HashMap::new();
            if let Some((scope, epoch)) = ctx.attributed.clone() {
                extra.insert(scope, epoch);
            } else if let Some(scope) = fallback_scope {
                extra.insert(scope.clone(), ctx.cursors.lifecycle_epoch(&scope));
            }
            deferred = if let Some(observed) = ctx.observed_schema_reset {
                super::schema::run_parked_schema_reset(ctx, extra, observed).await
            } else {
                handle_schema_incompatible(ctx, extra).await
            };
        }
        EngineDirective::OperatorOverrideRequired { reason } => {
            // Auto-pause the account: the engine no longer drives work
            // for it until the consumer flips `AccountControl::Resume`.
            // The reason is bounded (`PauseReason::OperatorOverrideRequired`);
            // the typed directive reason rides through the warning too.
            // (sync-D9)
            // Deliberately account-scoped, not the worker's fallback:
            // the directive pauses the WHOLE account, and a consumer
            // routing the warning to one folder's scope would misfile
            // an account-wide condition.
            broadcast_warning(
                &ctx.delivery,
                None,
                operator_override_warning(reason, error),
            );
            // Under the dispatch's reopen guard, before the pause.
            retain_walked_scope(ctx);
            engine_pause(ctx, PauseReason::OperatorOverrideRequired);
        }
        EngineDirective::DisableScope(directive_scope) => {
            disable_scope(ctx, directive_scope, error.clone()).await;
        }
        // EngineDirective is #[non_exhaustive] from bifrost-types; new
        // variants land here unhandled and require explicit dispatch
        // before they ship. The fallback warns rather than silently
        // routing.
        other => {
            tracing::warn!(
                ?other,
                "unhandled engine directive; defaulting to no-op until dispatch is wired"
            );
        }
    }
    deferred
}

/// The context the strategy-downgrade tail repairs `scope` under, built under
/// the reopen lock the tail retook: the request's own, plus the lifecycle
/// `sampled` from the scope before the account restart (its epoch, and its
/// incarnation when it was registered).
///
/// The sample is an extra guard, never a replacement for the producer's
/// attribution: an attribution or presence the request already carries is
/// kept verbatim. Otherwise the tail is attributed to `scope` at the sampled
/// epoch, so a deletion or quarantine since (which moves the epoch) declines
/// it rather than having the repair adopt the new epoch and re-establish a
/// disabled scope. A presence expectation is added only when the request
/// carries none and names no scope or this one at the sampled epoch (a
/// deferred walk attributed to another scope is declined by
/// `stale_attribution`'s target check anyway):
///
/// - The scope is registered now and was at the sample: a cutover keeps a
///   retained scope's incarnation, so anything but the sampled one is a
///   replacement within the installed generation (another directive's
///   restart, a restored quarantine), whose fresh cursor the tail must not
///   reset; its own poll under the downgraded account serves it.
/// - The scope is cursorless now: the tail repairs it, as the obligation a
///   replacement that left it cursorless is owed, but only while it stays
///   cursorless. A deferred walk holding the scope's owner can install a cursor
///   after this check; the owner-side recheck then declines rather than reset
///   or condemn it.
///
/// - The scope was cursorless at the sample and is registered now: `cutover`
///   tells the two establishments apart. When the restart's own cutover kept
///   or established the cursor, `cutover` is its incarnation, and the tail
///   brings that cursor forward while it is still the one registered. When it
///   is `None`, the cursor was installed after the cutover by another
///   establishment (a deferred walk, another directive), already under the
///   downgraded account, and the tail declines rather than reset it: `None`
///   is returned.
///
/// Limits. The sample cannot see a
/// provider deletion that bumped the epoch before it was taken (local
/// retirement runs outside the reopen lock), but such a deletion is still
/// pending until the listener handles its queued `ScopeDeleted`, and
/// `repair_or_park` declines a pending deletion's scope.
pub(super) fn tail_context<'a>(
    ctx: &RecoveryContext<'a>,
    scope: &CursorScope,
    sampled: Option<(
        crate::cursor::LifecycleEpoch,
        Option<crate::cursor::ScopeIncarnation>,
    )>,
    cutover: Option<crate::cursor::ScopeIncarnation>,
) -> Option<RecoveryContext<'a>> {
    let mut attributed = ctx.attributed.clone();
    let mut scope_presence = ctx.scope_presence;
    if let Some((epoch, incarnation)) = sampled {
        let compatible = match &ctx.attributed {
            None => true,
            Some((walked, walked_epoch)) => walked == scope && *walked_epoch == epoch,
        };
        if compatible && scope_presence.is_none() {
            attributed = Some((scope.clone(), epoch));
            let now = crate::engine::supervisor::current_scope_incarnation(&ctx.cursors, scope);
            scope_presence = match (incarnation, now) {
                (_, None) => Some(super::ScopePresence::Absent),
                (Some(sampled), Some(_)) => Some(super::ScopePresence::Registered(sampled)),
                (None, Some(_)) => Some(super::ScopePresence::Registered(cutover?)),
            };
        }
    }
    Some(RecoveryContext {
        slot: ctx.slot,
        writer: ctx.writer,
        expected_generation: ctx.expected_generation,
        attributed_fence: ctx
            .attributed_fence
            .filter(|_| attributed == ctx.attributed),
        attributed,
        scope_presence,
        failed_drive: None,
        observed_schema_reset: ctx.observed_schema_reset,
        superseded: ctx.superseded,
    })
}

/// The scope restart a `RestartScope` directive, a
/// `DowngradeCapabilityForScope` directive and the `DowngradeStrategy` tail all
/// run, under the reopen lock: defer on a capacity miss, otherwise restart, and
/// when a pause declines it, hand back a park for a scope with no registered
/// cursor.
///
/// A declined repair of a scope with no registered cursor - a deferred
/// inventory scope whose walk terminated before any cursor exists, a lifecycle
/// `Created` scope, or one a strategy downgrade's replacement left cursorless -
/// has no failing cursor to re-raise it after resume, so it is handed back for
/// the listener to re-offer. A scope WITH a cursor needs nothing: the poll
/// raises it again.
///
/// `announce` is broadcast once the engine has taken the failure on: when the
/// restart passes its recheck under the scope's owner, or when the cursorless
/// scope's obligation is parked.
/// A capacity park is installed here; a returned `ParkScope` is installed by
/// the listener or absorbed by a `Restart` already parked at the same epoch,
/// which serves it either way (a pending obligation at a newer epoch cannot
/// exist, since the decline was made at the current one).
async fn repair_or_park(
    ctx: &RecoveryContext<'_>,
    scope: CursorScope,
    announce: Option<bifrost_types::Warning>,
) -> RecoveryFollowUp {
    let emit = |scope: &CursorScope, announce: Option<bifrost_types::Warning>| {
        if let Some(warning) = announce {
            broadcast_warning(&ctx.delivery, Some(scope.clone()), warning);
        }
    };
    if ctx
        .failed_drive
        .is_some_and(|drive| ctx.cursors.drive_generation(&scope) != drive)
    {
        return RecoveryFollowUp::None;
    }
    let epoch = repair_epoch(ctx, &scope);
    // A folder the provider deleted is not restarted, nor its restart parked:
    // the queued deletion retires and purges it.
    if deletion_pending(ctx, &scope) {
        return RecoveryFollowUp::None;
    }
    if let Some(parked) =
        defer_or_park(ctx, &scope, epoch, ScopeRepair::Restart, Condemn::Directive).await
    {
        if parked {
            emit(&scope, announce);
        }
        return RecoveryFollowUp::None;
    }
    let Some(activity) = begin_scope_repair(ctx, &scope) else {
        if ctx.cursors.snapshot(&scope).is_some() {
            return RecoveryFollowUp::None;
        }
        let followup = park_declined_restart(ctx, scope.clone(), epoch).await;
        if matches!(followup, RecoveryFollowUp::ParkScope { .. }) {
            emit(&scope, announce);
        }
        return followup;
    };
    // Announced by the restart once its owner-side recheck has decided it
    // runs: a deletion or replacement landing while it waited for the owner
    // declines it, and a declined repair is not one the engine took on.
    restart_scope_admitted(ctx, scope, epoch, &activity, |scope| emit(scope, announce)).await;
    RecoveryFollowUp::None
}

/// True when this request is stamped with the generation of an incarnation
/// that has since been replaced. Called under the reopen lock, before any
/// effect: reattach swaps the incarnation under that same lock, so the read
/// cannot straddle a swap. It reads the installed incarnation, not the
/// account-generation watch, which reattach publishes only after the swap.
pub(in crate::engine) fn stale_generation(ctx: &RecoveryContext<'_>) -> bool {
    let stale = ctx
        .expected_generation
        .is_some_and(|g| g != ctx.current.load().generation());
    if stale {
        tracing::debug!(
            target: "bifrost.sync.recovery",
            account = ?&ctx.account_id,
            "declining stale recovery raised against a replaced account"
        );
    }
    stale
}

/// True when this request is attributed to a scope lifecycle (a deferred
/// inventory walk's failure carries the scope it walked and the epoch it was
/// recorded at; a stamped drive also the registry incarnation it drove) that
/// has ended or whose cursor has been replaced, or when its scoped directive
/// targets another scope. Called under the reopen lock, before any effect. A walk that crossed
/// a provider deletion or a quarantine reports about the retired lifecycle: it
/// must not restart, disable or schema-clear on its behalf, and in particular
/// must not establish a quarantined scope again. The walk's epoch describes
/// only the scope walked, so it cannot authorize an action on another one. A
/// deferred walk never reaches the target check with such a directive:
/// `recover_walk` drops it first and hands its own scope on, so the check
/// guards every other attributed request.
pub(in crate::engine) fn stale_attribution(
    ctx: &RecoveryContext<'_>,
    directive: &EngineDirective,
) -> bool {
    let Some((walked, epoch)) = &ctx.attributed else {
        return false;
    };
    let target = match directive {
        EngineDirective::RestartScope(scope)
        | EngineDirective::DisableScope(scope)
        | EngineDirective::DowngradeCapabilityForScope(scope) => Some(scope),
        _ => None,
    };
    let ended = ctx.cursors.lifecycle_epoch(walked) != *epoch
        || target.is_some_and(|target| target != walked)
        || ctx
            .scope_presence
            .is_some_and(|presence| presence.lost(&ctx.cursors, walked));
    let superseded = !ended
        && ctx
            .attributed_fence
            .is_some_and(|fence| ctx.coverage.scope_fence(walked) != fence);
    // Declined for the fence alone: the lifecycle the walk reported on is
    // still the scope's, but its lineage was superseded by a reset or repair
    // that need not owe this cursorless scope (an account schema clear owes
    // only registered, parked and triggering scopes). The producer hands the
    // scope on rather than leave it with no wakeup.
    if superseded && let Some(flag) = ctx.superseded {
        flag.store(true, std::sync::atomic::Ordering::Relaxed);
    }
    let stale = ended || superseded;
    if stale {
        tracing::debug!(
            target: "bifrost.sync.recovery",
            account = ?&ctx.account_id,
            scope = ?walked,
            "declining recovery attributed to an ended scope lifecycle or naming another scope"
        );
    }
    stale
}

/// Before a deferred walk's recovery pauses the account (an account restart
/// that exhausted its budget or wait allowance, an operator override), keep
/// the walked scope for resume. The scope is cursorless, so no poll raises
/// anything after resume; an enterprise user who resumes an account expects
/// the folder whose listing was interrupted to fill in, not to stay empty
/// until the next restart.
///
/// Called under the reopen lock, before the pause is published, so a schema
/// clear dispatched later finds the obligation parked and takes it. Parked as
/// a `Resume` bound to the walk's incarnation: the failure says nothing
/// against the stored row, so the walk's acknowledged progress is kept, and a
/// replacement installed meanwhile owns the scope through its own discovery.
/// A no-op for every other producer (only a walk carries `attributed_fence`),
/// for a moved fence (the superseded-walk handoff owns that case), and for a
/// scope something else owns already (see [`AccountSlot::walk_scope_unowned`]).
pub(in crate::engine) fn retain_walked_scope(ctx: &RecoveryContext<'_>) {
    let (Some((scope, epoch)), Some(fence)) = (&ctx.attributed, ctx.attributed_fence) else {
        return;
    };
    let generation = ctx
        .expected_generation
        .unwrap_or_else(|| ctx.current.load().generation());
    if ctx.coverage.scope_fence(scope) != fence
        || !ctx.walk_scope_unowned(scope, *epoch, generation)
    {
        return;
    }
    ctx.deferred_repairs.park_until_run(
        scope.clone(),
        *epoch,
        generation,
        ScopeRepair::Resume,
        ctx.slot,
    );
}

/// Keep the bounded reason for routing and the rejected advice for support.
/// An operator must be able to identify what the engine could not handle.
fn operator_override_warning(
    reason: bifrost_types::OperatorOverrideReason,
    error: AccountError,
) -> bifrost_types::Warning {
    let detail = match &reason {
        bifrost_types::OperatorOverrideReason::UnsupportedRecoveryClassification => {
            format!(
                "unsupported recovery classification: {:?}",
                error.recovery()
            )
        }
        _ => reason.to_string(),
    };
    // Operator override is IT configuration. Keep its details visible to
    // support and out of the user-facing warning.
    bifrost_types::Warning::support_only(
        bifrost_types::WarningKind::Engine(bifrost_types::EngineNotice::OperatorOverrideRequired(
            reason,
        )),
        detail.clone(),
    )
    .with_scope(ErrorScope::Account)
    .with_error(error)
    .with_protocol_detail(DiagnosticText::support_only(detail))
}

#[cfg(test)]
mod tests {
    use super::operator_override_warning;
    use bifrost_types::{
        AccountErrorBuilder, AuthCause, DetailVisibility, EngineNotice, ErrorScope,
        OperatorOverrideReason, PrimaryCause, StateCause, WarningKind,
    };

    #[test]
    fn unsupported_recovery_warning_retains_rejected_classification() {
        // No current RecoveryClass reaches the future-variant fallback. Feed
        // its bounded reason into the real warning constructor with distinct
        // advice, so erasing the classification cannot satisfy this test.
        for (cause, classification) in [
            (PrimaryCause::Auth(AuthCause::Expired), "AuthLost"),
            (
                PrimaryCause::State(StateCause::SchemaIncompatible),
                "Engine(SchemaIncompatible)",
            ),
        ] {
            let error = AccountErrorBuilder::new(cause)
                .try_build()
                .expect("valid failure");
            assert_eq!(format!("{:?}", error.recovery()), classification);
            let warning = operator_override_warning(
                OperatorOverrideReason::UnsupportedRecoveryClassification,
                error,
            );
            let expected = format!("unsupported recovery classification: {classification}");
            assert_eq!(warning.message.as_str(), expected);
            assert_eq!(warning.message.visibility, DetailVisibility::SupportOnly);
            let detail = warning.protocol_detail.expect("support evidence");
            assert_eq!(detail.as_str(), expected);
            assert_eq!(detail.visibility, DetailVisibility::SupportOnly);
            assert!(matches!(
                warning.kind,
                WarningKind::Engine(EngineNotice::OperatorOverrideRequired(
                    OperatorOverrideReason::UnsupportedRecoveryClassification
                ))
            ));
            assert_eq!(warning.scope, Some(ErrorScope::Account));
            assert_eq!(
                format!("{:?}", warning.error.expect("original error").recovery()),
                classification
            );
        }
    }
}
