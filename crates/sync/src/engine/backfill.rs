//! The backfill orchestrator: scope rescan, resume planning, and the
//! per-partition walk.

use super::*;
use crate::backfill::marker::{MarkerOutcome, emit_backfill_complete};
use crate::backfill::plan::{ScopeResume, backfill_plan_for, needs_whole_scope_retry};
use crate::backfill::scan::{BackfillScan, ParkedWalk};
use crate::cursor::coverage::LossAuthority;

#[cfg(test)]
#[path = "reset_loss_tests.rs"]
mod reset_loss_tests;

#[cfg(test)]
#[path = "backfill_order_tests.rs"]
mod order_tests;

/// The backfill-specific half of the orchestrator's wiring; everything
/// slot-wide rides in the [`SlotContext`]. Publication always uses the slot
/// delivery endpoint, so this wiring needs no broadcast sender or enable flag.
pub(super) struct BackfillWiring {
    pub live: Arc<LiveSupersedes>,
    pub registry: Arc<BackfillRegistry>,
    pub config: BackfillConfig,
    /// Scope incarnations whose cold-start inventory the fusion worker
    /// owns; the orchestrator must not double-publish them.
    pub fusion_owned_scopes: HashSet<CursorScope>,
}

/// Backfill orchestrator. Walks the registered cursor scopes and runs
/// one partition pass per scope via `BackfillRunner::run_partition`.
///
/// The runner filters through the slot's shared `LiveSupersedes` set,
/// which no production path populates (see `LiveSupersedes`).
///
/// Resume: the in-memory `BackfillRegistry` is wiped on detach, so the
/// only durable record of backfill progress is the consumer-acked
/// `BackfillCheckpoint` in the `CheckpointStore`. Before walking a scope
/// the orchestrator reads that checkpoint back via `get_backfill` and
/// hands it to `BackfillPlan::resume`, which either skips a scope a prior
/// run finished (the steady-state delta case - it must not re-walk at
/// all) or resumes after the furthest durably-checkpointed full page
/// instead of re-paginating from page 0 on every re-attach.
pub(super) async fn run_backfill_orchestrator(ctx: SlotContext, wiring: BackfillWiring) {
    // The producer's door onto the account's backfill bound. Taken
    // before the destructure below so it carries the slot's shutdown token.
    let backfill_bound = ctx.backfill_bound();
    let account = Arc::clone(&ctx.current);
    let account_id = ctx.account_id.clone();
    let cursors = Arc::clone(&ctx.cursors);
    let shutdown = ctx.shutdown.clone();
    let subscriber_notify = Arc::clone(&ctx.subscriber_notify);
    let control = ctx.control.clone();
    let throttles = Arc::clone(&ctx.throttles);
    let coverage = Arc::clone(&ctx.coverage);
    let writer_tx = ctx.writer();
    let delivery = Arc::clone(&ctx.delivery);
    let BackfillWiring {
        live,
        registry,
        config,
        fusion_owned_scopes,
    } = wiring;
    let publisher = crate::delivery::PagePublisher::new(
        Arc::clone(&delivery),
        control.clone(),
        writer_tx.clone(),
        shutdown.clone(),
    );
    let mut scan = BackfillScan::default();
    scan.publish(
        &registry,
        account_id.clone(),
        Arc::clone(&cursors),
        Arc::clone(&coverage),
    );
    // Cold-start backfill pages broadcast onto the per-account channel
    // during `attach`, but a consumer can only call
    // `account_changes_stream` after `attach` inserts the slot into
    // `self.accounts`. A `tokio::broadcast` receiver that subscribes
    // late starts at the ring's tail and never sees values sent before
    // it joined (the slot's sentinel receiver keeps `receiver_count()`
    // at 1, so the send "succeeds" yet lands in front of no real
    // reader). For a `Ready`-cursor account whose entire cold start
    // rides backfill - Gmail `CursorScope::Account`, JMAP
    // `CursorScope::Type(Email)` - that silently drops the initial
    // inventory page, so the consumer ingests zero objects. Park until a
    // real subscriber arrives, exactly as
    // `run_deferred_inventory_establishment` does for the fusion path,
    // so the first page is observed rather than raced away. (sync-N3)
    if !wait_for_subscriber_servicing_discards(
        &delivery,
        &subscriber_notify,
        &shutdown,
        &coverage,
        &writer_tx,
        &account_id,
        &fusion_owned_scopes,
    )
    .await
    {
        return;
    }
    // Fusion-owned scopes are excluded by identity, not by whether the
    // fusion worker happened to install their cursor before this scan.
    // Keep scanning for new scope incarnations for the lifetime of the
    // attach so lifecycle creation and explicit re-establishment receive
    // their own cold-start pass.
    loop {
        // The pass's roster: the incarnations live as it starts, each
        // handed at most one turn. A scope that parks or is abandoned cannot
        // take every turn of the pass, and an incarnation registered
        // mid-pass (a recreated folder) joins the next pass rather than
        // jumping ahead of a folder that has been waiting all along.
        let mut roster: HashSet<(CursorScope, crate::cursor::ScopeIncarnation)> =
            cursors.all_scope_incarnations().into_iter().collect();
        'scopes: loop {
            if shutdown.is_cancelled() {
                return;
            }
            // RE-GATE on subscriber loss, not just once before the first scan.
            //
            // The receiver-drop sweep wakes a parked producer, and if the
            // consumer that left was the only one, the pages that follow reach
            // the sentinel receiver alone and are retired the moment they are
            // sent. Without this the walk would run its remaining inventory into
            // nobody, reach its completion sentinel, and `record_attempt(.., true)`
            // would settle the incarnation permanently - so a consumer that
            // reattaches gets no inventory and no retry, and no amount of waiting
            // helps. Parking here is the same answer the first gate gives, for
            // the same reason.
            if !wait_for_subscriber_servicing_discards(
                &delivery,
                &subscriber_notify,
                &shutdown,
                &coverage,
                &writer_tx,
                &account_id,
                &fusion_owned_scopes,
            )
            .await
            {
                return;
            }
            // Eligibility and rank are read at every pick, AFTER the
            // subscriber wait, so a folder the user opens (or a parked walk
            // whose hold expired) while another scope walks gets the next
            // turn. A running walk is never preempted. `select` always sees
            // the whole registry (a subset would prune live keys' parked
            // drivers and loss evidence); the roster filters its answer.
            let mut eligible = scan.select(
                cursors.all_scope_incarnations(),
                &fusion_owned_scopes,
                tokio::time::Instant::now(),
                &coverage,
            );
            eligible.retain(|key| roster.contains(key));
            let Some((scope, incarnation)) =
                next_backfill_scope(eligible, &ctx.viewed_scopes, &cursors)
            else {
                break 'scopes;
            };
            roster.remove(&(scope.clone(), incarnation));
            let incarnation_key = (scope.clone(), incarnation);
            // Read before validating the registry snapshot. A reset between
            // validation and this read must not lend an old scan entry its
            // replacement's fence, especially for pre-retry deletion.
            // The backfill floor is read under the same lock: a discard landing
            // between two separate reads would be adopted by one and not the
            // other.
            let (fence_at_entry, floor_at_entry) = coverage.backfill_walk_start(&scope);
            // The pick above is a snapshot, and the fence was read after it.
            // Re-check that the incarnation is still the live one rather than
            // walking a scope the registry has since dropped or re-established.
            if !cursors.all_scope_incarnations().contains(&incarnation_key) {
                continue;
            }
            let parked = scan.take_parked(&incarnation_key);
            let (
                lane_generation,
                mut driver,
                mut pending_partition,
                undelivered_before,
                fence_at_walk_start,
                backfill_floor,
                labels,
            ) = if let Some(parked) = parked {
                if coverage.undelivered_watermark(&scope) != parked.undelivered_before {
                    scan.note_lost_pages(incarnation_key.clone());
                    // Bound to the request this loss left, never on the walk's
                    // fence alone: the discard service may already have settled
                    // it while the orchestrator waited for a subscriber, and a
                    // checkpoint-helper consumer may have earned progress since
                    // that an unbound delete would erase.
                    if let LossAuthority::Condemned(request) =
                        coverage.backfill_loss_authority(&scope, parked.fence_at_walk_start)
                    {
                        discard_backfill_progress(&writer_tx, &account_id, request).await;
                    }
                    scan.record_attempt(incarnation_key, false);
                    continue;
                }
                (
                    parked.lane_generation,
                    parked.driver,
                    Some(parked.pending),
                    parked.undelivered_before,
                    parked.fence_at_walk_start,
                    parked.backfill_floor,
                    parked.labels,
                )
            } else {
                // What the walk has to beat: any page that reaches nobody bumps
                // this, wherever it happens. Taken through the scan, as the
                // walk begins, so the settle is recorded against a validated
                // reading and an earlier scope's sweep is not charged here.
                let undelivered_before = scan.begin_walk(&incarnation_key, &coverage);
                // The incarnation this walk belongs to, snapshotted at its
                // START and carried into the completion marker, so a reset
                // anywhere inside the walk is never adopted as its own.
                let fence_at_walk_start = fence_at_entry;
                // Planning and writer barrier reads do no wire work. They
                // need no scheduler budget; partition admission below owns the
                // start gate and rechecks this original walk fence after waits.
                let ledger = match writer_tx.get_ledger().await {
                    Ok(ledger) => ledger,
                    Err(error) => {
                        // Unknown debt still stops the walk, but must not tell
                        // the operator to waive a barrier nobody has observed.
                        tracing::warn!(%error, ?scope, "backfill barrier query failed");
                        scan.record_attempt(incarnation_key, false);
                        continue;
                    }
                };
                if ledger.scope_has_blocked_barrier(&scope) {
                    tracing::debug!(
                        target: "bifrost.sync.backfill",
                        account = ?account_id,
                        scope = ?scope,
                        "backfill parked at operator-blocked barrier"
                    );
                    // Record the park as an attempt so the incarnation rejoins
                    // the exponential rescan delay. Skipping this leaves the
                    // scope's `failed` deadline in the past, so the 1s rescan
                    // tick re-asks the single account writer about the same
                    // blocked scope every second for as long as the operator
                    // leaves the block in place - and the writer is the task
                    // that also owns every durable mutation. `select` already
                    // withholds a scope until its delay elapses, so reusing it
                    // here parks the query on the same 5s-to-5min ramp the walk
                    // itself would have used.
                    scan.record_barrier_wait(incarnation_key);
                    continue;
                }
                let acc_arc = account.load_full();
                let acc: &dyn Account = acc_arc.as_ref().as_ref();
                // Both plan shapes drive the same `ScopeWalkDriver`, so the
                // only thing that differs between them is how the durable
                // checkpoint is turned into a starting driver: a fixed plan
                // has no positional "resume from here" (its partitions are a
                // known finite set), so its durable signal is binary, while an
                // open-ended page walk resumes at the furthest acked window.
                // `BackfillPlan::resume` is where that difference lives; the
                // walk below is shared, which is what keeps the two shapes
                // from drifting apart on barrier handling, completion-marker
                // withholding, or registry bookkeeping.
                let partitioning = acc.inventory_partitioning(&scope);
                let whole_scope_retry = needs_whole_scope_retry(&ledger, &scope, &partitioning);
                let plan = backfill_plan_for(
                    if whole_scope_retry {
                        bifrost_types::InventoryPartitioning::Full
                    } else {
                        partitioning
                    },
                    &scope,
                    config,
                    jiff::Timestamp::now(),
                );
                let labels = plan.labels();
                // A PRIOR attempt on this incarnation that lost pages disqualifies
                // the stored checkpoint as a resume position, and only for a
                // positional plan does that matter - but it matters a lot there. The
                // pages the departed consumer never received sit BEHIND the windows
                // the replacement did receive and acknowledge, so resuming after the
                // furthest acked window walks past the hole, hits its empty end
                // probe, and settles the incarnation having never re-offered the
                // lost pages to anybody. The retry has to start where the walk is
                // known whole, which is the walk's own beginning; `walk_from_scratch`
                // is exactly that answer, already defined as the no-checkpoint case.
                // Re-emitting acknowledged pages is idempotent, so the cost is
                // re-work, not correctness.
                //
                // Whether such a loss still condemns the stored rows is the
                // request map's answer, not the scan's note: the note says a
                // loss happened, the map says whether its rows are still there.
                // With no request standing at all, whatever removed it left the
                // rows trustworthy (see `LossAuthority::Clear`), and the walk
                // resumes, so progress a checkpoint-helper consumer earned after
                // the discard service settled the loss survives. A request of
                // any fence still standing condemns the rows, even for an
                // incarnation with no note of its own: a scope rediscovered
                // under a new incarnation, or a request a refused lineage begin
                // outdated while the store kept its rows.
                let authority = coverage.backfill_loss_authority(&scope, fence_at_walk_start);
                let restart_whole = match &authority {
                    LossAuthority::Replaced => {
                        scan.abandon(&incarnation_key);
                        continue;
                    }
                    LossAuthority::Clear => false,
                    LossAuthority::Condemned(_) => true,
                };
                let mut backfill_floor = floor_at_entry;
                if let LossAuthority::Condemned(request) = authority {
                    // Drop the previous attempt's durable footprint BEFORE walking,
                    // not only when the loss was noticed. The ack-time refusal
                    // repairs memory, but it cannot always repair the store: a loss
                    // that lands AFTER the marker's acknowledgement leaves that
                    // marker durable, and a detach before this retry lands its own
                    // would let the next attach read the stale marker back and answer
                    // `Skip` - the lost pages never re-offered, for good. Idempotent,
                    // and safe to fence here precisely because the retry has minted
                    // no ids yet. It also SETTLES this scope's outstanding request -
                    // in the writer after deletion succeeds. Keep the original
                    // walk fence: a reset during planning revokes this decision.
                    //
                    // The retry's backfill floor comes from the discard's own
                    // writer turn, so its own discard does not fence it and any
                    // later one does.
                    //
                    // Stale, a reset replaced the walk this decision was made
                    // for, and every page it published would be fenced: nothing
                    // is recorded against it, and the next rescan plans again
                    // from the registry under the current fence.
                    //
                    // Failed, the retry walks from scratch anyway, sampling the
                    // floor itself. Holding the walk until the delete succeeds
                    // was weighed and refused: a store that keeps refusing
                    // deletes would withhold the scope's inventory for the
                    // whole attachment, and an enterprise user expects the mail
                    // delivered, not held for bookkeeping. The retry's own
                    // committed completion marker settles the request instead
                    // (`settle_backfill_discard_by_proof`): it compacts the rows
                    // the delete was meant to remove. A retry whose marker never
                    // commits leaves the request standing, with consumer permits
                    // on the scope answering `Superseded`, until the subscriber
                    // gate's discard service (once no stream subscriber is left)
                    // or detach's copy retries the delete, which can fail too.
                    match discard_backfill_progress(&writer_tx, &account_id, request).await {
                        DiscardOutcome::Deleted(floor) => backfill_floor = floor,
                        DiscardOutcome::Stale => {
                            scan.abandon(&incarnation_key);
                            continue;
                        }
                        DiscardOutcome::Failed => backfill_floor = coverage.backfill_floor(),
                    }
                }
                // The backend returns authority even for a walk starting from
                // scratch. Every publication keeps that identity through a park.
                let selected = match writer_tx.read_backfill_lane(scope.clone()).await {
                    Ok(selected) => selected,
                    Err(err) => {
                        tracing::warn!(
                            target: "bifrost.sync.backfill",
                            scope = ?scope,
                            error = %err,
                            "{}", labels.resume_read_failed
                        );
                        scan.record_attempt(incarnation_key, false);
                        continue;
                    }
                };
                if restart_whole {
                    tracing::debug!(
                        target: "bifrost.sync.backfill",
                        account = ?account_id,
                        scope = ?scope,
                        "a previous attempt on this incarnation lost pages; restarting the \
                         walk from its beginning rather than resuming past them"
                    );
                }
                let resume = if restart_whole || whole_scope_retry {
                    plan.walk_from_scratch()
                } else {
                    plan.resume(selected.checkpoint.as_ref())
                };
                // Skip a scope whose backfill already reached a durable
                // conclusion on a prior run. `get_backfill` only ever returns
                // consumer-acked checkpoints, so this never skips a window the
                // consumer has not durably persisted.
                let ScopeResume::Walk(driver) = resume else {
                    scan.settled(incarnation_key);
                    continue;
                };
                // The driver owns the sequence: a barrier stops the SCOPE, not
                // merely the partition that hit it, so a stopped walk simply
                // hands out no further partition. There is no flag here to
                // forget to check.
                //
                // For the page walk that also means terminating only where a
                // partition's completion declares `PartitionEnd::Exhausted`.
                // The entry count is not a declaration: a server capping a page
                // below the requested `chunk` returns a short page with more
                // behind it, and a window whose ids all vanished between listing
                // and hydration is empty with more behind it.
                (
                    selected.generation,
                    driver,
                    None,
                    undelivered_before,
                    fence_at_walk_start,
                    backfill_floor,
                    labels,
                )
            };

            let _walking = coverage.active_backfill(&scope);
            while let Some(partition) = pending_partition.take().or_else(|| driver.next_partition())
            {
                if shutdown.is_cancelled() {
                    return;
                }
                let mut held = None;
                let Some(result) = run_backfill_partition_at_boundary(
                    &account,
                    &account_id,
                    scope.clone(),
                    partition.clone(),
                    &live,
                    &control,
                    &shutdown,
                    &throttles,
                    &coverage,
                    &writer_tx,
                    &backfill_bound,
                    &delivery,
                    fence_at_walk_start,
                    backfill_floor,
                    undelivered_before,
                    lane_generation,
                    &cursors,
                    incarnation,
                    &mut held,
                )
                .await
                else {
                    if let Some(wait) = held {
                        scan.park(
                            incarnation_key.clone(),
                            ParkedWalk {
                                lane_generation,
                                driver,
                                pending: partition,
                                fence_at_walk_start,
                                backfill_floor,
                                undelivered_before,
                                labels,
                                until: tokio::time::Instant::now() + wait,
                            },
                        );
                        continue 'scopes;
                    }
                    return;
                };
                match result {
                    Ok(outcome) => {
                        let complete = outcome.verdict.complete();
                        let step = driver.fold(&outcome);
                        if !complete {
                            // An unresolved obligation means the
                            // enumeration space was not exhausted, so the
                            // completion marker must be withheld.
                            tracing::warn!(
                                target: "bifrost.sync.backfill",
                                account = ?account_id,
                                scope = ?scope,
                                "{}", labels.unresolved_coverage
                            );
                        }
                        if step == crate::backfill::ScopeWalkStep::StopScopeWalk {
                            // A barrier stops the walk even while automatic
                            // retries are allowed. Show an operator block only
                            // when the writer confirms that policy.
                            if matches!(
                                scope_barrier_blocked(&writer_tx, scope.clone()).await,
                                Ok(true)
                            ) {
                                scan.mark_operator_blocked(&incarnation_key);
                            }
                            tracing::warn!(
                                target: "bifrost.sync.backfill",
                                account = ?account_id,
                                scope = ?scope,
                                "{}", labels.barrier_stop
                            );
                        }
                    }
                    Err(err) => {
                        tracing::warn!(
                            target: "bifrost.sync.backfill",
                            scope = ?scope,
                            error = %err,
                            "{}", labels.partition_failed
                        );
                        driver.fail();
                    }
                }
            }
            let completed = driver.completed();
            // Did EVERY page of this walk reach a consumer? Any page that reached
            // nobody bumps this, wherever it happened - the retire-on-sentinel-only
            // path in the runner, or a receiver's departure sweep. A subscriber
            // count at the end cannot answer it: a consumer that fills the bound
            // and leaves, is replaced before the walk finishes, and whose
            // replacement acknowledges the remaining pages satisfies every
            // point-in-time check while the pages published in the gap reached
            // nobody at all.
            let every_page_reached_someone =
                coverage.undelivered_watermark(&scope) == undelivered_before;
            if completed && !every_page_reached_someone {
                tracing::warn!(
                    target: "bifrost.sync.backfill",
                    account = ?account_id,
                    scope = ?scope,
                    "backfill walk finished but some of its pages reached no consumer; \
                     withholding the completion marker so the scope is re-walked"
                );
            }
            // Persist a durable completion marker through the same
            // consumer-ack path the page batches use. It is ordered behind
            // every page, so a crash before its ack re-walks instead of
            // recording a false completion.
            //
            // The marker is withheld on a walk with a hole in it, and that is
            // load-bearing rather than tidy: declining to settle the incarnation
            // in memory buys nothing on its own, because the marker is DURABLE.
            // A replacement consumer that arrives mid-walk acknowledges it into
            // the checkpoint store, and the very next rescan reads it back,
            // answers `ScopeResume::Skip`, and settles the scope with the hole
            // still in it - for this attachment and every later one.
            //
            // The emission can PARK on the bound, indefinitely, so the condition
            // is re-validated inside it against the same watermark reading rather
            // than only here: a final page can be swept undelivered while the
            // marker waits, and a marker published on the wake would record a
            // durable completion for a walk that had just lost a page.
            let mut settle = completed && every_page_reached_someone;
            if settle {
                match emit_backfill_complete(
                    &scope,
                    driver.total_seen(),
                    &publisher.clone().with_lane_generation(lane_generation),
                    &backfill_bound,
                    undelivered_before,
                    fence_at_walk_start,
                )
                .await
                {
                    MarkerOutcome::Published => {}
                    // The walk was invalidated while its marker waited - a scope
                    // reset closed inside the wait, or a page was swept
                    // undelivered. Neither is a reason to stop: an earlier
                    // revision returned the same `false` for this as for
                    // shutdown, so one reset abandoned every LATER scope and
                    // every later rescan for the rest of the attachment. Record
                    // the interrupted attempt and carry on with the next scope.
                    MarkerOutcome::Withheld => settle = false,
                    MarkerOutcome::ShuttingDown => return,
                }
            }
            // A walk only SETTLES if its pages actually reached somebody. If the
            // consumer left partway through, every page since was retired on
            // send, the completion sentinel with them - so the walk "completed"
            // having delivered nothing, and settling it would retire the
            // incarnation for the life of the attachment. Recording it as an
            // attempt instead puts it back on the rescan ramp for whoever
            // subscribes next.
            //
            // Re-read rather than reusing the reading above: the completion
            // marker is itself a publication and can reach nobody in its turn,
            // which is the no-consumer case and must not settle either.
            let walk_reached_someone = coverage.undelivered_watermark(&scope) == undelivered_before;
            if !walk_reached_someone {
                // Remember it for the RETRY, not only for this decision. A
                // positional plan would otherwise resume after the windows the
                // replacement consumer acknowledged, which sit past the hole.
                scan.note_lost_pages(incarnation_key.clone());
                // And remember it DURABLY. The note above dies with the
                // attachment, while the misleading rows do not: a detach before
                // the retry leaves a fresh attach resuming past the hole, taking
                // one empty end probe and completing without ever replaying the
                // missing windows. Dropping the rows is the durable form of the
                // same decision - they are resume hints, so the cost is re-work.
                //
                // The writer settles only a current request after deletion.
                // Carry this walk's fence even if a reset has already landed;
                // adopting the replacement fence would delete its progress.
                // Bound to the request the loss recorded. None stands under
                // this walk's fence only when a reset took it (owing a purge):
                // a committed replay cannot settle a loss that moved the
                // watermark after its walk began.
                if let LossAuthority::Condemned(request) =
                    coverage.backfill_loss_authority(&scope, fence_at_walk_start)
                {
                    discard_backfill_progress(&writer_tx, &account_id, request).await;
                }
            }
            let concluded = settle && walk_reached_someone;
            // The settle baseline is NOT passed in: `BackfillScan` holds the
            // reading `begin_walk` took as this walk started, so a loss landing
            // between the checks above and this line cannot be adopted as the
            // baseline it was never checked against.
            scan.record_attempt(incarnation_key, concluded);
        }
        tokio::select! {
            () = shutdown.cancelled() => return,
            () = tokio::time::sleep_until(scan.next_wake()) => {}
        }
    }
}

/// How often the discard service looks for a loss recorded while it waits.
const DISCARD_SERVICE_POLL: std::time::Duration = crate::backfill::scan::BACKFILL_RETRY_INITIAL;

/// The orchestrator's subscriber gate, which settles outstanding discard
/// requests while it waits.
///
/// The walk waits for a stream subscriber, because pages published to nobody
/// are lost. A discard does not: it publishes nothing. Without this the only
/// deletes sat behind the gate, so when the stream subscriber left (its
/// departure sweep recording the loss) and a consumer driving only the
/// backfill checkpoint helper remained, that consumer's permits answered
/// `Superseded` until a subscriber came back or the account detached. An
/// enterprise user whose client keeps its own backfill going expects it to
/// carry on, not to stall on bookkeeping for a stream nobody is reading.
///
/// Each delete is a copy of a CURRENT request on that request's own authority,
/// so the writer refuses it if the request was settled, taken by a reset, or
/// replaced by a newer loss. While the orchestrator is here it runs no walk and
/// holds no unacknowledged marker of its own, so an unbounded delete has
/// nothing newer to protect; the turn is awaited before any walk starts.
/// Fusion-owned scopes are left to the fusion path. A delete that fails backs
/// off per scope on the backfill retry ramp. Losses recorded during the wait
/// are seen on the next poll.
async fn wait_for_subscriber_servicing_discards(
    delivery: &crate::delivery::ChangeDelivery,
    subscriber_notify: &tokio::sync::Notify,
    shutdown: &CancellationToken,
    coverage: &PendingCoverage,
    writer: &WriterHandle,
    account_id: &AccountId,
    fusion_owned: &HashSet<CursorScope>,
) -> bool {
    let mut retry: HashMap<CursorScope, (tokio::time::Instant, crate::backoff::ReconnectBackoff)> =
        HashMap::new();
    loop {
        // Register interest before checking, as `wait_for_real_subscriber`
        // does: `notify_waiters` stores no permit.
        let notified = subscriber_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if delivery.has_numbered_subscriber() {
            return true;
        }
        let now = tokio::time::Instant::now();
        let due = coverage
            .current_backfill_discards()
            .into_iter()
            .find(|request| {
                !fusion_owned.contains(&request.scope)
                    && retry
                        .get(&request.scope)
                        .is_none_or(|(until, _)| *until <= now)
            });
        if let Some(request) = due {
            let scope = request.scope.clone();
            if discard_backfill_progress(writer, account_id, request).await
                == DiscardOutcome::Failed
            {
                let (until, backoff) = retry.entry(scope).or_insert_with(|| {
                    (
                        now,
                        crate::backoff::ReconnectBackoff::new(bifrost_types::BackoffPolicy::new(
                            crate::backfill::scan::BACKFILL_RETRY_INITIAL,
                            crate::backfill::scan::BACKFILL_RETRY_CAP,
                            false,
                        )),
                    )
                });
                *until = tokio::time::Instant::now()
                    + backoff.record_failure(crate::backoff::jitter_seed());
            } else {
                retry.remove(&scope);
            }
            if shutdown.is_cancelled() {
                return false;
            }
            continue;
        }
        let wake = retry
            .values()
            .map(|(until, _)| *until)
            .filter(|until| *until > now)
            .fold(now + DISCARD_SERVICE_POLL, std::cmp::min);
        tokio::select! {
            () = shutdown.cancelled() => return false,
            () = &mut notified => {}
            () = tokio::time::sleep_until(wake) => {}
        }
    }
}

/// The scope incarnation the orchestrator walks next among `eligible`.
///
/// The same order the deferred establishment worker uses: a scope the user
/// is viewing at its current lifecycle epoch first, then the provider's
/// discovery order (its establishment preference, which puts the primary
/// Inbox at the head), and a scope the current topology does not list last.
/// An enterprise user opening a folder whose history is still filling in
/// expects that folder's mail next, not whichever folder the registry's hash
/// order surfaced. Ties keep `eligible`'s order. The view and the topology
/// are read from one snapshot, so a cutover that replaces the topology (and
/// clears the view) is seen whole at the next pick.
pub(super) fn next_backfill_scope(
    eligible: Vec<(CursorScope, crate::cursor::ScopeIncarnation)>,
    view: &std::sync::Mutex<crate::consumer::ViewState>,
    cursors: &CursorRegistry,
) -> Option<(CursorScope, crate::cursor::ScopeIncarnation)> {
    let keys: Vec<_> = {
        let state = view
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // First occurrence wins: discovery can list a scope twice.
        let mut position: HashMap<&CursorScope, usize> = HashMap::new();
        for (index, scope) in state.topology.discovered.iter().enumerate() {
            position.entry(scope).or_insert(index);
        }
        eligible
            .iter()
            .map(|(scope, _)| {
                let viewed = state.scopes.get(scope) == Some(&cursors.lifecycle_epoch(scope));
                let rank = position.get(scope).copied().unwrap_or(usize::MAX);
                (!viewed, rank)
            })
            .collect()
    };
    eligible
        .into_iter()
        .zip(keys)
        .min_by_key(|(_, key)| *key)
        .map(|(candidate, _)| candidate)
}

/// Ask the account's single writer to drop a scope's durable backfill rows.
///
/// Best effort by design: if the writer is gone the attachment is tearing down,
/// and if the delete fails the in-memory note still forces the restart for the
/// life of this attachment, so within it the failure direction is a resume that
/// is too EARLY. Not across attachments: if the consumer leaves before
/// committing the replay and the teardown delete fails too, the stored row past
/// the hole survives while the in-memory note does not, and the next attachment
/// can resume past it.
/// The writer alone settles a current request after a successful delete. A stale
/// no-op reply must never remove a replacement walk's outstanding loss request.
///
/// Not "the writer accepted the send": a store error leaves the rows exactly
/// where they were, and a request consumed by a delete that did not happen is a
/// repair nobody will attempt again - detach's copies would find nothing to
/// retry. Not anything earlier either: taking the request before the reply means
/// an abort at `detach_timeout` in between loses it outright, while a request
/// still outstanding is simply retried by whoever gets there next.  Both
/// failures leave the rows in place, so the answer to both is to keep the
/// request.
pub(super) async fn discard_backfill_progress(
    writer: &WriterHandle,
    account_id: &AccountId,
    request: crate::cursor::coverage::BackfillDiscard,
) -> DiscardOutcome {
    let scope = request.scope.clone();
    match writer.discard_backfill_progress(request).await {
        Ok(Ok(crate::engine::writer::DiscardReply::Deleted(floor))) => {
            DiscardOutcome::Deleted(floor)
        }
        Ok(Ok(crate::engine::writer::DiscardReply::Stale(_))) => DiscardOutcome::Stale,
        Ok(Err(error)) => {
            tracing::warn!(
                target: "bifrost.sync.backfill",
                account = ?account_id,
                scope = ?scope,
                error = %error,
                "could not drop the backfill rows of a walk that lost pages; the request \
                 stays outstanding"
            );
            DiscardOutcome::Failed
        }
        // The writer went away before answering. The request stays outstanding;
        // there is nothing left in this attachment to act on it, and the next one
        // starts from rows that are still there.
        Err(_) => DiscardOutcome::Failed,
    }
}

/// What an orchestrator discard achieved, as far as its walk is concerned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DiscardOutcome {
    /// The rows are gone and the request settled; the floor is the writer's
    /// reading at the end of that turn.
    Deleted(crate::cursor::ScopeFence),
    /// A reset replaced the walk the request spoke for. Nothing changed.
    Stale,
    /// The delete did not happen. The request stays outstanding.
    Failed,
}

async fn scope_barrier_blocked(writer: &WriterHandle, scope: CursorScope) -> Result<bool, Error> {
    writer.scope_barrier_blocked(scope).await
}

#[allow(clippy::too_many_arguments)]
async fn run_backfill_partition_at_boundary(
    account: &Arc<ArcSwap<crate::types::Incarnation>>,
    account_id: &AccountId,
    scope: CursorScope,
    partition: InventoryPartition,
    live: &Arc<LiveSupersedes>,
    control: &SyncControl,
    shutdown: &CancellationToken,
    throttles: &crate::throttle::ThrottleBucket,
    coverage: &Arc<PendingCoverage>,
    writer_tx: &WriterHandle,
    bound: &BackfillBound,
    delivery: &Arc<crate::delivery::ChangeDelivery>,
    fence_at_walk_start: crate::cursor::ScopeFence,
    backfill_floor: crate::cursor::ScopeFence,
    undelivered_before: crate::cursor::UndeliveredMark,
    lane_generation: crate::LaneGeneration,
    cursors: &CursorRegistry,
    incarnation: crate::cursor::ScopeIncarnation,
    // Report a scope-local hold without retaining admission or a provider stream.
    held: &mut Option<std::time::Duration>,
) -> Option<Result<crate::backfill::BackfillPartitionOutcome, Error>> {
    // One generation per partition pass, so a re-walk's proof is ordered after
    // the debt an earlier pass raised.
    let generation = coverage.next_generation();
    loop {
        if !control.wait_until_running(shutdown).await {
            return None;
        }
        let gate = super::drive_start::DriveStart {
            current: account,
            control,
            scheduler: bound.scheduler(),
            throttles,
            account_id,
            shutdown,
        };
        let admitted = match gate
            .admit_drive(
                bifrost_types::ThrottleWork::Scope(&scope),
                crate::scheduler::WorkKind::Backfill,
            )
            .await
        {
            Ok(admitted) => admitted,
            Err(super::drive_start::StartRefused::ShuttingDown) => return None,
            Err(super::drive_start::StartRefused::Paused) => continue,
            Err(super::drive_start::StartRefused::Held { until, .. }) => {
                *held = Some(until.saturating_duration_since(tokio::time::Instant::now()));
                return None;
            }
        };
        let super::drive_start::Admitted {
            incarnation: current,
            activity,
            permit,
        } = admitted;
        let backfill_permit = bound.hold_admission(permit);
        // RE-CHECK THE WALK'S FENCE, with admission in hand and before a single
        // page has been read. Every step above this line can park indefinitely -
        // a pause, a throttle deadline, the scheduler's admission queue - and a
        // scope reset can close inside any of them. `run_partition` is handed
        // this same `fence_at_walk_start` and registers every page only if the
        // fence still equals it, so a stale page can no longer be minted; this
        // check is the cheap early exit that spares the provider a pass whose
        // every page would be refused, and the incarnation half catches a
        // registry replacement the fence does not describe. Were a pass to
        // adopt a fence read after the reset, its pages would be minted above
        // the fence, a consumer would acknowledge them in good faith, and the
        // durable rows a `delete_backfill: true` reset deleted would come back -
        // for a folder the provider has deleted, that resurrects the completion
        // marker that makes a folder recreated under the same id skip its
        // cold-start walk.
        //
        // Failing the partition is the right shape: the driver ends the walk,
        // withholds the completion marker, and leaves the scope Pending. If the
        // scope is still in the registry it is re-walked from its replacement
        // incarnation's beginning; if the reset removed it, nothing walks it,
        // which is what a deleted folder should get.
        if coverage.scope_fence(&scope) != fence_at_walk_start
            || !cursors
                .all_scope_incarnations()
                .contains(&(scope.clone(), incarnation))
        {
            tracing::warn!(
                target: "bifrost.sync.backfill",
                account = ?account_id,
                scope = ?scope,
                "scope was reset between two partitions of a backfill walk; ending the \
                 walk rather than publishing its later partitions against rows the \
                 reset deleted"
            );
            return Some(Err(Error::Superseded));
        }
        let mut publisher = crate::delivery::PagePublisher::new(
            Arc::clone(delivery),
            control.admitted_by(&activity),
            writer_tx.clone(),
            shutdown.clone(),
        )
        .with_lane_generation(lane_generation);
        // Providers with an authoritative repair can reconcile sightings
        // that the installed live cursor never knew about.
        if let Some(cursor) = cursors.snapshot(&scope)
            && let Ok(domain) = current.as_ref().as_ref().rebaseline_domain(&cursor)
        {
            // An ordinary calendarView backfill would select a newer time
            // window. Its sightings outside the installed view could escape
            // both its continuation and its repair, so walk the installed view.
            publisher.backfill_sighting_repair = Some(match domain {
                bifrost_types::RebaselineDomain::GraphCalendarView { .. } => {
                    crate::delivery::BackfillSightingRepair::InstalledView(cursor)
                }
                _ => crate::delivery::BackfillSightingRepair::Scope,
            });
        }
        // Admitted as backfill: its provider calls run as backfill in net
        // admission as well, behind anything a user opens meanwhile.
        let span = tracing::info_span!(
            target: "bifrost.sync.backfill",
            "bifrost.sync.backfill",
            scope = ?scope,
        );
        let result = crate::scheduler::WorkKind::Backfill
            .class()
            .scope(tracing::Instrument::instrument(
                BackfillRunner::run_partition(
                    current.as_ref().as_ref(),
                    scope.clone(),
                    partition.clone(),
                    live.as_ref(),
                    bifrost_types::TraitEnvelopeVersion::new(crate::cursor::ENGINE_VERSION),
                    &publisher,
                    generation,
                    Some(backfill_permit),
                    fence_at_walk_start,
                    Some(backfill_floor),
                    undelivered_before,
                ),
                span,
            ))
            .await;
        if matches!(result, Err(Error::Paused)) {
            continue;
        }
        return Some(result);
    }
}
