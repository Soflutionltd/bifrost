//! Shared stored-or-fresh cursor establishment and inline inventory fusion.

use super::recovery::pacing::RepairPacing;
use super::*;
use crate::delivery::PagePublisher;

/// The caller owns the scope and has classified the condemnation. Move
/// publication authority before any store work, then let the writer settle
/// the op before the caller attempts a new walk.
pub(super) async fn retire_for_classified_restart(
    control: &SyncControl,
    writer: &WriterHandle,
    scope: &CursorScope,
) -> (Option<crate::RetirementOp>, Result<(), Error>) {
    let op = control.reserve_classified_restart(scope, || {});
    (
        op,
        finish_classified_restart(control, writer, scope, op).await,
    )
}

pub(super) async fn finish_classified_restart(
    control: &SyncControl,
    writer: &WriterHandle,
    scope: &CursorScope,
    op: Option<crate::RetirementOp>,
) -> Result<(), Error> {
    let Some(op) = op else {
        return writer.reset_scope_for_restart(scope.clone()).await;
    };
    control.start_retirement(op, std::slice::from_ref(scope), &[crate::PurgeLane::Change]);
    // The classified read settles the change lane before it looks at the
    // backfill lane, so `BackfillDeferred` proves this restart's change
    // retirement settled: an unsettled backfill retirement must not report
    // the restart as failed and condemn the row a second time. A row that
    // fails to decode is read only after both settles, so it proves the same:
    // the restart was served, and the unreadable row is the caller's next
    // read's to classify (scoped recovery escalates it to the account schema
    // clear). Read as a failed purge, it parked a restart that met the same
    // row on every wake and never reached schema recovery. Only that exact
    // value: a ledger fault is never answered as `SchemaIncompatible`
    // (`purge_read_error`), and a lost writer answers `ShuttingDown`.
    let settled = |read: Result<crate::ChangeLaneRead, super::writer::ChangeRead>| match read {
        Ok(_)
        | Err(
            super::writer::ChangeRead::BackfillDeferred(_)
            | super::writer::ChangeRead::Failed(Error::SchemaIncompatible),
        ) => Ok(()),
        Err(read) => Err(read.into_error()),
    };
    let result = settled(
        writer
            .get_change_cursor_classified(scope.clone(), None)
            .await,
    );
    if matches!(result, Err(Error::LaneRetirementPending)) {
        // A ready attempt may have been scheduled behind the writer's
        // first drain. Give its completion one turn before parking repair.
        tokio::task::yield_now().await;
        return settled(
            writer
                .get_change_cursor_classified(scope.clone(), None)
                .await,
        );
    }
    result
}

/// How `run_establish` obtained a scope's cursor. Reattach uses this to
/// decide which durable rows an aborted swap may delete: only a cursor
/// this establishment created fresh corresponds to a row the reattach
/// itself will write, so only those may be compensated by deletion. The
/// distinction is reported from inside `run_establish` - off the single
/// store read it already performs - rather than probed by the caller
/// beforehand, because a separate pre-check races that read (and a
/// pre-check that swallowed a store error once misclassified a
/// preexisting row as freshly created, which an abort then deleted).
#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::engine) enum EstablishOrigin {
    /// A durable row already existed and was resumed from (directly, or
    /// by finishing the inventory it recorded). The stored row is
    /// preexisting data that no reattach abort may touch.
    ResumedStored,
    /// No durable row existed; whatever cursor the registry now holds
    /// for the scope was created fresh by this establishment.
    CreatedFresh,
}

/// The shared establishment decision. Callers retain ownership of persistence,
/// fencing and inventory delivery: attach must wait for subscribers, while a
/// running repair already has a delivery gate and may finish inventory inline.
pub(in crate::engine) enum Establishment {
    Ready(ChangeCursor),
    Resume {
        cursor: ChangeCursor,
        classified_as_inventory: bool,
        stream: Option<AccountStream<bifrost_types::InventoryEvent>>,
    },
    Inventory,
}

pub(in crate::engine) async fn establishment(
    account: &dyn Account,
    scope: &CursorScope,
    stored: Option<ChangeCursor>,
) -> Result<Establishment, Error> {
    use crate::engine_errors::{CursorOrigin, classify_envelope};
    use bifrost_types::AccountOperation;
    if let Some(cursor) = stored {
        classify_envelope(
            &cursor,
            CursorOrigin::Stored,
            AccountOperation::EstablishCursor,
            scope,
        )
        .map_err(Error::Account)?;
        // A row read under this scope's key naming another scope is a store
        // fault: resuming it would walk and install the other scope's position.
        if &cursor.scope != scope {
            return Err(Error::CursorScopeMismatch {
                expected: scope.clone(),
                actual: cursor.scope,
            });
        }
        // Either positive answer stays out of changes_stream. Fusion owns the
        // disagreement check; a malformed inventory contract must not skip mail.
        let classified_as_inventory = account.is_inventory_cursor(&cursor);
        let stream = account.inventory_resume_stream(cursor.clone());
        return if classified_as_inventory || stream.is_some() {
            Ok(Establishment::Resume {
                cursor,
                classified_as_inventory,
                stream,
            })
        } else {
            Ok(Establishment::Ready(cursor))
        };
    }
    match account
        .establish_initial_cursor(scope.clone())
        .await
        .map_err(Error::Account)?
    {
        CursorEstablishment::Ready(cursor) => {
            classify_envelope(
                &cursor,
                CursorOrigin::Fresh,
                AccountOperation::EstablishCursor,
                scope,
            )
            .map_err(Error::Account)?;
            // The install keys by the cursor's own scope while the fence is
            // read on this one, and the lineage judgment and persistence are
            // this scope's: a provider answering with another scope's cursor
            // breaks its contract, refused before any of them.
            let checkpoint = Some(bifrost_types::Checkpoint::Change(cursor.clone()));
            if crate::engine_errors::names_foreign_scope(checkpoint.as_ref(), scope) {
                return Err(Error::Account(
                    crate::engine_errors::foreign_scope_checkpoint_error(
                        checkpoint.as_ref(),
                        AccountOperation::EstablishCursor,
                        scope,
                    ),
                ));
            }
            Ok(Establishment::Ready(cursor))
        }
        CursorEstablishment::EstablishViaInventory => Ok(Establishment::Inventory),
        _ => Err(Error::EstablishCursorFailed(
            crate::EstablishFailure::UnsupportedVariant,
        )),
    }
}

/// Make a broken continuation durable before installing a Ready cursor or
/// publishing any establishment inventory. Resume trust follows the cursor's
/// protocol, since a composed account can serve several protocols.
pub(super) fn rebaseline_reason(
    fresh: bool,
    decision: &Establishment,
) -> Option<crate::RebaselineReason> {
    if fresh {
        Some(crate::RebaselineReason::MissingCheckpoint)
    } else if let Establishment::Resume { cursor, .. } = decision {
        inventory_resume_demand(cursor)
    } else {
        None
    }
}

pub(super) fn inventory_resume_demand(cursor: &ChangeCursor) -> Option<crate::RebaselineReason> {
    // IMAP resumes with the original MODSEQ so its live continuation still
    // covers changes to the acknowledged prefix. Graph's nextLink alone
    // gives no such guarantee. Require proof before trusting other providers.
    (cursor.server_state.protocol != bifrost_types::ProtocolKind::Imap)
        .then_some(crate::RebaselineReason::UntrustedInventoryResume)
}

/// A successful establishment.
pub(in crate::engine) struct Established {
    /// The installed cursor is a fresh `Ready` cursor nothing has persisted:
    /// the caller passed `persist_ready = false` and owes its durable write
    /// (a reattach, through `ReattachInsert`). Never set for a cursor a walk
    /// produced. That cursor concludes inventory pages the consumer has not
    /// committed yet, and the acknowledgement of the walk's terminal page is
    /// what makes it durable, as on every other establishment path. Writing
    /// it earlier would let a process exit before that acknowledgement leave a
    /// stored cursor the next attach adopts as `Ready`, past a baseline the
    /// consumer never committed: an enterprise user would silently miss the
    /// unacknowledged part of the folder.
    pub(in crate::engine) insert_generation: Option<crate::LaneGeneration>,
    /// The scope lineage the installed cursor belongs to, read while the
    /// establishment still owned the scope.
    pub(in crate::engine) lineage: Option<crate::cursor::LineageId>,
    /// The scope's establishment owner, still held. A caller that installs
    /// the cursor somewhere other than the live registry - a reattach staging
    /// its topology - holds it until that cursor is live, so no other
    /// establishment can begin a lineage between the two. Others drop it.
    pub(in crate::engine) owner: tokio::sync::OwnedMutexGuard<()>,
    /// [`WalkPolicy::DeferToCutover`] stopped before the walk: nothing was
    /// installed, admitted or published, and the caller owes the scope a
    /// walk behind the cutover's Topology marker.
    pub(in crate::engine) deferred: bool,
}

/// Whether an establishment that needs an inventory walk runs it now.
///
/// A reattach stages its replacement before the cutover commits, and ruling
/// 10 of the consumer rebaseline design puts the committed Topology marker
/// ahead of any data of the incarnation it describes. A walk run during
/// staging publishes numbered pages before that marker (and an abort cannot
/// take them back), so a reattach defers every walking establishment to an
/// attach-style worker it starts after the cutover. A `Ready` establishment
/// publishes nothing and stays synchronous. Staged delivery (buffering the
/// walk until the marker) was refused: a bound that cannot wait for consumer
/// acknowledgements either buffers whole folders or stalls the walk under the
/// reopen lock.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(in crate::engine) enum WalkPolicy {
    Walk,
    DeferToCutover,
}

/// What a `Ready` cursor's lineage allows. See `crate::cursor::lineage`.
pub(in crate::engine) enum ReadyLineage {
    /// Adopt the cursor, under the fence `ready_lineage` left in its `fence`.
    Adopted,
    /// A stored cursor of another lineage: drop it and walk afresh.
    Condemned,
    /// The bootstrap begin refused the classified read as stale (see
    /// `BeginFailure::reread`): a lane retirement registered or settled
    /// since it. No verdict about the row and no loss of ownership: the
    /// caller parks a retry that reads again, as for a backfill deferral of
    /// the read itself. Failing instead failed the whole attach, or spent a
    /// scoped repair's attempt, over a folder whose history was merely being
    /// rebuilt; an enterprise user expects that folder to resume shortly.
    Deferred,
}

/// Judge a `Ready` cursor against the scope's lineage before it is installed.
///
/// A scope the engine does not announce for, or a cursor naming no
/// generation, is adopted as before. Otherwise:
///
/// - A FRESH cursor is refused as a provider contract failure. A head cursor
///   reconstructs nothing: the consumer may hold rows of another generation,
///   or none of this one's baseline, and only an inventory walk can supply
///   that. Every provider with identity generations establishes through
///   inventory.
/// - A STORED cursor whose generation is the lineage's is adopted.
/// - A stored cursor with no lineage at all predates lineages: the engine
///   that wrote it never announced, so it is continuous with the consumer's
///   rows. Its lineage begins at its generation, keeping the cursor and
///   purging the scope's backfill rows, whose generation nothing recorded (the
///   history is walked once more).
/// - A stored cursor of any other generation is condemned.
///
/// `fence` is the caller's walk fence; a bootstrap begin moves the scope's
/// fence and writes the new one back, failed store write included.
pub(in crate::engine) async fn ready_lineage(
    account: &dyn Account,
    writer: &WriterHandle,
    scope: &CursorScope,
    cursor: &ChangeCursor,
    origin: EstablishOrigin,
    fence: &mut crate::cursor::ScopeFence,
    lane: &mut crate::ChangeLaneRead,
) -> Result<ReadyLineage, Error> {
    let Some(generation) = crate::cursor::lineage::announced_generation(
        scope,
        account.cursor_identity(cursor).as_ref(),
    ) else {
        // A cursor naming no generation is adopted as before - unless its
        // folder already has a lineage, which only a generation-bearing
        // provider could have begun. Such a cursor cannot be the lineage's,
        // and adopting it would publish unannounced data the lineage refuses.
        if crate::cursor::lineage::announced_membership(scope).is_some()
            && writer.load_lineage(scope.clone()).await?.is_some()
        {
            return Ok(ReadyLineage::Condemned);
        }
        return Ok(ReadyLineage::Adopted);
    };
    if origin == EstablishOrigin::CreatedFresh {
        return Err(Error::Account(
            crate::engine_errors::fresh_cursor_contract_error(
                Some(&bifrost_types::Checkpoint::Change(cursor.clone())),
                bifrost_types::AccountOperation::EstablishCursor,
                scope,
            ),
        ));
    }
    match writer.load_lineage(scope.clone()).await? {
        Some(lineage) if lineage.generation == generation => Ok(ReadyLineage::Adopted),
        Some(_) => Ok(ReadyLineage::Condemned),
        // A reattach's bounded handle may abandon its reply, and a begin it
        // abandoned would move the fence under the scope's next owner (see
        // `WriterHandle::bounded`). The bootstrap waits for the live resume
        // the cutover stages for a deferred scope.
        None if writer.is_bounded() => Ok(ReadyLineage::Deferred),
        None => match writer
            .begin_lineage(
                scope.clone(),
                generation,
                false,
                *fence,
                Some(super::writer::LineageAuthority {
                    generations: lane.generations(),
                    change_row: Some(lane.row_identity()),
                }),
            )
            .await
        {
            Ok((_, minted, generations)) => {
                *fence = minted;
                lane.generation = generations.change;
                lane.backfill_generation = generations.backfill;
                Ok(ReadyLineage::Adopted)
            }
            Err(failure) => {
                if let Some(minted) = failure.minted {
                    *fence = minted;
                }
                if failure.reread {
                    return Ok(ReadyLineage::Deferred);
                }
                Err(failure.error)
            }
        },
    }
}

/// Re-establish a single scope using the shared establishment decision.
///
/// `walk_fence` is the scope fence the CALLER's ownership of this
/// establishment began under; this function never reads `scope_fence` itself.
/// It awaits the writer's store read and `pacing.admit` before either fusion,
/// and a deletion landing in those awaits raises the fence: a reading taken
/// here would adopt that deletion as the walk's own, so a stale resume stream
/// would publish and install past every conditional check. Every install is
/// therefore `put_if` against `walk_fence`, both fusions take it as their
/// `expected_fence`, and a moved fence ends the call with `Error::Superseded`.
///
/// The one fence move this establishment makes itself - a scope lineage begin,
/// by its walk or by a stored cursor's bootstrap - is written back into
/// `walk_fence` whatever the outcome, so a caller that retries continues under
/// it instead of reading its own begin as a reset that superseded it.
///
/// Success also answers the scope lineage the installed cursor belongs to,
/// read while this establishment still owns the scope: read after, another
/// establishment's begin could pair a staged cursor with a lineage it does not
/// belong to.
///
/// `purge` reports what this call's own restart resets did, the latest one
/// winning: the caller initialises it to [`PurgeEvidence::None`]. A moved
/// fence is not that evidence, since the reset raises it before its store
/// write and it is adopted whether or not the write succeeded.
///
/// On a reattach (`reattach_attempt` set) `writer` is the attempt's bounded
/// handle (`WriterHandle::bounded`): every request here is then one whose late
/// landing the attempt's abort settles, the owner wait is bounded too, and
/// neither a lineage begin nor a classified restart runs, since each moves a
/// fence an abandoned caller would never adopt; both are staged as deferrals
/// for the live resume after the cutover. For every other caller the writer
/// requests are awaited with no time bound although it holds the reopen lock:
/// a reply timeout would not stop the request, and a live repair's writes
/// (a stamped persist, a restart, a lineage begin) have no contract for
/// landing after their caller gave up. The provider decision below is bounded
/// for every caller, by `reopen_step_timeout`.
#[allow(clippy::too_many_arguments)]
pub(in crate::engine) async fn run_establish(
    account_id: &AccountId,
    account: &dyn Account,
    scope: CursorScope,
    cursors: Arc<CursorRegistry>,
    writer: &WriterHandle,
    delivery: Arc<ChangeDelivery>,
    control: &SyncControl,
    coverage: Arc<PendingCoverage>,
    persist_ready: bool,
    shutdown: &CancellationToken,
    reattach_attempt: Option<crate::engine::writer::ReattachClaim>,
    ctx: &RecoveryContext<'_>,
    pacing: &mut RepairPacing,
    walk_fence: &mut crate::cursor::ScopeFence,
    lifecycle: crate::cursor::LifecycleEpoch,
    purge: &mut PurgeEvidence,
    walks: WalkPolicy,
    mut failed_scope: Option<&mut Option<crate::Stamp>>,
) -> Result<Established, Error> {
    let owned_scope = scope.clone();
    let lineage_of = move |coverage: &PendingCoverage| match coverage.lineage(&owned_scope) {
        Some(crate::cursor::lineage::LineageGate::Present(lineage)) => Some(lineage.id),
        _ => None,
    };
    if let Some(failed_scope) = failed_scope.as_deref_mut() {
        *failed_scope = None;
    }
    let mut held_owner = None;
    let result = async {
        let _activity = control.begin_activity().ok_or(Error::Paused)?;
        // The scope's establishment owner, taken before the store read and
        // every admission below and held to the cursor install. Waiting for it
        // holds no admission, so a holder that needs the last permit gets it.
        // Every caller is a recovery path under the reopen lock, so it
        // preempts a deferred-attach walk rather than waiting it out.
        let owner = coverage.establishment_owner(&scope);
        let owner = if reattach_attempt.is_some() {
            crate::engine::reattach::acquire_owner_bounded(ctx, owner).await?
        } else {
            tokio::select! {
                biased;
                () = shutdown.cancelled() => return Err(Error::ShuttingDown),
                owner = owner.acquire_preempting() => owner,
            }
        };
        // The previous holder may have reset, deleted or re-established the
        // scope while this waited.
        // Check the epoch after the fence. Retirement bumps the epoch before
        // raising the fence, and the caller's baseline must still own the scope
        // even if the fence has yet to move.
        if coverage.scope_fence(&scope) != *walk_fence
            || ctx.cursors.lifecycle_epoch(&scope) != lifecycle
        {
            return Err(Error::Superseded);
        }
        held_owner = Some(owner);
        // Only a reattach passes an attempt. Its resume read claims a still
        // provisional row through the writer. An ordinary read (the live
        // scope's recovery) is shown a still-provisional row as absent and
        // establishes fresh; its PersistEstablished then owns the row.
        let mut lane = match writer
            .get_change_cursor_classified(scope.clone(), reattach_attempt)
            .await
        {
            Ok(stored) => stored,
            // The scope owes a change-lane purge the store refused: the row
            // behind it may still be there and is never read. A fault of this
            // one folder, not the account, so it is reported as purge
            // evidence: the caller stages or parks the scope's restart, which
            // retries the purge, instead of failing every other folder (a
            // reattach would otherwise fail the replacement and spend the
            // account's restart budget). The standing rule for initial attach.
            Err(crate::engine::writer::ChangeRead::PurgeBlocked(error)) => {
                *purge = PurgeEvidence::Failed(None);
                return Err(error);
            }
            // Only an unsettled backfill retirement refused the read, or a
            // change retirement the writer owns and finishes on its own. No
            // new verdict about the change row: the caller parks a retry of
            // the same repair without condemning it. An op the ledger owes
            // keeps every read of the row gated until it lands, so the retry
            // reads the emptied lane; a restart parked over it instead minted
            // a second retirement of the lane and re-walked a folder whose
            // repair only had to wait.
            Err(
                crate::engine::writer::ChangeRead::BackfillDeferred(error)
                | crate::engine::writer::ChangeRead::Pending(error),
            ) => {
                *purge = PurgeEvidence::Deferred { reset: false };
                return Err(error);
            }
            // A replacement can still abort. Never clear an unreadable stored
            // row here: consumer acknowledgements may have advanced the live
            // account, and provisional-row rollback cannot restore that state.
            // `Unreadable` lets a reattach stage the scope for a live scoped
            // resume, which reads the row again and escalates it there.
            Err(crate::engine::writer::ChangeRead::Failed(Error::SchemaIncompatible)) => {
                *purge = PurgeEvidence::Unreadable;
                return Err(Error::Account(crate::engine_errors::cursor_decode_failure(
                    bifrost_types::AccountOperation::EstablishCursor,
                )));
            }
            Err(crate::engine::writer::ChangeRead::Failed(other)) => return Err(other),
        };
        let mut stored = lane.checkpoint.clone();
        // Durable row classification is local work, not a provider attempt.
        // Diagnose an unreadable row before spending the provider wait budget.
        if let Some(cursor) = stored.clone() {
            let cursor = &cursor;
            crate::engine_errors::classify_envelope(
                cursor,
                crate::engine_errors::CursorOrigin::Stored,
                bifrost_types::AccountOperation::EstablishCursor,
                &scope,
            )
            .map_err(|error| {
                *purge = PurgeEvidence::Unreadable;
                Error::Account(error)
            })?;
            // A row written under another native selection the slot key
            // survived (attach's `establish_one` and a reattach cutover check
            // the same). Attach and reattach leave a scope whose read was
            // deferred to a parked resume that arrives here, so the live path
            // must refuse such a row itself rather than install it. A
            // reattach's own read leaves it to the cutover's selection check,
            // since a speculative replacement must not retire live state.
            //
            // Once the reset commits, this same call establishes the emptied
            // scope fresh: handing it back as a failed attempt could spend the
            // caller's last retry with nothing left to own the scope.
            if reattach_attempt.is_none() && account.cursor_selection_changed(cursor) {
                if ctx.cursors.lifecycle_epoch(&scope) != lifecycle {
                    return Err(Error::Superseded);
                }
                let (op, reset) = retire_for_classified_restart(control, writer, &scope).await;
                *walk_fence = coverage.scope_fence(&scope);
                *purge = PurgeEvidence::of(op, &reset);
                reset?;
                lane = match writer
                    .get_change_cursor_classified(scope.clone(), None)
                    .await
                {
                    Ok(lane) => lane,
                    // Classified as the first read is, keeping the committed
                    // reset: a deferral resumes the emptied row rather than
                    // owing the served restart again.
                    Err(
                        crate::engine::writer::ChangeRead::BackfillDeferred(error)
                        | crate::engine::writer::ChangeRead::Pending(error),
                    ) => {
                        *purge = PurgeEvidence::Deferred { reset: true };
                        return Err(error);
                    }
                    Err(crate::engine::writer::ChangeRead::PurgeBlocked(error)) => {
                        *purge = PurgeEvidence::Failed(None);
                        return Err(error);
                    }
                    // The committed reset stays the evidence (only the live
                    // path reaches here, and it escalates the error itself).
                    Err(crate::engine::writer::ChangeRead::Failed(Error::SchemaIncompatible)) => {
                        return Err(Error::Account(crate::engine_errors::cursor_decode_failure(
                            bifrost_types::AccountOperation::EstablishCursor,
                        )));
                    }
                    Err(crate::engine::writer::ChangeRead::Failed(other)) => return Err(other),
                };
                if lane.checkpoint.is_some() {
                    // A row written since the reset belongs to another
                    // establishment; leave the scope to it.
                    return Err(Error::Superseded);
                }
                stored = None;
            }
        }
        let origin = if stored.is_some() {
            EstablishOrigin::ResumedStored
        } else {
            EstablishOrigin::CreatedFresh
        };
        // The writer may have parked while another lane recorded a hold.
        let admitted = pacing
            .admit(ctx, control, Some(account), Some(&scope))
            .await?;
        if coverage.scope_fence(&scope) != *walk_fence {
            return Err(Error::Superseded);
        }
        // Only consume the previous failure's local hold after admission has
        // honored it; a stored row read must not erase retry pacing.
        pacing.failed_keys = crate::throttle::declared_keys(
            account,
            account_id,
            bifrost_types::ThrottleWork::Scope(&scope),
        );
        pacing.local_deadline = None;
        // The provider's decision, raced against shutdown and bounded by the
        // reopen step budget: callers hold the reopen lock, and a server that
        // never answers `establish_initial_cursor` would otherwise hold it,
        // the scope owner and this admission for good. Only the provider call
        // is bounded; the writer requests around it keep their settlement
        // contracts (see the doc above). A timeout is a retryable transport
        // error, which an enterprise user sees as a retry and then an error.
        let decision = tokio::select! {
            biased;
            () = shutdown.cancelled() => return Err(Error::ShuttingDown),
            decision = tokio::time::timeout(
                ctx.reopen_step_wait,
                establishment(account, &scope, stored),
            ) => match decision {
                Ok(decision) => decision?,
                Err(_) => {
                    return Err(Error::Account(crate::engine_errors::reopen_step_timeout(
                        bifrost_types::AccountOperation::EstablishCursor,
                        bifrost_types::ErrorScope::Cursor(scope.clone()),
                        "the provider's cursor establishment did not answer within the reopen step budget",
                    )));
                }
            },
        };
        drop(admitted);
        if let Some(reason) = rebaseline_reason(origin == EstablishOrigin::CreatedFresh, &decision)
        {
            writer
                .ensure_rebaseline_demand(
                    scope.clone(),
                    *walk_fence,
                    reason,
                    // A reattach's staged demand is rolled back by its abort.
                    reattach_attempt.map(|claim| claim.attempt),
                )
                .await?;
        }
        // The demand is durable first, so the deferred walk inherits it. A
        // still-provisional row this read claimed stays unconfirmed and the
        // reattach commit deletes it; the deferred walk then starts fresh.
        if walks == WalkPolicy::DeferToCutover && !matches!(decision, Establishment::Ready(_)) {
            return Ok(Established {
                insert_generation: None,
                lineage: None,
                owner: held_owner.take().expect("establishment owns the scope"),
                deferred: true,
            });
        }
        let (classified_as_inventory, resume_stream, resumed) = match decision {
            Establishment::Ready(cursor) => {
                match ready_lineage(
                    account, writer, &scope, &cursor, origin, walk_fence, &mut lane,
                )
                .await?
                {
                    ReadyLineage::Adopted => {}
                    ReadyLineage::Deferred => {
                        *purge = purge.deferred();
                        return Err(Error::LaneRetirementPending);
                    }
                    // A reattach never condemns pre-cutover: its restart
                    // moves the fence and its replies are bounded (see
                    // `WriterHandle::bounded`). Staged like a deferral, the
                    // live resume after the cutover reads the row again and
                    // condemns it under its own owner and retirement.
                    ReadyLineage::Condemned if reattach_attempt.is_some() => {
                        *purge = purge.deferred();
                        return Err(Error::LaneRetirementPending);
                    }
                    ReadyLineage::Condemned => {
                        // A stored cursor of another lineage cannot have been
                        // reached by the consumer's rows: drop it and ask for
                        // the fresh walk a restart runs. The reset moves the
                        // fence; it is this establishment's own move (it owns
                        // the scope, under the reopen lock every caller
                        // holds), so the retry continues under it rather than
                        // reading it as a reset that superseded the walk. The
                        // reset raises the fence before its store write, so it
                        // is adopted whether or not that write succeeded.
                        if ctx.cursors.lifecycle_epoch(&scope) != lifecycle {
                            return Err(Error::Superseded);
                        }
                        let (op, reset) =
                            retire_for_classified_restart(control, writer, &scope).await;
                        *walk_fence = coverage.scope_fence(&scope);
                        *purge = PurgeEvidence::of(op, &reset);
                        reset?;
                        return Err(Error::Account(crate::engine_errors::restart_scope_error(
                            scope.clone(),
                            bifrost_types::AccountOperation::EstablishCursor,
                        )));
                    }
                }
                // A reattach installs its claimed row exactly as read: the one
                // path that makes a claimed provisional row pardonable by the
                // commit. A resumed row (the fusion arm below) installs a
                // different terminal cursor and stays unconfirmed, so a commit
                // admitting the scope condemns the input row rather than
                // pardoning a cursor the cutover never installed.
                if let Some(claim) = reattach_attempt
                    && origin == EstablishOrigin::ResumedStored
                {
                    writer
                        .reattach_confirm(claim.attempt, scope.clone())
                        .await?;
                }
                // The live chain this install starts (`cursor::chain`): rooted
                // at the stored row it resumes; fresh, its row is written under
                // the chain's own depth-0 position, here or (staged by a
                // reattach) by the reattach's insert, and the chain descends
                // from it.
                let chain = crate::cursor::ChainPosition::start(match origin {
                    EstablishOrigin::ResumedStored => lane
                        .row_tag
                        .filter(|_| lane.checkpoint.as_ref() == Some(&cursor)),
                    EstablishOrigin::CreatedFresh => None,
                });
                if persist_ready && origin == EstablishOrigin::CreatedFresh {
                    // A lifecycle reader can mark a deletion before it bumps
                    // the epoch. Decline while the mark is held so a known
                    // deleted folder cannot acquire a fresh durable cursor.
                    if ctx.pending_deletions.pending(&scope) {
                        return Err(Error::Superseded);
                    }
                    // Establishment proves no coverage; preserve the ledger.
                    // Stamped, so a provider deletion or quarantine queued
                    // ahead of it in the writer refuses the write instead of
                    // leaving a row only the retirement's purge would remove.
                    let stamp = crate::engine::writer::EstablishedStamp {
                        fence: *walk_fence,
                        epoch: lifecycle,
                    };
                    writer
                        .persist_established_under(
                            cursor.clone(),
                            Some(stamp),
                            lane.generation,
                            Some(chain.tag),
                        )
                        .await?;
                }
                let fence = *walk_fence;
                let entry = crate::cursor::RegisteredCursor {
                    // A resumed stored row may already have lost continuity.
                    continuity_lost: account.cursor_continuity_lost(&cursor),
                    cursor,
                    lane_generation: Some(lane.generation),
                    chain: Some(chain),
                };
                if !cursors.put_if(entry, || coverage.scope_fence(&scope) == fence) {
                    return Err(Error::Superseded);
                }
                return Ok(Established {
                    insert_generation: (!persist_ready && origin == EstablishOrigin::CreatedFresh)
                        .then_some(lane.generation),
                    lineage: lineage_of(&coverage),
                    owner: held_owner.take().expect("establishment owns the scope"),
                    deferred: false,
                });
            }
            Establishment::Resume {
                cursor,
                classified_as_inventory,
                stream,
            } => (Some(classified_as_inventory), stream, Some(cursor)),
            Establishment::Inventory => (None, None, None),
        };
        let admitted = pacing
            .admit(ctx, control, Some(account), Some(&scope))
            .await?;
        if coverage.scope_fence(&scope) != *walk_fence {
            return Err(Error::Superseded);
        }
        let fusion = crate::multiplexer::InventoryFusion {
            expected_fence: *walk_fence,
            cursors: Arc::clone(&cursors),
            publisher: PagePublisher::new(
                delivery,
                control.clone(),
                writer.clone(),
                shutdown.clone(),
            ),
            generation: coverage.next_generation(),
            lane_generations: lane.generations(),
            adopted: std::sync::Mutex::new(None),
        };
        let admission = Some(crate::engine::drive_start::StreamAdmission {
            scheduler: &ctx.scheduler,
            account_id,
            control,
            permit: Some(admitted.permit),
            kind: crate::scheduler::WorkKind::Sync,
        });
        let _activity = admitted.activity;
        let resuming = resumed.is_some();
        let outcome = match (classified_as_inventory, resumed) {
            (Some(classified), Some(resumed)) => {
                fusion
                    .run_resume_stream_with_broadcast(
                        account,
                        &resumed,
                        scope.clone(),
                        classified,
                        resume_stream,
                        admission,
                    )
                    .await
            }
            _ => fusion.run_admitted(account, scope.clone(), admission).await,
        };
        if let Some(adopted) = fusion.adopted_fence() {
            *walk_fence = adopted;
        }
        let outcome = outcome?;
        match outcome {
            crate::multiplexer::FusionOutcome::Established
            | crate::multiplexer::FusionOutcome::NoCursor => Ok(Established {
                insert_generation: None,
                lineage: lineage_of(&coverage),
                owner: held_owner.take().expect("establishment owns the scope"),
                deferred: false,
            }),
            crate::multiplexer::FusionOutcome::Invalidated => Err(Error::Superseded),
            // The walk's lineage begin found the classified read stale: park
            // a retry that reads again, as for a `Ready` cursor's bootstrap
            // begin. Only while this establishment still owns the fence it
            // adopted; a moved fence is another owner's, and outranks it.
            crate::multiplexer::FusionOutcome::Deferred => {
                if coverage.scope_fence(&scope) != *walk_fence {
                    return Err(Error::Superseded);
                }
                *purge = purge.deferred();
                Err(Error::LaneRetirementPending)
            }
            // Lost delivery is unfinished establishment, not successful NoCursor.
            // Keep it in the owner's bounded retry policy.
            crate::multiplexer::FusionOutcome::Undelivered => Err(Error::InventoryUndelivered),
            crate::multiplexer::FusionOutcome::Terminated(error) => {
                // A resumed walk that asks for its scope to restart condemned
                // the stored position it resumed (its selection is another
                // generation, or its lineage is). Retrying would resume the
                // same row and fail the same way - for a reattach, once per
                // account restart until the budget pauses the account. Drop
                // the row now, under the owner; the retry walks the scope
                // fresh, under the fence this reset moved.
                if resuming
                    && matches!(
                        error.recovery(),
                        bifrost_types::RecoveryClass::Engine(
                            bifrost_types::EngineDirective::RestartScope(restart)
                        ) if *restart == scope
                    )
                {
                    if ctx.cursors.lifecycle_epoch(&scope) != lifecycle {
                        return Err(Error::Superseded);
                    }
                    let (op, reset) = retire_for_classified_restart(control, writer, &scope).await;
                    *walk_fence = coverage.scope_fence(&scope);
                    *purge = PurgeEvidence::of(op, &reset);
                    reset?;
                }
                Err(Error::EstablishCursorTerminated(error))
            }
        }
    }
    .await;
    if let Err(Error::Account(error) | Error::EstablishCursorTerminated(error)) = &result {
        if let Some(failed_scope) = failed_scope
            && held_owner.is_some()
            && matches!(
                error.recovery(),
                bifrost_types::RecoveryClass::Engine(
                    bifrost_types::EngineDirective::DisableScope(target)
                ) if *target == scope
            )
        {
            *failed_scope = Some(crate::Stamp::for_scope(
                ctx.current.load().generation(),
                &cursors,
                &scope,
                lifecycle,
            ));
        }
        pacing.observe(ctx, error);
    }
    result
}

/// What an establishment's own restart resets, and its resume read's settle of
/// an owed purge, did to the scope's durable row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::engine) enum PurgeEvidence {
    /// No reset ran, and the read found no purge it could not settle.
    None,
    /// The latest reset committed: the condemned row is gone.
    Committed,
    /// The scope's change row may still be there behind a condemnation or an
    /// owed purge mark this establishment could not settle (its latest reset
    /// failed, or the store refused the purge its read owed first), and
    /// nothing may read it before a purge commits. If this establishment
    /// registered a retirement, its retry resumes the original op.
    Failed(Option<crate::RetirementOp>),
    /// The establishment's read authority was refused before anything was
    /// learned about the change row, which stays uncondemned: an unsettled
    /// backfill-lane retirement refused the resume read, or a lineage begin
    /// found the classified read stale ([`ReadyLineage::Deferred`]). The
    /// caller parks a retry of the same repair on the capacity recheck
    /// instead of spending its retry budget. `reset` is whether this call's
    /// own restart reset committed first: the deferred row is then the
    /// emptied one, the condemnation is served, and the retry resumes.
    Deferred { reset: bool },
    /// The scope's stored row is unreadable (it failed to decode, or its
    /// envelope is outside the migration window); the call answers the
    /// schema directive. Set only for this durable-row evidence, never for a
    /// provider's own establishment error, so a reattach can tell the two
    /// apart: it stages such a scope as a capacity wait instead of failing
    /// the replacement, and the live resume that wakes for it reads the row
    /// again and escalates it to the account schema clear on the live
    /// incarnation. Failing the replacement instead spent the account's
    /// restart budget on a row no retry could read, and paused an enterprise
    /// user's whole account over one folder an earlier attach never
    /// discovered. Scoped recovery reads it as no purge evidence: its own
    /// dispatch of the error escalates.
    Unreadable,
}

impl PurgeEvidence {
    fn of(op: Option<crate::RetirementOp>, reset: &Result<(), Error>) -> Self {
        if reset.is_ok() {
            Self::Committed
        } else {
            Self::Failed(op)
        }
    }

    /// A stale-authority deferral after whatever this call already did: a
    /// restart reset it committed first is served all the same.
    fn deferred(self) -> Self {
        Self::Deferred {
            reset: matches!(self, Self::Committed | Self::Deferred { reset: true }),
        }
    }
}

#[cfg(test)]
#[path = "establish_tests.rs"]
mod run_establish_tests;

#[cfg(test)]
mod ready_lineage_tests {
    use super::*;
    use crate::cursor::{CheckpointStore, InMemoryCheckpointStore, LineageBegin, ScopeLineage};

    fn scope() -> CursorScope {
        CursorScope::Folder(bifrost_types::FolderId("inbox".into()))
    }

    fn classify(cursor: &ChangeCursor) -> Option<bifrost_types::IdentityGeneration> {
        cursor
            .server_state
            .bytes
            .first()
            .map(|tag| bifrost_types::IdentityGeneration(vec![*tag]))
    }

    fn stub() -> crate::test_common::StubAccount {
        let mut account = crate::test_common::StubAccount::new(vec![scope()]);
        account.cursor_identity = Some(classify);
        account
    }

    async fn writer_over(
        store: Arc<InMemoryCheckpointStore>,
    ) -> (
        WriterHandle,
        Arc<crate::cursor::PendingCoverage>,
        crate::AttachmentFence,
    ) {
        let account = AccountId("ready".into());
        let coverage = Arc::new(crate::cursor::PendingCoverage::new());
        let (boundary, view) = crate::cancel::Boundary::new();
        let (priority, p) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
        let (bandwidth, b) = tokio::sync::watch::channel(None);
        let control = SyncControl::new_with_publications(
            account.clone(),
            boundary,
            priority,
            bandwidth,
            Arc::clone(&coverage),
        );
        std::mem::forget((view, p, b));
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        let fence = store.claim_attachment(&account).await.unwrap();
        let store: Arc<crate::cursor::DynCheckpointStore> = store;
        tokio::spawn(super::writer::ack_writer(
            account,
            super::writer::FencedStore::new(store, fence),
            control,
            Arc::clone(&coverage),
            rx,
        ));
        (WriterHandle::new(tx), coverage, fence)
    }

    fn account_id() -> AccountId {
        AccountId("ready".into())
    }

    /// A fresh cursor or a stored row naming another scope is refused at
    /// establishment ingress, before the lineage judgment, persistence or the
    /// install (which keys by the cursor's own scope) can act on it.
    #[tokio::test]
    async fn an_establishment_cursor_of_another_scope_is_refused() {
        let mut account = stub();
        account.establishment = |_| {
            CursorEstablishment::Ready(crate::test_common::cursor_for(
                &CursorScope::Folder(bifrost_types::FolderId("archive".into())),
                b"G1",
            ))
        };
        let fresh = establishment(&account, &scope(), None).await;
        let Err(Error::Account(error)) = fresh else {
            panic!("a foreign fresh cursor must be a contract failure");
        };
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Internal(
                bifrost_types::InternalErrorKind::AccountContract
            )
        );
        let stored = establishment(
            &account,
            &scope(),
            Some(crate::test_common::cursor_for(
                &CursorScope::Folder(bifrost_types::FolderId("archive".into())),
                b"G1",
            )),
        )
        .await;
        assert!(matches!(stored, Err(Error::CursorScopeMismatch { .. })));
    }

    async fn seed(store: &InMemoryCheckpointStore, lineage: Option<u8>) {
        let fence = store
            .claim_attachment(&account_id())
            .await
            .expect("claim seed ownership");
        if let Some(tag) = lineage {
            store
                .begin_scope_lineage(
                    &account_id(),
                    fence,
                    LineageBegin {
                        expected_change_row: None,
                        expected_generations: None,
                        scope: scope(),
                        lineage: ScopeLineage {
                            id: crate::cursor::LineageId::mint(),
                            generation: bifrost_types::IdentityGeneration(vec![tag]),
                        },
                        delete_change_cursor: false,
                    },
                    crate::cursor::DebtLedger::default(),
                )
                .await
                .expect("seed lineage");
        }
        store
            .put_change_cursor(
                &account_id(),
                fence,
                crate::test_common::cursor_for(&scope(), b"G1"),
            )
            .await
            .expect("seed cursor");
        store
            .put_backfill(
                &account_id(),
                fence,
                bifrost_types::BackfillCheckpoint {
                    scope: scope(),
                    partition: crate::backfill::marker::BackfillKey::Complete.encode(),
                    progress_marker: None,
                    progress: bifrost_types::BackfillProgress::default(),
                    envelope_version: bifrost_types::TraitEnvelopeVersion::new(
                        crate::cursor::ENGINE_VERSION,
                    ),
                },
            )
            .await
            .expect("seed completion");
    }

    /// A head cursor of a provider with identity generations reconstructs
    /// nothing the consumer may lack, so it is a contract failure rather than
    /// an establishment.
    #[tokio::test]
    async fn a_fresh_ready_cursor_with_an_identity_is_a_contract_failure() {
        let store = Arc::new(InMemoryCheckpointStore::new());
        let (writer, coverage, _) = writer_over(Arc::clone(&store)).await;
        let result = ready_lineage(
            &stub(),
            &writer,
            &scope(),
            &crate::test_common::cursor_for(&scope(), b"G1"),
            EstablishOrigin::CreatedFresh,
            &mut coverage.scope_fence(&scope()),
            &mut store
                .read_change_lane(&account_id(), &scope())
                .await
                .unwrap(),
        )
        .await;
        let Err(Error::Account(error)) = result else {
            panic!("a fresh identity-bearing Ready cursor must be refused");
        };
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Internal(
                bifrost_types::InternalErrorKind::AccountContract
            )
        );
        assert!(
            store
                .get_scope_lineage(&account_id(), &scope())
                .await
                .unwrap()
                .is_none()
        );
    }

    /// The upgrade path: a stored cursor written by an engine that never
    /// announced has no lineage. It is adopted, and its lineage begins at its
    /// own generation; the backfill rows, whose generation nothing recorded,
    /// are purged so the history is walked once more.
    #[tokio::test]
    async fn a_stored_cursor_without_a_lineage_bootstraps_one_and_purges_backfill() {
        let store = Arc::new(InMemoryCheckpointStore::new());
        seed(&store, None).await;
        let (writer, coverage, _) = writer_over(Arc::clone(&store)).await;
        let fence = coverage.scope_fence(&scope());
        let mut adopted = fence;
        let mut lane = store
            .read_change_lane(&account_id(), &scope())
            .await
            .unwrap();
        let judged = ready_lineage(
            &stub(),
            &writer,
            &scope(),
            &crate::test_common::cursor_for(&scope(), b"G1"),
            EstablishOrigin::ResumedStored,
            &mut adopted,
            &mut lane,
        )
        .await
        .expect("bootstrap");
        assert!(
            matches!(judged, ReadyLineage::Adopted),
            "a pre-lineage cursor is adopted"
        );
        assert_ne!(adopted, fence, "the bootstrap begin moved the fence");
        assert_eq!(adopted, coverage.scope_fence(&scope()));
        assert_eq!(
            lane,
            store
                .read_change_lane(&account_id(), &scope())
                .await
                .unwrap()
        );
        let lineage = store
            .get_scope_lineage(&account_id(), &scope())
            .await
            .unwrap()
            .expect("lineage begun");
        assert_eq!(
            lineage.generation,
            bifrost_types::IdentityGeneration(vec![b'G'])
        );
        assert!(
            store
                .get_change_cursor(&account_id(), &scope())
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            store
                .get_backfill(&account_id(), &scope())
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn ckpt_bootstrap_refuses_a_byte_identical_replacement_row() {
        let store = Arc::new(InMemoryCheckpointStore::new());
        seed(&store, None).await;
        let (writer, coverage, _) = writer_over(Arc::clone(&store)).await;
        let seed = store
            .read_change_lane(&account_id(), &scope())
            .await
            .unwrap();
        let cursor = seed.checkpoint.unwrap();
        writer
            .persist_established_at(cursor.clone(), None, seed.generation)
            .await
            .unwrap();
        let mut lane = writer
            .get_change_cursor_classified(scope(), None)
            .await
            .unwrap();
        writer
            .persist_established_at(cursor.clone(), None, lane.generation)
            .await
            .unwrap();
        let replacement = store
            .read_change_lane(&account_id(), &scope())
            .await
            .unwrap();
        assert_eq!(replacement.generations(), lane.generations());
        assert_eq!(replacement.checkpoint, lane.checkpoint);
        assert_ne!(replacement.row_tag, lane.row_tag);

        let result = ready_lineage(
            &stub(),
            &writer,
            &scope(),
            &cursor,
            EstablishOrigin::ResumedStored,
            &mut coverage.scope_fence(&scope()),
            &mut lane,
        )
        .await;
        // The establishment still owns the scope: only its read is stale, so
        // it is deferred to a fresh read rather than ended as superseded.
        assert!(
            matches!(result, Ok(ReadyLineage::Deferred)),
            "stale classified row"
        );
        assert_eq!(
            store
                .read_change_lane(&account_id(), &scope())
                .await
                .unwrap(),
            replacement
        );
        assert!(
            store
                .get_backfill(&account_id(), &scope())
                .await
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn ckpt_bootstrap_refuses_a_replaced_backfill_generation() {
        let store = Arc::new(InMemoryCheckpointStore::new());
        seed(&store, None).await;
        let account = account_id();
        let (writer, coverage, owner) = writer_over(Arc::clone(&store)).await;
        let mut lane = store.read_change_lane(&account, &scope()).await.unwrap();
        let cursor = lane.checkpoint.clone().unwrap();
        store
            .retire_lane(
                &account,
                owner,
                &scope(),
                crate::PurgeLane::Backfill,
                crate::RetireExpect::Current,
            )
            .await
            .unwrap();
        let replacement = store.read_change_lane(&account, &scope()).await.unwrap();
        assert_eq!(replacement.generation, lane.generation);
        assert_ne!(replacement.backfill_generation, lane.backfill_generation);

        let result = ready_lineage(
            &stub(),
            &writer,
            &scope(),
            &cursor,
            EstablishOrigin::ResumedStored,
            &mut coverage.scope_fence(&scope()),
            &mut lane,
        )
        .await;
        assert!(
            matches!(result, Ok(ReadyLineage::Deferred)),
            "stale backfill authority"
        );
        assert_eq!(
            store.read_change_lane(&account, &scope()).await.unwrap(),
            replacement
        );
    }

    /// A folder cursor naming no generation, under a lineage only a
    /// generation-bearing provider could have begun, is not the lineage's.
    #[tokio::test]
    async fn a_cursor_without_a_generation_is_condemned_under_a_lineage() {
        let store = Arc::new(InMemoryCheckpointStore::new());
        seed(&store, Some(b'G')).await;
        let (writer, coverage, _) = writer_over(Arc::clone(&store)).await;
        let judged = ready_lineage(
            &stub(),
            &writer,
            &scope(),
            &crate::test_common::cursor_for(&scope(), b""),
            EstablishOrigin::ResumedStored,
            &mut coverage.scope_fence(&scope()),
            &mut store
                .read_change_lane(&account_id(), &scope())
                .await
                .unwrap(),
        )
        .await
        .expect("judged");
        assert!(matches!(judged, ReadyLineage::Condemned));
    }

    /// A stored cursor of a generation its lineage does not name cannot be
    /// continuous with the consumer's rows; only a fresh walk repairs it. One
    /// that matches is adopted with every row kept.
    #[tokio::test]
    async fn a_stored_cursor_is_judged_against_its_lineage() {
        for (lineage, condemned) in [(b'H', true), (b'G', false)] {
            let store = Arc::new(InMemoryCheckpointStore::new());
            seed(&store, Some(lineage)).await;
            let (writer, coverage, _) = writer_over(Arc::clone(&store)).await;
            let judged = ready_lineage(
                &stub(),
                &writer,
                &scope(),
                &crate::test_common::cursor_for(&scope(), b"G1"),
                EstablishOrigin::ResumedStored,
                &mut coverage.scope_fence(&scope()),
                &mut store
                    .read_change_lane(&account_id(), &scope())
                    .await
                    .unwrap(),
            )
            .await
            .expect("judged");
            assert_eq!(matches!(judged, ReadyLineage::Condemned), condemned);
            assert!(
                store
                    .get_backfill(&account_id(), &scope())
                    .await
                    .unwrap()
                    .is_some(),
                "judging writes nothing: the condemnation's restart does the deleting"
            );
        }
    }
}
