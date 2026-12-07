//! `changes_stream` driver.
//!
//! `drive_changes_stream` consumes an `Account::changes_stream(cursor)`
//! result and translates each `SyncEvent<Change>` into a
//! `MultiplexerEvent` tagged with the originating scope. The driver
//! broadcasts the event (with its checkpoint, if any) to the per-account
//! broadcast channel and updates the in-memory cursor registry so the
//! next poll iteration uses the advanced cursor.
//!
//! ## Cursor-durability contract
//!
//! The driver does NOT persist the cursor to `CheckpointStore`. The
//! consumer is responsible for calling
//! `SyncEngine::ack(account, token)` after they have
//! durably persisted the batch items in their own store. Only then does
//! the engine persist the cursor.
//!
//! This shape preserves the trait contract that `Batch` carries
//! `(items, checkpoint)` for atomic consumer persistence. If the engine
//! persists the cursor before the consumer acknowledges, a crash
//! between broadcast and the consumer's write loses items. The ack
//! channel closes the gap.
//!
//! The in-memory `CursorRegistry` IS advanced on broadcast so polling
//! makes forward progress within a single session; only the durable
//! `CheckpointStore` write awaits the ack. On restart the engine reads
//! the last-acked cursor from the store and re-runs `changes_stream`
//! from there - any items the consumer never durably persisted come
//! across again. A deletion does not on a snapshot-diff provider when the
//! consumer committed a batch whose acknowledgement never landed; the
//! consumer's saved tokens handed to the next attach close that window
//! (`cursor::chain`). Each publication here carries the next position of the
//! chain of the entry its lease captured.

use std::sync::Arc;

use bifrost_types::{
    Account, AccountError, Change, ChangeCursor, Checkpoint, CursorScope, LiveFrontier, SyncEvent,
};
use futures::stream::StreamExt;

use crate::cancel::{BoundaryRequest, BoundaryView};
use crate::control::SyncControl;
use crate::cursor::CursorRegistry;
use crate::delivery::FencedSend;
use crate::error::Error;

use super::{ChangeDelivery, EventScope, MultiplexerEvent};

/// Per-batch driver outcome. Workers consult this between batches to
/// decide whether to keep pulling.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum ChangesEvent {
    /// Driver exited without a usable frontier.
    Done,
    /// A provider certificate whose terminal and preceding data reached
    /// numbered delivery. The drive recorded it in the cursor registry
    /// (`cursor::continuation`) against the entry it installed, where the
    /// rebaseline drive and the writer read it; the value here is for the
    /// caller's diagnostics.
    CaughtUp(LiveFrontier),
    /// The provider deferred the drive before opening the stream. The
    /// installed cursor remains eligible for a scheduled poll or scope wake.
    Deferred,
    /// Driver was asked to stop (boundary request `Stop`).
    Stopped,
    /// Driver was asked to pause, reached a clean boundary BETWEEN stream
    /// items, and released its activity guard.
    ///
    /// Deliberately does NOT promise a flushed checkpoint, which is what this
    /// said before and was never true: `post_publish_boundary` answers `Pause`
    /// after a checkpoint-free item as well, because a checkpoint-free stream
    /// that only parked at checkpoints would never let the account reach
    /// quiescence at all. A pause that cuts a pending poll is the same
    /// guarantee one item earlier - nothing is half-published, and no
    /// registration exists for the item that was never read.
    /// `CheckpointNow` is the request that does need a durable cursor.
    Paused,
    /// Driver saw a terminating stream event and aborted. Carries the
    /// full `AccountError` so the engine dispatches via the derived
    /// `RecoveryClass` (Retry / Reconcile / Engine directive /
    /// terminal). The name reflects that non-terminal recoveries can
    /// also terminate a stream and resume after dispatch.
    Terminated(AccountError),
}

/// Consume a `changes_stream` to completion or to the next boundary
/// request, broadcasting each event onto the per-account channel.
///
/// The in-memory cursor registry is updated when a checkpoint arrives;
/// the durable `CheckpointStore` write happens through
/// `SyncEngine::ack`, not here. See module docs for the
/// rationale.
///
/// This driver deliberately does NOT feed `LiveSupersedes`. Having
/// broadcast a change is not evidence the consumer received it, so it
/// is not a sound basis for suppressing the object's inventory copy;
/// see the `LiveSupersedes` type docs for the full argument.
///
/// A published change checkpoint always carries its `AckToken`: every drive
/// has a control, and the `publish` closure mints the publication whenever
/// the event carries a checkpoint. Pinned by
/// `a_published_change_checkpoint_always_carries_its_publication_id`.
///
/// Takes the account's `ChangeDelivery` rather than its raw sender because a
/// published checkpoint registers a claim that only a NUMBERED receiver can
/// answer for, and only the delivery gate knows whether one took delivery.
/// Checkpoint-free data follows the same reservation path as checkpointed data.
///
/// The test door: a drive with no scheduler admission and no leased chain
/// position. Production enters through `drive_changes_stream_admitted`.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(crate) async fn drive_changes_stream(
    account: &dyn Account,
    scope: CursorScope,
    cursor: ChangeCursor,
    cursors: Arc<CursorRegistry>,
    delivery: Arc<ChangeDelivery>,
    boundary: BoundaryView,
    control: SyncControl,
    registry_generation: crate::cursor::DriveGeneration,
) -> Result<ChangesEvent, Error> {
    drive_changes_stream_admitted(
        account,
        scope,
        cursor,
        cursors,
        delivery,
        boundary,
        control,
        registry_generation,
        None,
        None,
    )
    .await
}

/// `leased` is the registry entry the drive's lease captured
/// (`CursorRegistry::with_drive_entry`), whose row ancestry
/// (`cursor::chain`) the drive's publications extend. Only the engine's own
/// lease-holding drives pass one: a drive without a lease can be one of two
/// started from one entry, so its publications carry no position and a saved
/// acknowledgement of one never becomes durable after a restart.
///
/// Every drive carries a control and a registry drive generation. A public
/// `drive_changes_stream` taking both as optional existed and was removed by
/// owner ruling (2026-12-06): a control-less drive sent through no lineage
/// gate and installed its output cursor unconditionally, and on a status event
/// that reached no receiver it answered `Done`, hiding a provider
/// `Terminated`. The engine always passed both, so those branches were a
/// shape only tests built, and they went with the door.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn drive_changes_stream_admitted(
    account: &dyn Account,
    scope: CursorScope,
    cursor: ChangeCursor,
    cursors: Arc<CursorRegistry>,
    delivery: Arc<ChangeDelivery>,
    mut boundary: BoundaryView,
    control: SyncControl,
    registry_generation: crate::cursor::DriveGeneration,
    mut admission: Option<crate::engine::drive_start::StreamAdmission<'_>>,
    leased: Option<crate::cursor::RegisteredCursor>,
) -> Result<ChangesEvent, Error> {
    let Some(_activity) = control.begin_activity() else {
        return Ok(refused_activity_outcome(boundary.peek()));
    };
    // The drive repeats its INPUT cursor's generation on every batch (see
    // `crate::cursor::lineage`): a consumer that missed the establishment's
    // announcement still learns the generation from the next live batch. The
    // fence and the lineage are captured with the input position, so a drive
    // that outlives a reset or a lineage begin publishes nothing more.
    //
    // Only a drive of the registry's cursor announces: its control's coverage
    // ledger admits the announcement against the scope's lineage, and its
    // input was installed under the current lineage. A drive handed a retained
    // cursor cannot prove which lineage wrote it: after G -> H -> G its
    // generation matches the current lineage while its position predates it.
    // Such a drive announces nothing, so on a scope with a lineage the gate
    // refuses it and it asks for a restart.
    //
    // "The registry's cursor" is checked, not assumed from the generation: a
    // caller could pair a current drive generation with a cursor it kept.
    // A drive of scope A handed scope B's cursor would ask the provider for
    // B's changes and publish them as A's; only a caller can build that pair,
    // so it is the wiring error, before the provider stream opens.
    if cursor.scope != scope {
        tracing::error!("refusing a live drive whose input cursor names another scope");
        return Err(Error::CursorScopeMismatch {
            expected: scope,
            actual: cursor.scope,
        });
    }
    // Lane authority (the lane generation, and with it the chain position) is
    // taken with the drive's input: the entry its lease captured, never one
    // looked up again by cursor bytes. A byte-equal lookup could lend a
    // replacement entry's generation to the old cursor and chain. The one
    // registry snapshot below only confirms the leased entry is still the
    // registered one, whole: a replaced entry, even with equal bytes, leaves
    // the drive with no authority, as a byte mismatch always did. A
    // replacement landing after this snapshot is invisible here, as it was to
    // the lookup this replaced; a per-publication fence for it is open work.
    //
    // The cfg(test) door has no lease, and only it falls back to the
    // byte-equal lookup; it never carries a chain position.
    let current = cursors.snapshot_registered(&scope);
    let registered = match &leased {
        Some(entry) => current
            .filter(|current| current == entry && entry.cursor == cursor)
            .map(|_| entry.clone()),
        None => current.filter(|entry| entry.cursor == cursor),
    };
    let from_registry = registered.is_some();
    let lane_generation = registered.as_ref().and_then(|entry| entry.lane_generation);
    // The entry this drive last installed (or leased), against which a
    // provider certificate is recorded (`cursor::continuation`).
    let mut installed = registered.clone();
    // The position the next publication extends, from the leased entry only.
    let mut position = leased
        .filter(|_| from_registry && lane_generation.is_some())
        .and_then(|entry| entry.chain);
    // A deferred turn returns before the establishment-window check below, on
    // purpose: a scope whose window was voided is restarted by its first
    // undeferred turn, not by a deferred one. On IMAP, the only provider that
    // defers, `defer_changes` implies `defer_establishment` for the same
    // capacity state, so a restart raised here would be declined by recovery
    // and re-raised by every poll, each time broadcasting `Terminated`,
    // without running any sooner. A downstream provider that defers changes
    // while establishment could proceed also waits for its next undeferred
    // turn. That is the chosen engine policy: a voided window only delays
    // liveness, because its acknowledgements write nothing.
    let request = boundary.peek();
    if matches!(request, BoundaryRequest::Pause | BoundaryRequest::Stop) {
        return Ok(refused_activity_outcome(request));
    }
    if from_registry
        && cursors.drive_generation(&scope) == registry_generation
        && account.defer_changes(&cursor)
    {
        return Ok(ChangesEvent::Deferred);
    }
    let announced = from_registry
        .then(|| {
            crate::cursor::lineage::announced_generation(
                &scope,
                account.cursor_identity(&cursor).as_ref(),
            )
        })
        .flatten();
    let coverage = control.publication_ledger();
    let fence = coverage.scope_fence(&scope);
    // A control whose ledger is not the one this gate numbers receivers
    // against cannot publish here at all: every checkpoint it registered
    // would be counted against receivers that can never acknowledge it. Only
    // a wiring error can pair them wrongly, so it is refused before the
    // provider stream is opened. An unbound gate is claimed for this ledger
    // here, so the pair holds for the whole drive.
    if !delivery.claim_ledger(&coverage) {
        return Err(Error::DeliveryLedgerMismatch);
    }
    // An establishment window a delivery disturbance voided refuses every
    // later change registration of the scope, and that refusal is what asks
    // for the fresh walk. A scope that publishes nothing more never reaches
    // it, so the drive asks for the walk itself: at its start (which also
    // catches a voided cursor a reattach staged and cut over) and on any
    // disturbance while it waits on the provider. Subscribed before the first
    // question, so a disturbance landing between the two still wakes it.
    let mut disturbances = coverage.disturbances();
    if coverage.establishment_disturbed(&scope) {
        return Ok(disturbed_outcome(
            &cursors,
            &delivery,
            &scope,
            registry_generation,
        ));
    }
    let lineage = crate::cursor::coverage::LineageClaim::Announcing(announced.clone());
    // A page of changes this drive sent to no numbered receiver, not yet
    // stepped past by an installed position. Only an install steps past it: a
    // drive that stops first leaves the cursor where it was, and the next
    // drive offers the page again.
    let mut unseen_changes = false;
    let mut delivery_gap = false;
    let mut exposure_armed = false;
    let mut stream = account.changes_stream(cursor);
    loop {
        if let Some(admission) = &mut admission {
            let resumed = tokio::select! {
                biased;
                () = coverage.fence_moved(&scope, fence) => return Ok(ChangesEvent::Done),
                resumed = admission.resume() => resumed,
            };
            match resumed {
                Ok(()) => {}
                Err(Error::Paused) => return Ok(ChangesEvent::Paused),
                Err(Error::ShuttingDown) => return Ok(ChangesEvent::Stopped),
                Err(error) => return Err(error),
            }
        }
        if cursors.drive_generation(&scope) != registry_generation {
            return Ok(ChangesEvent::Done);
        }
        let event = match poll_next_event(&mut stream, &mut boundary, Some(&mut disturbances)).await
        {
            PolledEvent::Event(event) => event,
            PolledEvent::StreamEnded => return Ok(ChangesEvent::Done),
            PolledEvent::Boundary(outcome) => return Ok(outcome),
            PolledEvent::Disturbed => {
                // The wake is account-wide and may be stale; the window is
                // the authority. A lifecycle request already in force wins,
                // as it does at the top of every poll.
                let request = boundary.peek();
                if matches!(request, BoundaryRequest::Pause | BoundaryRequest::Stop) {
                    return Ok(refused_activity_outcome(request));
                }
                if coverage.establishment_disturbed(&scope) {
                    return Ok(disturbed_outcome(
                        &cursors,
                        &delivery,
                        &scope,
                        registry_generation,
                    ));
                }
                continue;
            }
        };
        // Use the ordinary terminal publication path. The certificate
        // belongs to the driver outcome and only survives successful delivery.
        let (event, frontier) = match event {
            SyncEvent::CaughtUp {
                checkpoint,
                frontier,
            } => (SyncEvent::Done(checkpoint), Some(frontier)),
            event => (event, None),
        };
        // A batch the account should never have produced. Returning a bare
        // engine error here would be a livelock: the poll loop logs it,
        // re-enters from the SAME unchanged cursor, and the account
        // reproduces it forever while consumers see nothing at all. Classify
        // it, publish a `Terminated` so subscribers learn the scope stopped,
        // and hand the engine a terminal recovery to dispatch.
        //
        // The offending batch is NOT forwarded with its checkpoint stripped,
        // the way fusion forwards a barrier page. A barrier is a legitimate
        // provider signal whose items were genuinely observed; this is an
        // account contradicting its own stream contract, and there is no
        // reason to trust its items more than its boundary.
        if let SyncEvent::Batch(batch) = &event
            && let Err(violation) = batch.validate_boundary()
        {
            let error = crate::engine_errors::batch_boundary_violation(
                violation,
                batch.checkpoint.as_ref(),
                bifrost_types::AccountOperation::SyncChanges,
                &scope,
            );
            if !publish_contract_termination(
                &cursors,
                &delivery,
                &scope,
                registry_generation,
                &error,
            ) {
                return Ok(ChangesEvent::Done);
            }
            return Ok(ChangesEvent::Terminated(error));
        }
        // A retirement is the engine's to announce, under the scope's durable
        // lineage; a provider that yields one itself is breaking the `Change`
        // contract, and forwarding it would sweep the consumer's rows on no
        // authority at all. Refused like any other contract violation. So is
        // an inventory entry: only a walk page carries one, and a live batch
        // that did would hand the consumer a baseline observation outside any
        // walk.
        if let SyncEvent::Batch(batch) = &event
            && batch.items.iter().any(|item| {
                matches!(
                    item,
                    Change::MembershipGeneration(_) | Change::Inventory(_) | Change::Rebaseline(_)
                )
            })
        {
            let error = crate::engine_errors::fresh_cursor_contract_error(
                batch.checkpoint.as_ref(),
                bifrost_types::AccountOperation::SyncChanges,
                &scope,
            );
            if !publish_contract_termination(
                &cursors,
                &delivery,
                &scope,
                registry_generation,
                &error,
            ) {
                return Ok(ChangesEvent::Done);
            }
            return Ok(ChangesEvent::Terminated(error));
        }
        let checkpoint = checkpoint_for(&event).cloned();
        // A BACKFILL checkpoint on the live changes stream is refused, exactly as
        // the fusion path refuses one, and for the same structural reason: this
        // driver is not a walk, so a backfill entry it registered would carry no
        // walk's reading and could go unstamped. An unsent stamp is
        // deliberately never swept, so a `PublicationStream::Backfill` entry minted here is
        // charged against the account's backfill bound until an acknowledgement,
        // departure or reset frees it - a permanent slot of the bound spent per
        // scope. And if its partition happened to be the completion sentinel, its
        // acknowledgement would reach `Unvouchable` in this very attachment,
        // because no walk ever stamped it with a reading. Refusing is the safe
        // direction and costs nothing: no provider in this workspace emits one.
        if matches!(&checkpoint, Some(Checkpoint::Backfill(_))) {
            let error = crate::engine_errors::backfill_checkpoint_on_changes(
                checkpoint.as_ref(),
                bifrost_types::AccountOperation::SyncChanges,
                &scope,
            );
            if !publish_contract_termination(
                &cursors,
                &delivery,
                &scope,
                registry_generation,
                &error,
            ) {
                return Ok(ChangesEvent::Done);
            }
            return Ok(ChangesEvent::Terminated(error));
        }
        if let Some(Checkpoint::Change(cursor)) = &checkpoint
            && let Err(error) = crate::engine_errors::classify_envelope(
                cursor,
                crate::engine_errors::CursorOrigin::Fresh,
                bifrost_types::AccountOperation::SyncChanges,
                &scope,
            )
        {
            if !publish_contract_termination(
                &cursors,
                &delivery,
                &scope,
                registry_generation,
                &error,
            ) {
                return Ok(ChangesEvent::Done);
            }
            return Err(Error::Account(error));
        }
        // Registration keys by the checkpoint's own scope, the registry
        // installs under it, and an acknowledgement routes by it: a provider
        // answering this scope's drive with another scope's cursor would let
        // this drive advance that scope. A contract violation like the rest.
        if crate::engine_errors::names_foreign_scope(checkpoint.as_ref(), &scope) {
            let error = crate::engine_errors::foreign_scope_checkpoint_error(
                checkpoint.as_ref(),
                bifrost_types::AccountOperation::SyncChanges,
                &scope,
            );
            if !publish_contract_termination(
                &cursors,
                &delivery,
                &scope,
                registry_generation,
                &error,
            ) {
                return Ok(ChangesEvent::Done);
            }
            return Ok(ChangesEvent::Terminated(error));
        }
        // The position this drive installs must stay in the generation it
        // announces; a provider answering with a cursor of another generation
        // is contradicting the selection it was handed.
        if let Some(Checkpoint::Change(output)) = &checkpoint
            && announced.is_some()
            && crate::cursor::lineage::announced_generation(
                &scope,
                account.cursor_identity(output).as_ref(),
            ) != announced
        {
            let error = crate::engine_errors::fresh_cursor_contract_error(
                checkpoint.as_ref(),
                bifrost_types::AccountOperation::SyncChanges,
                &scope,
            );
            if !publish_contract_termination(
                &cursors,
                &delivery,
                &scope,
                registry_generation,
                &error,
            ) {
                return Ok(ChangesEvent::Done);
            }
            return Ok(ChangesEvent::Terminated(error));
        }
        let head = announced
            .as_ref()
            .and_then(|generation| crate::cursor::lineage::announcement(&scope, generation));
        let mut event = event;
        if let (Some(head), SyncEvent::Batch(batch)) = (&head, &mut event) {
            batch.items.insert(0, head.clone());
        }
        // A checkpoint-bearing `Done` carries no items, so its announcement
        // travels on a checkpoint-free page of its own just before it, sent in
        // the same fenced send under the same delivery lock so the pair has one
        // admission and one reach answer (`publish_inventory_if_fence`). Only an
        // announcing drive has a head.
        let lead = match (&head, &event) {
            (Some(head), SyncEvent::Done(Some(_))) => Some(head.clone()),
            _ => None,
        };
        let is_done = matches!(&event, SyncEvent::Done(_));
        let carries_changes = matches!(&event, SyncEvent::Batch(batch)
            if batch.items.iter().any(|item| !matches!(item, Change::MembershipGeneration(_))));
        // Capture the full `AccountError` so the engine has the
        // derived recovery, scope, operation, provider, protocol, and
        // diagnostics on hand.
        let terminated_error = if let SyncEvent::Terminated(err) = &event {
            Some(err.clone())
        } else {
            None
        };
        let me = MultiplexerEvent {
            scope: EventScope::Cursor(scope.clone()),
            event: Arc::new(event),
            checkpoint: checkpoint.clone(),
            publication: None,
        };
        if matches!(
            me.event.as_ref(),
            SyncEvent::Progress(_) | SyncEvent::Warning(_) | SyncEvent::Terminated(_)
        ) {
            // `true` when the fence admitted the event, whether or not any
            // receiver took it: a `Terminated` nobody received still owns
            // recovery, and is answered below.
            let publish =
                || delivery.publish_status_if_fence(me, &coverage, &scope, fence, &lineage);
            let current =
                cursors.publish_if_drive_generation(None, &scope, registry_generation, publish)
                    == Some(true);
            if !current {
                return Ok(ChangesEvent::Done);
            }
            if let Some(outcome) = published_outcome(terminated_error, boundary.peek(), false) {
                return Ok(outcome);
            }
            continue;
        }
        // Arm before registration and delivery. Once confirmed, the marker
        // covers this scope for the rest of the attachment.
        if carries_changes && !exposure_armed {
            let armed = tokio::select! {
                biased;
                () = coverage.fence_moved(&scope, fence) => return Ok(ChangesEvent::Done),
                error = boundary.publication_interrupted() => Err(error),
                armed = control.arm_live_exposure(&scope) => armed,
            };
            match armed {
                Ok(()) => exposure_armed = true,
                Err(Error::Paused) => return Ok(ChangesEvent::Paused),
                Err(Error::ShuttingDown) => return Ok(ChangesEvent::Stopped),
                Err(error) => return Err(error),
            }
        }
        let reservation = match delivery
            .reserve_until(
                &mut boundary,
                Some((coverage.as_ref(), &scope, fence)),
                None,
                || {
                    if let Some(admission) = &mut admission {
                        drop(admission.permit.take());
                    }
                },
            )
            .await
        {
            Ok(reservation) => reservation,
            Err(Error::Paused) => return Ok(ChangesEvent::Paused),
            Err(Error::ShuttingDown) => {
                return Ok(if delivery.is_closed() {
                    ChangesEvent::Done
                } else {
                    ChangesEvent::Stopped
                });
            }
            Err(Error::Superseded) => return Ok(ChangesEvent::Done),
            Err(error) => return Err(error),
        };
        let closed = std::cell::Cell::new(false);
        let mismatch = std::cell::Cell::new(false);
        let interrupted = std::cell::Cell::new(None);
        // A position stepping past a page of changes this drive sent to no
        // numbered receiver starts a rootless chain BEFORE its receipt is
        // minted: the receipt must not claim descent across the gap.
        // The restart is recorded as the old chain's successor before its first
        // receipt is minted, so a lost-reply retry of an old-chain position
        // can never be written over a committed row of the new chain
        // (`PendingCoverage::record_chain_successor`).
        let next_position = match &checkpoint {
            Some(Checkpoint::Change(_)) if unseen_changes => position.map(|old| {
                let restarted = crate::cursor::ChainPosition::start(None);
                if let Some(generation) = lane_generation {
                    coverage.record_chain_successor(
                        &scope,
                        generation,
                        old.tag.epoch,
                        restarted.tag.epoch,
                    );
                }
                restarted
            }),
            Some(Checkpoint::Change(_)) => position.map(crate::cursor::ChainPosition::next),
            _ => None,
        };
        let publish = || {
            let result = reservation.admit(|admission| {
                let request = boundary.peek();
                if matches!(request, BoundaryRequest::Pause | BoundaryRequest::Stop) {
                    interrupted.set(Some(request));
                    return None;
                }
                let mut me = me;
                let expected = match &checkpoint {
                    Some(checkpoint) => {
                        let id = control.publish_live_checkpoint(
                            checkpoint.clone(),
                            fence,
                            &lineage,
                            lane_generation,
                            next_position,
                        )?;
                        me.publication = Some(id.clone());
                        Some(id)
                    }
                    None => None,
                };
                match admission.publish_live_if_fence(
                    me,
                    &coverage,
                    &scope,
                    fence,
                    &lineage,
                    lead,
                    carries_changes,
                ) {
                    FencedSend::Sent(reached) => Some((reached, expected)),
                    refused => {
                        if let Some(id) = expected {
                            control.retire_publication(id);
                        }
                        mismatch.set(refused == FencedSend::LedgerMismatch);
                        None
                    }
                }
            });
            closed.set(result.is_none());
            result.flatten()
        };
        // Classified by THIS drive's account, the incarnation that produced
        // the cursor, so the verdict never pairs a cursor with another
        // incarnation's classifier.
        let continuity_lost = match &checkpoint {
            Some(Checkpoint::Change(cursor)) => account.cursor_continuity_lost(cursor),
            _ => false,
        };
        let change_cursor = match &checkpoint {
            Some(Checkpoint::Change(cursor)) => Some(cursor.clone()),
            _ => None,
        };
        let published = cursors.publish_if_drive_generation_gated(
            change_cursor.map(|cursor| crate::cursor::RegisteredCursor {
                cursor,
                lane_generation,
                chain: next_position,
                continuity_lost,
            }),
            &scope,
            registry_generation,
            publish,
            |(reached, _)| !reached && carries_changes,
        );
        let Some(published) = published else {
            return Ok(ChangesEvent::Done);
        };
        let Some((reached, expected)) = published else {
            if let Some(request) = interrupted.get() {
                return Ok(refused_activity_outcome(request));
            }
            if mismatch.get() {
                return Err(Error::DeliveryLedgerMismatch);
            }
            if closed.get() {
                return Ok(ChangesEvent::Done);
            }
            // Refused by the fence or the lineage this drive started under.
            // A reset or deletion that moved the fence also retired this
            // drive's registry generation, which the fenced termination below
            // answers with a quiet `Done`; what remains is a current cursor
            // whose lineage the scope no longer holds, and only a fresh walk
            // can repair that.
            let error = crate::engine_errors::restart_scope_error(
                scope.clone(),
                bifrost_types::AccountOperation::SyncChanges,
            );
            if !publish_contract_termination(
                &cursors,
                &delivery,
                &scope,
                registry_generation,
                &error,
            ) {
                return Ok(ChangesEvent::Done);
            }
            return Ok(ChangesEvent::Terminated(error));
        };
        delivery_gap |= !reached && carries_changes;
        // The installed entry is the published position; the next publication
        // of this drive extends it. An install that steps past changes no
        // numbered receiver took (on its own page, or a checkpoint-free page
        // before it) ends the chain instead: a successor's saved receipt must
        // not be adopted past changes no consumer committed, which a restart
        // from the older row would at least offer again. The installed entry
        // starts a rootless chain, so nothing after the gap is adoptable
        // until a live acknowledgement writes one of its rows. A
        // checkpoint-only `Done` repeating its batch's position carries no
        // changes, and missing it breaks nothing.
        if next_position.is_some() {
            position = next_position;
            unseen_changes = false;
            // Its own changes reached nobody: the installed entry steps past
            // them, and the receipt (which nobody holds) carried the old
            // chain.
            if !reached
                && carries_changes
                && let Some(Checkpoint::Change(installed)) = &checkpoint
            {
                let broken = crate::cursor::ChainPosition::start(None);
                // Before the install, and so before any receipt of `broken`
                // exists. A rechain that loses leaves an edge nothing uses.
                if let (Some(generation), Some(old)) = (lane_generation, next_position) {
                    coverage.record_chain_successor(
                        &scope,
                        generation,
                        old.tag.epoch,
                        broken.tag.epoch,
                    );
                }
                cursors.rechain_if(&scope, installed, next_position, broken);
                position = Some(broken);
            }
        } else if !reached && carries_changes {
            unseen_changes = true;
        }
        if let Some(Checkpoint::Change(cursor)) = &checkpoint {
            installed = Some(crate::cursor::RegisteredCursor {
                cursor: cursor.clone(),
                lane_generation,
                chain: if next_position.is_some() {
                    position
                } else {
                    None
                },
                continuity_lost,
            });
        }
        if !reached && let Some(expected) = expected {
            // No numbered receiver saw this batch - only the slot's sentinel
            // and any observers - so no consumer ack is coming for it.
            //
            // Its cursor is still installed, so a receiver subscribing later
            // and acknowledging a successor commits past a batch nobody
            // persisted. Neither holding the cursor back (the poll re-sends
            // the same page to observers forever while no acknowledger
            // exists) nor the establishment window's scope restart (a `Ready`
            // provider's fresh probe skips the batch and everything since)
            // recovers it. The send recorded a live delivery gap for the
            // scope instead (`cursor::delivery_gap`), which the writer makes a
            // `DeliveryGap` rebaseline demand: the sweep re-enumerates the
            // scope and the consumer drops what the enumeration lacks.
            control.retire_publication(expected);
        }
        if let Some(outcome) =
            published_outcome(terminated_error, boundary.peek(), checkpoint.is_some())
        {
            return Ok(outcome);
        }
        if is_done {
            return Ok(match frontier {
                Some(frontier) if reached && !delivery_gap => {
                    // Recorded against the exact entry this drive installed,
                    // under its own generation and fence: anything that moved
                    // the entry since refuses it (`cursor::continuation`).
                    if let Some(entry) = &installed {
                        let tagged = matches!(&checkpoint, Some(Checkpoint::Change(_)));
                        cursors.record_validation(
                            &scope,
                            registry_generation,
                            entry,
                            fence,
                            &coverage,
                            frontier,
                            entry.chain.filter(|_| tagged).map(|chain| chain.tag),
                        );
                    }
                    ChangesEvent::CaughtUp(frontier)
                }
                _ => ChangesEvent::Done,
            });
        }
        // No fallthrough: a stream that ends is answered by
        // `PolledEvent::StreamEnded` at the top of the loop.
    }
}

/// The result of asking the provider stream for one more event while watching
/// the boundary.
enum PolledEvent {
    Event(SyncEvent<Change>),
    StreamEnded,
    /// The boundary asked the drive to stop before another event arrived.
    Boundary(ChangesEvent),
    /// The ledger voided some establishment window while the drive waited.
    /// Possibly another scope's: the caller asks the ledger.
    Disturbed,
}

/// The answer to a scope whose establishment window a delivery disturbance
/// voided: the same restart the refused registration arm asks for, fenced to
/// this drive's generation. A closed delivery (detach in flight) ends quietly
/// instead, as the closed send does: the account is going away, and a
/// departure during teardown must not turn into a recovery request.
fn disturbed_outcome(
    cursors: &CursorRegistry,
    delivery: &ChangeDelivery,
    scope: &CursorScope,
    registry_generation: crate::cursor::DriveGeneration,
) -> ChangesEvent {
    if delivery.is_closed() {
        return ChangesEvent::Done;
    }
    let error = crate::engine_errors::restart_scope_error(
        scope.clone(),
        bifrost_types::AccountOperation::SyncChanges,
    );
    if !publish_contract_termination(cursors, delivery, scope, registry_generation, &error) {
        return ChangesEvent::Done;
    }
    ChangesEvent::Terminated(error)
}

/// Poll the provider stream for one event, cutting the poll short if the
/// boundary asks the drive to stop or park.
///
/// Without this, a stream that neither yields nor ends parks the drive
/// forever. That is worse here than the phrase "straggler worker" suggests: the
/// per-scope poll tasks are spawned with their `JoinHandle` discarded, so a
/// wedged drive is not in `slot.workers` and `detach` neither awaits nor aborts
/// it. It costs detach no time at all and SURVIVES it, holding an
/// `Arc<dyn Account>`, a scheduler admission and a `ChangeDelivery`, still able
/// to publish and to register publications against a `PendingCoverage` nothing
/// owns any more. And `SyncControl::pause` waits for quiescence while the
/// drive's activity guard is held, so the same wedge hangs `pause` too.
///
/// The PEEK is not redundant with the select. `changed()` reports transitions
/// the receiver has not seen, so a request already in force when the drive was
/// built is never reported by it - only read. The SELECT is not redundant with
/// the peek either: without it a request arriving mid-poll waits for an event
/// that may never come.
///
/// `CheckpointNow` deliberately does NOT cut the poll. It is the one request
/// whose meaning is "give me a durable cursor", which only a checkpoint-bearing
/// event can satisfy, so interrupting the wait for one would answer it by
/// abandoning it. `Stop` and `Pause` are lifecycle requests and neither needs a
/// checkpoint to be honoured.
///
/// Cutting the poll abandons no data. An item only crosses the `Stream`
/// boundary through `Poll::Ready(Some(_))`, and `StreamExt::next` borrows the
/// stream rather than owning an item, so a poll that returned `Pending`
/// produced nothing to lose. What it CAN abandon is provider-internal work,
/// which is why `Account::changes_stream` requires its streams to tolerate
/// being dropped while pending.
async fn poll_next_event(
    stream: &mut bifrost_types::AccountStream<SyncEvent<Change>>,
    boundary: &mut BoundaryView,
    mut disturbances: Option<&mut tokio::sync::watch::Receiver<u64>>,
) -> PolledEvent {
    loop {
        match boundary.peek() {
            BoundaryRequest::Stop => return PolledEvent::Boundary(ChangesEvent::Stopped),
            BoundaryRequest::Pause => return PolledEvent::Boundary(ChangesEvent::Paused),
            BoundaryRequest::Run | BoundaryRequest::CheckpointNow => {}
        }
        let woke = tokio::select! {
            next = stream.next() => {
                return match next {
                    Some(event) => PolledEvent::Event(event),
                    None => PolledEvent::StreamEnded,
                };
            }
            request = boundary.changed() => match request {
                // Every sender gone means nobody is left who could manage this
                // drive, which is the same situation as a stop.
                None | Some(BoundaryRequest::Stop) => {
                    return PolledEvent::Boundary(ChangesEvent::Stopped);
                }
                Some(BoundaryRequest::Pause) => {
                    return PolledEvent::Boundary(ChangesEvent::Paused);
                }
                // Not every transition is a cancellation: a checkpoint request,
                // or a restoration to `Run`, must resume the poll rather than
                // end the drive.
                Some(BoundaryRequest::Run | BoundaryRequest::CheckpointNow) => continue,
            },
            // A ledger that is gone can disturb nothing more: wait forever
            // rather than spin on the closed channel.
            woke = async {
                match disturbances.as_deref_mut() {
                    Some(rx) => rx.changed().await.is_ok(),
                    None => std::future::pending().await,
                }
            } => woke,
        };
        if woke {
            return PolledEvent::Disturbed;
        }
        disturbances = None;
    }
}

/// What a drive reports when `begin_activity` refuses to admit it.
///
/// The refusal only says "the boundary is not `Run`", so the boundary itself
/// has to name the outcome. Reporting `Paused` under a `Stop` boundary told
/// the poll loop to park and re-enter at the top of the next iteration, which
/// is exactly the loop that a stopping account is trying to wind down; the
/// task only exited once something else noticed. `Stopped` is the exit signal
/// (`DriveRecovery::exit`), so it has to come from here.
fn refused_activity_outcome(request: BoundaryRequest) -> ChangesEvent {
    match request {
        BoundaryRequest::Stop => ChangesEvent::Stopped,
        // A drive refused under Pause / CheckpointNow / Run is a park: the
        // poll loop's own boundary check owns what happens next. (Run is
        // reachable here as a race - the boundary can flip between the
        // refusal and this read.)
        BoundaryRequest::Pause | BoundaryRequest::CheckpointNow | BoundaryRequest::Run => {
            ChangesEvent::Paused
        }
    }
}

// A published termination owns recovery even if a boundary changed while the
// provider was being polled. Boundary handling resumes after recovery dispatch.
fn published_outcome(
    terminated: Option<bifrost_types::AccountError>,
    request: BoundaryRequest,
    has_checkpoint: bool,
) -> Option<ChangesEvent> {
    terminated
        .map(ChangesEvent::Terminated)
        .or_else(|| post_publish_boundary(request, has_checkpoint))
}

/// Contract failures belong to the account incarnation that produced them.
/// Fence the diagnostic and its recovery outcome together, just like batches:
/// an obsolete drive must neither terminate nor request recovery of its successor.
fn publish_contract_termination(
    cursors: &CursorRegistry,
    delivery: &ChangeDelivery,
    scope: &CursorScope,
    generation: crate::cursor::DriveGeneration,
    error: &AccountError,
) -> bool {
    let publish = || {
        delivery.publish_terminated(EventScope::Cursor(scope.clone()), error.clone());
    };
    cursors
        .publish_if_drive_generation(None, scope, generation, publish)
        .is_some()
}

fn post_publish_boundary(request: BoundaryRequest, has_checkpoint: bool) -> Option<ChangesEvent> {
    match request {
        // Pause is a lifecycle boundary, not a request for a durable
        // cursor. A checkpoint-free batch is still a completed stream
        // item and must release the activity guard here, otherwise a
        // valid checkpoint-free stream can keep the account non-quiescent
        // forever.
        BoundaryRequest::Pause => Some(ChangesEvent::Paused),
        BoundaryRequest::Stop => Some(ChangesEvent::Stopped),
        BoundaryRequest::CheckpointNow if has_checkpoint => Some(ChangesEvent::Done),
        BoundaryRequest::CheckpointNow | BoundaryRequest::Run => None,
    }
}

fn checkpoint_for(event: &SyncEvent<Change>) -> Option<&Checkpoint> {
    match event {
        SyncEvent::Batch(b) => b.checkpoint.as_ref(),
        SyncEvent::Done(c) => c.as_ref(),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::{ChangesEvent, post_publish_boundary, refused_activity_outcome};
    use crate::cancel::BoundaryRequest;

    type Keepalive = (
        crate::cancel::BoundaryView,
        tokio::sync::watch::Receiver<bifrost_types::Priority>,
        tokio::sync::watch::Receiver<Option<bifrost_types::BandwidthCap>>,
    );

    /// A control whose boundary the returned view watches, as every drive's.
    fn control() -> (crate::control::SyncControl, Keepalive) {
        let (boundary, view) = crate::cancel::Boundary::new();
        let (priority, p) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
        let (bandwidth, b) = tokio::sync::watch::channel(None);
        let control = crate::control::SyncControl::new(
            bifrost_types::AccountId("changes".into()),
            boundary,
            priority,
            bandwidth,
        );
        (control, (view, p, b))
    }

    // Exercise the real drive with an Account double. The hook cuts over
    // after generation capture but before the malformed event is consumed.
    #[tokio::test]
    async fn contract_failures_publish_only_for_the_current_drive() {
        use crate::test_common::{StubAccount, cursor_for};
        use bifrost_types::{
            BackfillCheckpoint, BackfillProgress, Batch, Checkpoint, CursorScope, PageBoundary,
            Partition, SyncEvent,
        };
        use std::sync::Arc;

        for violation in 0..3 {
            // Current, replaced account, and deleted scope fences.
            for cutover in 0..3 {
                let scope = CursorScope::Account;
                let cursors = Arc::new(crate::cursor::CursorRegistry::new());
                let initial = cursor_for(&scope, b"initial");
                cursors.put(initial.clone());
                let generation = cursors.drive_generation(&scope);
                let changed = Arc::clone(&cursors);
                let mut account = StubAccount::new(vec![scope.clone()]);
                account.changes_hook = Some(Arc::new(move |cursor| {
                    match cutover {
                        1 => {
                            let replacement = crate::cursor::CursorRegistry::new();
                            replacement.put(cursor.clone());
                            changed.replace_topology_preserving_cursors(&replacement);
                        }
                        2 => changed.delete(&cursor.scope),
                        _ => {}
                    }
                    let mut invalid = cursor.clone();
                    invalid.envelope_version = bifrost_types::TraitEnvelopeVersion::new(u32::MAX);
                    let checkpoint = if violation == 1 {
                        Checkpoint::Backfill(BackfillCheckpoint {
                            scope: cursor.scope.clone(),
                            partition: Partition(vec![]),
                            progress_marker: None,
                            progress: BackfillProgress {
                                items_done: 0,
                                items_estimated: None,
                            },
                            envelope_version: bifrost_types::TraitEnvelopeVersion::new(1),
                        })
                    } else if violation == 2 {
                        Checkpoint::Change(invalid)
                    } else {
                        Checkpoint::Change(cursor.clone())
                    };
                    vec![SyncEvent::Batch(Batch {
                        items: vec![],
                        page_boundary: if violation == 0 {
                            PageBoundary::Partial
                        } else {
                            PageBoundary::Final
                        },
                        server_latency: std::time::Duration::ZERO,
                        bytes_in: 0,
                        checkpoint: Some(checkpoint),
                    })]
                }));
                let delivery = Arc::new(crate::delivery::ChangeDelivery::with_ring_capacity(4));
                let mut rx = delivery.observe();
                let (control, keep) = control();
                let result = super::drive_changes_stream(
                    &account,
                    scope,
                    initial,
                    cursors,
                    delivery,
                    keep.0.clone(),
                    control,
                    generation,
                )
                .await;
                if cutover == 0 {
                    assert!(matches!(
                        rx.try_recv().expect("current termination").event.as_ref(),
                        SyncEvent::Terminated(_)
                    ));
                    assert!(matches!(
                        result,
                        Ok(ChangesEvent::Terminated(_)) | Err(crate::error::Error::Account(_))
                    ));
                } else {
                    assert!(matches!(result, Ok(ChangesEvent::Done)));
                    assert!(
                        rx.try_recv().is_err(),
                        "obsolete diagnostic escaped its fence"
                    );
                }
            }
        }
    }

    /// An unknown Updated reaches consumers unchanged and can create a row.
    /// A second Updated refreshes that same row without a Created prerequisite.
    #[tokio::test]
    async fn updated_is_an_upsert_without_a_created_prerequisite() {
        use crate::test_common::{StubAccount, cursor_for};
        use bifrost_types::{
            Batch, Change, Checkpoint, CursorScope, ObjectChange, ObjectChangeKind, ObjectId,
            PageBoundary, SyncEvent,
        };
        use std::sync::Arc;

        let scope = CursorScope::Account;
        let initial = cursor_for(&scope, b"initial");
        let cursors = Arc::new(crate::cursor::CursorRegistry::new());
        cursors.put(initial.clone());
        let mut account = StubAccount::new(vec![scope.clone()]);
        account.changes_hook = Some(Arc::new(|cursor| {
            (1..=2)
                .map(|version| {
                    SyncEvent::Batch(Batch {
                        items: vec![Change::ObjectChange(ObjectChange {
                            id: ObjectId("previously-unknown".into()),
                            kind: ObjectChangeKind::Updated,
                        })],
                        page_boundary: PageBoundary::Page,
                        server_latency: std::time::Duration::ZERO,
                        bytes_in: 0,
                        checkpoint: Some(Checkpoint::Change(cursor_for(&cursor.scope, &[version]))),
                    })
                })
                .collect()
        }));
        let delivery = Arc::new(crate::delivery::ChangeDelivery::with_ring_capacity(4));
        let mut rx = delivery.observe();
        let (control, keep) = control();
        let generation = cursors.drive_generation(&scope);
        super::drive_changes_stream(
            &account,
            scope,
            initial,
            cursors,
            delivery,
            keep.0.clone(),
            control,
            generation,
        )
        .await
        .expect("drive");
        let mut rows = std::collections::HashMap::new();
        for version in 1..=2 {
            let event = rx.try_recv().expect("Updated delivered");
            let SyncEvent::Batch(batch) = event.event.as_ref() else {
                panic!("expected change batch")
            };
            assert_eq!(batch.items.len(), 1);
            let Change::ObjectChange(change) = &batch.items[0] else {
                panic!("expected object upsert")
            };
            assert_eq!(change.kind, ObjectChangeKind::Updated);
            // Model the consumer transaction, using the covering cursor as
            // the observed revision rather than assuming Created came first.
            assert_eq!(
                rows.insert(change.id.clone(), version),
                (version == 2).then_some(1)
            );
            assert_eq!(rows.len(), 1);
        }
        assert_eq!(rows.get(&ObjectId("previously-unknown".into())), Some(&2));
    }

    #[test]
    fn published_termination_wins_over_every_boundary() {
        let error = crate::engine_errors::restart_scope_error(
            bifrost_types::CursorScope::Account,
            bifrost_types::AccountOperation::SyncChanges,
        );
        for request in [
            BoundaryRequest::Run,
            BoundaryRequest::Pause,
            BoundaryRequest::Stop,
            BoundaryRequest::CheckpointNow,
        ] {
            assert!(
                matches!(super::published_outcome(Some(error.clone()), request, false),
                Some(ChangesEvent::Terminated(routed)) if routed.kind() == error.kind())
            );
        }
    }

    /// A drive refused admission under a `Stop` boundary must report
    /// `Stopped`, not `Paused`: `Paused` keeps the poll task alive and
    /// re-entering, so a stopping account never sheds its poll loops.
    #[test]
    fn a_drive_refused_under_stop_reports_stopped_not_paused() {
        assert!(matches!(
            refused_activity_outcome(BoundaryRequest::Stop),
            ChangesEvent::Stopped
        ));
        for parked in [
            BoundaryRequest::Pause,
            BoundaryRequest::CheckpointNow,
            BoundaryRequest::Run,
        ] {
            assert!(
                matches!(refused_activity_outcome(parked), ChangesEvent::Paused),
                "{parked:?} is a park, not an exit"
            );
        }
    }

    /// The full boundary truth table for a published item. Pause and
    /// Stop are lifecycle boundaries and must be honoured whether or
    /// not the item carried a checkpoint - a checkpoint-free stream
    /// that only checked at checkpoint boundaries never parks, and the
    /// account never reaches quiescence. `CheckpointNow` is the one
    /// request that genuinely needs a durable cursor to satisfy, so it
    /// alone keeps running when the item produced none.
    #[test]
    fn lifecycle_boundaries_are_honoured_with_or_without_a_checkpoint() {
        for has_checkpoint in [true, false] {
            assert!(
                matches!(
                    post_publish_boundary(BoundaryRequest::Pause, has_checkpoint),
                    Some(ChangesEvent::Paused)
                ),
                "pause must park (has_checkpoint={has_checkpoint})"
            );
            assert!(
                matches!(
                    post_publish_boundary(BoundaryRequest::Stop, has_checkpoint),
                    Some(ChangesEvent::Stopped)
                ),
                "stop must stop (has_checkpoint={has_checkpoint})"
            );
            assert!(
                post_publish_boundary(BoundaryRequest::Run, has_checkpoint).is_none(),
                "run must keep going (has_checkpoint={has_checkpoint})"
            );
        }
        assert!(matches!(
            post_publish_boundary(BoundaryRequest::CheckpointNow, true),
            Some(ChangesEvent::Done)
        ));
        assert!(
            post_publish_boundary(BoundaryRequest::CheckpointNow, false).is_none(),
            "a checkpoint request is not satisfied by a checkpoint-free item"
        );
    }
}
