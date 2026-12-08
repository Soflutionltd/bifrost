//! Inventory-fusion path.
//!
//! For `EstablishViaInventory` scopes (Graph all scopes,
//! IMAP-Basic / IMAP-CONDSTORE-only folders) the inventory walk IS the
//! cursor establishment. The multiplexer consumes the inventory stream
//! and registers the cursor exactly once, on the inventory's terminal
//! `Done` event. A mid-stream `Batch` checkpoint (if any) is published as an
//! acknowledgeable position of its own, which an acknowledgement can make
//! durable before the walk ends, but it never installs the live change
//! cursor; that is established in memory when the inventory's terminal
//! `Done` arrives. Durable cursor persistence still waits for the consumer
//! ack of the terminal checkpoint.
//!
//! Most pages carry no checkpoint and are never registered, so a page lost to
//! a departing receiver is recorded nowhere. The walk therefore
//! runs inside an establishment window (`cursor::establishment`): any numbered
//! receiver's departure before the terminal
//! position is durable voids the walk. A void walk installs nothing and
//! answers `Undelivered`, its acknowledgements and those of the installed
//! drive's successors write no row and prove nothing, and the drive's next
//! publication is refused, restarting the scope.
//!
//! Inventory data: every `Batch` is forwarded to the per-account
//! broadcast, each entry whole as `Change::Inventory`, before the cursor
//! is persisted, so cold-start inventory (Graph all scopes,
//! IMAP-Basic / CONDSTORE-only folders) does not vanish.

use std::sync::Arc;

use bifrost_types::{Account, AccountError, Checkpoint, CursorScope, SyncEvent};
use futures::stream::StreamExt;

#[cfg(test)]
use crate::control::SyncControl;
use crate::cursor::CursorRegistry;
use crate::delivery::InventoryPublication as Forwarded;
use crate::delivery::PagePublish;
use crate::error::Error;
use crate::inventory_walk::{InventoryWalk, PageVerdict};

use super::{ChangeDelivery, EventScope, MultiplexerEvent};

/// Outcome of an inventory fusion pass.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub(crate) enum FusionOutcome {
    /// Inventory completed and the in-memory cursor was established.
    Established,
    /// A reset or deletion of the scope closed while the walk ran; no
    /// checkpoint was published, no batch was forwarded and no cursor was
    /// installed after the walk observed it. (A checkpoint-less batch forwarded
    /// between the fence raise and the walk's next comparison did go out; it
    /// makes nothing durable.) The engine broadcasts a scoped warning.
    Invalidated,
    /// The walk's lineage begin refused its classified read as stale
    /// (`BeginFailure::reread`) before anything was published: a lane
    /// retirement is pending, registered or was settled since that read. The
    /// walk still owns the scope (a lineage the begin committed moved the fence
    /// to the one [`InventoryFusion::adopted_fence`] answers) and nothing about
    /// the row is condemned: the owner parks a retry that reads the lane again.
    Deferred,
    /// Inventory completed without yielding a cursor; the engine emits
    /// a Warning.
    NoCursor,
    /// A page reached no numbered receiver, or a numbered receiver departed
    /// while the walk was in flight (its establishment window was
    /// voided). No terminal cursor was installed; the owner must arrange
    /// another establishment, not treat this as Done.
    Undelivered,
    /// Inventory terminated with an account error. Carries the full
    /// `AccountError` so the caller dispatches through
    /// `error.recovery()`.
    Terminated(AccountError),
}

pub(crate) struct InventoryFusion {
    /// Snapshot before any await belonging to this walk.
    pub(crate) expected_fence: crate::cursor::ScopeFence,
    pub(crate) cursors: Arc<CursorRegistry>,
    pub(crate) publisher: super::PagePublisher,
    pub(crate) generation: crate::cursor::WalkGeneration,
    /// Both lane generations from the read that classified this walk.
    pub(crate) lane_generations: crate::ScopeGenerations,
    /// The fence this walk's lineage begin minted, if it began one (see
    /// [`InventoryFusion::adopted_fence`]). Start it empty.
    pub(crate) adopted:
        std::sync::Mutex<Option<(crate::cursor::ScopeFence, Option<crate::ScopeGenerations>)>>,
}

impl InventoryFusion {
    /// The fence a lineage begin by this walk moved the scope to, whatever
    /// the walk's outcome. The establishment that owns the walk must carry it
    /// into its next attempt: a retry still holding `expected_fence` would read
    /// its own begin as a reset that superseded it, and give the scope up with
    /// no cursor and no retry queued.
    #[must_use]
    pub(crate) fn adopted_fence(&self) -> Option<crate::cursor::ScopeFence> {
        self.adopted_lineage().map(|(fence, _)| fence)
    }

    pub(crate) fn adopted_lineage(
        &self,
    ) -> Option<(crate::cursor::ScopeFence, Option<crate::ScopeGenerations>)> {
        *self
            .adopted
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Drive an `inventory_stream(scope)` to completion. On the terminal
    /// `Done`, register the cursor carried in its checkpoint; mid-stream
    /// checkpoints do not establish the live change cursor. Each `Batch` of
    /// inventory entries is fanned out on the account's change delivery as
    /// `Change::Inventory` items BEFORE the terminal cursor is acknowledged.
    /// This is the only path inventory data flows to consumers for
    /// `EstablishViaInventory` scopes - dropping it would lose every Graph
    /// object and every IMAP-Basic / CONDSTORE-only folder's cold-start
    /// contents.
    ///
    /// The delivery gate rather than the raw sender, because every
    /// checkpoint-bearing page this walk publishes registers a claim that only
    /// a NUMBERED receiver can answer for, and only the gate knows whether one
    /// took delivery.
    ///
    /// Crate-private, with every caller holding the scope's
    /// `PendingCoverage::establishment_owner` around the walk. The public
    /// `run`, `run_with_broadcast` and `run_resume_with_broadcast` were removed
    /// by owner ruling (2026-12-06): a consumer running a fusion took no
    /// establishment owner, so two walks of one scope could overwrite each
    /// other's terminal cursor, and a resume cursor kept across G -> H -> G
    /// passed `decide_lineage` (which compares generations, not lineage ids)
    /// and could make durable a position that skips the second G's prefix.
    pub(crate) async fn run_admitted(
        &self,
        account: &dyn Account,
        scope: CursorScope,
        admission: Option<crate::engine::drive_start::StreamAdmission<'_>>,
    ) -> Result<FusionOutcome, Error> {
        let stream = account.inventory_stream(scope.clone());
        self.run_stream_admitted(Some(account), scope, stream, None, admission)
            .await
    }

    /// Resume a provider-owned inventory page cursor. The account returns
    /// `None` for a cursor it does not own, so a stale or cross-provider row
    /// cannot be accidentally reinterpreted as a fresh inventory walk.
    pub(crate) async fn run_resume_admitted(
        &self,
        account: &dyn Account,
        cursor: bifrost_types::ChangeCursor,
        admission: Option<crate::engine::drive_start::StreamAdmission<'_>>,
    ) -> Result<FusionOutcome, Error> {
        let scope = cursor.scope.clone();
        let classified_as_inventory = account.is_inventory_cursor(&cursor);
        let stream = account.inventory_resume_stream(cursor.clone());
        self.run_resume_stream_with_broadcast(
            account,
            &cursor,
            scope,
            classified_as_inventory,
            stream,
            admission,
        )
        .await
    }

    /// Resume a cursor after its classifier and stream have already been
    /// queried by an establishment caller. Keeping the check here ensures an
    /// invocation routes either disagreement through scoped recovery.
    /// Callers that gate on the classifier alone can still bypass this guard
    /// when the stream hook returns `Some` for an unclassified cursor.
    pub(crate) async fn run_resume_stream_with_broadcast(
        &self,
        account: &dyn Account,
        resumed: &bifrost_types::ChangeCursor,
        scope: CursorScope,
        classified_as_inventory: bool,
        stream: Option<bifrost_types::AccountStream<bifrost_types::InventoryEvent>>,
        admission: Option<crate::engine::drive_start::StreamAdmission<'_>>,
    ) -> Result<FusionOutcome, Error> {
        let stream =
            match inventory_resume_stream_checked(scope.clone(), classified_as_inventory, stream) {
                Ok(stream) => stream,
                Err(error) => {
                    // Route a bad resume cursor through the ordinary scoped
                    // recovery path. Returning `Err` here made the deferred attach
                    // worker log and exit with no registered cursor to poll again.
                    return Ok(forward_resume_contract_failure(
                        &scope,
                        error,
                        &self.publisher.delivery,
                    ));
                }
            };
        let Some(stream) = stream else {
            return Ok(FusionOutcome::NoCursor);
        };
        self.run_stream_admitted(Some(account), scope, stream, Some(resumed), admission)
            .await
    }

    /// The walk without an account to classify cursors with: lineage is still
    /// decided from the page stamps, but neither a resumed input nor the
    /// terminal cursor is checked against them.
    #[cfg(test)]
    async fn run_stream(
        &self,
        scope: CursorScope,
        stream: bifrost_types::AccountStream<bifrost_types::InventoryEvent>,
    ) -> Result<FusionOutcome, Error> {
        self.run_stream_admitted(None, scope, stream, None, None)
            .await
    }

    /// Decide this walk's lineage from its first identity stamp, before its
    /// first publication. See `crate::cursor::lineage`.
    ///
    /// For a scope the engine announces for, the stamp is compared with the
    /// scope's durable lineage: the same generation is a same-identity repair
    /// (nothing begins, every row stays); any other generation, or no lineage
    /// yet, begins a new lineage through the writer - which deletes the
    /// scope's cursor and backfill rows and moves the scope fence - and the
    /// walk continues under the fence the begin minted. A resumed stream whose
    /// first stamp is not its input cursor's generation is dropped unpublished:
    /// resuming would skip the new generation's prefix.
    async fn decide_lineage(
        &self,
        account: Option<&dyn Account>,
        scope: &CursorScope,
        resumed: Option<&bifrost_types::ChangeCursor>,
        stamp: Option<&bifrost_types::IdentityGeneration>,
        fence: &mut crate::cursor::ScopeFence,
        lane_generations: &mut crate::ScopeGenerations,
    ) -> Result<Result<Option<bifrost_types::IdentityGeneration>, FusionOutcome>, Error> {
        if crate::cursor::lineage::announced_membership(scope).is_none() {
            return Ok(Ok(None));
        }
        let stamp = crate::cursor::lineage::announced_generation(scope, stamp);
        if let (Some(account), Some(resumed)) = (account, resumed)
            && account.cursor_identity(resumed) != stamp
        {
            let error = crate::engine_errors::inventory_resume_contract_failure(scope.clone());
            self.publisher
                .delivery
                .publish_terminated(EventScope::Cursor(scope.clone()), error.clone());
            return Ok(Err(FusionOutcome::Terminated(error)));
        }
        let current = self.publisher.writer.load_lineage(scope.clone()).await?;
        // A resumed position continues the lineage it was written under; it
        // never starts one over a present lineage of another generation. Such
        // a pairing (a retained cursor resumed after the scope moved on) would
        // otherwise retire the current generation on the strength of a walk
        // that begins past its prefix. Only a scope with no lineage at all -
        // a position written before lineages existed - may begin one here.
        if resumed.is_some()
            && let (Some(generation), Some(current)) = (&stamp, &current)
            && current.generation != *generation
        {
            let error = crate::engine_errors::inventory_resume_contract_failure(scope.clone());
            self.publisher
                .delivery
                .publish_terminated(EventScope::Cursor(scope.clone()), error.clone());
            return Ok(Err(FusionOutcome::Terminated(error)));
        }
        match (stamp, current) {
            (None, None) => Ok(Ok(None)),
            (None, Some(_)) => {
                // The scope announced a generation before, and this walk's
                // selection names none: a provider contradicting its own
                // identity contract. Nothing it publishes could be admitted.
                Ok(Err(self.identity_contract(scope)))
            }
            (Some(generation), Some(current)) if current.generation == generation => {
                Ok(Ok(Some(generation)))
            }
            (Some(generation), _) => {
                match self
                    .publisher
                    .writer
                    .begin_lineage(
                        scope.clone(),
                        generation.clone(),
                        true,
                        *fence,
                        Some(crate::engine::writer::LineageAuthority {
                            generations: *lane_generations,
                            change_row: None,
                        }),
                    )
                    .await
                {
                    Ok((_, minted, generations)) => {
                        *fence = minted;
                        *lane_generations = generations;
                        self.adopt(minted, Some(generations));
                        Ok(Ok(Some(generation)))
                    }
                    Err(failure) => {
                        if let Some(minted) = failure.minted {
                            self.adopt(minted, None);
                        }
                        // A refusal of the classified read's authority (a lane
                        // retirement pending, registered or settled since it),
                        // not of the walk's ownership: nothing is published
                        // yet, and the owner parks a retry that reads the lane
                        // again. Read as a lost walk it condemned the row (the
                        // deferred worker restarted the scope) or left a
                        // scoped repair with nothing parked; an enterprise
                        // user expects a folder whose history is being rebuilt
                        // to resume shortly, not to re-download.
                        if failure.reread {
                            return Ok(Err(FusionOutcome::Deferred));
                        }
                        match failure.error {
                            Error::Superseded => {
                                Self::warn_invalidated(scope, &self.publisher.delivery);
                                Ok(Err(FusionOutcome::Invalidated))
                            }
                            error => Err(error),
                        }
                    }
                }
            }
        }
    }

    fn adopt(
        &self,
        fence: crate::cursor::ScopeFence,
        generations: Option<crate::ScopeGenerations>,
    ) {
        *self
            .adopted
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some((fence, generations));
    }

    fn identity_contract(&self, scope: &CursorScope) -> FusionOutcome {
        let error = crate::engine_errors::fresh_cursor_contract_error(
            None,
            bifrost_types::AccountOperation::SyncInventory,
            scope,
        );
        self.publisher
            .delivery
            .publish_terminated(EventScope::Cursor(scope.clone()), error.clone());
        FusionOutcome::Terminated(error)
    }

    /// A walk of one scope answered with a checkpoint naming another. Judged on
    /// the OFFERED position, before the lineage decision, the barrier judgment
    /// and any registration: registration keys by the checkpoint's own scope
    /// and an acknowledgement routes by it, so publishing it would let this
    /// walk make another scope's cursor durable. A withheld position is judged
    /// too, since a waived barrier could admit it later.
    fn foreign_scope(
        &self,
        scope: &CursorScope,
        offered: Option<&Checkpoint>,
    ) -> Option<FusionOutcome> {
        if !crate::engine_errors::names_foreign_scope(offered, scope) {
            return None;
        }
        let error = crate::engine_errors::foreign_scope_checkpoint_error(
            offered,
            bifrost_types::AccountOperation::SyncInventory,
            scope,
        );
        self.publisher
            .delivery
            .publish_terminated(EventScope::Cursor(scope.clone()), error.clone());
        Some(FusionOutcome::Terminated(error))
    }

    /// Keep repair debt, barriers, and completion proof attributable to the
    /// inventory the user requested. A checkpoint can name the right scope
    /// while its coverage would change another scope's ledger state.
    fn foreign_coverage(
        &self,
        scope: &CursorScope,
        domain: &bifrost_types::CoverageDomain,
    ) -> Option<FusionOutcome> {
        if &domain.scope == scope {
            return None;
        }
        let error = crate::engine_errors::inventory_coverage_scope_contract_failure(scope);
        self.publisher
            .delivery
            .publish_terminated(EventScope::Cursor(scope.clone()), error.clone());
        Some(FusionOutcome::Terminated(error))
    }

    #[cfg(test)]
    async fn run_stream_with(
        &self,
        account: Option<&dyn Account>,
        scope: CursorScope,
        stream: bifrost_types::AccountStream<bifrost_types::InventoryEvent>,
        resumed: Option<&bifrost_types::ChangeCursor>,
    ) -> Result<FusionOutcome, Error> {
        self.run_stream_admitted(account, scope, stream, resumed, None)
            .await
    }

    async fn run_stream_admitted(
        &self,
        account: Option<&dyn Account>,
        scope: CursorScope,
        mut stream: bifrost_types::AccountStream<bifrost_types::InventoryEvent>,
        resumed: Option<&bifrost_types::ChangeCursor>,
        mut admission: Option<crate::engine::drive_start::StreamAdmission<'_>>,
    ) -> Result<FusionOutcome, Error> {
        let delivery = &self.publisher.delivery;
        let _activity = self
            .publisher
            .control
            .begin_activity()
            .ok_or(Error::Paused)?;
        // The barrier incident's observed position: the last checkpoint this
        // walk accepted, seeded with the acknowledged position a resumed walk
        // was admitted from, so a barrier on its first page still names the
        // prefix behind it. It is an observation only - later walks resume
        // from durable checkpoint rows - and the seed grants no completion
        // proof, which stays keyed on `resumed` below.
        let mut walk =
            InventoryWalk::resuming_from(resumed.map(|cursor| Checkpoint::Change(cursor.clone())));
        // The walk's fence. It starts as the owner's and moves exactly once if
        // this walk begins a new lineage, to the fence that begin minted.
        let mut fence = self.expected_fence;
        let mut lane_generations = self.lane_generations;
        let mut publisher = self
            .publisher
            .clone()
            .with_lane_generation(lane_generations.change);
        // The generation this walk announces, decided by its first stamp.
        let mut decided: Option<Option<bifrost_types::IdentityGeneration>> = None;
        let mut stamp = crate::cursor::coverage::WalkStamp {
            scope: scope.clone(),
            fence,
            backfill_floor: None,
            lane_generation: None,
        };
        loop {
            if let Some(admission) = &mut admission {
                tokio::select! {
                    biased;
                    () = publisher.shutdown.cancelled() => return Err(Error::ShuttingDown),
                    () = publisher.coverage.fence_moved(&scope, fence) => return Ok(FusionOutcome::Invalidated),
                    resumed = admission.resume() => resumed?,
                }
            }
            // The shutdown arm wraps the provider poll and nothing else. Every
            // other await in this loop - barrier recording, waived-barrier
            // crossing - runs inside an arm, and a select cannot destroy a
            // branch mid-poll, so a page's claim registration and its publish,
            // which are synchronous, cannot be split. What the cut drops is the
            // provider stream and the activity guard, which is the point.
            //
            // An ERROR rather than `NoCursor`, for the same reason the backfill
            // runner returns one: `NoCursor` is a completed walk that yielded no
            // cursor, and callers treat it as a finished establishment.
            let next = tokio::select! {
                biased;
                () = self.publisher.shutdown.cancelled() => return Err(Error::ShuttingDown),
                next = stream.next() => next,
            };
            let Some(event) = next else { break };
            match event {
                bifrost_types::InventoryEvent::Done(completion) => {
                    // Same contract check as every page: a withheld state that
                    // contradicts the coverage beside it is an account breaking
                    // its stream contract, terminated as a classified violation.
                    if let Err(violation) = completion.validate() {
                        let error = crate::engine_errors::batch_boundary_violation(
                            violation,
                            completion.checkpoint.offered(),
                            bifrost_types::AccountOperation::SyncInventory,
                            &scope,
                        );
                        delivery
                            .publish_terminated(EventScope::Cursor(scope.clone()), error.clone());
                        return Ok(FusionOutcome::Terminated(error));
                    }
                    if let Some(outcome) =
                        self.foreign_scope(&scope, completion.checkpoint.offered())
                    {
                        return Ok(outcome);
                    }
                    if let Some(outcome) =
                        self.foreign_coverage(&scope, &completion.coverage.domain)
                    {
                        return Ok(outcome);
                    }
                    if decided.is_none() {
                        // The local writer can stall. Keep provider capacity available
                        // for other sync work while it reads or begins the lineage.
                        if let Some(admission) = &mut admission
                            && crate::cursor::lineage::announced_membership(&scope).is_some()
                        {
                            drop(admission.permit.take());
                        }
                        match self
                            .decide_lineage(
                                account,
                                &scope,
                                resumed,
                                completion.identity.as_ref(),
                                &mut fence,
                                &mut lane_generations,
                            )
                            .await?
                        {
                            Ok(generation) => decided = Some(generation),
                            Err(outcome) => return Ok(outcome),
                        }
                        publisher = publisher.with_lane_generation(lane_generations.change);
                        stamp.fence = fence;
                        self.publisher.coverage.open_establishment(&scope);
                    }
                    let announced = decided.clone().flatten();
                    if crate::cursor::lineage::announced_generation(
                        &scope,
                        completion.identity.as_ref(),
                    ) != announced
                    {
                        return Ok(self.identity_contract(&scope));
                    }
                    // A barrier sends the judge to the local writer (waiver
                    // check, barrier record), which can stall: hand provider
                    // capacity back first. The next poll's resume reacquires.
                    if completion.coverage.has_barrier() {
                        release_admission(&mut admission);
                    }
                    let verdict = match walk
                        .judge(
                            &completion.coverage,
                            &self.publisher,
                            self.generation,
                            &stamp,
                        )
                        .await
                    {
                        Ok(verdict) => verdict,
                        Err(error) => return Self::judge_failed(&scope, delivery, error),
                    };
                    if verdict == PageVerdict::Stop {
                        walk.warn_coverage(delivery, &scope, &completion.coverage, verdict, true);
                        return Ok(FusionOutcome::NoCursor);
                    }
                    let checkpoint = completion.checkpoint.accepted(verdict.crossed()).cloned();
                    validate_checkpoint_envelope(checkpoint.as_ref())?;
                    // The cursor this walk installs must belong to the
                    // generation it announced: a live drive repeats its input
                    // cursor's generation, and one that differed would sweep
                    // what this walk delivered.
                    if let (Some(account), Some(Checkpoint::Change(cursor))) =
                        (account, checkpoint.as_ref())
                        && crate::cursor::lineage::announced_generation(
                            &scope,
                            account.cursor_identity(cursor).as_ref(),
                        ) != announced
                    {
                        return Ok(self.identity_contract(&scope));
                    }
                    walk.warn_coverage(delivery, &scope, &completion.coverage, verdict, true);
                    // An announcing walk always ends by announcing, so even an
                    // empty folder - which yields no page at all - tells the
                    // consumer which generation it now holds. With a terminal
                    // checkpoint the announcement is the lead of the terminal
                    // send below (one fenced send, one queue unit, so no
                    // receiver can take the `Done` without it); only a walk
                    // with no checkpoint to publish sends it on a page of its
                    // own here.
                    if announced.is_some() && checkpoint.is_none() {
                        let empty = bifrost_types::InventoryBatch {
                            items: Vec::new(),
                            removed: Vec::new(),
                            page_boundary: bifrost_types::PageBoundary::Page,
                            server_latency: std::time::Duration::ZERO,
                            bytes_in: 0,
                            checkpoint: bifrost_types::PageCheckpoint::None,
                            coverage: completion.coverage.clone(),
                            identity: announced.clone(),
                        };
                        let reservation = match publisher
                            .reserve_page(&scope, fence, || {
                                if let Some(admission) = &mut admission {
                                    drop(admission.permit.take());
                                }
                            })
                            .await
                        {
                            Ok(reservation) => reservation,
                            Err(Error::Superseded) => {
                                Self::warn_invalidated(&scope, delivery);
                                return Ok(FusionOutcome::Invalidated);
                            }
                            Err(error) => return Err(error),
                        };
                        match self.forward_inventory_batch(
                            reservation,
                            &publisher,
                            &scope,
                            &empty,
                            None,
                            fence,
                            announced.as_ref(),
                        ) {
                            Ok(Forwarded::Published) => {}
                            Ok(Forwarded::Undelivered) => return Ok(FusionOutcome::Undelivered),
                            Ok(Forwarded::Refused(claim)) => {
                                return self.refused(&scope, delivery, claim, admission).await;
                            }
                            Ok(Forwarded::LedgerMismatch(claim)) => {
                                return self.ledger_mismatch(claim, admission).await;
                            }
                            Err(error) => return Ok(FusionOutcome::Terminated(error)),
                        }
                    }
                    // A fresh walk whose terminal report proves the whole scope
                    // exhausted and clean announced every id a backfill walk of
                    // the scope would. Its confirmed establishment therefore
                    // also earns the scope's backfill completion marker, or the
                    // next attach - which finds the cursor, answers `Ready` and
                    // no longer treats the scope as fusion-owned - inventories
                    // it all over again and re-announces every id.
                    // An Outlook user whose folders were read once does not
                    // expect each of them to be read again at the next start.
                    // A resumed walk authorizes nothing: it walked only the
                    // suffix, and nothing here vouches that its prefix is the
                    // same enumeration a backfill walk would make.
                    if resumed.is_none()
                        && matches!(checkpoint, Some(Checkpoint::Change(_)))
                        && completion.end == bifrost_types::PartitionEnd::Exhausted
                        && completion.coverage.is_complete()
                        && completion.coverage.domain
                            == bifrost_types::CoverageDomain::full(scope.clone())
                    {
                        self.publisher
                            .coverage
                            .authorize_establishment_completion(&scope, lane_generations.backfill);
                    }
                    // The live chain the installed cursor starts (`cursor::chain`).
                    // Its depth 0 is this `Done` alone: its acknowledgement
                    // writes the row under that position, so a live successor's
                    // saved receipt descends from it after a restart. A final
                    // page whose checkpoint happens to equal it is not given the
                    // position: it was published before this `Done` existed.
                    // With no root, the `Done` receipt itself is never adopted
                    // after a restart.
                    let chain = crate::cursor::ChainPosition::start(None);
                    if let Some(cp) = checkpoint.clone() {
                        // Register the claim BEFORE publishing: a fast consumer
                        // can acknowledge between the send and a later
                        // registration, and the writer would then find no claim
                        // for a checkpoint that carried one.
                        let me = MultiplexerEvent {
                            scope: EventScope::Cursor(scope.clone()),
                            event: Arc::new(SyncEvent::Done(Some(cp.clone()))),
                            checkpoint: Some(cp),
                            publication: None,
                        };
                        // A walk resumed from an acknowledged position walked
                        // only the suffix after it, while its report names the
                        // whole domain: proving it would discharge debt behind
                        // the resume point (a waived barrier a previous
                        // invocation crossed, say) that this walk never
                        // re-enumerated. It records debt only; the next walk
                        // from the domain's start is what proves.
                        let claim = crate::cursor::CoverageClaim::new(
                            completion.coverage.clone(),
                            self.generation,
                        );
                        let claim = if resumed.is_some() {
                            claim.debt_only()
                        } else {
                            claim
                        };
                        // Only a durable write of this publication, or of a live
                        // successor, confirms the establishment window; an
                        // earlier page's row certifies only its own prefix.
                        let reservation = match publisher
                            .reserve_page(&scope, fence, || {
                                if let Some(admission) = &mut admission {
                                    drop(admission.permit.take());
                                }
                            })
                            .await
                        {
                            Ok(reservation) => reservation,
                            Err(Error::Superseded) => {
                                return self.refused(&scope, delivery, claim, admission).await;
                            }
                            Err(error) => return Err(error),
                        };
                        match publisher.publish_page_claimed(
                            &scope,
                            me,
                            claim,
                            fence,
                            &crate::cursor::coverage::LineageClaim::Announcing(announced.clone()),
                            Some((
                                reservation,
                                announced.as_ref().and_then(|generation| {
                                    crate::cursor::lineage::announcement(&scope, generation)
                                }),
                            )),
                            Some(chain),
                        ) {
                            PagePublish::Sent(true) => {}
                            // Retiring a publication does not authorize installing its
                            // cursor. A user must see this page before sync skips it.
                            PagePublish::Sent(false) => return Ok(FusionOutcome::Undelivered),
                            PagePublish::Refused(claim) => {
                                return self.refused(&scope, delivery, claim, admission).await;
                            }
                            PagePublish::LedgerMismatch(claim) => {
                                return self.ledger_mismatch(claim, admission).await;
                            }
                        }
                    }
                    let continuity_lost = match (account, &checkpoint) {
                        (Some(account), Some(Checkpoint::Change(cursor))) => {
                            account.cursor_continuity_lost(cursor)
                        }
                        _ => false,
                    };
                    let outcome = self
                        .finalize(
                            scope.clone(),
                            checkpoint,
                            fence,
                            lane_generations.change,
                            chain,
                            continuity_lost,
                        )
                        .await?;
                    if matches!(outcome, FusionOutcome::Invalidated) {
                        Self::warn_invalidated(&scope, delivery);
                    }
                    return Ok(outcome);
                }
                bifrost_types::InventoryEvent::Terminated(err) => {
                    delivery.publish_terminated(EventScope::Cursor(scope.clone()), err.clone());
                    return Ok(FusionOutcome::Terminated(err));
                }
                bifrost_types::InventoryEvent::Batch(batch) => {
                    // Same reasoning as the changes driver: a bare engine
                    // error would leave the establish path retrying an
                    // unchanged position with nothing on the stream to tell
                    // a consumer the walk stopped. Terminate the walk with a
                    // classified provider-contract violation instead.
                    if let Err(violation) = batch.validate_boundary() {
                        let error = crate::engine_errors::batch_boundary_violation(
                            violation,
                            batch.checkpoint.offered(),
                            bifrost_types::AccountOperation::SyncInventory,
                            &scope,
                        );
                        delivery
                            .publish_terminated(EventScope::Cursor(scope.clone()), error.clone());
                        return Ok(FusionOutcome::Terminated(error));
                    }
                    // Validate before either recording or crossing a barrier.
                    // Users must not be blocked on removals we cannot deliver,
                    // nor have a waived incident crossed for a rejected page.
                    // Projection depends only on scope, so one id suffices.
                    if let Err(error) =
                        crate::inventory_walk::removals(&scope, batch.removed.first())
                    {
                        delivery
                            .publish_terminated(EventScope::Cursor(scope.clone()), error.clone());
                        return Ok(FusionOutcome::Terminated(error));
                    }
                    if let Some(outcome) = self.foreign_scope(&scope, batch.checkpoint.offered()) {
                        return Ok(outcome);
                    }
                    if let Some(outcome) = self.foreign_coverage(&scope, &batch.coverage.domain) {
                        return Ok(outcome);
                    }
                    if decided.is_none() {
                        // The local writer can stall. Keep provider capacity available
                        // for other sync work while it reads or begins the lineage.
                        if let Some(admission) = &mut admission
                            && crate::cursor::lineage::announced_membership(&scope).is_some()
                        {
                            drop(admission.permit.take());
                        }
                        match self
                            .decide_lineage(
                                account,
                                &scope,
                                resumed,
                                batch.identity.as_ref(),
                                &mut fence,
                                &mut lane_generations,
                            )
                            .await?
                        {
                            Ok(generation) => decided = Some(generation),
                            Err(outcome) => return Ok(outcome),
                        }
                        publisher = publisher.with_lane_generation(lane_generations.change);
                        stamp.fence = fence;
                        // After the lineage decision (a begin moves the scope
                        // fence, which clears any window) and before this
                        // walk's first send: see `open_establishment`.
                        self.publisher.coverage.open_establishment(&scope);
                    }
                    // One selection per walk: every later page must name the
                    // generation the first one decided.
                    let announced = decided.clone().flatten();
                    if crate::cursor::lineage::announced_generation(&scope, batch.identity.as_ref())
                        != announced
                    {
                        return Ok(self.identity_contract(&scope));
                    }
                    // A barrier TAINTS THE WALK. Refusing only this one
                    // checkpoint is not enough: the next page's checkpoint, or
                    // the terminal delta link, would simply leap over the same
                    // region. So the batch's items are still delivered - they
                    // were really seen - but its withheld checkpoint is not
                    // taken and the walk stops here. Checkpoints already
                    // accepted earlier in this walk stand: each of them
                    // certifies a prefix that ends before this region begins.
                    //
                    // Judging a barrier waits on the local writer, which can
                    // stall: provider capacity is handed back first, and the
                    // next poll's resume reacquires it.
                    if batch.coverage.has_barrier() {
                        release_admission(&mut admission);
                    }
                    let verdict = match walk
                        .judge(&batch.coverage, &self.publisher, self.generation, &stamp)
                        .await
                    {
                        Ok(verdict) => verdict,
                        Err(error) => return Self::judge_failed(&scope, delivery, error),
                    };
                    let checkpoint = if verdict == PageVerdict::Stop {
                        None
                    } else {
                        batch.checkpoint.accepted(verdict.crossed()).cloned()
                    };
                    validate_checkpoint_envelope(checkpoint.as_ref())?;
                    // A page's own position is published with the page's
                    // lineage, and an acknowledgement can make it durable
                    // before the walk ends, so it is held to the walk's
                    // generation here rather than at the terminal cursor.
                    if let (Some(account), Some(Checkpoint::Change(cursor))) =
                        (account, checkpoint.as_ref())
                        && crate::cursor::lineage::announced_generation(
                            &scope,
                            account.cursor_identity(cursor).as_ref(),
                        ) != announced
                    {
                        return Ok(self.identity_contract(&scope));
                    }
                    if verdict != PageVerdict::Stop {
                        walk.accept(checkpoint.clone());
                    }
                    let reservation = match publisher
                        .reserve_page(&scope, fence, || {
                            if let Some(admission) = &mut admission {
                                drop(admission.permit.take());
                            }
                        })
                        .await
                    {
                        Ok(reservation) => reservation,
                        Err(Error::Superseded) => {
                            if checkpoint.is_some() {
                                let claim = crate::cursor::CoverageClaim::new(
                                    batch.coverage.clone(),
                                    self.generation,
                                )
                                .debt_only();
                                return self.refused(&scope, delivery, claim, admission).await;
                            }
                            Self::warn_invalidated(&scope, delivery);
                            return Ok(FusionOutcome::Invalidated);
                        }
                        Err(error) => return Err(error),
                    };
                    match self.forward_inventory_batch(
                        reservation,
                        &publisher,
                        &scope,
                        &batch,
                        checkpoint,
                        fence,
                        announced.as_ref(),
                    ) {
                        Ok(Forwarded::Published) => {}
                        Ok(Forwarded::Undelivered) => return Ok(FusionOutcome::Undelivered),
                        Ok(Forwarded::Refused(claim)) => {
                            return self.refused(&scope, delivery, claim, admission).await;
                        }
                        Ok(Forwarded::LedgerMismatch(claim)) => {
                            return self.ledger_mismatch(claim, admission).await;
                        }
                        Err(error) => return Ok(FusionOutcome::Terminated(error)),
                    }
                    walk.warn_coverage(delivery, &scope, &batch.coverage, verdict, false);
                    if verdict == PageVerdict::Stop {
                        return Ok(FusionOutcome::NoCursor);
                    }
                }
                // A producer-emitted warning is forwarded, not absorbed. Graph
                // announces its public-folder over-cap degrade this way (past
                // the cap the folder silently becomes additions-only, so
                // deletions stop propagating), and IMAP announces a QRESYNC ->
                // CONDSTORE strategy downgrade. Dropping them here was worse
                // than losing a message in the IMAP case: that warning sits
                // behind a one-shot `AtomicBool` shared with the changes path,
                // so whichever lane reached it first consumed it, and the
                // other could never re-emit.
                bifrost_types::InventoryEvent::Warning(warning) => {
                    delivery.publish_warning(EventScope::Cursor(scope.clone()), warning);
                }
                bifrost_types::InventoryEvent::Progress(_) => {}
                _ => {}
            }
        }
        // The stream ended with neither `Done` nor `Terminated`: a producer
        // breaking its contract. No cursor is established, and the reason is
        // surfaced, the same way the backfill runner surfaces it.
        delivery.publish_warning(
            EventScope::Cursor(scope.clone()),
            crate::inventory_walk::unannounced_end_warning(),
        );
        Ok(FusionOutcome::NoCursor)
    }

    fn warn_invalidated(scope: &CursorScope, delivery: &Arc<ChangeDelivery>) {
        delivery.publish_warning(
            EventScope::Cursor(scope.clone()),
            bifrost_types::Warning::user_safe(
                bifrost_types::WarningKind::Engine(bifrost_types::EngineNotice::WalkSuperseded),
                "inventory walk superseded by a reset or deletion of its scope",
            ),
        );
    }

    /// A reset closed while this walk was at a barrier: the writer refused its
    /// barrier request, so the walk ends the way a fence-refused publication
    /// ends it. Anything else stays an error.
    fn judge_failed(
        scope: &CursorScope,
        delivery: &Arc<ChangeDelivery>,
        error: Error,
    ) -> Result<FusionOutcome, Error> {
        if matches!(error, Error::Superseded) {
            Self::warn_invalidated(scope, delivery);
            return Ok(FusionOutcome::Invalidated);
        }
        Err(error)
    }

    /// Takes the walk's admission and drops it before the debt write: the walk
    /// is ending, and a stalled local writer must not hold provider capacity
    /// other sync work (a recovery on the last permit, say) needs.
    async fn refused(
        &self,
        scope: &CursorScope,
        delivery: &Arc<ChangeDelivery>,
        claim: crate::cursor::CoverageClaim,
        admission: Option<crate::engine::drive_start::StreamAdmission<'_>>,
    ) -> Result<FusionOutcome, Error> {
        drop(admission);
        if let Err(error) =
            crate::inventory_walk::record_refused_debt(Some(&self.publisher.writer), claim).await
        {
            tracing::warn!(%error, "could not record refused inventory debt");
        }
        // A registration refused because delivery was disturbed under this
        // walk is not a reset: the walk lost a receiver, and the owner retries
        // it, as for a page that reached nobody.
        if self.publisher.coverage.establishment_disturbed(scope) {
            return Ok(FusionOutcome::Undelivered);
        }
        Self::warn_invalidated(scope, delivery);
        Ok(FusionOutcome::Invalidated)
    }

    /// The publisher's control and the delivery gate count receivers against
    /// different ledgers: a wiring fault, not an invalidation. The claim's
    /// debt is recorded like a refusal's, but no invalidation warning goes
    /// out, since the gate's receivers belong to the other ledger.
    async fn ledger_mismatch(
        &self,
        claim: crate::cursor::CoverageClaim,
        admission: Option<crate::engine::drive_start::StreamAdmission<'_>>,
    ) -> Result<FusionOutcome, Error> {
        // Released before the debt write, as in `refused`.
        drop(admission);
        if let Err(error) =
            crate::inventory_walk::record_refused_debt(Some(&self.publisher.writer), claim).await
        {
            tracing::warn!(%error, "could not record refused inventory debt");
        }
        Err(Error::DeliveryLedgerMismatch)
    }

    /// Forward a page's entries, publishing `checkpoint` with them.
    ///
    /// `checkpoint` is the position the caller ACCEPTED, passed separately from
    /// the batch so nothing here can read the batch's own `PageCheckpoint` and
    /// take a withheld position.
    #[allow(clippy::too_many_arguments)]
    fn forward_inventory_batch(
        &self,
        reservation: crate::delivery::DeliveryReservation,
        publisher: &super::PagePublisher,
        scope: &CursorScope,
        batch: &bifrost_types::InventoryBatch,
        checkpoint: Option<Checkpoint>,
        fence: crate::cursor::ScopeFence,
        announced: Option<&bifrost_types::IdentityGeneration>,
    ) -> Result<Forwarded, AccountError> {
        // A walk whose establishment window was voided can no longer make
        // anything durable, so it stops rather than sending the rest of a
        // prefix nobody will acknowledge. Not the guarantee (that is the
        // registration refusal and the ack writer's void check), only the
        // early exit: a disturbance after this read still voids the walk.
        if self.publisher.coverage.establishment_disturbed(scope) {
            return Ok(Forwarded::Undelivered);
        }
        publisher.publish_inventory(
            reservation,
            scope,
            batch,
            batch.items.iter(),
            batch.removed.iter(),
            checkpoint,
            self.generation,
            fence,
            announced,
            crate::delivery::PageClaim::Debt,
            // Fusion's checkpoint-free pages are never registered, so no
            // per-scope loss count could judge them; the establishment window
            // (`cursor::establishment`) judges the whole walk instead.
            None,
        )
    }

    async fn finalize(
        &self,
        expected_scope: CursorScope,
        checkpoint: Option<Checkpoint>,
        fence: crate::cursor::ScopeFence,
        lane_generation: crate::LaneGeneration,
        chain: crate::cursor::ChainPosition,
        continuity_lost: bool,
    ) -> Result<FusionOutcome, Error> {
        let Some(Checkpoint::Change(cursor)) = checkpoint else {
            return Ok(FusionOutcome::NoCursor);
        };
        // Both stream arms refuse a foreign-scope checkpoint before it is
        // published; this stays as the install's own backstop.
        if cursor.scope != expected_scope {
            return Err(Error::CursorScopeMismatch {
                expected: expected_scope,
                actual: cursor.scope,
            });
        }
        // A walk whose establishment window a delivery disturbance voided
        // installs nothing: its prefix may be missing from the consumer that
        // will acknowledge the cursor. Best effort at this instant (the
        // predicate and the insert are not one ledger transition); a
        // disturbance landing after it still voids every acknowledgement of
        // this walk and refuses the installed drive's next publication, which
        // restarts the scope.
        let mut disturbed = false;
        if !self.cursors.put_if(
            crate::cursor::RegisteredCursor {
                cursor,
                lane_generation: Some(lane_generation),
                chain: Some(chain),
                continuity_lost,
            },
            || {
                disturbed = self
                    .publisher
                    .coverage
                    .establishment_disturbed(&expected_scope);
                !disturbed && self.publisher.coverage.scope_fence(&expected_scope) == fence
            },
        ) {
            if disturbed {
                return Ok(FusionOutcome::Undelivered);
            }
            return Ok(FusionOutcome::Invalidated);
        }
        Ok(FusionOutcome::Established)
    }
}

/// Hand the walk's scheduler permit back before a local writer request. The
/// permit is for provider work; a stalled checkpoint store must not hold the
/// capacity other sync work (a recovery on the last permit) needs. The next
/// provider poll's `resume` reacquires it.
fn release_admission(admission: &mut Option<crate::engine::drive_start::StreamAdmission<'_>>) {
    if let Some(admission) = admission {
        drop(admission.permit.take());
    }
}

/// What a fusion batch's checkpoint may be, and what it may not.
///
/// A `Change` cursor is the point of the fusion path and is validated. A
/// `Backfill` checkpoint is REFUSED, and that refusal is the whole reason this
/// arm exists: fusion is a change-cursor establishment walk and has no backfill
/// admission. Sending a backfill checkpoint through the unstamped change path
/// would leave it without a delivery stamp. A `PublicationStream::Backfill` entry whose
/// `delivered_at` stays `None` for ever is charged against the account's backfill
/// bound and can be freed only by an acknowledgement, departure or reset - the
/// receiver-drop sweep will not touch it, because an unsent page is deliberately
/// never swept. A provider that attached one to an inventory batch would quietly
/// spend a permanent slot of the bound per scope.
///
/// No provider in this workspace emits one, so refusing costs nothing real, and
/// refusing is the safe direction: the inventory pass fails and is retried,
/// rather than the account's cold start narrowing by one page for the life of
/// the attachment.
fn validate_checkpoint_envelope(checkpoint: Option<&Checkpoint>) -> Result<(), Error> {
    match checkpoint {
        Some(Checkpoint::Change(cursor)) => cursor.validate_envelope().map_err(|_| {
            Error::Account(crate::engine_errors::fresh_cursor_contract_error(
                checkpoint,
                bifrost_types::AccountOperation::SyncInventory,
                &cursor.scope,
            ))
        }),
        Some(Checkpoint::Backfill(_)) => Err(Error::InventoryCheckpointUnsupported),
        None => Ok(()),
        Some(_) => Err(Error::InventoryCheckpointUnsupported),
    }
}

fn inventory_cursor_contract_error(scope: CursorScope) -> bifrost_types::AccountError {
    crate::engine_errors::inventory_resume_contract_failure(scope)
}

fn forward_resume_contract_failure(
    scope: &CursorScope,
    error: bifrost_types::AccountError,
    delivery: &Arc<ChangeDelivery>,
) -> FusionOutcome {
    delivery.publish_terminated(EventScope::Cursor(scope.clone()), error.clone());
    FusionOutcome::Terminated(error)
}

fn inventory_resume_stream_checked(
    scope: CursorScope,
    classified_as_inventory: bool,
    stream: Option<bifrost_types::AccountStream<bifrost_types::InventoryEvent>>,
) -> Result<
    Option<bifrost_types::AccountStream<bifrost_types::InventoryEvent>>,
    bifrost_types::AccountError,
> {
    if classified_as_inventory != stream.is_some() {
        Err(inventory_cursor_contract_error(scope))
    } else {
        Ok(stream)
    }
}

#[cfg(test)]
#[path = "lineage_tests.rs"]
mod lineage_tests;

#[cfg(test)]
mod tests {
    use super::*;

    /// The receiving halves of the control's channels. The caller holds them
    /// for the life of the test, so nothing the control sends goes to a closed
    /// channel, and they are dropped with the test rather than leaked.
    type ControlViews = (
        crate::cancel::BoundaryView,
        tokio::sync::watch::Receiver<bifrost_types::Priority>,
        tokio::sync::watch::Receiver<Option<bifrost_types::BandwidthCap>>,
    );

    fn guarded_fusion() -> (
        InventoryFusion,
        Arc<ChangeDelivery>,
        crate::delivery::ChangesReceiver,
        ControlViews,
    ) {
        let coverage = Arc::new(crate::cursor::PendingCoverage::new());
        let (boundary, view) = crate::cancel::Boundary::new();
        let (priority, p) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
        let (bandwidth, b) = tokio::sync::watch::channel(None);
        let control = SyncControl::new_with_publications(
            bifrost_types::AccountId("guarded".into()),
            boundary,
            priority,
            bandwidth,
            Arc::clone(&coverage),
        );
        // The ring is far deeper than any test here publishes, so the
        // observer's `try_recv` loops never meet the `ChangeStreamLagged`
        // warning an overflowed observer would read as an event.
        let delivery = Arc::new(ChangeDelivery::with_ring_capacity(16));
        let rx = delivery.observe();
        let (writer_tx, writer_rx) = tokio::sync::mpsc::channel(4);
        drop(writer_rx);
        (
            InventoryFusion {
                expected_fence: crate::cursor::PendingCoverage::initial_fence(),
                cursors: Arc::new(CursorRegistry::new()),
                publisher: super::super::PagePublisher::new(
                    Arc::clone(&delivery),
                    control,
                    crate::engine::writer::WriterHandle::new(writer_tx),
                    tokio_util::sync::CancellationToken::new(),
                ),
                generation: crate::cursor::WalkGeneration::for_test(1),
                lane_generations: crate::ScopeGenerations::default(),
                adopted: std::sync::Mutex::new(None),
            },
            delivery,
            rx,
            (view, p, b),
        )
    }
    #[tokio::test]
    async fn lineage_wait_releases_the_shared_sync_permit() {
        use crate::engine::drive_start::StreamAdmission;
        use crate::engine::writer::WriterRequest;
        use crate::scheduler::{BudgetGate, ConcurrencyBudget, Scheduler, WorkKind};
        use futures::{FutureExt, poll};

        let scope = CursorScope::Folder(bifrost_types::FolderId("folder".into()));
        for terminal in [false, true] {
            let (writer_tx, mut requests) = tokio::sync::mpsc::channel(4);
            let fusion = fusion_with_writer(writer_tx);
            let account_id = bifrost_types::AccountId("guarded".into());
            let budget = BudgetGate::new(ConcurrencyBudget {
                global: 1,
                ..ConcurrencyBudget::default()
            });
            let scheduler = Scheduler::new(crate::SchedulerConfig::default(), budget.clone());
            let permit = budget
                .acquire(&account_id, WorkKind::Sync)
                .await
                .expect("permit");
            let admission = StreamAdmission {
                scheduler: &scheduler,
                account_id: &account_id,
                control: &fusion.publisher.control,
                permit: Some(permit),
                kind: WorkKind::Sync,
            };
            let domain = bifrost_types::CoverageDomain::full(scope.clone());
            let event = if terminal {
                bifrost_types::InventoryEvent::Done(bifrost_types::InventoryCompletion::complete(
                    domain,
                    None,
                    bifrost_types::PartitionEnd::Exhausted,
                ))
            } else {
                let bifrost_types::InventoryEvent::Batch(mut batch) = page(false, false) else {
                    panic!("expected batch");
                };
                batch.coverage = bifrost_types::InventoryCoverageReport::complete(domain);
                bifrost_types::InventoryEvent::Batch(batch)
            };
            let walk = fusion.run_stream_admitted(
                None,
                scope.clone(),
                Box::pin(futures::stream::iter([event])),
                None,
                Some(admission),
            );
            tokio::pin!(walk);
            assert!(poll!(&mut walk).is_pending());
            let request = requests.try_recv().expect("the walk reached the writer");
            assert!(matches!(&request, WriterRequest::LoadLineage { .. }));
            assert!(
                budget
                    .acquire(&account_id, WorkKind::Backfill)
                    .now_or_never()
                    .is_some(),
                "the writer has yet to answer and backfill needs the shared permit"
            );
        }
    }

    #[tokio::test]
    async fn undelivered_done_does_not_install_a_cursor() {
        let (fusion, _delivery, _observer, _views) = guarded_fusion();
        let stream = Box::pin(futures::stream::iter(vec![clean_done()]));
        let outcome = fusion
            .run_stream(CursorScope::Account, stream)
            .await
            .expect("walk");
        assert!(matches!(outcome, FusionOutcome::Undelivered));
        assert!(fusion.cursors.snapshot(&CursorScope::Account).is_none());
        assert_eq!(fusion.publisher.coverage.pending_checkpoints(), 0);
    }

    #[tokio::test]
    async fn undelivered_prefix_stops_before_reading_done() {
        for checkpoint in [false, true] {
            let (fusion, _delivery, mut observer, _views) = guarded_fusion();
            let stream = Box::pin(futures::stream::iter(vec![
                page(checkpoint, false),
                clean_done(),
            ]));
            let outcome = fusion
                .run_stream(CursorScope::Account, stream)
                .await
                .expect("walk");
            assert!(matches!(outcome, FusionOutcome::Undelivered));
            assert!(fusion.cursors.snapshot(&CursorScope::Account).is_none());
            // An observer alone is not a consumer that can acknowledge. Done
            // must not even be read after the lost prefix, with or without a
            // page checkpoint.
            assert!(matches!(
                observer.try_recv().expect("page").event.as_ref(),
                SyncEvent::Batch(_)
            ));
            assert!(observer.try_recv().is_err());
        }
    }

    /// Receiver A takes a checkpoint-free page of the walk and departs without
    /// persisting it; B, still subscribed, would receive `Done` and acknowledge
    /// a cursor past that page. The walk sends no `Done`, installs nothing and
    /// answers `Undelivered`, so its owner walks again.
    ///
    /// Ablation: dropping the establishment disturbance from
    /// `PendingCoverage::receiver_departed` publishes `Done` to B and installs
    /// the cursor.
    #[tokio::test]
    async fn a_receiver_departing_mid_walk_voids_the_establishment() {
        let (fusion, delivery, _observer, _views) = guarded_fusion();
        let control = fusion.publisher.control.clone();
        let departing = Arc::new(std::sync::Mutex::new(Some(
            delivery.subscribe(control.clone()),
        )));
        let mut staying = delivery.subscribe(control);
        let leave = Arc::clone(&departing);
        let stream = Box::pin(
            futures::stream::iter(vec![(false, page(false, false)), (true, clean_done())]).map(
                move |(depart, event)| {
                    if depart {
                        drop(leave.lock().unwrap().take());
                    }
                    event
                },
            ),
        );
        let outcome = fusion
            .run_stream(CursorScope::Account, stream)
            .await
            .expect("walk");
        assert!(matches!(outcome, FusionOutcome::Undelivered));
        assert!(fusion.cursors.snapshot(&CursorScope::Account).is_none());
        assert!(matches!(
            staying.try_recv().expect("page").event.as_ref(),
            SyncEvent::Batch(_)
        ));
        // Only the departure's retirement notice may follow; no `Done`.
        while let Ok(event) = staying.try_recv() {
            assert!(
                !matches!(event.event.as_ref(), SyncEvent::Done(_)),
                "Done must not reach the receiver that missed nothing but stands in for one that did"
            );
        }
    }

    #[tokio::test]
    async fn fusion_rejects_foreign_coverage_on_batch() {
        let bifrost_types::InventoryEvent::Batch(mut batch) = page(true, true) else {
            panic!("expected inventory batch");
        };
        batch.coverage.domain.scope =
            CursorScope::Folder(bifrost_types::FolderId("foreign".into()));
        assert_foreign_coverage_refused(bifrost_types::InventoryEvent::Batch(batch)).await;
    }

    #[tokio::test]
    async fn fusion_rejects_foreign_coverage_on_completion() {
        let bifrost_types::InventoryEvent::Done(mut completion) = clean_done() else {
            panic!("expected inventory completion");
        };
        completion.coverage.domain.scope =
            CursorScope::Folder(bifrost_types::FolderId("foreign".into()));
        assert_foreign_coverage_refused(bifrost_types::InventoryEvent::Done(completion)).await;
    }

    async fn assert_foreign_coverage_refused(event: bifrost_types::InventoryEvent) {
        use bifrost_types::{AccountErrorKind, ErrorScope, InternalErrorKind};

        let scope = CursorScope::Account;
        let (fusion, delivery, mut observer, _views) = guarded_fusion();
        let _receiver = delivery.subscribe(fusion.publisher.control.clone());
        let outcome = fusion
            .run_stream(scope.clone(), Box::pin(futures::stream::iter([event])))
            .await
            .expect("account contract termination");
        let FusionOutcome::Terminated(error) = outcome else {
            panic!("expected termination, got {outcome:?}");
        };
        assert_eq!(
            error.kind(),
            &AccountErrorKind::Internal(InternalErrorKind::AccountContract)
        );
        assert_eq!(error.scope(), Some(&ErrorScope::Cursor(scope.clone())));
        let event = observer.try_recv().expect("scoped termination");
        assert_eq!(event.scope, EventScope::Cursor(scope.clone()));
        assert!(matches!(event.event.as_ref(), SyncEvent::Terminated(_)));
        assert!(observer.try_recv().is_err());
        assert_eq!(fusion.publisher.coverage.pending_checkpoints(), 0);
        assert!(fusion.cursors.snapshot(&scope).is_none());
    }

    fn clean_done() -> bifrost_types::InventoryEvent {
        bifrost_types::InventoryEvent::Done(bifrost_types::InventoryCompletion::complete(
            bifrost_types::CoverageDomain::full(CursorScope::Account),
            Some(Checkpoint::Change(crate::test_common::cursor_for(
                &CursorScope::Account,
                b"done",
            ))),
            bifrost_types::PartitionEnd::Exhausted,
        ))
    }
    fn page(checkpoint: bool, degraded: bool) -> bifrost_types::InventoryEvent {
        bifrost_types::InventoryEvent::Batch(bifrost_types::InventoryBatch {
            items: vec![bifrost_types::InventoryEntry {
                id: bifrost_types::ObjectId("observed".into()),
                memberships: Vec::new(),
                blob_id: None,
                fingerprint: bifrost_types::Fingerprint {
                    server_version: bifrost_types::ServerVersion::Unavailable,
                    size: None,
                    flags_hash: 0,
                },
                thread_id: None,
                message_id: None,
                references: Vec::new(),
                in_reply_to: None,
            }],
            removed: Vec::new(),
            page_boundary: bifrost_types::PageBoundary::Page,
            server_latency: std::time::Duration::ZERO,
            bytes_in: 0,
            checkpoint: if checkpoint {
                bifrost_types::PageCheckpoint::Advance(Checkpoint::Change(
                    crate::test_common::cursor_for(&CursorScope::Account, b"page"),
                ))
            } else {
                bifrost_types::PageCheckpoint::None
            },
            coverage: if degraded {
                bifrost_types::InventoryCoverageReport::degraded(
                    bifrost_types::CoverageDomain::full(CursorScope::Account),
                    vec![bifrost_types::InventoryObligation::Object {
                        key: bifrost_types::ObligationKey(b"owed".to_vec()),
                        id: bifrost_types::ObjectId("owed".into()),
                        error: inventory_cursor_contract_error(CursorScope::Account),
                        repair: Vec::new(),
                    }],
                )
            } else {
                bifrost_types::InventoryCoverageReport::complete(
                    bifrost_types::CoverageDomain::full(CursorScope::Account),
                )
            },
            identity: None,
        })
    }
    #[tokio::test]
    async fn degraded_pages_warn_once_before_an_unannounced_end() {
        let (fusion, delivery, mut observer, _views) = guarded_fusion();
        let _receiver = delivery.subscribe(fusion.publisher.control.clone());
        let outcome = fusion
            .run_stream(
                CursorScope::Account,
                Box::pin(futures::stream::iter([
                    page(false, true),
                    page(false, true),
                ])),
            )
            .await
            .expect("walk");
        assert!(matches!(outcome, FusionOutcome::NoCursor));
        let mut incomplete = 0;
        let mut unannounced = 0;
        while let Ok(event) = observer.try_recv() {
            if let SyncEvent::Warning(warning) = event.event.as_ref() {
                match warning.kind {
                    bifrost_types::WarningKind::Engine(
                        bifrost_types::EngineNotice::DegradedCoverage { .. },
                    ) => incomplete += 1,
                    bifrost_types::WarningKind::InventoryEndedUnannounced => unannounced += 1,
                    _ => {}
                }
            }
        }
        assert_eq!(
            incomplete, 1,
            "missing objects must be announced even without Done"
        );
        assert_eq!(unannounced, 1);
    }

    #[tokio::test]
    async fn a_fusion_page_under_a_moved_fence_is_refused_and_its_debt_recorded() {
        let (mut fusion, _delivery, mut rx, _views) = guarded_fusion();
        let (tx, mut requests) = tokio::sync::mpsc::channel(4);
        fusion.publisher.writer = crate::engine::writer::WriterHandle::new(tx);
        let writer = tokio::spawn(async move {
            let mut count = 0;
            while let Some(request) = requests.recv().await {
                let crate::engine::writer::WriterRequest::RecordDebt {
                    stamped: report,
                    done,
                } = request
                else {
                    panic!("debt request")
                };
                assert_eq!(report.obligations()[0].key().0, b"owed");
                count += 1;
                let _ = done.send(Ok(()));
            }
            count
        });
        fusion
            .publisher
            .coverage
            .raise_scope_fence(&CursorScope::Account);
        let outcome = fusion
            .run_stream(
                CursorScope::Account,
                Box::pin(futures::stream::iter([page(true, true), clean_done()])),
            )
            .await
            .expect("walk");
        assert!(matches!(outcome, FusionOutcome::Invalidated));
        assert!(fusion.cursors.snapshot(&CursorScope::Account).is_none());
        assert_eq!(fusion.publisher.coverage.pending_checkpoints(), 0);
        while let Ok(event) = rx.try_recv() {
            assert!(matches!(event.event.as_ref(), SyncEvent::Warning(_)));
        }
        drop(fusion);
        assert_eq!(writer.await.expect("writer"), 1);
    }
    #[tokio::test]
    async fn a_fusion_done_under_a_moved_fence_is_neither_published_nor_installed() {
        let (fusion, _delivery, mut rx, _views) = guarded_fusion();
        let _numbered = fusion
            .publisher
            .delivery
            .subscribe(fusion.publisher.control.clone());
        let coverage = Arc::clone(&fusion.publisher.coverage);
        let stream = futures::stream::unfold(0, move |n| {
            let coverage = Arc::clone(&coverage);
            async move {
                match n {
                    0 => Some((page(false, false), 1)),
                    1 => {
                        coverage.raise_scope_fence(&CursorScope::Account);
                        Some((clean_done(), 2))
                    }
                    _ => None,
                }
            }
        });
        assert!(matches!(
            fusion
                .run_stream(CursorScope::Account, Box::pin(stream))
                .await
                .expect("walk"),
            FusionOutcome::Invalidated
        ));
        while let Ok(event) = rx.try_recv() {
            assert!(!matches!(event.event.as_ref(), SyncEvent::Done(_)));
        }
        assert!(fusion.cursors.snapshot(&CursorScope::Account).is_none());
    }
    #[tokio::test]
    async fn a_fusion_finalize_under_a_moved_fence_installs_nothing() {
        let (fusion, _, _, _views) = guarded_fusion();
        fusion
            .publisher
            .coverage
            .raise_scope_fence(&CursorScope::Account);
        assert!(matches!(
            fusion
                .finalize(
                    CursorScope::Account,
                    Some(Checkpoint::Change(crate::test_common::cursor_for(
                        &CursorScope::Account,
                        b"done"
                    ))),
                    fusion.expected_fence,
                    fusion.lane_generations.change,
                    crate::cursor::ChainPosition::start(None),
                    false,
                )
                .await
                .expect("finalize"),
            FusionOutcome::Invalidated
        ));
        assert!(fusion.cursors.snapshot(&CursorScope::Account).is_none());
    }
    #[tokio::test]
    async fn a_fusion_forwards_no_batch_once_its_fence_has_moved() {
        let (fusion, _delivery, mut rx, _views) = guarded_fusion();
        fusion
            .publisher
            .coverage
            .raise_scope_fence(&CursorScope::Account);
        assert!(matches!(
            fusion
                .run_stream(
                    CursorScope::Account,
                    Box::pin(futures::stream::iter([page(false, false), clean_done()]))
                )
                .await
                .expect("walk"),
            FusionOutcome::Invalidated
        ));
        let event = rx.try_recv().expect("warning");
        assert_eq!(event.scope, EventScope::Cursor(CursorScope::Account));
        assert!(matches!(event.event.as_ref(), SyncEvent::Warning(_)));
        assert!(rx.try_recv().is_err());
    }

    /// A stub writer exercises the same conditional registration as production:
    /// a moved fence withholds the page and still routes its debt.
    #[tokio::test]
    async fn a_fusion_with_a_stub_writer_refuses_a_stale_checkpoint_page() {
        let (mut fusion, _delivery, mut rx, _views) = guarded_fusion();
        let (tx, mut requests) = tokio::sync::mpsc::channel(4);
        fusion.publisher.writer = crate::engine::writer::WriterHandle::new(tx);
        let writer = tokio::spawn(async move {
            let mut count = 0;
            while let Some(request) = requests.recv().await {
                let crate::engine::writer::WriterRequest::RecordDebt {
                    stamped: report,
                    done,
                } = request
                else {
                    panic!("debt request")
                };
                assert_eq!(report.obligations()[0].key().0, b"owed");
                count += 1;
                let _ = done.send(Ok(()));
            }
            count
        });
        fusion
            .publisher
            .coverage
            .raise_scope_fence(&CursorScope::Account);
        let outcome = fusion
            .run_stream(
                CursorScope::Account,
                Box::pin(futures::stream::iter([page(true, true), clean_done()])),
            )
            .await
            .expect("walk");
        assert!(matches!(outcome, FusionOutcome::Invalidated));
        assert!(fusion.cursors.snapshot(&CursorScope::Account).is_none());
        while let Ok(event) = rx.try_recv() {
            assert!(matches!(event.event.as_ref(), SyncEvent::Warning(_)));
        }
        drop(fusion);
        assert_eq!(writer.await.expect("writer"), 1);
    }

    /// The terminal checkpoint uses the same fence guard with a stub writer.
    #[tokio::test]
    async fn a_fusion_with_a_stub_writer_refuses_a_stale_done() {
        let (fusion, _delivery, mut rx, _views) = guarded_fusion();
        fusion
            .publisher
            .coverage
            .raise_scope_fence(&CursorScope::Account);
        assert!(matches!(
            fusion
                .run_stream(
                    CursorScope::Account,
                    Box::pin(futures::stream::iter([clean_done()]))
                )
                .await
                .expect("walk"),
            FusionOutcome::Invalidated
        ));
        let event = rx.try_recv().expect("warning");
        assert!(matches!(event.event.as_ref(), SyncEvent::Warning(_)));
        assert!(rx.try_recv().is_err());
        assert!(fusion.cursors.snapshot(&CursorScope::Account).is_none());
    }

    fn empty_inventory_stream() -> bifrost_types::AccountStream<bifrost_types::InventoryEvent> {
        Box::pin(futures::stream::empty())
    }

    /// The fusion path takes a `Change` cursor and refuses a `Backfill`
    /// checkpoint.
    ///
    #[test]
    fn fresh_invalid_fusion_checkpoint_is_a_scoped_terminal_contract_failure() {
        let scope = CursorScope::Account;
        let mut cursor = crate::test_common::cursor_for(&scope, b"fresh");
        cursor.envelope_version = bifrost_types::TraitEnvelopeVersion::new(u32::MAX);
        let checkpoint = Checkpoint::Change(cursor);
        let Err(Error::Account(error)) = validate_checkpoint_envelope(Some(&checkpoint)) else {
            panic!("expected classified contract error");
        };
        assert_eq!(
            error.scope(),
            Some(&bifrost_types::ErrorScope::Cursor(scope))
        );
        assert!(matches!(
            crate::recovery::plan_recovery(error),
            crate::recovery::RecoveryPlan::Terminal(_)
        ));
    }

    /// Latent rather than live - no provider in this workspace attaches one - and
    /// refused for a structural reason: fusion registers the publication and then
    /// publishes it unstamped, so a `PublicationStream::Backfill` entry created here is never
    /// stamped with a delivery. An unsent stamp is deliberately never swept, so
    /// that entry is charged against the account's backfill bound until an
    /// acknowledgement, departure or reset frees it - a permanent slot of the bound
    /// spent per scope, narrowing every later cold start.
    #[test]
    fn a_fusion_batch_may_not_carry_a_backfill_checkpoint() {
        let cursor = bifrost_types::ChangeCursor {
            scope: CursorScope::Account,
            server_state: bifrost_types::OpaqueChangeState {
                protocol: bifrost_types::ProtocolKind::Imap,
                envelope_version: bifrost_types::PayloadVersion::new(1),
                bytes: vec![1],
            },
            advanced_through: None,
            envelope_version: bifrost_types::TraitEnvelopeVersion::new(1),
        };
        assert!(
            validate_checkpoint_envelope(Some(&Checkpoint::Change(cursor))).is_ok(),
            "a change cursor is what this path exists to carry"
        );
        assert!(
            validate_checkpoint_envelope(None).is_ok(),
            "and a batch with no checkpoint is ordinary"
        );

        let backfill = Checkpoint::Backfill(bifrost_types::BackfillCheckpoint {
            scope: CursorScope::Account,
            partition: bifrost_types::Partition(b"page:0:10".to_vec()),
            progress_marker: None,
            progress: bifrost_types::BackfillProgress::default(),
            envelope_version: bifrost_types::TraitEnvelopeVersion::new(1),
        });
        assert!(
            validate_checkpoint_envelope(Some(&backfill)).is_err(),
            "a backfill checkpoint on a fusion batch charges the bound with a page \
             nothing will ever sweep"
        );
    }

    #[test]
    fn resume_guard_rejects_both_classifier_hook_disagreements() {
        let scope = CursorScope::Folder(bifrost_types::FolderId("resume".into()));
        let Err(classified_without_stream) =
            inventory_resume_stream_checked(scope.clone(), true, None)
        else {
            panic!("a declared resume cursor needs a stream")
        };
        let Err(stream_without_classification) =
            inventory_resume_stream_checked(scope.clone(), false, Some(empty_inventory_stream()))
        else {
            panic!("an undeclared cursor cannot have a resume stream")
        };
        for error in [classified_without_stream, stream_without_classification] {
            assert_eq!(
                error.scope(),
                Some(&bifrost_types::ErrorScope::Cursor(scope.clone()))
            );
            assert!(matches!(
                error.recovery(),
                bifrost_types::RecoveryClass::Engine(
                    bifrost_types::EngineDirective::RestartScope(found)
                ) if found == &scope
            ));
        }
        assert!(inventory_resume_stream_checked(scope.clone(), false, None).is_ok());
        assert!(
            inventory_resume_stream_checked(scope, true, Some(empty_inventory_stream())).is_ok()
        );
    }

    #[test]
    fn resume_contract_failure_is_forwarded_as_a_scoped_termination() {
        let scope = CursorScope::Folder(bifrost_types::FolderId("resume".into()));
        let error = inventory_cursor_contract_error(scope.clone());
        let delivery = Arc::new(ChangeDelivery::with_ring_capacity(2));
        let mut receiver = delivery.observe();

        let FusionOutcome::Terminated(outcome_error) =
            forward_resume_contract_failure(&scope, error, &delivery)
        else {
            panic!("a resume disagreement must enter scoped recovery")
        };
        assert_eq!(
            outcome_error.scope(),
            Some(&bifrost_types::ErrorScope::Cursor(scope.clone()))
        );
        let event = receiver.try_recv().expect("termination forwarded");
        assert_eq!(event.scope, EventScope::Cursor(scope.clone()));
        let SyncEvent::Terminated(forwarded) = event.event.as_ref() else {
            panic!("the forwarded event must be terminal")
        };
        assert!(matches!(
            forwarded.recovery(),
            bifrost_types::RecoveryClass::Engine(
                bifrost_types::EngineDirective::RestartScope(found)
            ) if found == &scope
        ));
    }

    fn barrier_coverage() -> bifrost_types::InventoryCoverageReport {
        let error = bifrost_types::AccountErrorBuilder::new(bifrost_types::PrimaryCause::Request(
            bifrost_types::RequestCause::Malformed {
                detail: bifrost_types::DiagnosticText::support_only("barrier"),
            },
        ))
        .try_build()
        .expect("valid error");
        bifrost_types::InventoryCoverageReport::degraded(
            bifrost_types::CoverageDomain::full(CursorScope::Account),
            vec![bifrost_types::InventoryObligation::Region {
                key: bifrost_types::ObligationKey(b"blocked".to_vec()),
                failure_label: "unidentifiable-value".into(),
                error,
                recovery: bifrost_types::RegionRecovery::barrier(),
            }],
        )
    }

    #[tokio::test]
    async fn barrier_wait_releases_the_shared_sync_permit() {
        use crate::engine::drive_start::StreamAdmission;
        use crate::engine::writer::WriterRequest;
        use crate::scheduler::{BudgetGate, ConcurrencyBudget, Scheduler, WorkKind};
        use futures::{FutureExt, poll};

        let scope = CursorScope::Type(bifrost_types::ObjectType::Email);
        for terminal in [false, true] {
            let (writer_tx, mut requests) = tokio::sync::mpsc::channel(4);
            let fusion = fusion_with_writer(writer_tx);
            let account_id = bifrost_types::AccountId("guarded".into());
            let budget = BudgetGate::new(ConcurrencyBudget {
                global: 1,
                ..ConcurrencyBudget::default()
            });
            let scheduler = Scheduler::new(crate::SchedulerConfig::default(), budget.clone());
            let permit = budget
                .acquire(&account_id, WorkKind::Sync)
                .await
                .expect("permit");
            let admission = StreamAdmission {
                scheduler: &scheduler,
                account_id: &account_id,
                control: &fusion.publisher.control,
                permit: Some(permit),
                kind: WorkKind::Sync,
            };
            let mut coverage = barrier_coverage();
            coverage.domain = bifrost_types::CoverageDomain::full(scope.clone());
            let event = if terminal {
                bifrost_types::InventoryEvent::Done(bifrost_types::InventoryCompletion::new(
                    None,
                    coverage,
                    bifrost_types::PartitionEnd::Exhausted,
                ))
            } else {
                bifrost_types::InventoryEvent::Batch(bifrost_types::InventoryBatch {
                    items: Vec::new(),
                    removed: Vec::new(),
                    page_boundary: bifrost_types::PageBoundary::Page,
                    server_latency: std::time::Duration::ZERO,
                    bytes_in: 0,
                    checkpoint: bifrost_types::PageCheckpoint::Withheld(None),
                    coverage,
                    identity: None,
                })
            };
            let walk = fusion.run_stream_admitted(
                None,
                scope.clone(),
                Box::pin(futures::stream::iter([event])),
                None,
                Some(admission),
            );
            tokio::pin!(walk);
            assert!(poll!(&mut walk).is_pending());
            let request = requests.try_recv().expect("the walk reached the writer");
            assert!(matches!(
                &request,
                WriterRequest::CrossWaivedBarriers { .. }
            ));
            assert!(
                budget
                    .acquire(&account_id, WorkKind::Backfill)
                    .now_or_never()
                    .is_some(),
                "the writer has yet to answer and backfill needs the shared permit"
            );
        }
    }

    #[tokio::test]
    async fn type_removals_are_delivered_before_stopping_at_a_barrier() {
        let (tx, mut requests) = tokio::sync::mpsc::channel(4);
        let writer = tokio::spawn(async move {
            let mut mutations = 0;
            while let Some(request) = requests.recv().await {
                match request {
                    crate::engine::writer::WriterRequest::CrossWaivedBarriers { done, .. } => {
                        mutations += 1;
                        let _ = done.send(Ok(false));
                    }
                    crate::engine::writer::WriterRequest::RecordBarrier { done, .. } => {
                        mutations += 1;
                        let _ = done.send(Ok(()));
                    }
                    _ => panic!("unexpected writer request"),
                }
            }
            mutations
        });
        let scope = CursorScope::Type(bifrost_types::ObjectType::Email);
        let mut coverage = barrier_coverage();
        coverage.domain = bifrost_types::CoverageDomain::full(scope.clone());
        let batch = bifrost_types::InventoryBatch {
            items: Vec::new(),
            removed: vec![bifrost_types::ObjectId("gone".into())],
            page_boundary: bifrost_types::PageBoundary::Page,
            server_latency: std::time::Duration::ZERO,
            bytes_in: 0,
            checkpoint: bifrost_types::PageCheckpoint::Withheld(None),
            coverage,
            identity: None,
        };
        let (mut fusion, delivery, mut observer, _views) = guarded_fusion();
        fusion.publisher.writer = crate::engine::writer::WriterHandle::new(tx);
        let mut receiver = delivery.subscribe(fusion.publisher.control.clone());
        let outcome = fusion
            .run_stream(
                scope.clone(),
                Box::pin(futures::stream::iter([
                    bifrost_types::InventoryEvent::Batch(batch),
                ])),
            )
            .await
            .expect("barrier stops the walk");
        assert!(matches!(outcome, FusionOutcome::NoCursor));
        let event = receiver.try_recv().expect("removal batch");
        let SyncEvent::Batch(batch) = event.event.as_ref() else {
            panic!("expected removal batch");
        };
        assert!(matches!(batch.items.as_slice(),
            [bifrost_types::Change::ObjectChange(change)]
                if change.id.0 == "gone" && change.kind == bifrost_types::ObjectChangeKind::Destroyed));
        assert!(observer.try_recv().is_ok());
        assert!(fusion.cursors.snapshot(&scope).is_none());
        assert_eq!(fusion.publisher.coverage.pending_checkpoints(), 0);
        drop(fusion);
        assert_eq!(
            writer.await.expect("writer"),
            2,
            "the supported removal page must check and record its barrier"
        );
    }

    fn fusion_with_writer(
        writer_tx: tokio::sync::mpsc::Sender<crate::engine::writer::WriterRequest>,
    ) -> InventoryFusion {
        let (mut fusion, _delivery, _receiver, _views) = guarded_fusion();
        fusion.publisher.writer = crate::engine::writer::WriterHandle::new(writer_tx);
        fusion
    }

    /// A walk parked on a provider stream that neither yields nor ends leaves
    /// at shutdown, and drops the stream on the way out.
    ///
    /// Without the arm the poll waits on the stream for ever, and in the engine
    /// only the owner's join deadline gets it back. `NoCursor` would be the
    /// wrong answer: callers read it as a finished walk.
    #[tokio::test(start_paused = true)]
    async fn shutdown_cuts_a_walk_parked_on_its_provider_stream() {
        let (writer_tx, _writer_rx) = tokio::sync::mpsc::channel(4);
        let shutdown = tokio_util::sync::CancellationToken::new();
        let mut fusion = fusion_with_writer(writer_tx);
        fusion.publisher.shutdown = shutdown.clone();
        let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel::<()>();
        struct OnDrop(Option<tokio::sync::oneshot::Sender<()>>);
        impl Drop for OnDrop {
            fn drop(&mut self) {
                if let Some(tx) = self.0.take() {
                    let _ = tx.send(());
                }
            }
        }
        let guard = OnDrop(Some(dropped_tx));
        let stream: bifrost_types::AccountStream<bifrost_types::InventoryEvent> =
            Box::pin(futures::stream::pending().map(move |event| {
                let _ = &guard;
                event
            }));

        let walk = fusion.run_stream(CursorScope::Account, stream);
        tokio::pin!(walk);
        // Poll the walk once, so it is genuinely parked in the provider poll
        // before the cancel lands.
        tokio::select! {
            biased;
            outcome = &mut walk => panic!("a pending stream cannot finish the walk: {outcome:?}"),
            () = tokio::task::yield_now() => {}
        }
        shutdown.cancel();
        // Bounded so a walk that ignores the cancel fails here rather than
        // hanging; under paused time the bound costs nothing when it holds.
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(60), walk)
            .await
            .expect("the cancel must end the walk, not leave it parked");
        assert!(
            matches!(outcome, Err(Error::ShuttingDown)),
            "a cancelled walk reports shutdown, not a finished walk: {outcome:?}"
        );
        dropped_rx
            .await
            .expect("the provider stream is dropped on the way out");
    }

    /// A producer's own inventory warning must reach the consumer.
    ///
    /// Both engine inventory front ends used to absorb `InventoryEvent::Warning`
    /// in the same arm as `Progress`, one arm below the `Terminated` case that
    /// forwards. Two live producers announce a DEGRADE that way and nothing
    /// else: Graph's public-folder over-cap switch to additions-only, where
    /// deletions silently stop propagating, and IMAP's QRESYNC -> CONDSTORE
    /// strategy downgrade. The IMAP case is why absorbing it is worse than
    /// losing an ordinary message - the warning sits behind a one-shot
    /// `AtomicBool` shared with the changes path, so whichever lane arrives
    /// first consumes it and the other can never re-emit.
    #[tokio::test]
    async fn an_inventory_warning_reaches_the_change_stream() {
        let (writer_tx, _writer_rx) = tokio::sync::mpsc::channel(4);
        let mut fusion = fusion_with_writer(writer_tx);
        let warning = bifrost_types::Warning::support_only(
            bifrost_types::WarningKind::StrategyDowngraded,
            "QResync->Condstore",
        );
        let stream: bifrost_types::AccountStream<bifrost_types::InventoryEvent> =
            Box::pin(futures::stream::iter(vec![
                bifrost_types::InventoryEvent::Warning(warning),
                bifrost_types::InventoryEvent::Done(bifrost_types::InventoryCompletion::complete(
                    bifrost_types::CoverageDomain::full(CursorScope::Account),
                    None,
                    bifrost_types::PartitionEnd::Exhausted,
                )),
            ]));
        fusion.publisher.delivery = Arc::new(ChangeDelivery::with_ring_capacity(8));
        let mut changes_rx = fusion.publisher.delivery.observe();

        fusion
            .run_stream(CursorScope::Account, stream)
            .await
            .expect("a clean walk carrying a warning still completes");

        let announced = changes_rx
            .try_recv()
            .expect("the producer's warning must be forwarded, not absorbed");
        assert!(
            matches!(announced.event.as_ref(), SyncEvent::Warning(w)
                if w.kind == bifrost_types::WarningKind::StrategyDowngraded),
            "the forwarded event must be the producer's own warning, got {:?}",
            announced.event
        );
    }

    /// An inventory page's `identity` stamp is evidence of which selection
    /// supplied it, not an authoritative retirement. On a scope that names no
    /// single membership (an account or type cursor) there is nothing it could
    /// retire, so stamped pages and an empty stamped completion forward their
    /// entries and nothing more. A folder walk announces: see `lineage_tests`.
    #[tokio::test]
    async fn an_identity_stamp_on_a_wide_scope_publishes_no_membership_generation() {
        let (writer_tx, _writer_rx) = tokio::sync::mpsc::channel(4);
        let mut fusion = fusion_with_writer(writer_tx);
        let stamp = Some(bifrost_types::IdentityGeneration(vec![0, 0, 0, 5]));
        let mut page = match page(false, false) {
            bifrost_types::InventoryEvent::Batch(page) => page,
            other => panic!("page_event yields a batch, got {other:?}"),
        };
        page.identity = stamp.clone();
        let mut completion = bifrost_types::InventoryCompletion::complete(
            bifrost_types::CoverageDomain::full(CursorScope::Account),
            None,
            bifrost_types::PartitionEnd::Exhausted,
        );
        completion.identity = stamp;
        let stream: bifrost_types::AccountStream<bifrost_types::InventoryEvent> =
            Box::pin(futures::stream::iter(vec![
                bifrost_types::InventoryEvent::Batch(page),
                bifrost_types::InventoryEvent::Done(completion),
            ]));
        fusion.publisher.delivery = Arc::new(ChangeDelivery::with_ring_capacity(8));
        let mut changes_rx = fusion.publisher.delivery.observe();

        fusion
            .run_stream(CursorScope::Account, stream)
            .await
            .expect("a stamped clean walk completes");

        let mut forwarded = Vec::new();
        while let Ok(event) = changes_rx.try_recv() {
            if let SyncEvent::Batch(batch) = event.event.as_ref() {
                forwarded.extend(batch.items.iter().cloned());
            }
        }
        assert!(
            matches!(forwarded.as_slice(), [bifrost_types::Change::Inventory(entry)]
                if entry.id.0 == "observed"),
            "{forwarded:?}"
        );
    }

    /// A stream that ends with neither `Done` nor `Terminated` establishes no
    /// cursor, and says why on the change stream - the same warning the
    /// backfill runner emits for the same producer defect.
    #[tokio::test]
    async fn a_walk_that_ends_silently_warns_and_establishes_nothing() {
        let (writer_tx, _writer_rx) = tokio::sync::mpsc::channel(4);
        let mut fusion = fusion_with_writer(writer_tx);
        let stream: bifrost_types::AccountStream<bifrost_types::InventoryEvent> =
            Box::pin(futures::stream::empty());
        fusion.publisher.delivery = Arc::new(ChangeDelivery::with_ring_capacity(8));
        let mut changes_rx = fusion.publisher.delivery.observe();

        let outcome = fusion
            .run_stream(CursorScope::Account, stream)
            .await
            .expect("a silent end is not an engine error");
        assert!(matches!(outcome, FusionOutcome::NoCursor), "{outcome:?}");
        let announced = changes_rx.try_recv().expect("the silent end is surfaced");
        assert!(
            matches!(announced.event.as_ref(), SyncEvent::Warning(w)
                if w.kind == bifrost_types::WarningKind::InventoryEndedUnannounced),
            "{:?}",
            announced.event
        );
    }

    /// Same rule the backfill runner enforces, on the OTHER front end of the
    /// shared walk: a barrier whose incident the store refused to persist is
    /// announced to nobody. The walk fails so establishment retries; returning
    /// `NoCursor` and warning instead would announce a barrier a restart
    /// forgets and no operator can block or waive.
    #[tokio::test]
    async fn a_store_refused_barrier_fails_the_fusion_walk_instead_of_announcing_it() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(4);
        let writer = tokio::spawn(async move {
            while let Some(request) = rx.recv().await {
                if let crate::engine::writer::WriterRequest::RecordBarrier { done, .. } = request {
                    let _ = done.send(Err(Error::Other("store write failed".into())));
                }
            }
        });
        let mut fusion = fusion_with_writer(tx);
        let stream: bifrost_types::AccountStream<bifrost_types::InventoryEvent> =
            Box::pin(futures::stream::iter(vec![
                bifrost_types::InventoryEvent::Done(bifrost_types::InventoryCompletion::new(
                    None,
                    barrier_coverage(),
                    bifrost_types::PartitionEnd::Exhausted,
                )),
            ]));
        fusion.publisher.delivery = Arc::new(ChangeDelivery::with_ring_capacity(8));
        let mut changes_rx = fusion.publisher.delivery.observe();

        let outcome = fusion.run_stream(CursorScope::Account, stream).await;
        assert!(
            outcome.is_err(),
            "a barrier the store refused must fail the walk, not conclude it"
        );
        assert!(
            changes_rx.try_recv().is_err(),
            "nothing may be announced for an incident nothing durable records"
        );
        drop(fusion);
        writer.await.expect("writer task");
    }

    /// The strictness stays honest: a writer that is GONE (detach, shutdown)
    /// is not a failed write, and must not fail the walk.
    #[tokio::test]
    async fn a_departed_writer_does_not_fail_the_fusion_walk() {
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        drop(rx);
        let fusion = fusion_with_writer(tx);
        let stream: bifrost_types::AccountStream<bifrost_types::InventoryEvent> =
            Box::pin(futures::stream::iter(vec![
                bifrost_types::InventoryEvent::Done(bifrost_types::InventoryCompletion::new(
                    None,
                    barrier_coverage(),
                    bifrost_types::PartitionEnd::Exhausted,
                )),
            ]));

        let outcome = fusion
            .run_stream(CursorScope::Account, stream)
            .await
            .expect("a departed writer is not a store failure");
        assert!(matches!(outcome, FusionOutcome::NoCursor));
    }

    /// A page claiming `Advance` over coverage that holds a barrier is the
    /// account contradicting its own stream contract, on either half of the
    /// walk. It terminates as a classified contract violation rather than
    /// being read as an ordinary barrier stop: a producer that mislabels its
    /// checkpoint has told the engine nothing it can trust.
    #[tokio::test]
    async fn a_checkpoint_disagreeing_with_its_coverage_terminates_the_walk() {
        let cursor = Checkpoint::Change(bifrost_types::ChangeCursor {
            scope: CursorScope::Account,
            server_state: bifrost_types::OpaqueChangeState {
                protocol: bifrost_types::ProtocolKind::Imap,
                envelope_version: bifrost_types::PayloadVersion::new(1),
                bytes: vec![1],
            },
            advanced_through: None,
            envelope_version: bifrost_types::TraitEnvelopeVersion::new(1),
        });
        let page = bifrost_types::InventoryEvent::Batch(bifrost_types::InventoryBatch {
            removed: Vec::new(),
            items: Vec::new(),
            page_boundary: bifrost_types::PageBoundary::Page,
            server_latency: std::time::Duration::ZERO,
            bytes_in: 0,
            checkpoint: bifrost_types::PageCheckpoint::Advance(cursor.clone()),
            coverage: barrier_coverage(),
            identity: None,
        });
        let completion = bifrost_types::InventoryEvent::Done(bifrost_types::InventoryCompletion {
            checkpoint: bifrost_types::PageCheckpoint::Advance(cursor),
            coverage: barrier_coverage(),
            end: bifrost_types::PartitionEnd::Exhausted,
            identity: None,
        });
        for event in [page, completion] {
            // A departed writer, so a walk that skipped the check would stop at
            // the barrier and answer `NoCursor` rather than hang on the writer.
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            drop(rx);
            let stream: bifrost_types::AccountStream<bifrost_types::InventoryEvent> =
                Box::pin(futures::stream::iter(vec![event]));
            let outcome = fusion_with_writer(tx)
                .run_stream(CursorScope::Account, stream)
                .await
                .expect("a contract violation is an outcome, not an engine error");
            let FusionOutcome::Terminated(error) = outcome else {
                panic!("a mislabelled checkpoint must terminate the walk: {outcome:?}");
            };
            assert_eq!(
                error.kind(),
                &bifrost_types::AccountErrorKind::Internal(
                    bifrost_types::InternalErrorKind::AccountContract
                )
            );
        }
    }
}
