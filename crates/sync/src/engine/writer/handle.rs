//! Typed client of the single account writer.

use super::*;

/// The only handle recovery code receives for durable state. It can request
/// reads and mutations, but cannot reach the consumer's store implementation.
#[derive(Debug, Clone)]
pub struct WriterHandle {
    pub(super) tx: mpsc::Sender<WriterRequest>,
    /// Shared by every clone, and by the writer task that `inbox` pairs it
    /// with.
    verdicts: Arc<Verdicts>,
    /// The attachment's publication ledger, where `ack` judges an
    /// acknowledgement against the establishment window at submission (see
    /// `AckRequest::admitted_whole`). `None` leaves that judgment to dispatch.
    coverage: Option<Arc<crate::cursor::PendingCoverage>>,
    /// The attachment's live cursor registry, handed to the paired writer
    /// task as its lifecycle-epoch source (see `Self::with_registry`).
    registry: Option<Arc<crate::cursor::CursorRegistry>>,
    /// Set only on the clone [`Self::bounded`] makes for a reattach's
    /// pre-cutover exchanges; `None` waits for every reply.
    bound: Option<ReplyBound>,
}

/// The per-exchange bound of a [`WriterHandle::bounded`] clone and the trip
/// shared by its clones: once one exchange overran, every later one on the
/// same handle fails at once, without being enqueued.
#[derive(Debug, Clone)]
struct ReplyBound {
    wait: std::time::Duration,
    stalled: Arc<std::sync::atomic::AtomicBool>,
}

/// The error an overrun (or tripped) bounded exchange answers.
pub(crate) fn writer_stall_error() -> Error {
    Error::CheckpointStore(
        "the account writer did not answer a reopen's request within the reopen step budget"
            .to_owned(),
    )
}

/// A dropped reattach's settlement (its `ReattachAbort`, or its
/// `ReattachCommit` past the cutover) that did not fit the writer queue when
/// the drop ran.
///
/// The settlement must reach the writer ahead of the next reattach's claiming
/// read. Otherwise that read adopts a row the cutover did not install - a
/// retired scope's cursor, or one the attempt claimed and then skipped - and
/// promotes it at its own commit, or takes over a row whose abort was about to
/// delete it. A spawned send cannot promise that: the next reattach can enqueue
/// first, and a send task that is cancelled or never runs (its runtime shut
/// down while the writer runs on another) loses the request while a gate would
/// report it delivered.
///
/// So the request itself is posted here synchronously, inside `Drop`, and is
/// at every instant either here or in the channel, never only inside a task:
/// a flush reserves channel capacity first and moves an entry under the lock
/// with the reserved permit. Three parties flush - a task spawned with the
/// post, every claiming read before it enqueues itself (it runs under the
/// reopen lock, so no later verdict can be posted behind its check), and the
/// writer, which serves an entry whenever its channel has nothing ready and
/// drains the rest before it exits. A verdict whose flusher never ran is
/// therefore still applied before the attachment ends. A later attempt takes
/// over an aborted attempt's row only when the abort's delete failed, and
/// only within the row's lifecycle (`ReattachClaim`).
#[derive(Debug, Default)]
pub(crate) struct Verdicts {
    queue: std::sync::Mutex<std::collections::VecDeque<WriterRequest>>,
    posted: tokio::sync::Notify,
}

impl Verdicts {
    fn post(&self, request: WriterRequest) {
        self.lock().push_back(request);
        self.posted.notify_one();
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, std::collections::VecDeque<WriterRequest>> {
        self.queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Wait for a post. A post with no waiter leaves a permit, so one made
    /// while the writer was busy is not missed.
    pub(crate) async fn posted(&self) {
        self.posted.notified().await;
    }

    /// The writer's own take, oldest first, once its channel has closed.
    pub(crate) fn take(&self) -> Option<WriterRequest> {
        self.lock().pop_front()
    }

    /// The writer's next request after a post woke it: a request already in
    /// the channel first, else the oldest posted verdict.
    ///
    /// The channel is checked under the mailbox lock, the same lock a flusher
    /// holds across its pop and send, so a verdict a flusher moves into the
    /// channel is never overtaken by a younger one popped here. A woken
    /// `recv` can also have answered `Pending` on its cooperative budget with
    /// requests still buffered, which this check catches too. Re-arms the
    /// wake while entries remain.
    pub(crate) fn next(&self, rx: &mut mpsc::Receiver<WriterRequest>) -> Option<WriterRequest> {
        let mut queue = self.lock();
        let request = match rx.try_recv() {
            Ok(request) => Some(request),
            Err(_) => queue.pop_front(),
        };
        if !queue.is_empty() {
            self.posted.notify_one();
        }
        request
    }

    /// Move every posted entry into the channel, in order. Stops when the
    /// channel closes: no later request can be enqueued either, and the
    /// writer drains what is left.
    async fn flush(&self, tx: &mpsc::Sender<WriterRequest>) {
        loop {
            if self.lock().is_empty() {
                return;
            }
            let Ok(permit) = tx.reserve().await else {
                return;
            };
            let mut queue = self.lock();
            let Some(request) = queue.pop_front() else {
                return;
            };
            permit.send(request);
        }
    }
}

/// The writer task's end of a [`WriterHandle`]: its receiver and the verdicts
/// its handles post. A bare receiver comes with an empty mailbox no handle
/// can post to.
pub(crate) struct WriterInbox {
    pub(super) rx: mpsc::Receiver<WriterRequest>,
    pub(super) exposure_writer: Option<mpsc::WeakSender<WriterRequest>>,
    pub(super) verdicts: Arc<Verdicts>,
    pub(super) registry: Option<Arc<crate::cursor::CursorRegistry>>,
}

impl From<mpsc::Receiver<WriterRequest>> for WriterInbox {
    fn from(rx: mpsc::Receiver<WriterRequest>) -> Self {
        Self {
            rx,
            exposure_writer: None,
            verdicts: Arc::default(),
            registry: None,
        }
    }
}

// Channel loss means the attachment writer is unavailable, never a store error.
// Preserve store errors from the inner reply so recovery can tell them apart.
// A second writer-error enum is unnecessary at this boundary: ShuttingDown is
// already the recovery callers' typed unavailable-writer branch. Lane helpers
// may tolerate it explicitly when no permission or durable progress is claimed.
impl WriterHandle {
    /// Accept a publication after its items are committed to the consumer store.
    /// Checkpoint and repair tokens use the same ordered writer endpoint.
    /// A position without lane authority is withheld with its admissible debt
    /// persisted.
    pub async fn ack(&self, token: crate::cursor::AckToken) -> Result<AckOutcome, Error> {
        // A rebaseline End's token is a change publication carrying its
        // settlement, so it takes the checkpoint path below.
        let Some(checkpoint) = token.checkpoint().cloned() else {
            return self
                .request(|done| WriterRequest::AcknowledgePublication {
                    publication: token,
                    done,
                })
                .await?
                .map(|()| AckOutcome::RepairAccepted);
        };
        let scope = match &checkpoint {
            Checkpoint::Change(cursor) => cursor.scope.clone(),
            Checkpoint::Backfill(checkpoint) => checkpoint.scope.clone(),
            _ => return Err(Error::AckRejected(AckRejection::UnsupportedCheckpoint)),
        };
        // Judged here, before the request queues behind other writer work:
        // the guarded check is the point the acknowledgement is ordered
        // against a delivery disturbance.
        let admitted_whole = self
            .coverage
            .as_ref()
            .is_some_and(|coverage| !coverage.establishment_void(&token));
        // The same point orders the acknowledgement against a departure for
        // live delivery gaps: submitted first, it certifies the live data
        // through it, so the departure finds nothing lost
        // (`cursor::delivery_gap`).
        if let Some(coverage) = &self.coverage {
            coverage.certify_live_submission(&token);
        }
        self.request(|done| {
            WriterRequest::Ack(AckRequest {
                scope,
                checkpoint,
                publication: token,
                admitted_whole,
                complete: Some(done),
            })
        })
        .await?
    }

    /// Start a standalone account writer for inventory and repair producers.
    /// Engine attachments create the same writer as a slot-owned worker.
    /// Await a successful `get_ledger` before issuing walk generations against
    /// a restored store. The first successful writer load seeds proof order.
    /// Drop every handle to drain the task, then await its join handle.
    #[must_use]
    pub fn spawn(
        account_id: AccountId,
        store: Arc<DynCheckpointStore>,
        control: SyncControl,
        capacity: usize,
    ) -> (Self, tokio::task::JoinHandle<()>) {
        let coverage = control.publication_ledger();
        let (tx, rx) = mpsc::channel(capacity.max(1));
        let handle = Self::new(tx).with_coverage(Arc::clone(&coverage));
        let task = tokio::spawn(ack_writer(
            account_id,
            store,
            control,
            coverage,
            handle.inbox(rx),
        ));
        (handle, task)
    }

    async fn request<T: Send>(
        &self,
        make: impl FnOnce(oneshot::Sender<Result<T, Error>>) -> WriterRequest,
    ) -> Result<Result<T, Error>, Error> {
        let (done, recv) = oneshot::channel();
        let request = make(done);
        self.within(Box::pin(async {
            self.tx
                .send(request)
                .await
                .map_err(|_| Error::ShuttingDown)?;
            recv.await.map_err(|_| Error::ShuttingDown)
        }))
        .await
    }

    /// A clone whose every exchange - queue admission, a claiming read's
    /// verdict flush, and the reply - is bounded by `wait`, for a reattach's
    /// pre-cutover requests under the reopen lock. An enterprise user whose
    /// checkpoint store hangs mid-reconnect expects a retry and then an
    /// error, not a frozen account, so an overrun answers
    /// [`writer_stall_error`] and trips the clone: every later exchange on it
    /// fails at once without being enqueued, so one stall costs the attempt
    /// one budget rather than one per scope.
    ///
    /// An abandoned request still runs. That is safe only for requests whose
    /// late landing the attempt's abort settles or that need no settlement:
    /// the claiming read, lineage loads, the attempt-scoped demand, confirm
    /// and selection staging, `prepare_topology` (its listing memory is
    /// what any aborted attempt leaves, and a late transition begin is
    /// refused once the attempt's guard ended it), and `activate_topology`
    /// (it writes children of the evidence installed when it lands, as any
    /// acknowledgement does, and moves no fence). The abort is ordered
    /// after an admitted request, since the writer serves its channel before
    /// posted verdicts. A request that moves a scope fence (a lineage begin,
    /// a classified restart) must never go through this handle: a fence the
    /// abandoned caller never adopted would supersede the scope's next
    /// owner. `run_establish` defers both on a reattach.
    pub(crate) fn bounded(&self, wait: std::time::Duration) -> Self {
        let mut bounded = self.clone();
        bounded.bound = Some(ReplyBound {
            wait,
            stalled: Arc::default(),
        });
        bounded
    }

    /// Whether this is a [`Self::bounded`] clone.
    pub(crate) fn is_bounded(&self) -> bool {
        self.bound.is_some()
    }

    /// Whether an exchange on this [`Self::bounded`] clone overran.
    pub(crate) fn stalled(&self) -> bool {
        self.bound
            .as_ref()
            .is_some_and(|bound| bound.stalled.load(std::sync::atomic::Ordering::SeqCst))
    }

    /// Boxed and type-erased, so the request futures built on it stay shallow
    /// enough for the engine's deepest spawned workers to prove `Send`.
    async fn within<'a, T>(
        &'a self,
        exchange: std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<T, Error>> + Send + 'a>,
        >,
    ) -> Result<T, Error> {
        let Some(bound) = &self.bound else {
            return exchange.await;
        };
        if bound.stalled.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(writer_stall_error());
        }
        match tokio::time::timeout(bound.wait, exchange).await {
            Ok(answer) => answer,
            Err(_) => {
                bound
                    .stalled
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                Err(writer_stall_error())
            }
        }
    }

    pub(crate) async fn record_barrier(
        &self,
        incident: crate::cursor::BarrierIncident,
        stamp: crate::cursor::coverage::WalkStamp,
    ) -> Result<Result<(), Error>, Error> {
        self.request(|done| WriterRequest::RecordBarrier {
            incident,
            stamp,
            done,
        })
        .await
    }

    pub(crate) async fn cross_waived_barriers(
        &self,
        report: bifrost_types::InventoryCoverageReport,
        generation: crate::cursor::WalkGeneration,
        stamp: crate::cursor::coverage::WalkStamp,
    ) -> Result<Result<bool, Error>, Error> {
        self.request(|done| WriterRequest::CrossWaivedBarriers {
            report,
            generation,
            stamp,
            done,
        })
        .await
    }

    /// Debt of a report with no claim behind it: no identity.
    pub(crate) async fn record_debt(
        &self,
        report: bifrost_types::InventoryCoverageReport,
        generation: crate::cursor::WalkGeneration,
    ) -> Result<Result<(), Error>, Error> {
        self.record_stamped_debt(crate::cursor::coverage::StampedReport::unidentified(
            report, generation,
        ))
        .await
    }

    /// Debt of a claim report, with its identity.
    pub(crate) async fn record_stamped_debt(
        &self,
        stamped: crate::cursor::coverage::StampedReport,
    ) -> Result<Result<(), Error>, Error> {
        self.request(|done| WriterRequest::RecordDebt { stamped, done })
            .await
    }

    pub(crate) async fn scope_barrier_blocked(&self, scope: CursorScope) -> Result<bool, Error> {
        self.request(|done| WriterRequest::ScopeBarrierBlocked { scope, done })
            .await?
    }

    pub(crate) async fn enqueue_discard(
        &self,
        request: crate::cursor::coverage::BackfillDiscard,
    ) -> Result<oneshot::Receiver<Result<crate::engine::writer::DiscardReply, Error>>, Error> {
        let (done, recv) = oneshot::channel();
        self.tx
            .send(WriterRequest::DiscardBackfillProgress { request, done })
            .await
            .map_err(|_| Error::ShuttingDown)?;
        Ok(recv)
    }

    pub(crate) async fn operator_decision(
        &self,
        key: bifrost_types::ObligationKey,
        decision: OperatorDecision,
    ) -> Result<bool, Error> {
        self.request(|done| WriterRequest::OperatorDecision {
            key,
            decision,
            done,
        })
        .await?
    }

    pub(crate) async fn discard_backfill_progress(
        &self,
        request: crate::cursor::coverage::BackfillDiscard,
    ) -> Result<Result<crate::engine::writer::DiscardReply, Error>, Error> {
        self.enqueue_discard(request)
            .await?
            .await
            .map_err(|_| Error::ShuttingDown)
    }

    /// Build the published backfill checkpoint helper for one consumer
    /// backfill attempt on `scope`, with the scope's resume position read in
    /// the same writer turn. The standalone counterpart of
    /// `SyncEngine::backfill_checkpoint_writer`, whose doc states the contract.
    /// The helper's `account_id` is this writer's account.
    ///
    /// The helper does not keep the writer alive: it holds a weak reference,
    /// so once every `WriterHandle` is dropped the writer drains and exits and
    /// the helper's writes answer `Error::ShuttingDown`. Keep a handle for as
    /// long as the helper is to be used.
    pub async fn backfill_checkpoint_writer(
        &self,
        scope: CursorScope,
    ) -> Result<
        (
            crate::backfill::BackfillCheckpointWriter,
            Option<BackfillCheckpoint>,
        ),
        Error,
    > {
        self.backfill_checkpoint_writer_until(scope, None).await
    }

    /// [`Self::backfill_checkpoint_writer`] whose helper also stops admitting
    /// writes once `cutoff` is cancelled. The engine door passes the account
    /// slot's shutdown token, cancelled synchronously when detach claims the
    /// slot.
    pub(crate) async fn backfill_checkpoint_writer_until(
        &self,
        scope: CursorScope,
        cutoff: Option<tokio_util::sync::CancellationToken>,
    ) -> Result<
        (
            crate::backfill::BackfillCheckpointWriter,
            Option<BackfillCheckpoint>,
        ),
        Error,
    > {
        let (permit, resume) = self.issue_backfill_permit(scope).await?;
        Ok((
            crate::backfill::BackfillCheckpointWriter::new(
                permit.account.clone(),
                crate::backfill::BackfillCheckpointTarget::attached(
                    WeakWriter {
                        tx: self.tx.downgrade(),
                        cutoff,
                    },
                    permit,
                ),
            ),
            resume,
        ))
    }

    /// Issue a permit for one consumer backfill attempt on `scope`, with the
    /// resume position read in the same writer turn.
    pub(crate) async fn issue_backfill_permit(
        &self,
        scope: CursorScope,
    ) -> Result<(super::BackfillPermit, Option<BackfillCheckpoint>), Error> {
        self.request(|done| WriterRequest::IssueBackfillPermit { scope, done })
            .await?
    }

    /// Persist consumer backfill progress under `permit`, without making a
    /// coverage claim. The published door is `BackfillCheckpointWriter`, which
    /// goes through `WeakWriter::persist_backfill`; this strong form is for
    /// tests that drive the writer directly.
    #[cfg(test)]
    pub(crate) async fn persist_backfill(
        &self,
        permit: super::BackfillPermit,
        checkpoint: BackfillCheckpoint,
    ) -> Result<crate::AckOutcome, Error> {
        self.request(|done| WriterRequest::PersistBackfill {
            permit,
            checkpoint,
            done,
        })
        .await?
    }

    pub(crate) fn publication_ledger(&self) -> Option<&crate::cursor::PendingCoverage> {
        self.coverage.as_deref()
    }

    pub(crate) async fn apply_repair(
        &self,
        resolutions: Vec<crate::repair::RepairResolution>,
        publication: Option<crate::repair::RepairPublication>,
    ) -> Result<usize, Error> {
        self.request(|done| WriterRequest::ApplyRepair {
            resolutions,
            publication,
            done,
        })
        .await?
    }

    pub(crate) fn closed() -> Self {
        let (tx, rx) = mpsc::channel(1);
        drop(rx);
        Self::new(tx)
    }

    pub(crate) fn new(tx: mpsc::Sender<WriterRequest>) -> Self {
        Self {
            tx,
            verdicts: Arc::default(),
            coverage: None,
            registry: None,
            bound: None,
        }
    }

    /// Give the paired writer task `registry`, the attachment's live cursor
    /// registry, as the source of each scope's current lifecycle epoch. A
    /// reattach commit pardons a provisional row only while its scope is still
    /// in the lifecycle the row was established under.
    #[must_use]
    pub(crate) fn with_registry(mut self, registry: Arc<crate::cursor::CursorRegistry>) -> Self {
        self.registry = Some(registry);
        self
    }

    /// Judge acknowledgements against `coverage`'s establishment windows when
    /// they are submitted. `coverage` must be the ledger the paired writer
    /// task serves.
    #[must_use]
    pub(crate) fn with_coverage(mut self, coverage: Arc<crate::cursor::PendingCoverage>) -> Self {
        self.coverage = Some(coverage);
        self
    }

    /// Pair `rx`, this handle's receiver, with the verdicts its clones post,
    /// for the writer task that serves both.
    pub(crate) fn inbox(&self, rx: mpsc::Receiver<WriterRequest>) -> WriterInbox {
        WriterInbox {
            rx,
            exposure_writer: Some(self.tx.downgrade()),
            verdicts: Arc::clone(&self.verdicts),
            registry: self.registry.clone(),
        }
    }

    pub(crate) async fn ensure_rebaseline_demand(
        &self,
        scope: CursorScope,
        fence: crate::cursor::ScopeFence,
        reason: crate::RebaselineReason,
        attempt: Option<crate::engine::ReattachAttempt>,
    ) -> Result<(), Error> {
        self.request(|done| WriterRequest::EnsureRebaselineDemand {
            scope,
            fence,
            reason,
            attempt,
            done,
        })
        .await?
    }

    pub(crate) async fn prepare_selection_resets(
        &self,
        attempt: crate::engine::ReattachAttempt,
        scopes: Vec<(CursorScope, crate::cursor::ScopeFence)>,
    ) -> Result<(), Error> {
        if scopes.is_empty() {
            return Ok(());
        }
        self.request(|done| WriterRequest::PrepareSelectionResets {
            attempt,
            scopes,
            done,
        })
        .await?
    }

    pub(crate) async fn prepare_topology(
        &self,
        transition: Option<u64>,
        evidence: &bifrost_types::TopologyEvidence,
    ) -> Result<Vec<CursorScope>, Error> {
        self.request(|done| WriterRequest::PrepareTopology {
            transition,
            listed: evidence.scopes().map(|(scope, _)| scope.clone()).collect(),
            done,
        })
        .await?
    }

    /// Through `request`, so a [`Self::bounded`] clone bounds it. A late
    /// landing needs no settlement: it adds children demands for whatever
    /// topology evidence is installed when it runs (none without an account
    /// demand), which is what any acknowledgement of that evidence writes
    /// first, and it moves no scope fence.
    pub(crate) async fn activate_topology(&self) -> Result<(), Error> {
        self.request(|done| WriterRequest::ActivateTopology { done })
            .await?
    }

    pub(crate) async fn deliver_rebaseline_end(
        &self,
        end: super::rebaseline::EndRequest,
    ) -> Result<super::rebaseline::EndDelivery, Error> {
        self.request(|done| WriterRequest::DeliverRebaselineEnd { end, done })
            .await?
    }

    pub(crate) async fn reevaluate_rebaseline(&self) -> Result<(), Error> {
        self.request(|done| WriterRequest::ReevaluateRebaseline { done })
            .await?
    }

    pub(crate) async fn ack_topology(
        &self,
        token: crate::delivery::TopologyToken,
        verdict: bifrost_types::TopologyVerdict,
    ) -> Result<crate::TopologyAckOutcome, Error> {
        let (done, recv) = oneshot::channel();
        self.tx
            .send(WriterRequest::AckTopology {
                token,
                verdict,
                done,
            })
            .await
            .map_err(|_| Error::ShuttingDown)?;
        recv.await.map_err(|_| Error::ShuttingDown)?
    }

    pub(crate) async fn record_restart_intent(
        &self,
        scope: CursorScope,
        fence: crate::cursor::ScopeFence,
    ) -> Result<(), Error> {
        self.request(|done| WriterRequest::RecordRestartIntent { scope, fence, done })
            .await?
    }

    /// Read authoritative debt, including reports retained after a store refusal.
    pub async fn get_ledger(&self) -> Result<crate::cursor::DebtLedger, Error> {
        let (done, recv) = oneshot::channel();
        self.tx
            .send(WriterRequest::GetLedger { done })
            .await
            .map_err(|_| Error::ShuttingDown)?;
        recv.await.map_err(|_| Error::ShuttingDown)?
    }

    #[cfg(test)]
    pub(crate) async fn get_backfill(
        &self,
        scope: CursorScope,
    ) -> Result<Option<BackfillCheckpoint>, Error> {
        Ok(self.read_backfill_lane(scope).await?.checkpoint)
    }

    pub(crate) async fn read_backfill_lane(
        &self,
        scope: CursorScope,
    ) -> Result<crate::LaneRead<BackfillCheckpoint>, Error> {
        let (done, recv) = oneshot::channel();
        self.tx
            .send(WriterRequest::GetBackfill { scope, done })
            .await
            .map_err(|_| Error::ShuttingDown)?;
        recv.await.map_err(|_| Error::ShuttingDown)?
    }

    /// Read a change position and its lane generation from one writer snapshot.
    /// Use that generation for positions derived from this read, including
    /// when the lane has no stored cursor.
    pub async fn read_change_lane(
        &self,
        scope: CursorScope,
    ) -> Result<crate::ChangeLaneRead, Error> {
        self.get_change_cursor_classified(scope, None)
            .await
            .map_err(super::ChangeRead::into_error)
    }

    pub(crate) async fn get_change_cursor(
        &self,
        scope: CursorScope,
        claim_for: Option<super::ReattachClaim>,
    ) -> Result<Option<ChangeCursor>, Error> {
        if claim_for.is_some() {
            self.verdicts.flush(&self.tx).await;
        }
        let (done, recv) = oneshot::channel();
        self.tx
            .send(WriterRequest::GetChangeCursor {
                scope,
                claim_for,
                done,
            })
            .await
            .map_err(|_| Error::ShuttingDown)?;
        recv.await.map_err(|_| Error::ShuttingDown)?
    }

    /// [`Self::get_change_cursor`], answering whether a failure is a refused
    /// purge of this scope's rows (see `ChangeRead`). A closed writer answers
    /// `Failed(ShuttingDown)`. A claiming read first moves every posted
    /// verdict into the queue ahead of itself (see `Verdicts`).
    pub(crate) async fn get_change_cursor_classified(
        &self,
        scope: CursorScope,
        claim_for: Option<super::ReattachClaim>,
    ) -> Result<crate::ChangeLaneRead, super::ChangeRead> {
        let (done, recv) = oneshot::channel();
        let request = WriterRequest::GetChangeCursorClassified {
            scope,
            claim_for,
            done,
        };
        self.within(Box::pin(async {
            if claim_for.is_some() {
                self.verdicts.flush(&self.tx).await;
            }
            self.tx
                .send(request)
                .await
                .map_err(|_| Error::ShuttingDown)?;
            recv.await.map_err(|_| Error::ShuttingDown)
        }))
        .await
        .map_err(super::ChangeRead::Failed)?
    }

    /// [`Self::persist_established_at`], unstamped.
    #[cfg(test)]
    pub(crate) async fn persist_established(&self, cursor: ChangeCursor) -> Result<(), Error> {
        let lane = self
            .get_change_cursor_classified(cursor.scope.clone(), None)
            .await
            .map_err(super::ChangeRead::into_error)?;
        self.persist_established_at(cursor, None, lane.generation)
            .await
    }

    /// Adopt a consumer's saved change receipts for `scope`; see
    /// `WriterRequest::AdoptSaved`. Attach only, before any producer exists.
    pub(crate) async fn adopt_saved(
        &self,
        scope: CursorScope,
        receipts: Vec<crate::cursor::AckToken>,
    ) -> Result<super::adopt::SavedAdoption, Error> {
        self.request(|done| WriterRequest::AdoptSaved {
            scope,
            receipts,
            done,
        })
        .await?
    }

    /// Whether any listed scope's stored change row is unreadable, read for
    /// the schema verdict only; see `WriterRequest::InspectChangeRows`.
    /// Attach preflight only, before any other request.
    pub(crate) async fn inspect_change_rows(
        &self,
        scopes: Vec<CursorScope>,
    ) -> Result<bool, Error> {
        self.request(|done| WriterRequest::InspectChangeRows { scopes, done })
            .await?
    }

    /// Sort the saved receipts of a scope this attach did not establish; see
    /// `WriterRequest::ClassifySaved`. Attach only. Writes nothing.
    pub(crate) async fn classify_saved(
        &self,
        scope: CursorScope,
        receipts: Vec<crate::cursor::AckToken>,
    ) -> Result<super::adopt::SavedClassification, Error> {
        self.request(|done| WriterRequest::ClassifySaved {
            scope,
            receipts,
            done,
        })
        .await?
    }

    /// Persist a live establishment's cursor. `stamp` is the walk it was
    /// established under (see `EstablishedStamp`); `None` only at initial
    /// attach. Tests only: the engine writes under a chain position.
    #[cfg(test)]
    pub(crate) async fn persist_established_at(
        &self,
        cursor: ChangeCursor,
        stamp: Option<super::EstablishedStamp>,
        generation: crate::LaneGeneration,
    ) -> Result<(), Error> {
        self.persist_established_under(cursor, stamp, generation, None)
            .await
    }

    /// Persist a live establishment's cursor (`stamp` as for the test-only
    /// `persist_established_at`), writing the row under `row_tag` when one
    /// is given: the depth-0 position of the chain the cursor's
    /// install starts (`cursor::chain`), so that chain descends from the row.
    pub(crate) async fn persist_established_under(
        &self,
        cursor: ChangeCursor,
        stamp: Option<super::EstablishedStamp>,
        generation: crate::LaneGeneration,
        row_tag: Option<crate::RowTag>,
    ) -> Result<(), Error> {
        let (done, recv) = oneshot::channel();
        self.tx
            .send(WriterRequest::PersistEstablished {
                cursor,
                stamp,
                generation,
                row_tag,
                done,
            })
            .await
            .map_err(|_| Error::ShuttingDown)?;
        recv.await.map_err(|_| Error::ShuttingDown)?
    }

    /// Routine cursor invalidation: drop the change cursor so the next
    /// establish re-runs, and PRESERVE backfill state.
    ///
    /// The completion marker is what stops the next attach from re-walking and
    /// re-hydrating the scope's entire history. Deleting it on every cursor
    /// invalidation - which is what `RestartScope` is - would make an ordinary
    /// recovery cost a full historical inventory pass for no schema reason.
    /// The naming exists so that choice is stated at the call site instead of
    /// riding on a bare boolean.
    ///
    /// The change row is condemned, durably: the reset owes it a change-lane
    /// purge mark before deleting, so a refused delete leaves a row every later
    /// read of this attachment or the next purges first instead of resuming.
    /// `Ok` means the row is gone AND the mark is released; a refused release
    /// write answers `Err`, so the caller keeps retrying the restart rather than
    /// establishing into a lane whose first read would fail on the same write.
    pub(crate) async fn reset_scope_for_restart(&self, scope: CursorScope) -> Result<(), Error> {
        self.reset_scope(scope, ScopeReset::Restart).await
    }

    /// A scope being taken out of service. Same delete as a restart, but no
    /// purge mark and nothing re-establishes afterwards; see
    /// [`ScopeReset::Disable`].
    pub(crate) async fn reset_scope_for_disable(&self, scope: CursorScope) -> Result<(), Error> {
        self.reset_scope(scope, ScopeReset::Disable).await
    }

    /// A provider-deleted scope (folder gone): drop the backfill rows too,
    /// completion marker included. Unlike a disable, the folder can come
    /// back under the same id, and a surviving completion marker would make
    /// the recreated incarnation skip its entire cold-start walk - the
    /// consumer plausibly purged its data on `Deleted`, so that is data
    /// invisibility, not a mere leak.
    pub(crate) async fn reset_scope_for_deletion(&self, scope: CursorScope) -> Result<(), Error> {
        self.reset_scope(scope, ScopeReset::Deletion).await
    }

    /// Schema recovery: drop every change cursor and backfill row of the
    /// account, completion markers included, keeping the debt ledger.
    ///
    /// Account-wide rather than per registered scope because the rows a schema
    /// bump must clear include scopes the registry does not name - a scope whose
    /// restart budget was exhausted, a disabled scope, one absent from this
    /// session's discovery, one whose deferred inventory has not finalized - and
    /// any surviving completion marker makes that scope's next establishment
    /// skip the inventory walk that re-mints its ids under the new encoding.
    pub(crate) async fn reset_account_for_schema_recovery(&self) -> Result<(), Error> {
        let (done, recv) = oneshot::channel();
        self.tx
            .send(WriterRequest::ResetAccountForSchemaRecovery { done })
            .await
            .map_err(|_| Error::ShuttingDown)?;
        recv.await.map_err(|_| Error::ShuttingDown)?
    }

    async fn reset_scope(&self, scope: CursorScope, kind: ScopeReset) -> Result<(), Error> {
        debug_assert!(
            !self.is_bounded(),
            "a scope reset moves a fence; see `bounded`"
        );
        let (done, recv) = oneshot::channel();
        self.tx
            .send(WriterRequest::ResetScope { scope, kind, done })
            .await
            .map_err(|_| Error::ShuttingDown)?;
        recv.await.map_err(|_| Error::ShuttingDown)?
    }

    pub(in crate::engine) fn weak_for_cutover(&self) -> WeakWriter {
        WeakWriter {
            tx: self.tx.downgrade(),
            cutoff: None,
        }
    }

    /// A dropped reattach's abort. See [`Self::settle_on_drop`].
    pub(crate) fn abort_reattach_on_drop(
        &self,
        attempt: crate::engine::ReattachAttempt,
        runtime: &tokio::runtime::Handle,
    ) {
        let (done, _ignored) = oneshot::channel();
        self.settle_on_drop(WriterRequest::ReattachAbort { attempt, done }, runtime);
    }

    /// A dropped committed reattach's commit. See [`Self::settle_on_drop`].
    pub(crate) fn commit_reattach_on_drop(
        &self,
        attempt: crate::engine::ReattachAttempt,
        admitted: HashSet<CursorScope>,
        runtime: &tokio::runtime::Handle,
    ) {
        self.settle_on_drop(WriterRequest::ReattachCommit { attempt, admitted }, runtime);
    }

    /// Enqueue a dropped reattach's settlement synchronously while the
    /// channel has room, so it lands ahead of anything a later attempt could
    /// enqueue. Otherwise it is posted to [`Verdicts`], which no later claiming
    /// read can overtake and the writer serves even if the spawned flush never
    /// runs.
    fn settle_on_drop(&self, request: WriterRequest, runtime: &tokio::runtime::Handle) {
        match self.tx.try_send(request) {
            Ok(()) | Err(mpsc::error::TrySendError::Closed(_)) => {}
            Err(mpsc::error::TrySendError::Full(request)) => {
                self.verdicts.post(request);
                let writer = self.clone();
                runtime.spawn(async move {
                    writer.verdicts.flush(&writer.tx).await;
                });
            }
        }
    }

    /// [`Self::reattach_insert_at`] for a scope never retired: its lifecycle
    /// epoch is still the registry's initial one.
    #[cfg(test)]
    pub(crate) async fn reattach_insert(
        &self,
        attempt: crate::engine::ReattachAttempt,
        cursor: ChangeCursor,
        lineage: Option<crate::cursor::LineageId>,
    ) -> Result<(), Error> {
        let lane = self
            .get_change_cursor_classified(cursor.scope.clone(), None)
            .await
            .map_err(super::ChangeRead::into_error)?;
        self.reattach_insert_at(
            attempt,
            crate::cursor::LifecycleEpoch::for_test(0),
            cursor,
            lineage,
            lane.generation,
            None,
        )
        .await
    }

    /// Make `cursor` durable as `attempt`'s provisional row, established
    /// under the scope's lifecycle `epoch`, born under `birth_tag` when one
    /// is given (see `WriterRequest::ReattachInsert`).
    pub(crate) async fn reattach_insert_at(
        &self,
        attempt: crate::engine::ReattachAttempt,
        epoch: crate::cursor::LifecycleEpoch,
        cursor: ChangeCursor,
        lineage: Option<crate::cursor::LineageId>,
        generation: crate::LaneGeneration,
        birth_tag: Option<crate::RowTag>,
    ) -> Result<(), Error> {
        let (done, recv) = oneshot::channel();
        self.tx
            .send(WriterRequest::ReattachInsert {
                generation,
                attempt,
                epoch,
                cursor,
                lineage,
                birth_tag,
                done,
            })
            .await
            .map_err(|_| Error::ShuttingDown)?;
        recv.await.map_err(|_| Error::ShuttingDown)?
    }

    /// The scope's durable lineage, read through the writer and mirrored.
    pub(crate) async fn load_lineage(
        &self,
        scope: CursorScope,
    ) -> Result<Option<crate::cursor::ScopeLineage>, Error> {
        self.request(|done| WriterRequest::LoadLineage { scope, done })
            .await?
    }

    /// Begin a new lineage of `scope` at `generation`, owned by a walk whose
    /// fence is `expected_fence`. Answers the lineage and the fence the walk
    /// continues under.
    pub(crate) async fn begin_lineage(
        &self,
        scope: CursorScope,
        generation: bifrost_types::IdentityGeneration,
        delete_change_cursor: bool,
        expected_fence: crate::cursor::ScopeFence,
        authority: Option<LineageAuthority>,
    ) -> Result<LineageStarted, BeginFailure> {
        debug_assert!(
            !self.is_bounded(),
            "a lineage begin moves a fence; see `bounded`"
        );
        let (done, recv) = oneshot::channel();
        self.tx
            .send(WriterRequest::BeginLineage {
                scope,
                generation,
                delete_change_cursor,
                expected_fence,
                authority,
                done,
            })
            .await
            .map_err(|_| Error::ShuttingDown)?;
        recv.await.map_err(|_| Error::ShuttingDown)?
    }

    pub(crate) async fn reattach_abort(&self, attempt: crate::engine::ReattachAttempt) -> bool {
        let (done, recv) = oneshot::channel();
        self.tx
            .send(WriterRequest::ReattachAbort { attempt, done })
            .await
            .is_ok()
            && recv.await.is_ok()
    }

    pub(crate) async fn reattach_commit(
        &self,
        attempt: crate::engine::ReattachAttempt,
        admitted: HashSet<CursorScope>,
    ) -> Result<(), Error> {
        self.tx
            .send(WriterRequest::ReattachCommit { attempt, admitted })
            .await
            .map_err(|_| Error::ShuttingDown)
    }

    /// See `WriterRequest::ReattachConfirm`. `Ok` only once the writer applied
    /// it.
    pub(crate) async fn reattach_confirm(
        &self,
        attempt: crate::engine::ReattachAttempt,
        scope: CursorScope,
    ) -> Result<(), Error> {
        let (done, recv) = oneshot::channel();
        let request = WriterRequest::ReattachConfirm {
            attempt,
            scope,
            done,
        };
        self.within(Box::pin(async {
            self.tx
                .send(request)
                .await
                .map_err(|_| Error::ShuttingDown)?;
            recv.await.map_err(|_| Error::ShuttingDown)
        }))
        .await
    }
}

/// The writer endpoint the published `BackfillCheckpointWriter` holds.
///
/// Weak, because the writer task exits only when every sender is gone and
/// detach waits for that exit: a strong sender in a helper the consumer forgot
/// to drop cost every detach and `remove_account` its full writer budget
/// against a healthy store, then an abort that forfeited accepted checkpoints.
/// An enterprise user removing an account expects it gone at once.
///
/// A write upgrades for the enqueue only and drops the strong sender before
/// awaiting the reply, so a persist future that is never polled again after
/// enqueueing does not pin the channel either. A write that passed the cutoff
/// check and won the enqueue is in the ordered queue ahead of channel close
/// and is served by the drain; one that lost answers `Error::ShuttingDown`.
/// Not lost either way. The one residue: a future suspended in a capacity wait
/// on a full queue still holds its strong sender until it is polled or
/// dropped, and nothing can act inside a future that is not polled.
#[derive(Debug, Clone)]
pub(crate) struct WeakWriter {
    tx: mpsc::WeakSender<WriterRequest>,
    cutoff: Option<tokio_util::sync::CancellationToken>,
}

impl WeakWriter {
    pub(in crate::engine) async fn activate_after_cutover(
        &self,
        slot: &crate::engine::AccountSlot,
    ) -> Result<(), Error> {
        tokio::select! {
            biased;
            () = slot.shutdown.cancelled() => Err(Error::ShuttingDown),
            result = tokio::time::timeout(
                slot.reopen_step_wait,
                self.cutover_request(slot, |done| WriterRequest::ActivateTopology { done }),
            ) => result.map_err(|_| writer_stall_error())??,
        }
    }

    pub(in crate::engine) async fn reset_after_cutover(
        &self,
        slot: &crate::engine::AccountSlot,
        scope: CursorScope,
        kind: ScopeReset,
    ) -> Result<Result<(), Error>, Error> {
        self.cutover_request(slot, |done| WriterRequest::ResetScope { scope, kind, done })
            .await
    }

    async fn cutover_request(
        &self,
        slot: &crate::engine::AccountSlot,
        make: impl FnOnce(oneshot::Sender<Result<(), Error>>) -> WriterRequest,
    ) -> Result<Result<(), Error>, Error> {
        let (done, recv) = oneshot::channel();
        {
            let tx = self.tx.upgrade().ok_or(Error::ShuttingDown)?;
            let permit = tokio::select! {
                biased;
                () = slot.shutdown.cancelled() => return Err(Error::ShuttingDown),
                permit = tx.reserve() => permit.map_err(|_| Error::ShuttingDown)?,
            };
            // Detach seals under this same lock. Only requests already sent
            // at the seal join the drain, and none holds a sender for its reply.
            let sealed = slot
                .cutover_sealed
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if *sealed {
                return Err(Error::ShuttingDown);
            }
            permit.send(make(done));
        }
        recv.await.map_err(|_| Error::ShuttingDown)
    }

    pub(crate) async fn persist_backfill(
        &self,
        permit: super::BackfillPermit,
        checkpoint: BackfillCheckpoint,
    ) -> Result<crate::AckOutcome, Error> {
        let cutoff = self.cutoff.clone().unwrap_or_default();
        if cutoff.is_cancelled() {
            return Err(Error::ShuttingDown);
        }
        let tx = self.tx.upgrade().ok_or(Error::ShuttingDown)?;
        let (done, recv) = oneshot::channel();
        let request = WriterRequest::PersistBackfill {
            permit,
            checkpoint,
            done,
        };
        tokio::select! {
            biased;
            () = cutoff.cancelled() => return Err(Error::ShuttingDown),
            sent = tx.send(request) => sent.map_err(|_| Error::ShuttingDown)?,
        }
        drop(tx);
        recv.await.map_err(|_| Error::ShuttingDown)?
    }
}

// The channel protocol remains crate-private. This conversion lets internal
// lifecycle wiring hand off its sender while producers keep a typed endpoint.
impl From<mpsc::Sender<WriterRequest>> for WriterHandle {
    fn from(tx: mpsc::Sender<WriterRequest>) -> Self {
        Self::new(tx)
    }
}
