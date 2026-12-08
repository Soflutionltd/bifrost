//! `Control` handle implementation.
//!
//! `crate::Control` is the consumer-facing trait. `SyncControl`
//! is the engine's concrete implementor: holds the boundary sender,
//! the priority watch sender, the bandwidth meters, and the
//! per-generation checkpoint signal.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::{Control, DurableCheckpointSet};
use bifrost_types::{AccountError, AccountId, Checkpoint, CursorScope, Partition, Priority};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::cancel::{Boundary, BoundaryRequest};
use crate::engine_errors::control_wait_ended;
#[cfg(test)]
use bifrost_types::{AccountErrorKind, Cause, StateCause};

/// Retained account run state, including the reason for a pause.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum EngineState {
    Running,
    Paused(crate::PauseReason),
    Stopping,
}

/// Concrete `Control` implementation.
///
/// Cloneable so the engine can hand out additional handles (e.g. one
/// per `account_changes_stream` subscription, sharing the same lifecycle).
#[derive(Clone)]
pub struct SyncControl {
    inner: Arc<SyncControlInner>,
    /// Set only on the clone [`SyncControl::admitted_by`] returns. Such a
    /// handle registers activity unconditionally, because a live
    /// [`SyncActivityGuard`] already keeps the account non-quiescent: the
    /// boundary check exists to keep NEW work out of a paused account, and the
    /// holder's own nested work is not new. Never set on a handle that leaves
    /// the crate or outlives the guard it was derived from.
    admitted: bool,
}

/// Control-boundary observation order, independent of coverage proof order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct CheckpointGeneration(u64);

/// Latest checkpoint snapshot carried by the `watch` channel. The
/// generation counter increments each time `pause` or
/// `checkpoint_now` is invoked. A waiter returns only after a
/// quiescence observation in its own generation, carrying the latest
/// durable checkpoint snapshot when one exists.
#[derive(Debug, Clone)]
struct CheckpointSnapshot {
    /// Generation at which this checkpoint was recorded.
    generation: CheckpointGeneration,
    /// The checkpoint itself, if any has been recorded yet.
    checkpoints: DurableCheckpointSet,
    /// No engine stream operation is active and every broadcast
    /// checkpoint has been consumer-acked.
    quiescent: bool,
}

/// Scope/partition identity for persisted checkpoint snapshots. Publication
/// supersession and outstanding acknowledgements belong to the coverage ledger.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum DurableStream {
    Change(CursorScope),
    Backfill(CursorScope, Partition),
    Unkeyed,
}

impl DurableStream {
    fn of(checkpoint: &Checkpoint) -> Self {
        match checkpoint {
            Checkpoint::Change(cursor) => Self::Change(cursor.scope.clone()),
            Checkpoint::Backfill(backfill) => {
                Self::Backfill(backfill.scope.clone(), backfill.partition.clone())
            }
            _ => Self::Unkeyed,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum WriterState {
    #[default]
    Idle,
    StoreCall {
        sequence: u64,
        started: tokio::time::Instant,
    },
    Exited,
}

struct SyncControlInner {
    account: AccountId,
    engine_state: std::sync::Mutex<Option<watch::Sender<EngineState>>>,
    engine_state_rx: watch::Receiver<EngineState>,
    control_events: std::sync::Mutex<Option<tokio::sync::broadcast::Sender<crate::AccountControl>>>,
    boundary: Boundary,
    /// Watch channel carrying the latest persisted checkpoint and the
    /// generation in which quiescence was observed.
    checkpoint_tx: watch::Sender<CheckpointSnapshot>,
    writer_state: watch::Sender<WriterState>,
    writer_step_budget: std::sync::OnceLock<std::time::Duration>,
    durable: std::sync::Mutex<HashMap<DurableStream, Checkpoint>>,
    /// Monotonic generation counter; bumped by `pause` /
    /// `checkpoint_now` AFTER their boundary request is in force (see
    /// `open_boundary_generation`), so every quiescence observation made
    /// in the new generation was made against a boundary that already
    /// refuses new work.
    generation: AtomicU64,
    active: AtomicU64,
    /// The per-account publication ledger: coverage claims, boundary
    /// registrations, supersession and retirement, in
    /// one place under one lock. At most one boundary per publication stream (a
    /// scope's changes stream, or one backfill partition of a scope).
    /// Every entry leaves through `release_acknowledged` (acked and
    /// durable), `retire_publication` (ack processed but not durable,
    /// or never delivered), or
    /// supersession by a newer broadcast in the same stream - so an
    /// unacked batch can never wedge boundary waiters indefinitely.
    publications: Arc<crate::cursor::PendingCoverage>,
    retirements: Arc<crate::cursor::retirements::LaneRetirements>,
    // Retained controls must not keep the writer or its store alive.
    exposure_writer:
        std::sync::OnceLock<tokio::sync::mpsc::WeakSender<crate::engine::writer::WriterRequest>>,
    retirement_store: std::sync::OnceLock<std::sync::Weak<crate::engine::writer::FencedStore>>,
    priority: watch::Sender<Priority>,
    bandwidth_cap: watch::Sender<Option<bifrost_types::BandwidthCap>>,
    bandwidth_observed: AtomicU64,
    bandwidth_cap_owner: bifrost_net_core::BandwidthCapOwner,
}

impl SyncControl {
    #[must_use]
    pub fn new(
        account: AccountId,
        boundary: Boundary,
        priority: watch::Sender<Priority>,
        bandwidth_cap: watch::Sender<Option<bifrost_types::BandwidthCap>>,
    ) -> Self {
        Self::new_with_publications(
            account,
            boundary,
            priority,
            bandwidth_cap,
            Arc::new(crate::cursor::PendingCoverage::new()),
        )
    }

    pub(crate) fn lane_retirements(&self) -> &Arc<crate::cursor::retirements::LaneRetirements> {
        &self.inner.retirements
    }

    pub(crate) fn bind_exposure_writer(
        &self,
        writer: tokio::sync::mpsc::WeakSender<crate::engine::writer::WriterRequest>,
    ) -> bool {
        // A standalone backfill helper can reuse an attachment's control.
        // Its writer never takes over the live drive's exposure epoch.
        self.inner.exposure_writer.set(writer).is_ok()
    }

    pub(crate) async fn arm_live_exposure(&self, scope: &CursorScope) -> Result<(), crate::Error> {
        if self.inner.publications.live_exposure_armed(scope) {
            return Ok(());
        }
        let Some(writer) = self.inner.exposure_writer.get() else {
            // Standalone controls have no checkpoint store or restart contract.
            return Ok(());
        };
        let writer = writer.upgrade().ok_or(crate::Error::ShuttingDown)?;
        let (done, reply) = tokio::sync::oneshot::channel();
        writer
            .send(crate::engine::writer::WriterRequest::ArmLiveExposure {
                scope: scope.clone(),
                done,
            })
            .await
            .map_err(|_| crate::Error::ShuttingDown)?;
        drop(writer);
        reply.await.map_err(|_| crate::Error::ShuttingDown)?
    }

    pub(crate) fn bind_retirement_store(&self, store: &Arc<crate::engine::writer::FencedStore>) {
        assert!(
            self.inner
                .retirement_store
                .set(Arc::downgrade(store))
                .is_ok()
        );
    }

    /// Retire `scopes` at ingress. A process exit before the retirement is
    /// durable leaves the old row, an accepted limit of the lifecycle feed
    /// (`reference/sync/stream.md`, "Multiplexer"). The engine adds no scope-identity check on
    /// resume, because the cursor already carries the only identity a
    /// provider exposes: IMAP keys every cursor by UIDVALIDITY, which a
    /// mailbox recreated under the same name changes, so its resume is
    /// rejected and restarted; JMAP, Graph and Gmail never reuse a folder id,
    /// so a recreated folder never meets the orphaned row; a DAV collection
    /// has no identity beyond its URL and sync token, and RFC 6578 has the
    /// server reject a token it did not issue for the collection. A lost
    /// classified restart is decided again by the provider's rejection of
    /// the same row; a row the provider accepts is valid by its judgment.
    pub(crate) async fn retire_at_ingress(
        &self,
        scopes: &[bifrost_types::CursorScope],
        lanes: &[crate::PurgeLane],
    ) -> Option<crate::RetirementOp> {
        let op = self.reserve_retirement(scopes, lanes, || {})?;
        self.start_retirement(op, scopes, lanes);
        Some(op)
    }

    pub(crate) fn admit_cursor_replacement(
        &self,
        scope: &bifrost_types::CursorScope,
    ) -> Result<crate::cursor::retirements::AdmittedLane<'_>, crate::Error> {
        self.lane_retirements().admit_replacement(scope, || {
            self.inner
                .retirement_store
                .get()
                .and_then(std::sync::Weak::upgrade)
                .is_some_and(|store| store.change_retirement_owed(scope))
        })
    }

    /// Hold lane admission across the classified cut. For a live cursor
    /// restart the caller already holds the registry write lock.
    pub(crate) fn reserve_classified_restart(
        &self,
        scope: &bifrost_types::CursorScope,
        cut: impl FnOnce(),
    ) -> Option<crate::RetirementOp> {
        self.reserve_retirement(
            std::slice::from_ref(scope),
            &[crate::PurgeLane::Change],
            || {
                self.raise_scope_fence(scope);
                cut();
            },
        )
    }

    fn reserve_retirement(
        &self,
        scopes: &[bifrost_types::CursorScope],
        lanes: &[crate::PurgeLane],
        cut: impl FnOnce(),
    ) -> Option<crate::RetirementOp> {
        // Known limit, accepted: registration is memory only, so a process
        // exit before the invalidation or the writer's fallback mark is
        // durable loses the retirement. No design at this layer closes it.
        // The lifecycle feed delivers `Deleted` with no replay position or
        // acknowledgement to withhold, so awaiting a durable write here only
        // moves the window (and froze the reader when it was tried). What the
        // next attachment finds: a classified restart is decided again only
        // if the provider rejects the old row again, and a deleted scope's
        // rows are orphaned (attach reads only scopes discovery names) until
        // a scope with the same id is discovered and resumes from them.
        // Closing those needs a replayable lifecycle feed whose position
        // advances only once this effect is durable, or scope-identity
        // validation on resume for providers with a reliable identity.
        if let Some(store) = self
            .inner
            .retirement_store
            .get()
            .and_then(std::sync::Weak::upgrade)
            && !scopes.is_empty()
        {
            return self
                .lane_retirements()
                .post_ingress(self, store.fence(), scopes, lanes, cut);
        }
        // A standalone control has no ingress store. Its caller owns the
        // synchronous registry cut and the legacy writer reset.
        cut();
        None
    }

    /// Register the retirement of `scopes` (every lane) atomically with
    /// `cut`, refusing before `cut` runs once detach has sealed retirement
    /// admission. `Err` when refused or when `cut` declined; `Ok(None)` for a
    /// standalone control with no ingress store, whose `cut` still ran.
    pub(crate) fn retire_in_cut(
        &self,
        scopes: &[bifrost_types::CursorScope],
        cut: impl FnOnce() -> bool,
    ) -> Result<Option<crate::RetirementOp>, ()> {
        let lanes = &crate::PurgeLane::ALL;
        match self
            .inner
            .retirement_store
            .get()
            .and_then(std::sync::Weak::upgrade)
        {
            Some(store) => self
                .lane_retirements()
                .post_ingress_if_open(self, store.fence(), scopes, lanes, cut)
                .map(Some)
                .ok_or(()),
            None => cut().then_some(None).ok_or(()),
        }
    }

    pub(crate) fn start_retirement(
        &self,
        op: crate::RetirementOp,
        scopes: &[bifrost_types::CursorScope],
        lanes: &[crate::PurgeLane],
    ) {
        if let Some(store) = self
            .inner
            .retirement_store
            .get()
            .and_then(std::sync::Weak::upgrade)
        {
            self.lane_retirements()
                .start_ingress(&store, &self.inner.account, op, scopes, lanes);
        }
    }

    pub(crate) fn publication_ledger(&self) -> Arc<crate::cursor::PendingCoverage> {
        Arc::clone(&self.inner.publications)
    }

    pub(crate) fn new_with_publications(
        account: AccountId,
        boundary: Boundary,
        priority: watch::Sender<Priority>,
        bandwidth_cap: watch::Sender<Option<bifrost_types::BandwidthCap>>,
        publications: Arc<crate::cursor::PendingCoverage>,
    ) -> Self {
        let (checkpoint_tx, _rx) = watch::channel(CheckpointSnapshot {
            generation: CheckpointGeneration(0),
            checkpoints: DurableCheckpointSet::default(),
            quiescent: true,
        });
        let (engine_state, engine_state_rx) = watch::channel(EngineState::Running);
        Self {
            inner: Arc::new(SyncControlInner {
                account,
                engine_state: std::sync::Mutex::new(Some(engine_state)),
                engine_state_rx,
                control_events: std::sync::Mutex::new(None),
                boundary,
                checkpoint_tx,
                writer_state: watch::Sender::new(WriterState::Idle),
                writer_step_budget: Default::default(),
                durable: std::sync::Mutex::new(HashMap::new()),
                generation: AtomicU64::new(0),
                active: AtomicU64::new(0),
                publications,
                retirements: Default::default(),
                exposure_writer: Default::default(),
                retirement_store: Default::default(),
                priority,
                bandwidth_cap,
                bandwidth_observed: AtomicU64::new(0),
                bandwidth_cap_owner: Default::default(),
            }),
            admitted: false,
        }
    }

    pub(crate) fn bind_control_events(
        &self,
        events: tokio::sync::broadcast::Sender<crate::AccountControl>,
    ) {
        let mut target = self
            .inner
            .control_events
            .lock()
            .expect("control events lock");
        if self.inner.boundary.snapshot() != BoundaryRequest::Stop {
            *target = Some(events);
        }
    }

    pub(crate) fn control_events(&self) -> tokio::sync::broadcast::Receiver<crate::AccountControl> {
        let events = self
            .inner
            .control_events
            .lock()
            .expect("control events lock");
        events.as_ref().map_or_else(
            || tokio::sync::broadcast::channel(1).1,
            tokio::sync::broadcast::Sender::subscribe,
        )
    }

    pub(crate) fn publish_control(&self, event: crate::AccountControl) {
        if let Some(events) = self
            .inner
            .control_events
            .lock()
            .expect("control events lock")
            .as_ref()
        {
            let _ = events.send(event);
        }
    }

    /// Latest recovery state, retained for consumers subscribing after an automatic pause.
    /// Detach publishes Stopping and closes this watch, even with surviving clones.
    pub fn engine_state(&self) -> watch::Receiver<EngineState> {
        let mut state = self.inner.engine_state_rx.clone();
        // Match Sender::subscribe: historical changes are already observed.
        state.borrow_and_update();
        state
    }

    pub(crate) fn engine_pause(&self, reason: crate::PauseReason) {
        let events = self
            .inner
            .control_events
            .lock()
            .expect("control events lock");
        if self.inner.boundary.snapshot() == BoundaryRequest::Stop {
            return;
        }
        self.inner
            .boundary
            .set_unless_stopped(BoundaryRequest::Pause);
        // A late subscriber needs the reason a corporate mailbox stopped syncing.
        if let Some(state) = self
            .inner
            .engine_state
            .lock()
            .expect("engine state lock")
            .as_ref()
        {
            state.send_replace(EngineState::Paused(reason));
        }
        if let Some(events) = events.as_ref() {
            let _ = events.send(crate::AccountControl::Pause(reason));
        }
    }

    pub(crate) fn stop(&self) {
        self.inner.bandwidth_cap_owner.revoke();
        let mut events = self
            .inner
            .control_events
            .lock()
            .expect("control events lock");
        self.inner.boundary.set(BoundaryRequest::Stop);
        if let Some(state) = self
            .inner
            .engine_state
            .lock()
            .expect("engine state lock")
            .take()
        {
            state.send_replace(EngineState::Stopping);
        }
        // Shared ownership is closable: retained controls and slot Arcs cannot
        // keep the detached account's consumer control stream alive.
        events.take();
    }

    /// Apply the priority alone, its watch borrow held through the setter, so
    /// a concurrent `send_replace` waits for it and then wakes the control
    /// applier, which reads the newer value.
    pub(crate) fn apply_priority_to(&self, account: &dyn bifrost_types::Account) {
        let priority = self.inner.priority.borrow();
        account.set_priority(*priority);
    }

    /// A handle for work nested inside `held`, whose own activity
    /// registrations succeed whatever the boundary reads.
    ///
    /// A repair that holds one registration from before its first mutation
    /// through its last has already been admitted; the establishment it runs
    /// registers activity of its own (`run_establish`, and the inventory walk
    /// under it). Those nested registrations must not be re-judged against the
    /// boundary: a pause landing mid-repair flips it to `Pause`, the nested
    /// registration would be refused, and the repair would strand exactly the
    /// half-done state holding the registration was meant to prevent. The pause
    /// still waits for the repair, because `held` is still counted.
    #[must_use]
    pub(crate) fn admitted_by(&self, held: &SyncActivityGuard) -> Self {
        debug_assert!(
            Arc::ptr_eq(&self.inner, &held.control.inner),
            "an activity guard admits nested work only on its own control"
        );
        Self {
            inner: Arc::clone(&self.inner),
            admitted: true,
        }
    }

    /// Engine-side hook called after the checkpoint store accepts a
    /// consumer ack. Removes the matching outstanding broadcast and
    /// refreshes the latest durable snapshot.
    ///
    /// Value-identified form, for a caller that holds only a
    /// checkpoint. The writer releases by publication identity:
    /// equal checkpoint VALUES legitimately describe different
    /// publications, so a value search can release a boundary that
    /// belongs to a different, still in-flight broadcast.
    ///
    /// Documented foot-gun, kept on purpose, and unreachable from every engine
    /// path by design. An audit finding it unused has found the intended state,
    /// not dead code; it is published and so not removable. Same standing as
    /// [`crate::cursor::PendingCoverage::claim`].
    ///
    /// Answers whether it announced. On a control an attachment owns (one the
    /// engine bound to its checkpoint store) the value form carries lane
    /// authority, as every writer announcement does: `lane_generation` names
    /// the lane incarnation the checkpoint was written under, `None` is
    /// refused (a position with no lane generation is never written or
    /// announced by any writer).
    ///
    /// The bound form runs as one turn of the account's writer, so no writer
    /// row mutation (nor the in-memory forget some of them make ahead of their
    /// first await) interleaves between its read and its announcement; read
    /// on the caller's task, a replacement, compaction or delete landing in
    /// between was forgotten from the snapshot and then put back. In that
    /// turn it announces only when the lane is admitted by the retirement
    /// registry (held through the announcement), the writer's ledger owes the
    /// lane no purge or retirement, a change row is not provisional, and the
    /// store answers that generation AND exactly this checkpoint as the lane's
    /// row: for a backfill lane the row the store selects, so a surviving
    /// sibling partition the store does not select is refused, an
    /// under-report. A backfill row is refused, too, while any discard request
    /// for its scope stands, current or stale. A change row is refused while
    /// its scope is out of service (`Self::condemn_change_exposure`), until an
    /// establishment installs it again. A retired lane, one being
    /// retired, a store that cannot answer, a writer that cannot load its
    /// ledger, or an attachment that has ended refuses. What the value form
    /// still cannot close: the value release can match a different
    /// outstanding broadcast whose checkpoint is equal. An attached consumer
    /// that holds the token should acknowledge through `SyncEngine::ack`
    /// instead. Like `SyncEngine::ack`, it waits on the writer, so it must not
    /// be called from inside a `CheckpointStore` method of the same
    /// attachment. A standalone control (never bound to a store) has no lanes
    /// to retire and announces unchecked, `lane_generation` ignored.
    pub async fn record_checkpoint(
        &self,
        checkpoint: Checkpoint,
        lane_generation: Option<crate::LaneGeneration>,
    ) -> bool {
        let Some(bound) = self.inner.retirement_store.get() else {
            self.announce_and_release(checkpoint);
            return true;
        };
        let (Some(_store), Some(expected)) = (bound.upgrade(), lane_generation) else {
            return false;
        };
        let Some(writer) = self
            .inner
            .exposure_writer
            .get()
            .and_then(tokio::sync::mpsc::WeakSender::upgrade)
        else {
            return false;
        };
        let (done, reply) = tokio::sync::oneshot::channel();
        let sent = writer
            .send(crate::engine::writer::WriterRequest::RecordCheckpoint {
                checkpoint,
                lane_generation: expected,
                done,
            })
            .await;
        drop(writer);
        sent.is_ok() && reply.await.unwrap_or(false)
    }

    /// The bound value form's announcement and release, inside the writer
    /// turn that checked the row (see [`Self::record_checkpoint`]). Answers
    /// whether it announced; nothing is released when it did not.
    pub(crate) fn announce_value_checkpoint(
        &self,
        checkpoint: Checkpoint,
        admission: &crate::cursor::retirements::LaneAdmission,
        scope: &CursorScope,
    ) -> bool {
        {
            // Announced under the registry lock, as the writer announces.
            let Ok(_admitted) = self.lane_retirements().validate(scope, admission) else {
                return false;
            };
            if !self.announce_durable_admitted(
                checkpoint.clone(),
                crate::cursor::coverage::BackfillAnnounce::Unproven,
            ) {
                return false;
            }
        }
        // Released after it, as the writer releases.
        self.inner.publications.acknowledge_checkpoint(&checkpoint);
        self.publish_boundary_progress();
        true
    }

    fn announce_and_release(&self, checkpoint: Checkpoint) {
        let released = checkpoint.clone();
        // Unchecked, as documented: a standalone control has no store whose
        // rows the snapshot must track.
        self.insert_durable(checkpoint);
        self.inner.publications.acknowledge_checkpoint(&released);
        self.publish_boundary_progress();
    }

    /// Release the exact acknowledged publication and wake boundary waiters.
    /// The writer publishes any current committed snapshot before this release.
    /// A replay leaves the snapshot as it was.
    pub(crate) fn release_acknowledged(&self, publication: crate::cursor::AckToken) {
        self.inner.publications.acknowledge_publication(publication);
        self.publish_boundary_progress();
    }

    /// Record a committed write as its lane's durable snapshot.
    ///
    /// The lane snapshot is the latest COMMITTED acknowledgement write in
    /// writer order, with no comparison of publication tokens. The writer is
    /// serial and the store overwrites a lane's row on every committed write,
    /// so an older acknowledgement that really wrote (a superseded
    /// publication's folded boundary) is what the store now holds; keeping a
    /// "newer" token's checkpoint instead reported a row the store no longer
    /// had. A prior attachment's receipt never writes a position, so it never
    /// arrives here.
    ///
    /// Only the checkpoints field is written, so this never races a
    /// quiescence publication into an older generation or flag.
    ///
    /// A backfill row is refused while a current discard request condemns
    /// its scope's rows (`PendingCoverage::admit_backfill_announce`): the
    /// engine has already decided to delete them, and `pause` withholds a row
    /// condemned to a later delete as it withholds one already gone. Answers
    /// whether the row was announced.
    pub(crate) fn announce_durable(&self, checkpoint: Checkpoint) -> bool {
        self.announce_durable_admitted(
            checkpoint,
            crate::cursor::coverage::BackfillAnnounce::Earned(None),
        )
    }

    /// [`Self::announce_durable`] for a committed acknowledgement of
    /// `publication`: a backfill row of a walk a scope fence raised since has
    /// outdated is refused while that raise's stale discard request stands.
    pub(crate) fn announce_acknowledged(
        &self,
        checkpoint: Checkpoint,
        publication: &crate::cursor::AckToken,
    ) -> bool {
        self.announce_durable_admitted(
            checkpoint,
            crate::cursor::coverage::BackfillAnnounce::Earned(Some(publication)),
        )
    }

    fn announce_durable_admitted(
        &self,
        checkpoint: Checkpoint,
        rule: crate::cursor::coverage::BackfillAnnounce<'_>,
    ) -> bool {
        if let Checkpoint::Backfill(row) = &checkpoint {
            let scope = row.scope.clone();
            return self
                .inner
                .publications
                .admit_backfill_announce(&scope, rule, || {
                    self.insert_durable(checkpoint);
                })
                .is_some();
        }
        if let Checkpoint::Change(cursor) = &checkpoint {
            // A scope taken out of service withholds its change row from
            // every door, the token acknowledgement included: a write that
            // committed after the cut is answered durable but not announced.
            let scope = cursor.scope.clone();
            return self
                .inner
                .publications
                .admit_change_announce(&scope, || self.insert_durable(checkpoint))
                .is_some();
        }
        self.insert_durable(checkpoint);
        true
    }

    fn insert_durable(&self, checkpoint: Checkpoint) {
        let mut durable = self
            .inner
            .durable
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        durable.insert(DurableStream::of(&checkpoint), checkpoint);
        let checkpoints = DurableCheckpointSet::new(durable.values().cloned().collect());
        // Sent under the map lock, so two announcers cannot publish their
        // views out of order.
        self.inner
            .checkpoint_tx
            .send_modify(|snapshot| snapshot.checkpoints = checkpoints);
    }

    /// Drop `scope`'s backfill lanes, and its change lane when `change_lane`,
    /// from the durable snapshot: a lineage begin is about to delete those
    /// rows.
    ///
    /// Called before the begin's store write, not after it. A pause can find
    /// the account quiescent while the write is in flight (the begin retired
    /// the scope's publications, and its requester may have gone), and
    /// reporting a row the transaction deletes is the wrong direction. A begin
    /// whose write then fails leaves a surviving row omitted until its lane's
    /// next committed acknowledgement: an under-report makes a consumer
    /// resynchronise more, never trust progress that is gone.
    pub(crate) fn forget_scope_durable(&self, scope: &CursorScope, change_lane: bool) {
        self.forget_durable(|stream, _| match stream {
            DurableStream::Change(lane) => change_lane && lane == scope,
            DurableStream::Backfill(lane, _) => lane == scope,
            DurableStream::Unkeyed => false,
        });
    }

    /// Drop the lanes of `scope` the writer is about to delete or overwrite
    /// outside the acknowledgement path: its change lane when `change`, its
    /// backfill lanes when `backfill`.
    ///
    /// `pause` promises only rows the store still holds. A row-deleting or
    /// row-replacing writer path calls this before its store await, for the
    /// reason `forget_scope_durable` gives: an under-report costs a consumer a
    /// resynchronisation, an over-report hands it progress that is gone.
    pub(crate) fn forget_lanes_durable(&self, scope: &CursorScope, change: bool, backfill: bool) {
        self.forget_durable(|stream, _| match stream {
            DurableStream::Change(lane) => change && lane == scope,
            DurableStream::Backfill(lane, _) => backfill && lane == scope,
            DurableStream::Unkeyed => false,
        });
    }

    /// The forget a coverage ledger's loss recording runs: drop a scope's
    /// backfill lanes. Holds the control weakly, since the control already
    /// owns the ledger.
    pub(crate) fn backfill_snapshot_forgetter(
        &self,
    ) -> crate::cursor::coverage::BackfillSnapshotForget {
        let inner = Arc::downgrade(&self.inner);
        Box::new(move |scope| {
            if let Some(inner) = inner.upgrade() {
                let control = Self {
                    inner,
                    admitted: false,
                };
                control.forget_lanes_durable(scope, false, true);
            }
        })
    }

    /// Drop every lane: an account schema clear deletes, or may have deleted,
    /// every row the snapshot names.
    pub(crate) fn forget_all_durable(&self) {
        self.forget_durable(|_, _| true);
    }

    /// Drop every lane a write of `written` replaces or compacts away: the
    /// change lane of its scope, or the backfill row of its partition together
    /// with every snapshot row of the scope the store compacts in the same
    /// write (`backfill_checkpoint_compacts`, the predicate the store itself
    /// must apply). Called by the writer's store door before every checkpoint
    /// write, acknowledgement or not; a committed acknowledgement announces
    /// its own row again afterwards.
    pub(crate) fn forget_overwritten(&self, written: &Checkpoint) {
        self.forget_durable(|stream, held| match (written, stream, held) {
            (Checkpoint::Change(cursor), DurableStream::Change(scope), _) => &cursor.scope == scope,
            (
                Checkpoint::Backfill(candidate),
                DurableStream::Backfill(scope, partition),
                Checkpoint::Backfill(stored),
            ) => {
                &candidate.scope == scope
                    && (&candidate.partition == partition
                        || crate::cursor::store::backfill_checkpoint_compacts(candidate, stored))
            }
            _ => false,
        });
    }

    fn forget_durable(&self, forget: impl Fn(&DurableStream, &Checkpoint) -> bool) {
        let mut durable = self
            .inner
            .durable
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let before = durable.len();
        durable.retain(|stream, held| !forget(stream, held));
        if durable.len() == before {
            return;
        }
        let checkpoints = DurableCheckpointSet::new(durable.values().cloned().collect());
        // Under the map lock, as in `announce_durable`.
        self.inner
            .checkpoint_tx
            .send_modify(|snapshot| snapshot.checkpoints = checkpoints);
    }

    /// Register a protocol operation that may broadcast work. The
    /// increment-then-boundary-check closes the pause race: either the
    /// pause observes this activity, or this method observes the
    /// pause and drops the guard before any work starts.
    #[must_use]
    pub(crate) fn begin_activity(&self) -> Option<SyncActivityGuard> {
        self.inner.active.fetch_add(1, Ordering::SeqCst);
        if self.admitted || matches!(self.inner.boundary.snapshot(), BoundaryRequest::Run) {
            Some(SyncActivityGuard {
                control: self.clone(),
            })
        } else {
            self.end_activity();
            None
        }
    }

    /// Test shorthand for a boundary registration with no coverage
    /// claim. Production paths use `publish_checkpoint_if_fence`, so a
    /// publication cannot exist with only one of its halves.
    #[cfg(test)]
    pub(crate) fn expect_checkpoint(&self, checkpoint: Checkpoint) -> crate::cursor::AckToken {
        self.publish_checkpoint_without_report(checkpoint)
    }

    /// Atomically create both halves of a checkpoint publication (the coverage
    /// claim and the boundary registration), only if the scope's fence still
    /// equals `expected_fence`, compared atomically with the mint.
    ///
    /// Called BEFORE broadcasting the batch. Quiescence cannot satisfy
    /// a boundary waiter until a matching consumer ack reaches
    /// `release_acknowledged`, or the broadcast is retired as never-acked.
    /// A newer broadcast in the same LANE supersedes the older one and
    /// folds its claim in, so the set is bounded by the account's scope
    /// and partition count rather than by how many batches a consumer
    /// left unacked: a consumer that persists several batches and acks
    /// only the last checkpoint still reaches a safe boundary.
    ///
    /// A refusal mints nothing and hands the claim back; the producer must not
    /// broadcast, and owes the writer the claim's debt
    /// (`inventory_walk::record_refused_debt`).
    ///
    /// `walk_watermark` is a backfill walk's starting undelivered watermark,
    /// stamped into the receipt so the ack writer can tell whether the walk
    /// is still whole when the page is acknowledged; `None` elsewhere.
    /// `chain` is a change position's place in its row ancestry
    /// (`cursor::chain`), carried on the receipt; `None` elsewhere.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn publish_checkpoint_if_fence_at(
        &self,
        checkpoint: Checkpoint,
        claim: crate::cursor::CoverageClaim,
        expected_fence: crate::cursor::ScopeFence,
        lineage: &crate::cursor::coverage::LineageClaim,
        walk_watermark: Option<crate::cursor::UndeliveredMark>,
        terminal: bool,
        chain: Option<crate::cursor::ChainPosition>,
    ) -> Result<crate::cursor::AckToken, crate::cursor::CoverageClaim> {
        self.inner.publications.register_if_fence_at(
            checkpoint,
            claim,
            expected_fence,
            walk_watermark,
            lineage,
            terminal,
            chain,
        )
    }

    /// [`Self::publish_checkpoint_if_fence_at`] with no chain position, for
    /// tests that stage a fenced publication directly.
    #[cfg(test)]
    pub(crate) fn publish_checkpoint_if_fence(
        &self,
        checkpoint: Checkpoint,
        claim: crate::cursor::CoverageClaim,
        expected_fence: crate::cursor::ScopeFence,
        lineage: &crate::cursor::coverage::LineageClaim,
        walk_watermark: Option<crate::cursor::UndeliveredMark>,
        terminal: bool,
    ) -> Result<crate::cursor::AckToken, crate::cursor::CoverageClaim> {
        self.publish_checkpoint_if_fence_at(
            checkpoint,
            claim,
            expected_fence,
            lineage,
            walk_watermark,
            terminal,
            None,
        )
    }

    /// The completion-marker flavour of [`Self::publish_checkpoint_if_fence_at`]:
    /// the walk's undelivered watermark is stamped into the receipt so the ack
    /// writer can ask again, at acknowledgement time, whether the walk this
    /// marker concludes is still whole. The marker's claim is empty, so a
    /// refusal carries no debt.
    pub(crate) fn publish_walk_marker_if_fence(
        &self,
        checkpoint: Checkpoint,
        walk_watermark: crate::cursor::UndeliveredMark,
        expected_fence: crate::cursor::ScopeFence,
        lane_generation: Option<crate::LaneGeneration>,
    ) -> Result<crate::cursor::AckToken, crate::cursor::CoverageClaim> {
        self.inner.publications.register_if_fence(
            checkpoint,
            crate::cursor::CoverageClaim {
                lane_generation,
                reports: Default::default(),
                generation: crate::cursor::PendingCoverage::initial_generation(),
            },
            expected_fence,
            Some(walk_watermark),
            &crate::cursor::coverage::LineageClaim::Current,
            false,
        )
    }

    /// Revoke every fence-guarded producer of `scope`, now. See
    /// `multiplexer::retire_deleted_scope`.
    pub(crate) fn raise_scope_fence(&self, scope: &bifrost_types::CursorScope) {
        self.inner.publications.raise_scope_fence(scope);
    }

    /// The cut of a scope taken out of service (a quarantine, or a scope a
    /// reattach swap drops into its tail disable): raise its fence, withdraw
    /// its change row from the pause snapshot and refuse every later change-row
    /// announcement until an establishment installs the scope again. A disable
    /// owes no purge mark, deliberately, so a row whose delete fails stays on
    /// disk resumable on rediscovery; what an enterprise user expects is that
    /// a folder no longer syncing reports no resume position for it until it
    /// is back in service with a position the engine accepted. Called under
    /// the registry write lock that also deletes the scope's cursor.
    pub(crate) fn condemn_change_exposure(&self, scope: &bifrost_types::CursorScope) {
        self.inner.publications.condemn_change_exposure(scope, || {
            self.forget_lanes_durable(scope, true, false);
        });
    }

    /// See [`crate::cursor::PendingCoverage::lift_change_embargo`].
    pub(crate) fn lift_change_embargo(&self, scope: &bifrost_types::CursorScope) {
        self.inner.publications.lift_change_embargo(scope);
    }

    /// A live change publication: report-less, and admitted only while the
    /// drive's fence still holds and the scope's lineage names the generation
    /// the drive announces. A refusal mints nothing.
    pub(crate) fn publish_live_checkpoint(
        &self,
        checkpoint: Checkpoint,
        expected_fence: crate::cursor::ScopeFence,
        lineage: &crate::cursor::coverage::LineageClaim,
        lane_generation: Option<crate::LaneGeneration>,
        chain: Option<crate::cursor::ChainPosition>,
    ) -> Option<crate::cursor::AckToken> {
        let generation = self.inner.publications.next_generation();
        self.inner
            .publications
            .register_if_fence_at(
                checkpoint,
                crate::cursor::CoverageClaim {
                    lane_generation,
                    reports: Default::default(),
                    generation,
                },
                expected_fence,
                None,
                lineage,
                false,
                chain,
            )
            .ok()
    }

    /// An unconditional report-less registration, for tests that stage a live
    /// publication without a drive. Production live publications go through
    /// [`Self::publish_live_checkpoint`].
    #[cfg(test)]
    pub(crate) fn publish_checkpoint_without_report(
        &self,
        checkpoint: Checkpoint,
    ) -> crate::cursor::AckToken {
        self.publish_checkpoint_with_test_generation(checkpoint, None)
    }

    #[cfg(test)]
    pub(crate) fn publish_checkpoint_with_test_generation(
        &self,
        checkpoint: Checkpoint,
        lane_generation: Option<crate::LaneGeneration>,
    ) -> crate::cursor::AckToken {
        // A report-less publication still takes its generation from the
        // coverage owner, never from a bare integer.
        let generation = self.inner.publications.next_generation();
        self.inner.publications.register(
            checkpoint,
            crate::cursor::CoverageClaim {
                lane_generation,
                reports: Default::default(),
                generation,
            },
        )
    }

    /// Engine-side hook for a broadcast that will never produce a
    /// durable checkpoint: the checkpoint store rejected the ack, or
    /// the batch reached no real subscriber so no ack is coming.
    ///
    /// The batch is no longer in flight either way, so it must stop
    /// gating boundary waiters - leaving it pending would wedge every
    /// later `pause` / `checkpoint_now` on this account for the rest
    /// of the process. The durable snapshot is deliberately NOT
    /// advanced, because nothing new became durable; a consumer whose
    /// ack failed learns that from `ack`'s own `Result`.
    ///
    /// Identified by PUBLICATION for the same reason acknowledgement
    /// is: two publications can carry equal checkpoint values, and a
    /// value search would retire the wrong one - releasing a boundary
    /// still in flight, and taking its coverage claim with it.
    pub(crate) fn retire_publication(&self, publication: crate::cursor::AckToken) {
        self.inner.publications.retire_publication(publication);
        let generation = CheckpointGeneration(self.inner.generation.load(Ordering::SeqCst));
        self.publish_quiescence(generation);
    }

    /// Republish quiescence after an acknowledgement or writer retirement.
    pub(crate) fn publish_boundary_progress(&self) {
        let generation = CheckpointGeneration(self.inner.generation.load(Ordering::SeqCst));
        self.publish_quiescence(generation);
    }

    /// Engine-side hook: bandwidth meter feeds observed throughput.
    pub fn observe_bandwidth(&self, bps: u64) {
        self.inner.bandwidth_observed.store(bps, Ordering::Relaxed);
    }

    /// Apply the latest policy while holding the control snapshot stable.
    pub(crate) fn apply_bandwidth_budget(&self, budget: &bifrost_net_core::BandwidthBudget) {
        self.apply_bandwidth_cap(|cap| budget.set_cap(cap.map(bifrost_types::BandwidthCap::get)));
    }

    pub(crate) fn apply_bandwidth_cap_to(&self, account: &dyn bifrost_types::Account) {
        self.apply_bandwidth_cap(|cap| account.set_bandwidth_cap(cap));
    }

    /// Keep control updates ordered with a replacement account's setter.
    pub(crate) fn apply_bandwidth_cap(
        &self,
        setter: impl FnOnce(Option<bifrost_types::BandwidthCap>),
    ) {
        let cap = self.inner.bandwidth_cap.borrow();
        self.inner.bandwidth_cap_owner.apply(|| setter(*cap));
    }

    /// Read the configured cap. `None` when no cap is set.
    #[must_use]
    pub fn bandwidth_cap_snapshot(&self) -> Option<bifrost_types::BandwidthCap> {
        *self.inner.bandwidth_cap.borrow()
    }

    /// Latest requested priority.
    #[must_use]
    pub fn priority_snapshot(&self) -> Priority {
        *self.inner.priority.borrow()
    }

    /// Account id this control governs. Exposed for tracing spans.
    #[must_use]
    pub fn account(&self) -> &AccountId {
        &self.inner.account
    }

    /// Test-only view of the announced durable snapshot, i.e. exactly what a
    /// `pause` / `checkpoint_now` waiter would be handed right now.
    #[cfg(test)]
    pub(crate) fn durable_snapshot(&self) -> DurableCheckpointSet {
        self.inner.checkpoint_tx.borrow().checkpoints.clone()
    }

    /// Drive admission watches the same boundary that activity registration
    /// checks, so a pause can cancel a queued scheduler request.
    pub(crate) fn drive_boundary(&self) -> crate::cancel::BoundaryView {
        self.inner.boundary.subscribe()
    }

    pub(crate) async fn wait_until_running(&self, shutdown: &CancellationToken) -> bool {
        let mut boundary = self.inner.boundary.subscribe();
        loop {
            match boundary.peek() {
                BoundaryRequest::Run => return true,
                BoundaryRequest::Stop => return false,
                BoundaryRequest::Pause | BoundaryRequest::CheckpointNow => {}
            }
            tokio::select! {
                () = shutdown.cancelled() => return false,
                changed = boundary.changed() => {
                    if changed.is_none() {
                        return false;
                    }
                }
            }
        }
    }

    pub(crate) fn writer_state(&self) -> watch::Sender<WriterState> {
        self.inner.writer_state.clone()
    }

    pub(crate) fn set_writer_step_budget(&self, budget: std::time::Duration) {
        self.inner
            .writer_step_budget
            .set(budget)
            .expect("writer step budget set once");
    }

    fn is_quiescent(&self) -> bool {
        if self.inner.active.load(Ordering::SeqCst) != 0 {
            return false;
        }
        self.inner.publications.pending_checkpoints() == 0
    }

    fn publish_quiescence(&self, generation: CheckpointGeneration) {
        if !self.is_quiescent() {
            return;
        }
        // Field-wise, never a copy of the whole snapshot: a copy taken before a
        // concurrent `announce_durable` and sent after it resurrected the older
        // checkpoints. A publisher that stalled past a newer generation's
        // quiescence must not move the generation back either.
        self.inner.checkpoint_tx.send_modify(|snapshot| {
            if generation >= snapshot.generation {
                snapshot.generation = generation;
                snapshot.quiescent = true;
            }
        });
    }

    /// Put a consumer boundary request in force, THEN open the generation its
    /// waiter accepts. Returns what `install` returned and that generation.
    ///
    /// The order is the whole point. Every quiescence publisher reads the
    /// current generation and then checks for activity. Had the generation
    /// moved first, a publisher could read it while the boundary still said
    /// `Run`, find the account idle and certify the new generation; an
    /// operation admitted by that `Run` would then be running while the waiter
    /// returned on the stale observation. Installed first, a publisher that
    /// reads the new generation does so after the install (`SeqCst`), and any
    /// `begin_activity` that saw `Run` raised the activity count before the
    /// install, so the publisher's check sees it.
    ///
    /// A `resume` landing between the install and the bump still lets such a
    /// waiter return while resumed work runs; a resume overrides the pause
    /// anyway, so that answer is no less true than one taken just before it.
    fn open_boundary_generation<R>(
        &self,
        install: impl FnOnce() -> R,
    ) -> (R, CheckpointGeneration) {
        let installed = install();
        let generation =
            CheckpointGeneration(self.inner.generation.fetch_add(1, Ordering::SeqCst) + 1);
        (installed, generation)
    }

    fn end_activity(&self) {
        let previous = self.inner.active.fetch_sub(1, Ordering::SeqCst);
        debug_assert!(previous > 0, "sync activity counter underflow");
        if previous == 1 {
            let generation = CheckpointGeneration(self.inner.generation.load(Ordering::SeqCst));
            self.publish_quiescence(generation);
        }
    }

    /// Block until the account is quiescent at or after the request
    /// generation. The latest durable checkpoint may be absent when
    /// the account has never produced traffic.
    ///
    /// The wait also ends, with an error, when the boundary reads `Stop`.
    /// `Stop` is written only by `detach`, which removes the public ack
    /// sender at its top - so from that moment no outstanding registration
    /// can ever be acknowledged, and a quiescence this waiter is holding out
    /// for cannot arrive. The checkpoint watch alone cannot deliver that
    /// verdict while the writer drains: Stop closes the public control streams,
    /// but the internal checkpoint watch stays alive for final durable updates.
    /// Before this arm existed
    /// the waiter's only rescue was incidental - a receiver dropped inside
    /// the teardown window ran the departure sweep, which retired the
    /// registrations and republished quiescence - and the sweep is now
    /// inert during teardown by ruling, so the rescue is deliberate instead.
    async fn wait_for_checkpoint_at_or_after(
        &self,
        generation: CheckpointGeneration,
    ) -> Result<DurableCheckpointSet, AccountError> {
        // Subscribe to a fresh receiver. The current value is the
        // last recorded snapshot; if it already matches the
        // generation we return immediately.
        let mut rx = self.inner.checkpoint_tx.subscribe();
        let mut boundary = self.inner.boundary.subscribe();
        let mut writer = self.inner.writer_state.subscribe();
        let budget = self
            .inner
            .writer_step_budget
            .get()
            .copied()
            .unwrap_or_else(|| crate::EngineConfig::default().reopen_step_timeout);
        // Subscribe before checking quiescence so a concurrent sweep cannot
        // leave us parked. The wake belongs to the ledger, while each control
        // still certifies its own generation, activity and durable snapshot.
        let mut departure = self.inner.publications.departure_progress();
        self.publish_quiescence(generation);
        loop {
            let writer_state = *writer.borrow_and_update();
            let deadline = match writer_state {
                WriterState::StoreCall { started, .. } => started.checked_add(budget),
                WriterState::Idle | WriterState::Exited => None,
            };
            let stalled = deadline.is_some_and(|deadline| deadline <= tokio::time::Instant::now());
            let writer_failed = stalled || writer_state == WriterState::Exited;
            if writer_failed {
                self.publish_quiescence(generation);
            }
            {
                let snap = rx.borrow();
                if boundary.peek() != BoundaryRequest::Stop
                    && snap.generation >= generation
                    && snap.quiescent
                {
                    return Ok(snap.checkpoints.clone());
                }
            }
            if boundary.peek() == BoundaryRequest::Stop {
                return Err(control_wait_ended(
                    "control: account stopped before reaching a safe boundary; a page \
                     delivered but unacknowledged at detach is the consumer's to have \
                     persisted or to forfeit",
                ));
            }
            // Users expect a retry when storage cannot reach a safe boundary,
            // while a healthy writer may take many steps to drain outstanding work.
            if writer_failed && *writer.borrow() == writer_state {
                return Err(crate::engine_errors::control_writer_unavailable(
                    stalled, budget,
                ));
            }
            tokio::select! {
                _ = writer.changed() => {}
                () = async {
                    match deadline {
                        Some(deadline) => tokio::time::sleep_until(deadline).await,
                        None => std::future::pending().await,
                    }
                } => {}
                changed = rx.changed() => {
                    if changed.is_err() {
                        return Err(control_wait_ended(
                            "control: checkpoint watch channel closed",
                        ));
                    }
                }
                _ = departure.changed() => self.publish_boundary_progress(),
                changed = boundary.changed() => {
                    if changed.is_none() {
                        return Err(control_wait_ended(
                            "control: boundary channel closed",
                        ));
                    }
                    // Loop: re-read the snapshot, then the boundary.
                }
            }
        }
    }
}

pub(crate) struct SyncActivityGuard {
    control: SyncControl,
}

impl Drop for SyncActivityGuard {
    fn drop(&mut self) {
        self.control.end_activity();
    }
}

impl Control for SyncControl {
    fn pause(
        &self,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<DurableCheckpointSet, AccountError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async move {
            if self.inner.boundary.snapshot() == BoundaryRequest::Stop {
                return Err(control_wait_ended("control: account detached"));
            }
            let ((), gen_id) = self.open_boundary_generation(|| {
                self.engine_pause(crate::PauseReason::ConsumerRequested);
            });
            self.wait_for_checkpoint_at_or_after(gen_id).await
        })
    }

    fn checkpoint_now(
        &self,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<DurableCheckpointSet, AccountError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async move {
            if self.inner.boundary.snapshot() == BoundaryRequest::Stop {
                return Err(control_wait_ended("control: account detached"));
            }
            // Read-and-install is one atomic step, so a `Pause` landing
            // between the two is never displaced by this request.
            // The hold releases on EVERY exit from the wait, not just
            // the success one. A `?` here instead would leave
            // `CheckpointNow` latched whenever the watch channel closed
            // under the waiter, and dropping the future would do the
            // same - and a latched `CheckpointNow` reads as not-running
            // to `wait_until_running`, so backfill, deferred inventory,
            // and `restart_account` all park until some unrelated write
            // moves the boundary.
            // A call overlapping another one joins its latch rather than
            // installing its own, and the latch stays in force until the last
            // waiter leaves: the first caller to finish must not admit work
            // under a second still waiting for its quiescence.
            // The hold exists before the generation opens, so no exit leaves
            // the latch in force without its release.
            let (_latch, gen_id) =
                self.open_boundary_generation(|| self.inner.boundary.request_checkpoint());
            self.wait_for_checkpoint_at_or_after(gen_id).await
        })
    }

    fn resume(&self) {
        let events = self
            .inner
            .control_events
            .lock()
            .expect("control events lock");
        if self.inner.boundary.set_unless_stopped(BoundaryRequest::Run) {
            if let Some(state) = self
                .inner
                .engine_state
                .lock()
                .expect("engine state lock")
                .as_ref()
            {
                state.send_replace(EngineState::Running);
            }
            if let Some(events) = events.as_ref() {
                let _ = events.send(crate::AccountControl::Resume);
            }
        }
    }

    fn priority(&self, p: Priority) {
        self.inner.priority.send_replace(p);
    }

    fn bandwidth_cap(&self, bps: Option<bifrost_types::BandwidthCap>) {
        self.inner.bandwidth_cap.send_replace(bps);
    }

    fn bandwidth_observed(&self) -> u64 {
        self.inner.bandwidth_observed.load(Ordering::Relaxed)
    }
}

impl std::fmt::Debug for SyncControl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SyncControl")
            .field("account", &self.inner.account)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bifrost_types::{ChangeCursor, CursorScope, OpaqueChangeState, ProtocolKind};

    fn control() -> SyncControl {
        let (boundary, _view) = Boundary::new();
        let (priority, _priority_view) = watch::channel(Priority::Normal);
        let (bandwidth, _bandwidth_view) = watch::channel(None);
        SyncControl::new(
            AccountId("control-unit".into()),
            boundary,
            priority,
            bandwidth,
        )
    }

    #[test]
    fn both_resume_doors_share_retained_state_and_notifications() {
        let control = control();
        let (events, mut receiver) = tokio::sync::broadcast::channel(8);
        control.bind_control_events(events);
        control.engine_pause(crate::PauseReason::RetryBudgetExhausted);
        let state = control.engine_state();
        assert!(matches!(
            *state.borrow(),
            EngineState::Paused(crate::PauseReason::RetryBudgetExhausted)
        ));
        assert!(matches!(
            receiver.try_recv(),
            Ok(crate::AccountControl::Pause(_))
        ));
        Control::resume(&control);
        assert!(matches!(*state.borrow(), EngineState::Running));
        assert!(matches!(
            receiver.try_recv(),
            Ok(crate::AccountControl::Resume)
        ));
        Control::resume(&control);
        assert!(receiver.try_recv().is_err());
        control.stop();
        control.engine_pause(crate::PauseReason::RetryBudgetExhausted);
        Control::resume(&control);
        assert!(matches!(*state.borrow(), EngineState::Stopping));
        assert_eq!(control.inner.boundary.snapshot(), BoundaryRequest::Stop);
        assert!(receiver.try_recv().is_err());
    }

    #[test]
    fn replacement_bandwidth_application_serializes_control_changes() {
        let control = control();
        control.bandwidth_cap(bifrost_types::BandwidthCap::new(7));
        let budget = bifrost_net_core::BandwidthBudget::new(Some(7));
        let (start_tx, start_rx) = std::sync::mpsc::channel();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let changing = control.clone();
        let changed_budget = budget.clone();
        let worker = std::thread::spawn(move || {
            start_rx.recv().expect("start change");
            changing.bandwidth_cap(bifrost_types::BandwidthCap::new(11));
            changing.apply_bandwidth_budget(&changed_budget);
            done_tx.send(()).expect("change done");
        });
        control.apply_bandwidth_cap(|cap| {
            start_tx.send(()).expect("start worker");
            // A concurrent update must wait until the setter has finished.
            let changed = done_rx.recv_timeout(std::time::Duration::from_millis(100));
            budget.set_cap(cap.map(bifrost_types::BandwidthCap::get));
            assert!(
                changed.is_err(),
                "control changed during replacement setter"
            );
        });
        worker.join().expect("control worker");
        assert_eq!(budget.cap(), Some(11));
    }

    #[test]
    fn retired_attachment_cannot_write_the_fresh_attachments_budget() {
        let old = control();
        let fresh = control();
        old.bandwidth_cap(bifrost_types::BandwidthCap::new(7));
        let budget = bifrost_net_core::BandwidthBudget::new(None);
        old.apply_bandwidth_budget(&budget);
        assert_eq!(budget.cap(), Some(7));

        old.apply_bandwidth_cap(|cap| {
            // The setter has entered, but its provider budget write has yet
            // to run. Detach and the new attachment can both finish first.
            old.stop();
            fresh.apply_bandwidth_budget(&budget);
            budget.set_cap(cap.map(bifrost_types::BandwidthCap::get));
        });
        assert_eq!(budget.cap(), None);

        old.apply_bandwidth_budget(&budget);
        assert_eq!(budget.cap(), None);
    }

    fn checkpoint(state: &[u8]) -> Checkpoint {
        Checkpoint::Change(ChangeCursor {
            scope: CursorScope::Account,
            server_state: OpaqueChangeState {
                protocol: ProtocolKind::Imap,
                envelope_version: bifrost_types::PayloadVersion::new(1),
                bytes: state.to_vec(),
            },
            advanced_through: None,
            envelope_version: bifrost_types::TraitEnvelopeVersion::new(1),
        })
    }

    fn durable(checkpoint: Checkpoint) -> crate::DurableCheckpointSet {
        crate::DurableCheckpointSet::new(vec![checkpoint])
    }

    #[tokio::test]
    async fn pause_waits_for_active_work_to_reach_a_boundary() {
        let control = control();
        let activity = control.begin_activity().expect("running activity");
        let waiter_control = control.clone();
        let waiter = tokio::spawn(async move { waiter_control.pause().await });
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished());

        drop(activity);
        assert_eq!(
            waiter.await.expect("waiter task").expect("pause"),
            crate::DurableCheckpointSet::default()
        );
        assert!(
            control.begin_activity().is_none(),
            "paused accounts must refuse every new engine activity registration"
        );
    }

    /// A quiescence publisher and an admission racing a pause before its
    /// boundary is in force: the publisher found the account idle and the
    /// admission saw `Run`. Neither observation may certify the pause's
    /// generation, or the waiter returns while admitted work runs.
    #[tokio::test]
    async fn a_quiescence_observed_before_the_boundary_takes_effect_does_not_certify_it() {
        let control = control();
        let mut admitted = None;
        let ((), generation) = control.open_boundary_generation(|| {
            control.publish_boundary_progress();
            admitted = control.begin_activity();
            control.engine_pause(crate::PauseReason::ConsumerRequested);
        });
        let admitted = admitted.expect("admitted while the boundary still read Run");
        control.publish_quiescence(generation);

        let waiter_control = control.clone();
        let waiter = tokio::spawn(async move {
            waiter_control
                .wait_for_checkpoint_at_or_after(generation)
                .await
        });
        tokio::task::yield_now().await;
        assert!(
            !waiter.is_finished(),
            "an idle observation made before the boundary took effect certified the pause"
        );
        drop(admitted);
        waiter.await.expect("waiter task").expect("pause");
    }

    /// Work nested inside a held registration is admitted under a pause, and a
    /// pause still waits for the outer registration.
    #[tokio::test]
    async fn a_registration_nested_in_a_held_one_survives_a_pause_landing_between() {
        let control = control();
        let held = control.begin_activity().expect("running activity");
        let nested_control = control.admitted_by(&held);

        let waiter_control = control.clone();
        let waiter = tokio::spawn(async move { waiter_control.pause().await });
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished(), "the held registration is counted");
        assert!(
            control.begin_activity().is_none(),
            "a plain registration is refused once the pause has flipped the boundary"
        );

        let nested = nested_control
            .begin_activity()
            .expect("a nested registration is not new work");
        drop(held);
        tokio::task::yield_now().await;
        assert!(
            !waiter.is_finished(),
            "the nested registration still keeps the account non-quiescent"
        );
        drop(nested);
        waiter.await.expect("waiter task").expect("pause");
    }

    /// A `Stop` ends a waiter that can no longer be satisfied.
    ///
    /// `Stop` is written only by `detach`, which has already removed the public
    /// ack sender; the registration this waiter is parked on can never be
    /// acknowledged, and the consumer's own control clone keeps the checkpoint
    /// watch open, so nothing else would ever wake it. Ablation: without the
    /// boundary arm the waiter never finishes.
    #[tokio::test]
    async fn a_stop_ends_a_pause_waiting_on_an_unacknowledgeable_registration() {
        let control = control();
        control.expect_checkpoint(checkpoint(b"never-acked"));
        let waiter_control = control.clone();
        let waiter = tokio::spawn(async move { waiter_control.pause().await });
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished(), "the registration is outstanding");

        control.inner.boundary.set(BoundaryRequest::Stop);
        let result = tokio::time::timeout(std::time::Duration::from_secs(5), waiter)
            .await
            .expect("the waiter must end once the account stops")
            .expect("waiter task");
        assert!(
            result.is_err(),
            "a stopped account cannot reach the boundary, and must not claim to"
        );
    }

    #[test]
    fn closed_control_channels_have_the_same_typed_wait_failure() {
        for detail in [
            "control: checkpoint watch channel closed",
            "control: boundary channel closed",
        ] {
            let error = control_wait_ended(detail);
            assert_eq!(error.kind(), &AccountErrorKind::ControlWaitEnded);
            assert_eq!(error.recovery(), &bifrost_types::RecoveryClass::Cancelled);
            assert!(error.suggested_remediation().is_none());
            assert!(matches!(
                error.chain().outermost(),
                Cause::State(StateCause::ControlWaitEnded { detail: actual })
                    if actual.as_str() == detail
            ));
        }
    }

    #[tokio::test]
    async fn interrupted_control_waits_report_cancellation_without_caller_blame() {
        for checkpoint_now in [false, true] {
            let control = control();
            control.expect_checkpoint(checkpoint(b"unacknowledged"));
            let mut waiter = if checkpoint_now {
                control.checkpoint_now()
            } else {
                control.pause()
            };
            let mut context = std::task::Context::from_waker(std::task::Waker::noop());
            assert!(std::future::Future::poll(waiter.as_mut(), &mut context).is_pending());

            control.inner.boundary.set(BoundaryRequest::Stop);
            let error = waiter.await.expect_err("stop must interrupt the wait");
            assert_eq!(error.kind(), &AccountErrorKind::ControlWaitEnded);
            assert!(matches!(
                error.chain().outermost(),
                Cause::State(StateCause::ControlWaitEnded { .. })
            ));
            assert_eq!(error.message_key(), "control.wait-ended");
            assert_eq!(error.recovery(), &bifrost_types::RecoveryClass::Cancelled);
            assert!(error.recovery().is_terminal());
            assert!(error.suggested_remediation().is_none());
            assert_eq!(control.inner.boundary.snapshot(), BoundaryRequest::Stop);
        }
    }

    #[tokio::test]
    async fn pause_waits_for_the_consumer_ack_of_a_broadcast_checkpoint() {
        let control = control();
        let activity = control.begin_activity().expect("running activity");
        let expected = checkpoint(b"pending");
        control.expect_checkpoint(expected.clone());
        let waiter_control = control.clone();
        let waiter = tokio::spawn(async move { waiter_control.pause().await });
        tokio::task::yield_now().await;

        drop(activity);
        tokio::task::yield_now().await;
        assert!(
            !waiter.is_finished(),
            "quiescent workers are not safe while a consumer ack is outstanding"
        );

        control.record_checkpoint(expected.clone(), None).await;
        assert_eq!(
            waiter.await.expect("waiter task").expect("pause"),
            durable(expected)
        );
    }

    fn backfill_checkpoint(scope: CursorScope, partition: &[u8]) -> Checkpoint {
        Checkpoint::Backfill(bifrost_types::BackfillCheckpoint {
            scope,
            partition: bifrost_types::Partition(partition.to_vec()),
            progress_marker: None,
            progress: bifrost_types::BackfillProgress::default(),
            envelope_version: bifrost_types::TraitEnvelopeVersion::new(1),
        })
    }

    /// A recorded loss condemns its scope's backfill rows to a later discard:
    /// they leave the pause snapshot when it is recorded, and no backfill row
    /// of the scope announces while the request is current. Another scope and
    /// the change lane are untouched. Bites: without the hook the condemned
    /// row stays, and without the announce check it comes back.
    #[test]
    fn a_recorded_loss_withholds_its_scope_backfill_rows() {
        let control = control();
        control
            .publication_ledger()
            .bind_backfill_snapshot(control.backfill_snapshot_forgetter());
        let scope = CursorScope::Type(bifrost_types::ObjectType::Email);
        let other = CursorScope::Type(bifrost_types::ObjectType::Contact);
        let row = backfill_checkpoint(scope.clone(), b"p1");
        let kept = backfill_checkpoint(other, b"p1");
        assert!(control.announce_durable(row.clone()));
        assert!(control.announce_durable(kept.clone()));
        assert!(control.announce_durable(checkpoint(b"live")));

        control.publication_ledger().note_undelivered(&scope, 1);
        assert_eq!(
            control.durable_snapshot(),
            crate::DurableCheckpointSet::new(vec![kept.clone(), checkpoint(b"live")])
        );
        assert!(!control.announce_durable(backfill_checkpoint(scope, b"p2")));
        assert_eq!(
            control.durable_snapshot(),
            crate::DurableCheckpointSet::new(vec![kept, checkpoint(b"live")])
        );
    }

    fn pending_len(control: &SyncControl) -> usize {
        control.inner.publications.pending_checkpoints()
    }

    /// A consumer that persists several batches and acks only the last
    /// checkpoint must still reach a safe boundary. Without
    /// supersession every skipped ack would strand an entry that no
    /// later ack can match, wedging this account's waiters forever.
    #[tokio::test]
    async fn acking_only_the_latest_checkpoint_still_reaches_a_boundary() {
        let control = control();
        for state in [b"one".as_slice(), b"two".as_slice(), b"three".as_slice()] {
            control.expect_checkpoint(checkpoint(state));
        }
        assert_eq!(
            pending_len(&control),
            1,
            "a newer broadcast on the same scope supersedes its predecessors"
        );

        control.record_checkpoint(checkpoint(b"three"), None).await;
        assert_eq!(
            control.pause().await.expect("pause"),
            durable(checkpoint(b"three"))
        );
    }

    /// Supersession is per stream, per scope and - for backfill - per
    /// PARTITION. Concurrent work on distinct scopes must each be
    /// tracked, or a pause would report a safe boundary while another
    /// scope's batch is still unacked. Two partitions of ONE scope are
    /// in flight together by design and are equally distinct: neither
    /// subsumes the other.
    #[test]
    fn supersession_is_keyed_by_lane_scope_and_partition() {
        let control = control();
        let email = CursorScope::Type(bifrost_types::ObjectType::Email);
        control.expect_checkpoint(checkpoint(b"account-change"));
        control.expect_checkpoint(backfill_checkpoint(CursorScope::Account, b"page:0:500"));
        control.expect_checkpoint(backfill_checkpoint(email.clone(), b"page:0:500"));
        assert_eq!(pending_len(&control), 3);

        // A sibling partition of the same scope is its own registration.
        control.expect_checkpoint(backfill_checkpoint(email.clone(), b"page:500:1000"));
        assert_eq!(
            pending_len(&control),
            4,
            "a sibling partition must not release its sibling's boundary"
        );

        // A later page of the SAME partition does replace its predecessor:
        // one sequential task produced both.
        control.expect_checkpoint(backfill_checkpoint(email, b"page:500:1000"));
        assert_eq!(pending_len(&control), 4);
    }

    #[tokio::test]
    async fn out_of_order_distinct_scope_acks_preserve_the_complete_boundary() {
        let control = control();
        let account_checkpoint = checkpoint(b"account-newer");
        let type_checkpoint = Checkpoint::Change(bifrost_types::ChangeCursor {
            scope: CursorScope::Type(bifrost_types::ObjectType::Email),
            server_state: OpaqueChangeState {
                protocol: ProtocolKind::Imap,
                envelope_version: bifrost_types::PayloadVersion::new(1),
                bytes: b"type-older".to_vec(),
            },
            advanced_through: None,
            envelope_version: bifrost_types::TraitEnvelopeVersion::new(1),
        });
        let account_publication = control.expect_checkpoint(account_checkpoint.clone());
        let type_publication = control.expect_checkpoint(type_checkpoint.clone());

        control.announce_durable(account_checkpoint.clone());
        control.release_acknowledged(account_publication);
        control.announce_durable(type_checkpoint.clone());
        control.release_acknowledged(type_publication);

        let boundary = control.pause().await.expect("pause");
        assert_eq!(boundary.checkpoints().len(), 2);
        assert!(boundary.checkpoints().contains(&account_checkpoint));
        assert!(boundary.checkpoints().contains(&type_checkpoint));
    }

    /// A lane's snapshot is its latest COMMITTED write in writer order. An
    /// older publication whose acknowledgement really wrote is what the store
    /// now holds for the lane, so it replaces a newer token's snapshot rather
    /// than being ranked under it - token order says nothing about the store,
    /// and across issuers it says nothing at all.
    #[tokio::test]
    async fn a_lane_snapshot_is_its_latest_committed_write() {
        let control = control();
        let older = checkpoint(b"older");
        let newer = checkpoint(b"newer");
        let older_publication = control.expect_checkpoint(older.clone());
        let newer_publication = control.expect_checkpoint(newer.clone());

        control.announce_durable(newer);
        control.release_acknowledged(newer_publication);
        control.announce_durable(older.clone());
        control.release_acknowledged(older_publication);

        assert_eq!(control.pause().await.expect("pause"), durable(older));
    }

    /// A replayed acknowledgement that wrote nothing (`AlreadyPersisted`)
    /// releases its broadcast but leaves the lane's snapshot on the write the
    /// lane last committed.
    #[tokio::test]
    async fn a_replayed_acknowledgement_does_not_replace_the_snapshot() {
        let control = control();
        let replayed = checkpoint(b"replayed");
        let committed = checkpoint(b"committed");
        let replayed_publication = control.expect_checkpoint(replayed);
        let committed_publication = control.expect_checkpoint(committed.clone());

        control.announce_durable(committed.clone());
        control.release_acknowledged(committed_publication);
        control.release_acknowledged(replayed_publication);

        assert_eq!(pending_len(&control), 0);
        assert_eq!(control.pause().await.expect("pause"), durable(committed));
    }

    /// A checkpoint-store write failure leaves nothing durable, but the
    /// batch is no longer in flight. Retiring it keeps the boundary
    /// primitive usable; the durable snapshot must NOT advance.
    #[tokio::test]
    async fn a_failed_ack_retires_its_broadcast_without_advancing_the_snapshot() {
        let control = control();
        control
            .record_checkpoint(checkpoint(b"durable"), None)
            .await;
        let failed = control.expect_checkpoint(checkpoint(b"never-persisted"));

        control.retire_publication(failed);

        assert_eq!(pending_len(&control), 0);
        assert_eq!(
            control.pause().await.expect("pause"),
            durable(checkpoint(b"durable")),
            "a failed ack must not be reported as the durable checkpoint"
        );
    }

    /// A batch that reached only the slot's sentinel receiver gets its
    /// registration retracted, so an account with no live consumer
    /// still pauses.
    #[tokio::test]
    async fn a_retracted_registration_does_not_gate_the_boundary() {
        let control = control();
        let undelivered = control.expect_checkpoint(checkpoint(b"no-subscriber"));
        control.retire_publication(undelivered);

        assert_eq!(
            control.pause().await.expect("pause"),
            crate::DurableCheckpointSet::default()
        );
    }

    /// A `checkpoint_now` that does not run to completion must still
    /// unlatch. `wait_until_running` reads `CheckpointNow` as
    /// not-running, so a leaked latch parks backfill, deferred
    /// inventory, and `restart_account` until some unrelated write
    /// moves the boundary - the account goes quiet with nothing in the
    /// logs to say why.
    #[tokio::test(start_paused = true)]
    async fn an_abandoned_checkpoint_request_unlatches_the_boundary() {
        let control = control();
        let _activity = control.begin_activity().expect("running activity");

        let abandoned = tokio::time::timeout(
            std::time::Duration::from_millis(10),
            Control::checkpoint_now(&control),
        )
        .await;
        assert!(
            abandoned.is_err(),
            "the wait cannot finish while activity is outstanding"
        );

        assert_eq!(control.inner.boundary.snapshot(), BoundaryRequest::Run);
        assert!(
            control.wait_until_running(&CancellationToken::new()).await,
            "a dropped checkpoint request must not park the engine's workers"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn control_boundary_budget_restarts_for_each_store_call() {
        use std::time::Duration;
        use tokio::time::{Instant, advance};

        let control = control();
        let budget = Duration::from_secs(10);
        control.set_writer_step_budget(budget);
        let activity = control.begin_activity().expect("running activity");
        let writer = control.writer_state();
        writer.send_replace(WriterState::StoreCall {
            sequence: 1,
            started: Instant::now(),
        });
        let mut pause = control.pause();
        assert!(futures::poll!(&mut pause).is_pending());

        advance(budget / 2).await;
        writer.send_replace(WriterState::StoreCall {
            sequence: 2,
            started: Instant::now(),
        });
        advance(budget / 2).await;
        assert!(futures::poll!(&mut pause).is_pending());

        writer.send_replace(WriterState::Idle);
        advance(budget * 2).await;
        assert!(futures::poll!(&mut pause).is_pending());
        drop(activity);
        assert!(pause.await.is_ok());
    }

    /// Two overlapping `checkpoint_now` calls share one latch. The one that
    /// installed it, abandoned first, must leave the boundary latched for the
    /// second, which joined and still waits: reopening it would admit new
    /// work the second waiter could then certify a quiescence around.
    #[tokio::test(start_paused = true)]
    async fn an_overlapping_checkpoint_request_keeps_the_latch_for_the_other() {
        let control = control();
        let activity = control.begin_activity().expect("running activity");

        let mut installer = Box::pin(Control::checkpoint_now(&control));
        assert!(futures::poll!(&mut installer).is_pending());
        let mut second = Box::pin(Control::checkpoint_now(&control));
        assert!(futures::poll!(&mut second).is_pending());
        drop(installer);

        assert_eq!(
            control.inner.boundary.snapshot(),
            BoundaryRequest::CheckpointNow,
            "the remaining waiter still holds the latch"
        );
        assert!(
            control.begin_activity().is_none(),
            "no new work is admitted under the remaining waiter"
        );

        drop(activity);
        second.await.expect("checkpoint");
        assert_eq!(control.inner.boundary.snapshot(), BoundaryRequest::Run);
    }

    /// Retiring unreachable publications releases the control boundary.
    #[tokio::test]
    async fn retiring_unreachable_publications_unwedges_the_boundary() {
        let control = control();
        let live = control.expect_checkpoint(checkpoint(b"undelivered"));
        let backfill =
            control.expect_checkpoint(backfill_checkpoint(CursorScope::Account, b"page:0:500"));

        control.retire_publication(live);
        control.retire_publication(backfill);
        assert_eq!(pending_len(&control), 0);
        assert_eq!(
            control.pause().await.expect("pause"),
            crate::DurableCheckpointSet::default(),
            "retirement must not invent a durable checkpoint"
        );
    }

    #[tokio::test]
    async fn checkpoint_waiter_does_not_restore_over_a_concurrent_pause() {
        let control = control();
        let activity = control.begin_activity().expect("running activity");
        let waiter_control = control.clone();
        let waiter = tokio::spawn(async move { waiter_control.checkpoint_now().await });
        tokio::task::yield_now().await;
        assert_eq!(
            control.inner.boundary.snapshot(),
            BoundaryRequest::CheckpointNow
        );

        control.inner.boundary.set(BoundaryRequest::Pause);
        drop(activity);

        assert_eq!(
            waiter.await.expect("waiter task").expect("checkpoint"),
            crate::DurableCheckpointSet::default()
        );
        assert_eq!(control.inner.boundary.snapshot(), BoundaryRequest::Pause);
    }
}
