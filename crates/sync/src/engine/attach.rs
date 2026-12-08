//! Attach wiring: scope discovery, cursor establishment, and the
//! per-slot worker spawn block.

use super::*;
use crate::engine::writer::ChangeRead;
use tracing::instrument::WithSubscriber as _;

/// What attach's establishment of one discovered scope came to.
enum Established {
    Scope(InitialScope),
    /// The scope's condemned change row could not be purged (the reset of a
    /// retired lineage's cursor was refused). Carries the lifecycle epoch the
    /// decision was made at, for the parked restart that retries it.
    PurgeBlocked(crate::cursor::LifecycleEpoch, Option<crate::RetirementOp>),
    /// The scope's change row is not condemned (any restart it needed
    /// committed), but a lane retirement refused the read's authority (an
    /// unsettled backfill-lane retirement refused the read itself, or a
    /// lineage begin found it stale); it is retried later by a parked
    /// `Resume`.
    BackfillDeferred(crate::cursor::LifecycleEpoch),
}

/// The warning for a scope whose classified read an unsettled backfill-lane
/// retirement refused.
fn log_backfill_deferred(account_id: &AccountId, scope: &CursorScope, error: &Error) {
    tracing::warn!(
        target: "bifrost.sync.attach",
        account = ?account_id,
        scope = ?scope,
        error = %error,
        "a backfill-lane retirement of this scope is unsettled; \
         the scope is resumed later, the account attaches"
    );
}

fn log_change_pending(account_id: &AccountId, scope: &CursorScope, error: &Error) {
    tracing::warn!(
        target: "bifrost.sync.attach",
        account = ?account_id,
        scope = ?scope,
        error = %error,
        "a change-lane retirement of this scope is still being settled; \
         the scope is resumed later, the account attaches"
    );
}

/// Owns pre-installation cleanup even when the caller drops attach. Keep the
/// lifecycle reservation through bounded writer drain and account close. A retained
/// sender must not prevent the user from attaching this account again forever.
struct AttachingWriter {
    lifecycle: Option<(
        Arc<AsyncMutex<std::collections::HashSet<AccountId>>>,
        AccountId,
    )>,
    account: Option<Arc<dyn Account>>,
    /// The store claim while it has not answered. A claim that lands after
    /// the reservation is released advances the epoch past a retry's claim
    /// and fences the retry's writer out, so cleanup joins it (never aborts:
    /// a dropped claim future need not cancel work the store handed off).
    claim: Option<tokio::task::JoinHandle<Result<writer::FencedStore, Error>>>,
    writer: Option<tokio::task::JoinHandle<()>>,
    close_timeout: Duration,
    runtime: tokio::runtime::Handle,
    bandwidth_budget: Option<bifrost_net_core::BandwidthBudget>,
    attachment: u64,
    /// The attachment's `bifrost.sync.account` span, carried into the
    /// cleanup owner, which can outlive the attach call.
    span: tracing::Span,
    trace: Option<bifrost_types::TraceContext>,
}

impl AttachingWriter {
    /// Spawn the cleanup owner and return the signal that its BOUNDED phase is
    /// over: the writer drain (or its abort) and the account close. That is
    /// what `attach` waits for, so a failed attach answers within its budgets.
    ///
    /// The lifecycle reservation outlives the signal only while an aborted
    /// writer has not yet exited. Abort takes effect at the task's next yield,
    /// so a writer still inside a poll - a store call that has not returned -
    /// could otherwise land a write after the id became reusable, into the
    /// state a successor attach has just established. Until the join answers,
    /// a same-id attach gets `AccountAlreadyAttached`, which is true: the old
    /// writer is still draining. When the writer has exited by the end of the
    /// bounded phase the reservation is released BEFORE the signal, so a successful attach never
    /// returns while its id is still reserved (an immediate detach would
    /// otherwise answer `AccountNotAttached`) and an immediate retry of a
    /// failed one never sees a spurious refusal.
    fn launch_cleanup(&mut self) -> tokio::sync::oneshot::Receiver<()> {
        let lifecycle = self.lifecycle.take();
        let account = self.account.take();
        let claim = self.claim.take();
        let writer = self.writer.take();
        let close_timeout = self.close_timeout;
        let bandwidth_budget = self.bandwidth_budget.take();
        let (bounded_done, bounded_done_rx) = tokio::sync::oneshot::channel();
        let span = self.span.clone();
        let trace = self.trace.take();
        self.runtime.spawn(tracing::Instrument::instrument(
            bifrost_types::TraceContext::scope_optional(trace, async move {
                // Workers or consumer-owned checkpoint handles can retain senders
                // after setup fails. As on detach, bound the drain so a retained
                // handle cannot reserve this account forever. A timed-out writer
                // forfeits unpersisted acknowledgements, allowing redelivery.
                let mut aborted_writer = None;
                if let Some(mut writer) = writer
                    && tokio::time::timeout(close_timeout, &mut writer)
                        .await
                        .is_err()
                {
                    writer.abort();
                    tracing::warn!(
                        target: "bifrost.sync.attach",
                        timeout = ?close_timeout,
                        "ack writer did not drain while unwinding attach; aborted with \
                         potentially unpersisted checkpoints"
                    );
                    aborted_writer = Some(writer);
                }
                if let Some(account) = account {
                    match close_within(account.as_ref(), close_timeout).await {
                        CloseOutcome::Closed => {}
                        CloseOutcome::Refused(error) => tracing::warn!(
                            target: "bifrost.sync.attach",
                            error = ?error,
                            "account close failed while unwinding attach"
                        ),
                        CloseOutcome::TimedOut => tracing::warn!(
                            target: "bifrost.sync.attach",
                            timeout = ?close_timeout,
                            "account close timed out while unwinding attach"
                        ),
                        CloseOutcome::Panicked => tracing::error!(
                            target: "bifrost.sync.attach",
                            "account close panicked while unwinding attach"
                        ),
                    }
                }
                drop(bandwidth_budget);
                // Decided now, after the close, not at the abort: a writer that
                // finished meanwhile needs no join, and must not cost an immediate
                // retry a spurious refusal.
                if let Some(claim) = claim.filter(|claim| !claim.is_finished()) {
                    // Attach was dropped while the store claim was pending.
                    // Hold the id until the claim answers: its reply is its
                    // terminal outcome, after which it cannot advance the
                    // epoch past a retry's claim. Unbounded, like the aborted
                    // writer join below; a retry meanwhile is refused
                    // `AccountAlreadyAttached`.
                    let _ = bounded_done.send(());
                    if let Err(error) = claim.await {
                        // No reply exists for a panicked or shut-down claim.
                        // The id is released anyway rather than reserved for
                        // the process lifetime; a claim the store handed off
                        // can still land late, the same residue the store
                        // contract names for handed-off work.
                        tracing::error!(
                            target: "bifrost.sync.attach",
                            error = %error,
                            "the attachment claim task ended without a reply; releasing the account"
                        );
                    }
                    if let Some((inflight, account_id)) = lifecycle {
                        inflight.lock().await.remove(&account_id);
                    }
                } else if let Some(writer) = aborted_writer.filter(|writer| !writer.is_finished()) {
                    let _ = bounded_done.send(());
                    // Observe the aborted writer's exit before the id is reusable.
                    // Its outcome is already known to be a forfeit; only the exit
                    // matters here.
                    let _ = writer.await;
                    if let Some((inflight, account_id)) = lifecycle {
                        inflight.lock().await.remove(&account_id);
                    }
                } else {
                    if let Some((inflight, account_id)) = lifecycle {
                        inflight.lock().await.remove(&account_id);
                    }
                    let _ = bounded_done.send(());
                }
            }),
            span,
        ));
        bounded_done_rx
    }
}

impl Drop for AttachingWriter {
    fn drop(&mut self) {
        if self.lifecycle.is_some() {
            // Dropping the completion signal detaches cleanup, rather than
            // cancelling it along with the attach future. Ownership moved
            // before spawning.
            drop(self.launch_cleanup());
        }
    }
}

impl SyncEngine {
    /// Attach an account to the engine.
    ///
    /// Opens the account, prepares its sync state, and returns the control
    /// for the installed attachment.
    pub async fn attach(
        &self,
        account_id: AccountId,
        factory: Arc<dyn AccountFactory>,
    ) -> Result<SyncControl, Error> {
        self.attach_resuming(account_id, factory, Vec::new())
            .await
            .map(|(control, _)| control)
    }

    /// [`Self::attach`], handing back every acknowledgement token the
    /// consumer committed beside its batches and has not seen answered
    /// `AckOutcome::Durable`. Hand them all: a later token can stand past a
    /// batch nobody received, or on a branch an earlier one does not share,
    /// and then only the earlier one recovers its position.
    ///
    /// Answers the control and the tokens this attach did not settle: change
    /// tokens of a scope it did not establish (not discovered this time, or
    /// held back by a purge the store refuses) that a later attach could
    /// still adopt, judged against the scope's row as it stands: of its lane
    /// generation, and reachable from its position directly or through
    /// another such token. The consumer keeps those and hands them again at
    /// the next attach; every other token handed in is settled, adopted or
    /// acknowledged, and is dropped (one not adopted now can never be later,
    /// and `SyncEngine::ack` answers a prior attachment's receipt
    /// `Withheld`). A row that owes a purge is no ancestor, so a token of a
    /// purge-blocked scope is not handed back. A store failure while
    /// adopting, sorting or acknowledging fails the attach; the consumer
    /// keeps every token and retries.
    ///
    /// A process that dies between the consumer's commit and the engine's
    /// acknowledgement leaves the durable cursor behind what the consumer
    /// holds. On a snapshot-diff provider (CardDAV, CalDAV without a sync
    /// token, the IMAP known-UID diff) an object committed from the lost
    /// position and deleted on the server meanwhile is in neither snapshot,
    /// so without these tokens its deletion is never reported. Before any
    /// scope starts syncing, attach makes durable the position of a token
    /// that descends from the stored row (see `reference/sync/stream.md`, "Saved
    /// acknowledgements at attach"); every other token is acknowledged the
    /// ordinary way, which writes no position and keeps a change receipt's
    /// debt (a prior attachment's backfill receipt imports nothing).
    ///
    /// Handing a token asserts what acknowledging it asserts: the consumer's
    /// store committed every earlier batch of the account stream. The
    /// consumer must stop committing from the previous attachment's receivers
    /// before it attaches again.
    pub async fn attach_resuming(
        &self,
        account_id: AccountId,
        factory: Arc<dyn AccountFactory>,
        saved: Vec<crate::cursor::AckToken>,
    ) -> Result<(SyncControl, Vec<crate::cursor::AckToken>), Error> {
        // Take the per-account lifecycle guard to close the duplicate-
        // attach race (existence check + factory.open + spawn workers
        // is a multi-await window between the early bail and the
        // final insert). A detach still tearing this id down also holds
        // the guard, so this reports `AccountAlreadyAttached` - which is
        // literally true, the incarnation is attached and draining -
        // rather than installing a slot the detach would then strip of
        // its sink, budget, and throttle registrations.
        {
            let mut guard = self.lifecycle_inflight.lock().await;
            if guard.contains(&account_id) || self.accounts.contains_key(&account_id) {
                return Err(Error::AccountAlreadyAttached(account_id));
            }
            guard.insert(account_id.clone());
        }
        // The attachment's root span: opening, establishment, every worker
        // and the teardown run under it (see `crate::telemetry`).
        let (attachment, span) = crate::telemetry::account_span(&account_id);
        let mut cleanup = AttachingWriter {
            lifecycle: Some((Arc::clone(&self.lifecycle_inflight), account_id.clone())),
            account: None,
            claim: None,
            writer: None,
            close_timeout: self.config.detach_timeout,
            runtime: tokio::runtime::Handle::current(),
            bandwidth_budget: None,
            attachment,
            span: span.clone(),
            trace: bifrost_types::TraceContext::current(),
        };
        let result = tracing::Instrument::instrument(
            self.attach_inner(account_id, factory, saved, &mut cleanup),
            span,
        )
        .await;
        if result.is_ok() {
            cleanup.account = None;
        }
        // The spawned owner survives cancellation during this final wait too.
        let _ = cleanup.launch_cleanup().await;
        result
    }

    async fn attach_inner(
        &self,
        account_id: AccountId,
        factory: Arc<dyn AccountFactory>,
        saved: Vec<crate::cursor::AckToken>,
        cleanup: &mut AttachingWriter,
    ) -> Result<(SyncControl, Vec<crate::cursor::AckToken>), Error> {
        let bandwidth_budget = self.bandwidth_registry.as_ref().map(|registry| {
            let budget = registry.budget(account_id.clone());
            budget.set_cap(None);
            budget
        });
        // Cleanup retains the budget through writer drain and account close.
        cleanup.bandwidth_budget = bandwidth_budget.clone();
        let OpenedAccount {
            account: opened,
            skipped_scopes,
        } = factory
            .open(account_id.clone())
            .await
            .map_err(Error::OpenFailed)?;
        // Every call the engine makes runs under a work class: an operation
        // runs as the class installed when the engine constructs it, else
        // `Live`. A backfill walk installs `Backfill`, a passthrough door
        // `Interactive`. Reattach wraps its replacement the same way.
        let opened = bifrost_types::ClassedAccount::wrap(opened);
        cleanup.account = Some(Arc::clone(&opened));
        log_open_skips(&account_id, &skipped_scopes, "attach");
        self.attach_opened(
            account_id,
            factory,
            opened,
            skipped_scopes,
            bandwidth_budget,
            saved,
            cleanup,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn attach_opened(
        &self,
        account_id: AccountId,
        factory: Arc<dyn AccountFactory>,
        opened: Arc<dyn Account>,
        skipped_scopes: Vec<SkippedScope>,
        bandwidth_budget: Option<bifrost_net_core::BandwidthBudget>,
        saved: Vec<crate::cursor::AckToken>,
        cleanup: &mut AttachingWriter,
    ) -> Result<(SyncControl, Vec<crate::cursor::AckToken>), Error> {
        // The open-time skip lane, kept live for the slot's lifetime:
        // reopen replaces it with the replacement open's answer, and
        // `open_skipped_scopes` exposes it to the consumer.
        let open_skips = Arc::new(std::sync::Mutex::new(skipped_scopes));
        let capabilities = Arc::new(std::sync::RwLock::new(opened.capabilities().clone()));

        let cursors = Arc::new(CursorRegistry::new());

        // The delivery gate: it owns the per-account observer broadcast for
        // the unified Change stream, so no raw sender exists outside its send
        // guards, plus the numbering of the receivers handed out on it. Both
        // the observer ring and the numbered queue take the configured
        // `changes_capacity`. A backfill page's send and its delivery
        // stamp happen together under its lock, as do a receiver's subscribe and
        // its number, and a departing receiver's unregister and its sweep - which
        // is what makes "can any live receiver still reach this page" an exact
        // question rather than an approximate one. See
        // `delivery::ChangeDelivery`.
        let delivery = Arc::new(crate::delivery::ChangeDelivery::with_capacities(
            self.config.multiplexer.changes_capacity,
            self.config.multiplexer.changes_capacity,
        ));
        // An observer kept on the slot, taken before any producer exists, so
        // a send with no consumer subscribed still finds the ring open. It is
        // never read: an observer is unnumbered and certifies nothing.
        let sentinel_rx = delivery.observe();

        // Per-account control broadcast. The engine publishes
        // `AccountControl::Pause(reason)` on this channel when it
        // auto-pauses the account (operator override, retry budget
        // exhausted). Consumers subscribe via
        // `SyncEngine::account_control_stream`.
        let (account_control_tx, account_control_sentinel) =
            broadcast::channel::<AccountControl>(16);

        // Notify fired when a real subscriber arrives so deferred
        // inventory workers can park without hot-polling.
        let subscriber_notify = Arc::new(Notify::new());

        // Engine-wide throttle bucket (one per SyncEngine, shared via
        // Mutex because recovery paths cross task boundaries). Shared
        // across accounts so a `Budget` deadline recorded by one account
        // pauses every sibling declaring the same budget.
        let throttle_bucket = Arc::clone(&self.throttles);

        // Load before publishing registrations or spawning producers. Failure
        // unwinds the opened account without leaving a running unseeded lane.
        // The same lifecycle guard excludes the preceding attachment's writer.
        //
        // The attachment claims the account in the store first, so the ledger
        // read below, and every write of the writer spawned after it, belongs
        // to this attachment: work an earlier owner handed off and the store
        // lands later is refused at its point of effect. Inside the lifecycle
        // reservation, so an abandoned claim of this engine can never overtake
        // a retry: the claim runs as a task cleanup owns, and a cancelled
        // attach's cleanup joins it before the id is released. A failed
        // attach's cleanup writes only under this fence.
        let claim = cleanup.claim.insert(tokio::spawn({
            let store = Arc::clone(&self.checkpoints);
            let account = account_id.clone();
            async move { writer::FencedStore::claim(store, &account).await }
        }));
        let claimed = claim.await;
        cleanup.claim = None;
        let fenced = Arc::new(claimed.map_err(|error| {
            Error::CheckpointStore(format!("the attachment claim task failed: {error}"))
        })??);
        // A ledger row the store read but cannot decode (`LedgerUnreadable`:
        // corrupt, older than this build reads, or written by a newer build)
        // is discarded, not refused: refusing failed every attach of the
        // account forever, and an enterprise user whose mailbox stops syncing
        // over bookkeeping they never see expects it to resync instead. The
        // discard is the account-wide clear with a rebaseline-only ledger: rows kept
        // without their ledger would resume past debt nobody remembers, keep
        // completion markers that suppress the re-walk, and keep rows a
        // forgotten purge mark condemned, so sync restarts from empty
        // checkpoints. What is lost: open debt (items outside a re-walk's reach
        // stay missing), operator waivers and blocks, discharge audits and
        // retry budgets. A prior attachment's change receipt acknowledged
        // afterwards (handed to `attach_resuming`, which adopts nothing from
        // the cleared rows, or to `SyncEngine::ack`) on a lineage-free scope
        // still imports its debt, now `Automatic` and unresolved: the decision
        // that closed it went with the ledger, and the re-walk would reopen
        // the same key anyway. Kept on purpose, because the receipt can be
        // the only record of a gap the re-walk cannot reconstruct; the cost is
        // that it can also hold debt the re-walk never raises (an object
        // deleted since), which outlives a clean walk stamped below it and
        // costs a repair. The account demand survives the
        // clear so the consumer projection can be reconciled. A downgrade takes the same path; no
        // compatibility is owed across builds. Any other ledger read error is
        // the store's and fails the attach with nothing touched.
        let pending_coverage = match writer::restore_proof_order(
            &account_id,
            self.checkpoints.as_ref(),
        )
        .await
        {
            Err(Error::LedgerUnreadable(fault)) => {
                tracing::warn!(
                    target: "bifrost.sync.attach",
                    account = ?account_id,
                    fault = %fault,
                    "the debt ledger is unreadable; discarding it with every checkpoint of the account"
                );
                // An error here is an unconfirmed outcome (the clear may have
                // landed with its reply lost); the next attach reads whichever
                // state committed.
                let mut ledger = crate::DebtLedger::default();
                ledger.rebaseline_after_account_clear(crate::RebaselineReason::UnreadableLedger);
                fenced
                    .clear_account_checkpoints(&account_id, ledger)
                    .await?;
                tracing::error!(
                    target: "bifrost.sync.attach",
                    account = ?account_id,
                    fault = %fault,
                    "discarded an unreadable debt ledger: open debt, operator decisions, audits \
                     and retry budgets are lost, and the account syncs from empty checkpoints"
                );
                writer::restore_proof_order(&account_id, self.checkpoints.as_ref()).await?
            }
            other => other?,
        };
        let pending_coverage = Arc::new(pending_coverage);

        // Wire boundary + priority watches.
        let (boundary, boundary_view) = Boundary::new();
        let (priority_tx, priority_rx) = watch::channel(Priority::Normal);
        let (bandwidth_cap_tx, bandwidth_cap_rx) = watch::channel(None);

        // Control handle shared between the SyncControl returned to
        // the consumer and the engine's spawned workers (so workers
        // can call `record_checkpoint`).
        let control = SyncControl::new_with_publications(
            account_id.clone(),
            boundary.clone(),
            priority_tx.clone(),
            bandwidth_cap_tx.clone(),
            Arc::clone(&pending_coverage),
        );

        control.set_writer_step_budget(self.config.reopen_step_timeout);
        control.bind_control_events(account_control_tx);
        control.bind_retirement_store(&fenced);
        cursors.bind_retirement_control(&control);

        let (ack_tx, ack_rx) = mpsc::channel::<WriterRequest>(256);
        let writer = WriterHandle::new(ack_tx)
            .with_coverage(Arc::clone(&pending_coverage))
            .with_registry(Arc::clone(&cursors));
        let account_span = cleanup.span.clone();
        cleanup.writer = Some(tokio::spawn(crate::telemetry::worker(
            &account_span,
            crate::engine::context::WorkerRole::AckWriter,
            ack_writer(
                account_id.clone(),
                writer::WriterStore::Claimed(fenced),
                control.clone(),
                Arc::clone(&pending_coverage),
                writer.inbox(ack_rx),
            ),
        )));

        // Drive cursor establishment per scope. We do this before
        // spawning stream workers because multiplexer + backfill
        // need the registry pre-populated for `Ready` scopes. For
        // `EstablishViaInventory` scopes the inventory walk IS the
        // cursor establishment AND surfaces inventory items - we
        // defer those walks until the slot can be subscribed to, so
        // consumers observe cold-start data the same way they observe
        // live changes.
        let (discovered, evidence) = discover_topology_from(opened.as_ref()).await?;
        // Read every discovered scope's stored cursor BEFORE establishing any.
        //
        // An unreadable row (an envelope outside the migration window, or one
        // failing validation) has unknowable provenance, and a release that
        // moves the envelope makes EVERY row unreadable at once. Healing each
        // row per scope, as attach once did, deleted the only evidence before
        // any protocol door could fail, so the account-wide schema reset never
        // ran and every completion marker survived to suppress the inventory
        // walk that re-mints ids under the new encoding. One unreadable row
        // therefore clears every change cursor and backfill row of the account,
        // undiscovered scopes included; the debt ledger survives. Corruption and
        // downgrade take the same path, conservatively: those signals cannot be
        // told apart from an encoding change. A failed clear fails the attach -
        // establishing fresh over surviving markers would recreate the defect.
        // A per-scope reset was considered and refused: it needs independent
        // evidence of the blast radius (a persisted format or identity epoch)
        // that an unreadable row does not carry, and with no compatibility
        // owed across builds a full re-sync is an accepted cost.
        //
        // A scope whose change lane owes a purge the store refuses to complete
        // (a provider deletion's or a restart's mark) is the one exception to
        // "a failed read fails the attach". Its row must not be resumed, and
        // failing the attach over it kept every other folder of the account
        // from syncing for as long as the store refused that one delete; an
        // enterprise user expects the mailbox to sync with that one folder
        // late, not no mail at all. Such a scope stays discovered, is left out
        // of initial establishment and of the deferred inventory, and is
        // handed to a parked restart once the slot exists (see `blocked`
        // below). Any other read failure, an unloadable ledger included, is
        // the account's and still fails the attach.
        //
        // The schema verdict comes first, from the raw rows, before any
        // classified read: that read settles an owed change purge before it
        // reads, and the op-ordered retirement it replays deletes the row
        // asynchronously, so a condemned unreadable row (the only evidence,
        // say, on an account whose other folders hold no change row yet) was
        // deleted unclassified and the clear never ran. The writer serves the
        // raw pass before it loads its ledger, so nothing has been submitted
        // that could delete a row yet. A row that cannot be fetched fails the
        // attach like any failed preflight read; the verdict on every
        // surviving discovered row is the guarantee. Runtime classified reads
        // still purge a condemned row unread: account-wide schema detection is
        // this preflight's, and a runtime reader meets an unreadable row it
        // is handed as a decode failure.
        if writer.inspect_change_rows(discovered.clone()).await? {
            tracing::warn!(
                target: "bifrost.sync.attach",
                account = ?account_id,
                "an unreadable durable cursor; clearing every durable row of the account \
                 and establishing every scope fresh"
            );
            writer.reset_account_for_schema_recovery().await?;
        }
        let barred = writer.prepare_topology(None, &evidence).await?;
        delivery.restore_topology_bars(barred);
        // A paused directive or an unconfirmed establishment can leave a
        // restart intent with its row. Retire the row before a resume or a
        // saved receipt can use it. Replay even if discovery omitted the scope:
        // it can return later in this session with the same condemned position.
        let ledger = writer.get_ledger().await?;
        for scope in &ledger.restart_intents {
            if ledger
                .owed_retirement(scope, crate::PurgeLane::Change)
                .is_some()
                || ledger.purge_owed(scope, crate::PurgeLane::Change)
            {
                // The existing cut discharges the intent on confirmation.
                continue;
            }
            if let Some(op) = control.reserve_classified_restart(scope, || {}) {
                control.start_retirement(
                    op,
                    std::slice::from_ref(scope),
                    &[crate::PurgeLane::Change],
                );
            }
        }
        let scopes: Vec<_> = discovered
            .iter()
            .filter(|scope| !delivery.publication_barred(scope))
            .cloned()
            .collect();
        // Discovery is the account's cursor model, including scopes deferred
        // to inventory that hold no cursor yet; lifecycle mapping reads it.
        cursors.note_discovered(&discovered);
        let mut stored = HashMap::new();
        let mut unreadable = false;
        let mut blocked = HashMap::new();
        // Scopes whose classified read an unsettled backfill-lane retirement
        // refused. Like `blocked` they are left out of establishment and
        // handed to a parked wake once the slot exists, but the wake is a
        // `Resume`: their change row is not condemned.
        let mut deferred: HashMap<CursorScope, crate::cursor::LifecycleEpoch> = HashMap::new();
        // The deferred scopes whose CHANGE lane a writer-owned retirement
        // refused. Their receipts are not adopted: adoption is fenced on that
        // lane, and an owed op may condemn the row it would adopt into, so the
        // receipts are sorted with every unestablished scope's instead.
        let mut change_pending: std::collections::HashSet<CursorScope> =
            std::collections::HashSet::new();
        for scope in &scopes {
            match writer
                .get_change_cursor_classified(scope.clone(), None)
                .await
            {
                Ok(lane) => {
                    // The outer envelope only, deliberately: a payload the
                    // provider refuses (JMAP's retired id encoding) is met at
                    // the changes door after a `Ready` establishment, and that
                    // runtime clear writes the account rebaseline demand whose
                    // sweep re-keys the consumer in this same session. A
                    // provider preflight door would move the clear earlier,
                    // not deliver any mail the runtime clear misses.
                    if lane.checkpoint.as_ref().is_some_and(|cursor| {
                        crate::engine_errors::classify_envelope(
                            cursor,
                            crate::engine_errors::CursorOrigin::Stored,
                            bifrost_types::AccountOperation::EstablishCursor,
                            scope,
                        )
                        .is_err()
                    }) {
                        unreadable = true;
                    }
                    stored.insert(scope.clone(), lane);
                }
                Err(ChangeRead::PurgeBlocked(error)) => {
                    tracing::warn!(
                        target: "bifrost.sync.attach",
                        account = ?account_id,
                        scope = ?scope,
                        error = %error,
                        "the store refuses an owed purge of this scope's change row; \
                         the scope is retried later, the account attaches"
                    );
                    blocked.insert(scope.clone(), (cursors.lifecycle_epoch(scope), None));
                }
                // An unsettled backfill retirement says nothing about the
                // change row, and a change retirement the writer owns (a
                // restored op being replayed, say) is finished by the writer
                // and keeps the row gated until then: retry the folder later
                // as a resume, without condemning it or minting a restart.
                Err(ChangeRead::Pending(error)) => {
                    log_change_pending(&account_id, scope, &error);
                    deferred.insert(scope.clone(), cursors.lifecycle_epoch(scope));
                    change_pending.insert(scope.clone());
                }
                Err(ChangeRead::BackfillDeferred(error)) => {
                    log_backfill_deferred(&account_id, scope, &error);
                    deferred.insert(scope.clone(), cursors.lifecycle_epoch(scope));
                }
                // The classified read never answers a ledger fault as
                // `SchemaIncompatible` (see `purge_read_error`), so this is a
                // verdict about the row.
                Err(ChangeRead::Failed(Error::SchemaIncompatible)) => unreadable = true,
                Err(ChangeRead::Failed(error)) => return Err(error),
            }
        }
        // A refused classified read hands out no row; the raw pass above
        // already judged the row behind it. A row the classified pass finds
        // unreadable after a clean raw pass (a row that changed under it)
        // still takes the clear below.
        if unreadable {
            tracing::warn!(
                target: "bifrost.sync.attach",
                account = ?account_id,
                "an unreadable durable cursor; clearing every durable row of the account \
                 and establishing every scope fresh"
            );
            writer.reset_account_for_schema_recovery().await?;
            stored.clear();
            // The committed clear deleted every row and forgot every bare
            // purge mark, so nothing is blocked any more.
            blocked.clear();
            // An owed retirement op survives the clear on purpose
            // (`DebtLedger::forget_cleared_rows`): it keeps a stalled
            // invalidation from landing on a replacement row. So a backfill
            // or change retirement can still refuse; the reread below finds
            // out, and a deferral is decided again on the cleared rows.
            deferred.clear();
            change_pending.clear();
        }
        // The consumer's saved change receipts, by scope. Adopted per scope
        // before its establishment reads the row, so the establishment, the
        // lineage judgement and the chain the install starts all stand on the
        // adopted row. Nothing of this attachment publishes yet.
        let mut saved_by_scope: HashMap<CursorScope, Vec<crate::cursor::AckToken>> = HashMap::new();
        for token in &saved {
            if let Some(bifrost_types::Checkpoint::Change(cursor)) = token.checkpoint() {
                saved_by_scope
                    .entry(cursor.scope.clone())
                    .or_default()
                    .push(token.clone());
            }
        }
        let mut adopted: Vec<crate::cursor::AckToken> = Vec::new();
        let mut deferred_inventory_scopes = Vec::new();
        for scope in scopes.clone() {
            // A purge-blocked scope's row is condemned: nothing descends from
            // it, so its receipts are only sorted, below.
            if blocked.contains_key(&scope) || change_pending.contains(&scope) {
                continue;
            }
            // A reread refused by an unsettled backfill retirement or a
            // writer-owned change retirement defers the scope like preflight
            // does, and a refused bare purge blocks it, rather than failing
            // the attach.
            let lane = if deferred.contains_key(&scope) {
                None
            } else {
                match stored.remove(&scope) {
                    Some(lane) => Some(lane),
                    // The schema clear advanced the generation, even for lanes
                    // that were empty during preflight.
                    None => match writer
                        .get_change_cursor_classified(scope.clone(), None)
                        .await
                    {
                        Ok(lane) => Some(lane),
                        Err(ChangeRead::BackfillDeferred(error)) => {
                            log_backfill_deferred(&account_id, &scope, &error);
                            deferred.insert(scope.clone(), cursors.lifecycle_epoch(&scope));
                            None
                        }
                        Err(ChangeRead::Pending(error)) => {
                            log_change_pending(&account_id, &scope, &error);
                            deferred.insert(scope.clone(), cursors.lifecycle_epoch(&scope));
                            continue;
                        }
                        Err(ChangeRead::PurgeBlocked(_)) => {
                            blocked.insert(scope.clone(), (cursors.lifecycle_epoch(&scope), None));
                            continue;
                        }
                        Err(read) => return Err(read.into_error()),
                    },
                }
            };
            let mut adopted_here = false;
            if let Some(receipts) = saved_by_scope.remove(&scope) {
                // A store failure fails the attach, as a failed row read does:
                // resuming from the older row would publish from it, and its
                // first acknowledgement would make the handed token
                // ineligible for good, keeping a deleted object the user can
                // never get rid of. The consumer retries the attach with the
                // same tokens, as it retries any failed attach.
                //
                // A scope deferred on its backfill lane adopts too: adoption
                // is fenced on the change lane alone, so the parked resume
                // continues from the adopted position instead of handing the
                // receipts back for a later attach.
                let adoption = writer.adopt_saved(scope.clone(), receipts.clone()).await?;
                if adoption.lost_authority {
                    // A change retirement took the scope: it is not
                    // established here, and the receipts it did not adopt
                    // take the path of every unestablished scope.
                    let rest: Vec<_> = receipts
                        .into_iter()
                        .filter(|token| !adoption.adopted.contains(token))
                        .collect();
                    adopted.extend(adoption.adopted);
                    saved_by_scope.insert(scope.clone(), rest);
                    deferred
                        .entry(scope.clone())
                        .or_insert_with(|| cursors.lifecycle_epoch(&scope));
                    continue;
                }
                adopted.extend(adoption.adopted);
                adopted_here = true;
            }
            let Some(mut lane) = lane else {
                continue;
            };
            if adopted_here {
                lane = match writer
                    .get_change_cursor_classified(scope.clone(), None)
                    .await
                {
                    Ok(lane) => lane,
                    // The receipts are adopted into the row already, so the
                    // parked resume continues from the adopted position.
                    Err(ChangeRead::BackfillDeferred(error)) => {
                        log_backfill_deferred(&account_id, &scope, &error);
                        deferred.insert(scope.clone(), cursors.lifecycle_epoch(&scope));
                        continue;
                    }
                    Err(ChangeRead::Pending(error)) => {
                        log_change_pending(&account_id, &scope, &error);
                        deferred.insert(scope.clone(), cursors.lifecycle_epoch(&scope));
                        continue;
                    }
                    Err(ChangeRead::PurgeBlocked(_)) => {
                        blocked.insert(scope.clone(), (cursors.lifecycle_epoch(&scope), None));
                        continue;
                    }
                    Err(read) => return Err(read.into_error()),
                };
            }
            let established = Self::establish_one(
                &control,
                &writer,
                opened.as_ref(),
                scope.clone(),
                lane,
                Arc::clone(&cursors),
                pending_coverage.scope_fence(&scope),
            )
            .await;
            match established {
                Ok(Established::Scope(InitialScope::Ready)) => {}
                Ok(Established::PurgeBlocked(epoch, op)) => {
                    blocked.insert(scope, (epoch, op));
                }
                Ok(Established::BackfillDeferred(epoch)) => {
                    deferred.insert(scope, epoch);
                }
                Ok(Established::Scope(InitialScope::DeferredInventory(mut inventory))) => {
                    // The writer's account schema reset advances the coverage
                    // fence even before producers exist. Carry that new fence,
                    // or the deferred worker would discard every fresh walk.
                    inventory.fence = pending_coverage.scope_fence(inventory.scope());
                    deferred_inventory_scopes.push(inventory);
                }
                // A scope-local failure must stay scope-local. The running
                // path already quarantines one revoked shared/public scope
                // without touching its siblings (`disable_scope`); attach did
                // not, so a single unreachable shared mailbox or public folder
                // failed the whole account and the consumer got no sync at
                // all - primary mail included. Drop the scope and continue;
                // the next reopen re-runs discovery and picks it back up if
                // access returned.
                Err(Error::Account(error)) if scope_local_establish_failure(&error) => {
                    tracing::warn!(
                        target: "bifrost.sync.attach",
                        account = ?account_id,
                        scope = ?scope,
                        error = %error,
                        "scope-local establishment failure; skipping scope, account continues"
                    );
                }
                Err(other) => return Err(other),
            }
        }

        // Every saved token not adopted is acknowledged the ordinary way: a
        // prior attachment's receipt writes no position there, but its debt
        // reaches the ledger, and that may be the only record of an object a
        // departed attachment could not fetch. A refusal is the token's own
        // answer and fails nothing; a store failure fails the attach, so the
        // consumer keeps the token and retries, rather than being told the
        // attach succeeded with that debt unrecorded.
        //
        // A change token of a scope this attach did not establish (not
        // discovered this time, held back by a refused purge, or whose adoption
        // a change retirement interrupted) is sorted
        // against its scope's row first, writing nothing
        // (`Writer::classify_saved`). One a later attach could still adopt is
        // acknowledged too, for its debt, and handed back unsettled; one the
        // stored row already covers is settled as adoption settles it, with
        // nothing replayed; every other one can never be adopted (a retired
        // lane generation, a condemned or absent row, no path from the row) and
        // is acknowledged and dropped like any token. Without the sort a token
        // of a retired generation came back at every attach while its scope
        // stayed absent, replaying its debt and writing the ledger each time.
        // A store failure fails the attach, as adoption's does.
        let mut kept: Vec<crate::cursor::AckToken> = Vec::new();
        for (scope, receipts) in saved_by_scope {
            let verdict = writer.classify_saved(scope, receipts).await?;
            adopted.extend(verdict.covered);
            kept.extend(verdict.keep);
        }
        let mut unsettled = Vec::new();
        for token in saved {
            if adopted.contains(&token) {
                continue;
            }
            let held = kept.contains(&token).then(|| token.clone());
            match writer.ack(token).await {
                Ok(_) => unsettled.extend(held),
                Err(error @ (Error::AckStore(_) | Error::ShuttingDown)) => return Err(error),
                Err(error) => tracing::debug!(
                    target: "bifrost.sync.attach",
                    account = ?account_id,
                    error = %error,
                    "a saved acknowledgement handed to attach was refused"
                ),
            }
        }

        // Drive membership discovery to populate the push-reconciler's
        // side-index. Bounded stream; one walk per attach.
        self.discover_and_link_memberships(opened.as_ref(), Arc::clone(&cursors))
            .await?;

        let ingress = self
            .sink
            .new_ingress(self.config.multiplexer.watch_capacity);

        // Register per-account budget semaphores.
        self.scheduler.budget().register(account_id.clone());
        if let Some(meter) = &self.bandwidth_meter {
            meter.register_account(account_id.clone());
        }

        // Shutdown token tree: per-slot child of engine root.
        let shutdown = self.root_cancel.child_token();
        // Retirement is the end of owned teardown, not worker shutdown.
        let throttles = Arc::new(throttle_bucket.for_slot(CancellationToken::new()));

        // ArcSwap holds the current `Arc<dyn Account>` so spawned
        // workers see post-reopen handles immediately.
        let current: Arc<ArcSwap<crate::types::Incarnation>> = Arc::new(ArcSwap::from_pointee(
            crate::types::Incarnation::new(opened, crate::types::Incarnation::initial_generation()),
        ));
        let (account_generation_tx, account_generation_rx) =
            watch::channel(crate::types::Incarnation::initial_generation());
        let reopen_lock = Arc::new(AsyncMutex::new(()));

        // Reopen channel: the multiplexer's per-scope tasks raise
        // requests when a stream ends with an `EngineDirective`-class
        // recovery, carrying the originating `AccountError`.
        //
        // Depth 16 with a serial listener, and that pairing was examined and
        // kept. The finding it was raised against ("a full channel wedges
        // every scope") had real force only while poll tasks sent on it WHILE
        // HOLDING THE DRIVE LEASE: a slow reopen then blocked recovery
        // reporting, which blocked the poll task, which blocked push
        // reconciliation for that scope. `CursorRegistry::with_drive` released
        // the lease before that send, and what remains is a bounded channel
        // doing its job - backpressure on the ORIGINATING poll task, and
        // nowhere else. Keep every `reopen_tx.send().await` outside the lease
        // and this stays true. Re-open the question only on evidence that the
        // backpressure crosses into a scope the sender does not own; the bare
        // observation that the channel is bounded and the listener is serial
        // is not that evidence.
        let (reopen_tx, reopen_rx) = mpsc::channel::<SupervisorRequest>(16);
        let pending_deletions = Arc::new(crate::multiplexer::PendingDeletions::default());
        let worker_reopen = ReopenSender::supervisor(reopen_tx.clone());
        let deferred_schema_reset = Arc::new(DeferredSchemaReset::default());
        let lifecycle_inbox = Arc::new(supervisor::LifecycleInbox::new(Arc::clone(
            &deferred_schema_reset,
        )));

        let sink_target = crate::push::SinkTarget {
            ingress: Arc::clone(&ingress),
            delivery: Arc::clone(&delivery),
            reopen_tx: worker_reopen.clone(),
            throttles: Arc::clone(&throttles),
            boundary: boundary_view.clone(),
        };
        // The attachment's first topology revision, allocated here so the
        // sink's identity and the slot's view state name the same attachment.
        let first_revision = crate::TopologyRevision::first();

        let mut workers: Vec<WorkerTask> = Vec::new();

        // Helper to track both the JoinHandle and a clone of its
        // AbortHandle so detach can fire `abort()` on timeout.
        let mut spawn = |role: crate::engine::context::WorkerRole,
                         fut: tokio::task::JoinHandle<()>| {
            workers.push(WorkerTask {
                role,
                abort: fut.abort_handle(),
                join: fut,
            });
        };

        // Transfer the early writer into slot teardown ownership only after
        // all fallible discovery and establishment operations have completed.
        spawn(
            crate::engine::context::WorkerRole::AckWriter,
            cleanup.writer.take().expect("attach owns writer"),
        );

        // Poll-task ownership only. Terminal verdicts live in `cursors`,
        // shared by polling and reconciliation independently of task ownership.
        let scope_tokens: crate::multiplexer::ScopeTokens =
            Arc::new(std::sync::Mutex::new(HashMap::new()));

        // Keep the attachment's local subscriber across the task boundary
        // so reconcile spans can link to webhook intake on that subscriber.
        let reconciler = crate::push::Reconciler {
            account_id: account_id.clone(),
            account: Arc::clone(&current),
            cursors: Arc::clone(&cursors),
            delivery: Arc::clone(&delivery),
            boundary: boundary_view.clone(),
            shutdown: shutdown.clone(),
            control: control.clone(),
            reopen_tx: worker_reopen.clone(),
            throttles: Arc::clone(&throttles),
            scheduler: self.scheduler.clone(),
            account_generation: account_generation_rx.clone(),
            #[cfg(test)]
            attempts: None,
        };
        spawn(
            crate::engine::context::WorkerRole::PushReconciler,
            tokio::spawn(
                crate::telemetry::worker(
                    &account_span,
                    crate::engine::context::WorkerRole::PushReconciler,
                    reconciler.run(Arc::clone(&ingress)),
                )
                .with_current_subscriber(),
            ),
        );

        let (push_health_tx, _) = watch::channel(crate::push::health::PushHealth {
            generation: crate::types::Incarnation::initial_generation(),
            lanes: bifrost_types::effective_push_lanes(current.load().as_ref().as_ref())
                .into_iter()
                .map(|spec| crate::push::health::PushLaneHealth {
                    lane: spec.lane,
                    kind: spec.kind,
                    state: crate::push::health::PushLaneState::Starting,
                })
                .collect(),
        });
        let (push_topology_tx, push_topology_rx) =
            watch::channel(crate::engine::PushTopologyGeneration::default());
        let (push_retired_tx, _) = watch::channel(crate::types::Incarnation::initial_generation());
        let push_supervisor = crate::push::supervisor::PushSupervisor {
            account_id: account_id.clone(),
            current: Arc::clone(&current),
            cursors: Arc::clone(&cursors),
            generation: account_generation_rx.clone(),
            topology: push_topology_rx,
            ingress: Arc::clone(&ingress),
            delivery: Arc::clone(&delivery),
            reopen_tx: reopen_tx.clone(),
            throttles: Arc::clone(&throttles),
            boundary: boundary_view.clone(),
            shutdown: shutdown.clone(),
            health: push_health_tx.clone(),
            retired: push_retired_tx.clone(),
            drain_bound: self.config.detach_timeout / 2,
        };
        spawn(
            crate::engine::context::WorkerRole::PushSupervisor,
            tokio::spawn(crate::telemetry::worker(
                &account_span,
                crate::engine::context::WorkerRole::PushSupervisor,
                push_supervisor.run(),
            )),
        );

        // Spawn the multiplexer.
        let multiplexer_cancel = shutdown.child_token();
        let mux = Multiplexer {
            account_id: account_id.clone(),
            account: Arc::clone(&current),
            account_generation: account_generation_rx,
            cursors: Arc::clone(&cursors),
            config: self.config.multiplexer,
            boundary: boundary_view.clone(),
            delivery: Arc::clone(&delivery),
            control: control.clone(),
            shutdown: multiplexer_cancel.clone(),
            reopen_tx: worker_reopen
                .with_lifecycle(Arc::clone(&lifecycle_inbox), Arc::clone(&pending_deletions)),
            scope_tokens: Arc::clone(&scope_tokens),
            throttles: Arc::clone(&throttles),
            scheduler: self.scheduler.clone(),
        };
        spawn(
            crate::engine::context::WorkerRole::Multiplexer,
            tokio::spawn(crate::telemetry::worker(
                &account_span,
                crate::engine::context::WorkerRole::Multiplexer,
                mux.run(),
            )),
        );

        // Spawn the backfill orchestrator. It walks the registered
        // scopes and runs one `BackfillRunner::run_partition` per
        // scope under a default policy. Items + checkpoints flow onto
        // the same per-account broadcast.
        // The de-dup set the partition runner filters against. Nothing
        // populates it - see the `LiveSupersedes` type docs for why
        // broadcasting a live change is not evidence the consumer got
        // it, and therefore not a sound basis for suppressing that
        // object's inventory copy.
        let live_supersedes = Arc::new(LiveSupersedes::new());

        // The attach's Topology marker, installed before the slot is
        // published, so every numbered receiver's first item is it (ruling 10
        // of the consumer rebaseline design). Binding the gate to the ledger
        // here lets the writer reach the issuance before anyone subscribes.
        // The account demand is read after establishment, which can clear the
        // account and write a new one.
        let _ = delivery.claim_ledger(&pending_coverage);
        let account_demand = writer
            .get_ledger()
            .await?
            .rebaseline_demands()
            .iter()
            .find(|demand| demand.target == crate::RebaselineTarget::Account)
            .map(|demand| demand.id);
        delivery.set_topology_demand(account_demand);
        delivery.install_topology(evidence.clone());
        writer.activate_topology().await?;

        // The slot-wide handle bundle every spawned worker below shares.
        // Cheap to clone; see `SlotContext`.
        let ctx = Arc::new_cyclic(|self_ref| AccountSlot {
            self_ref: std::sync::Weak::clone(self_ref),
            viewed_scopes: std::sync::Mutex::new(crate::consumer::ViewState::attached(
                first_revision,
                discovered,
                open_skips
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone(),
                evidence,
            )),
            cutover_sealed: Default::default(),
            bandwidth_budget: bandwidth_budget.clone(),
            factory: Arc::clone(&factory),
            current: Arc::clone(&current),
            cursors: Arc::clone(&cursors),
            account_id: account_id.clone(),
            control: control.clone(),
            throttles: Arc::clone(&throttles),
            boundary: boundary.clone(),
            capabilities: Arc::clone(&capabilities),
            subscriptions: Arc::new(SubscriptionRegistry::with_admission(
                shutdown.clone(),
                Arc::clone(
                    self.push_admissions
                        .entry(account_id.clone())
                        .or_default()
                        .value(),
                ),
            )),
            account_generation_tx: account_generation_tx.clone(),
            push_retired_tx: push_retired_tx.clone(),
            push_topology_tx: push_topology_tx.clone(),
            push_drain_wait: self.config.detach_timeout,
            close_wait: self.config.detach_timeout,
            reopen_step_wait: self.config.reopen_step_timeout,
            reopen_lock: Arc::clone(&reopen_lock),
            open_skips: Arc::clone(&open_skips),
            shutdown: shutdown.clone(),
            writer: std::sync::Mutex::new(Some(writer.clone())),
            coverage: Arc::clone(&pending_coverage),
            subscriber_notify: Arc::clone(&subscriber_notify),
            scheduler: self.scheduler.clone(),
            delivery: Arc::clone(&delivery),
            backfill_capacity: self.config.backfill.lane_capacity,
            reopen_tx: reopen_tx.clone(),
            deferred_repairs: Arc::new(DeferredScopeRepairs::new()),
            pending_deletions,
            lifecycle_inbox,
            deferred_schema_reset,
            scope_tokens: Arc::clone(&scope_tokens),
            push_health_tx,
            multiplexer: MultiplexerHandle {
                cancel: multiplexer_cancel,
            },
            _sentinel_rx: sentinel_rx,
            _account_control_sentinel: account_control_sentinel,
            attachment: cleanup.attachment,
            span: account_span.clone(),
            workers: std::sync::Mutex::new(Vec::new()),
            registrations: std::sync::Mutex::new(Some(context::SlotRegistrations {
                account_id: account_id.clone(),
                sink: Arc::clone(&self.sink),
                budget: self.scheduler.budget(),
                backfill_registry: Arc::clone(&self.backfill_registry),
                bandwidth_meter: self.bandwidth_meter.clone(),
            })),
        });

        // The retry owner of every scope whose purge the store refused above:
        // a restart parked on the capacity recheck, at the epoch preflight
        // decided under (a deletion since makes it inert, and the supervisor
        // unparks it). Its wake runs `establish_if_absent`, whose read retries
        // the settle and re-parks on another refusal, and which establishes
        // the folder fresh once the purge lands. Seeded before the supervisor
        // exists, so nothing it dispatches can see the scope unowned.
        for (scope, (epoch, op)) in blocked {
            ctx.deferred_repairs.record_purge(scope.clone(), epoch, op);
            ctx.deferred_repairs.owe_purge(
                scope,
                epoch,
                Some(ctx.current.load().generation()),
                &ctx,
            );
        }
        // A backfill-deferred scope's retry owner: a `Resume` on the capacity
        // recheck, which records no condemnation. Its wake re-reads the row
        // and resumes it once the backfill retirement settles, or parks again.
        for (scope, epoch) in deferred {
            ctx.deferred_repairs.park_capacity(
                scope,
                epoch,
                Some(ctx.current.load().generation()),
                super::recovery::ScopeRepair::Resume,
                &ctx,
            );
        }

        let backfill_wiring = BackfillWiring {
            live: Arc::clone(&live_supersedes),
            registry: Arc::clone(&self.backfill_registry),
            config: self.config.backfill,
            fusion_owned_scopes: deferred_inventory_scopes
                .iter()
                .map(|inventory| inventory.scope().clone())
                .collect(),
        };
        let backfill_ctx = Arc::clone(&ctx);
        spawn(
            crate::engine::context::WorkerRole::BackfillOrchestrator,
            tokio::spawn(crate::telemetry::worker(
                &account_span,
                crate::engine::context::WorkerRole::BackfillOrchestrator,
                async move {
                    run_backfill_orchestrator(backfill_ctx, backfill_wiring).await;
                },
            )),
        );

        // Deferred inventory establishment must happen after the slot
        // can be subscribed to. The worker waits for a real subscriber
        // before broadcasting cold-start inventory batches, so those
        // batches do not vanish during attach.
        if !deferred_inventory_scopes.is_empty() {
            let inventory_ctx = Arc::clone(&ctx);
            // Sampled here, not on the worker's first poll: a reattach can
            // commit before that poll, and the items are this attach's
            // observation, not the replacement's.
            let recorded = ctx.current.load().generation();
            spawn(
                crate::engine::context::WorkerRole::DeferredInventory,
                tokio::spawn(crate::telemetry::worker(
                    &account_span,
                    crate::engine::context::WorkerRole::DeferredInventory,
                    async move {
                        run_deferred_inventory_establishment(
                            inventory_ctx,
                            deferred_inventory_scopes,
                            recorded,
                            false,
                        )
                        .await;
                    },
                )),
            );
        }

        // The account supervisor serializes recovery and lifecycle requests.
        spawn(
            crate::engine::context::WorkerRole::ReopenListener,
            tokio::spawn(crate::telemetry::worker(
                &account_span,
                crate::engine::context::WorkerRole::ReopenListener,
                super::supervisor::run(Arc::clone(&ctx), reopen_rx),
            )),
        );

        let rebaseline_ctx = Arc::clone(&ctx);
        spawn(
            crate::engine::context::WorkerRole::Rebaseline,
            tokio::spawn(crate::telemetry::worker(
                &account_span,
                crate::engine::context::WorkerRole::Rebaseline,
                super::rebaseline::run(rebaseline_ctx),
            )),
        );

        if let Some(interval) = self.config.push.orphan_teardown_retry_interval {
            let retrier_ctx = Arc::clone(&ctx);
            spawn(
                crate::engine::context::WorkerRole::OrphanTeardownRetrier,
                tokio::spawn(crate::telemetry::worker(
                    &account_span,
                    crate::engine::context::WorkerRole::OrphanTeardownRetrier,
                    super::orphan_teardown::run_orphan_teardown_retrier(retrier_ctx, interval),
                )),
            );
        }

        // Bandwidth feed: optional periodic task that polls
        // `BandwidthMeter::account(id).observed_bps()` into the
        // control's atomic.
        if let Some(meter) = &self.bandwidth_meter {
            let meter_handle = Arc::clone(meter);
            let bw_aid = account_id.clone();
            let bw_control = control.clone();
            let bw_shutdown = shutdown.clone();
            spawn(
                crate::engine::context::WorkerRole::BandwidthFeed,
                tokio::spawn(async move {
                    let view = meter_handle.account(bw_aid);
                    loop {
                        tokio::select! {
                            () = bw_shutdown.cancelled() => return,
                            () = tokio::time::sleep(Duration::from_secs(1)) => {
                                let bps = view.observed_bps();
                                bw_control.observe_bandwidth(bps);
                            }
                        }
                    }
                }),
            );
        }

        // Start policy forwarding after the last fallible await. A failed
        // attach has no installed slot to revoke the applier before a retry.
        {
            let applying = control.clone();
            let control_budget = bandwidth_budget.clone();
            let control_account = Arc::clone(&current);
            let control_shutdown = shutdown.clone();
            let mut priority_view = priority_rx.clone();
            let mut bandwidth_view = bandwidth_cap_rx.clone();
            spawn(
                crate::engine::context::WorkerRole::ControlApplier,
                tokio::spawn(crate::telemetry::worker(
                    &account_span,
                    crate::engine::context::WorkerRole::ControlApplier,
                    async move {
                        let apply = || {
                            let account = control_account.load_full();
                            applying.apply_priority_to(account.as_ref().as_ref());
                            applying.apply_bandwidth_cap(|cap| {
                                if let Some(budget) = &control_budget {
                                    budget.set_cap(cap.map(bifrost_types::BandwidthCap::get));
                                }
                                // Sample the installed handle under the watch borrow.
                                // Cutover replays under the same borrow.
                                control_account.load().account().set_bandwidth_cap(cap);
                            });
                        };
                        apply();
                        loop {
                            tokio::select! {
                                () = control_shutdown.cancelled() => return,
                                changed = priority_view.changed() => {
                                    if changed.is_err() {
                                        return;
                                    }
                                    apply();
                                }
                                changed = bandwidth_view.changed() => {
                                    if changed.is_err() {
                                        return;
                                    }
                                    apply();
                                }
                            }
                        }
                    },
                )),
            );
        }

        *ctx.workers.lock().expect("worker list lock poisoned") = workers;
        // Published with the slot, once nothing fallible remains: a failed
        // attach leaves no sink entry retaining its closed provider, and
        // `SlotRegistrations` (above) owns the unregister from here.
        self.sink.register(
            account_id.clone(),
            sink_target,
            crate::push::SinkIdentity {
                cursors: Arc::clone(&cursors),
                attachment: first_revision.attachment(),
                current: Arc::clone(&current),
            },
        );
        self.accounts.insert(account_id.clone(), ctx);

        Ok((control, unsettled))
    }

    // ---------- internal helpers ----------

    /// Attach preflights every durable row before this shared decision, since
    /// one unreadable row requires an account-wide reset before any scope starts.
    /// Inventory is deferred until subscription so cold-start mail is delivered.
    async fn establish_one(
        control: &SyncControl,
        writer: &WriterHandle,
        account: &dyn Account,
        scope: CursorScope,
        mut lane: crate::ChangeLaneRead,
        cursors: Arc<CursorRegistry>,
        fence: crate::cursor::ScopeFence,
    ) -> Result<Established, Error> {
        let mut fence = fence;
        // A crash immediately after a slot cutover can leave the previous
        // native selection's row durable. Reject it before any live drive.
        if lane
            .checkpoint
            .as_ref()
            .is_some_and(|cursor| account.cursor_selection_changed(cursor))
        {
            let epoch = cursors.lifecycle_epoch(&scope);
            let (op, reset) =
                super::establish::retire_for_classified_restart(control, writer, &scope).await;
            match reset {
                Ok(()) => {}
                Err(Error::ShuttingDown) => return Err(Error::ShuttingDown),
                Err(_) => return Ok(Established::PurgeBlocked(epoch, op)),
            }
            fence = control.publication_ledger().scope_fence(&scope);
            lane = match writer
                .get_change_cursor_classified(scope.clone(), None)
                .await
            {
                Ok(lane) => lane,
                // The restart committed; only a backfill retirement or a
                // writer-owned change retirement holds the walk back, so the
                // parked resume walks the emptied row. A refused bare purge
                // blocks this scope alone. Either one failed every folder of
                // the attach before.
                Err(ChangeRead::BackfillDeferred(_) | ChangeRead::Pending(_)) => {
                    return Ok(Established::BackfillDeferred(epoch));
                }
                Err(ChangeRead::PurgeBlocked(_)) => {
                    return Ok(Established::PurgeBlocked(epoch, None));
                }
                Err(read) => return Err(read.into_error()),
            };
        }
        let fresh = lane.checkpoint.is_none();
        let decision =
            super::establish::establishment(account, &scope, lane.checkpoint.clone()).await?;
        if let Some(reason) = super::establish::rebaseline_reason(fresh, &decision) {
            writer
                .ensure_rebaseline_demand(scope.clone(), fence, reason, None)
                .await?;
        }
        match decision {
            super::establish::Establishment::Ready(cursor) => {
                // Nothing publishes yet, so no establishment owner is needed:
                // the lineage judgement runs before any producer exists.
                let origin = if fresh {
                    super::establish::EstablishOrigin::CreatedFresh
                } else {
                    super::establish::EstablishOrigin::ResumedStored
                };
                // Producers start only after attach, and each reads the scope
                // fence when it starts, so the fence a bootstrap begin moves
                // needs no carrying here.
                match super::establish::ready_lineage(
                    account, writer, &scope, &cursor, origin, &mut fence, &mut lane,
                )
                .await?
                {
                    super::establish::ReadyLineage::Adopted => {}
                    super::establish::ReadyLineage::Deferred => {
                        return Ok(Established::BackfillDeferred(
                            cursors.lifecycle_epoch(&scope),
                        ));
                    }
                    super::establish::ReadyLineage::Condemned => {
                        // A stored cursor of a retired lineage: drop it and
                        // establish the scope by a fresh walk, as a restart
                        // would. The caller re-reads the moved fence.
                        //
                        // A refused reset leaves the row condemned by the
                        // change-lane mark it owed, so like a refused purge at
                        // preflight it blocks this scope only: the scope goes
                        // to a parked restart and the account attaches.
                        let epoch = cursors.lifecycle_epoch(&scope);
                        let (op, reset) = super::establish::retire_for_classified_restart(
                            control, writer, &scope,
                        )
                        .await;
                        match reset {
                            Ok(()) => {}
                            Err(Error::ShuttingDown) => return Err(Error::ShuttingDown),
                            Err(error) => {
                                tracing::warn!(
                                    target: "bifrost.sync.attach",
                                    scope = ?scope,
                                    error = %error,
                                    "a retired lineage's cursor could not be purged; \
                                     the scope is retried later, the account attaches"
                                );
                                return Ok(Established::PurgeBlocked(epoch, op));
                            }
                        }
                        let lane = match writer
                            .get_change_cursor_classified(scope.clone(), None)
                            .await
                        {
                            Ok(lane) => lane,
                            // Classified as the reread after a selection reset.
                            Err(ChangeRead::BackfillDeferred(_) | ChangeRead::Pending(_)) => {
                                return Ok(Established::BackfillDeferred(epoch));
                            }
                            Err(ChangeRead::PurgeBlocked(_)) => {
                                return Ok(Established::PurgeBlocked(epoch, None));
                            }
                            Err(read) => return Err(read.into_error()),
                        };
                        return Ok(Established::Scope(InitialScope::DeferredInventory(
                            DeferredInventory {
                                lane_generations: lane.generations(),
                                epoch,
                                fence: crate::cursor::PendingCoverage::initial_fence(),
                                kind: DeferredKind::Start(scope),
                            },
                        )));
                    }
                }
                // The live chain this install starts (`cursor::chain`): rooted
                // at the stored row it resumes, or, fresh, written under its
                // own depth-0 position, which the chain descends from.
                let chain = if fresh {
                    let chain = crate::cursor::ChainPosition::start(None);
                    // No coverage claim: the single writer preserves debt.
                    // Unstamped: initial attach runs before any producer that
                    // could retire a scope, so nothing can be queued ahead.
                    writer
                        .persist_established_under(
                            cursor.clone(),
                            None,
                            lane.generation,
                            Some(chain.tag),
                        )
                        .await?;
                    chain
                } else {
                    crate::cursor::ChainPosition::start(
                        lane.row_tag
                            .filter(|_| lane.checkpoint.as_ref() == Some(&cursor)),
                    )
                };
                cursors.put_registered(crate::cursor::RegisteredCursor {
                    continuity_lost: account.cursor_continuity_lost(&cursor),
                    cursor,
                    lane_generation: Some(lane.generation),
                    chain: Some(chain),
                });
                Ok(Established::Scope(InitialScope::Ready))
            }
            super::establish::Establishment::Resume { cursor, .. } => Ok(Established::Scope(
                InitialScope::DeferredInventory(DeferredInventory {
                    lane_generations: lane.generations(),
                    epoch: cursors.lifecycle_epoch(&scope),
                    fence: crate::cursor::PendingCoverage::initial_fence(),
                    kind: DeferredKind::Resume(cursor),
                }),
            )),
            super::establish::Establishment::Inventory => Ok(Established::Scope(
                InitialScope::DeferredInventory(DeferredInventory {
                    lane_generations: lane.generations(),
                    epoch: cursors.lifecycle_epoch(&scope),
                    fence: crate::cursor::PendingCoverage::initial_fence(),
                    kind: DeferredKind::Start(scope),
                }),
            )),
        }
    }

    /// Drive the bounded `discover_memberships` stream to completion
    /// and link each `MembershipScope` to a covering `CursorScope` in
    /// the registry. This populates the side-index the push reconciler
    /// consults on `HintPayload::SpecificMembership`.
    ///
    /// Cost is one bounded enumeration per attach; the engine accepts
    /// that cost to make hint-targeted reconciles actually scope-bound.
    async fn discover_and_link_memberships(
        &self,
        account: &dyn Account,
        cursors: Arc<CursorRegistry>,
    ) -> Result<(), Error> {
        link_discovered_memberships(account, &cursors).await
    }
}

pub(super) async fn discover_topology_from(
    account: &dyn Account,
) -> Result<(Vec<CursorScope>, bifrost_types::TopologyEvidence), Error> {
    use bifrost_types::{TopologyDiscovery, TopologyEvidence};

    let mut scopes = Vec::new();
    let mut evidence = TopologyEvidence::default();
    let mut finished = false;
    let mut has_unclassified = false;
    let mut stream = account.discover_topology();
    while let Some(event) = stream.next().await {
        match event {
            SyncEvent::Batch(batch) => {
                for item in batch.items {
                    match item {
                        TopologyDiscovery::Namespace(namespace) => {
                            scopes.extend(namespace.discovered.iter().cloned());
                            evidence.namespaces.push(namespace);
                        }
                        TopologyDiscovery::Unclassified(scope) => {
                            has_unclassified = true;
                            scopes.push(scope);
                        }
                        TopologyDiscovery::Families {
                            authoritative,
                            complete,
                        } => {
                            evidence.authoritative_families = authoritative;
                            evidence.families_complete = complete;
                        }
                        _ => {}
                    }
                }
            }
            SyncEvent::Done(_) => {
                finished = true;
                break;
            }
            SyncEvent::Terminated(err) => return Err(Error::Account(err)),
            _ => {}
        }
    }
    // A truncated listing can omit namespaces, and unclassified scopes can
    // hide bindings. Keep the positive scope list for establishment in both
    // cases, but remove any authority to infer a historical scope's absence.
    if !finished || has_unclassified {
        evidence.authoritative_families.clear();
        evidence.families_complete = false;
        for namespace in &mut evidence.namespaces {
            if matches!(
                namespace.disposition,
                bifrost_types::NamespaceDisposition::Complete
            ) {
                namespace.disposition = bifrost_types::NamespaceDisposition::Incomplete(Vec::new());
            }
        }
    }
    Ok((scopes, evidence))
}

/// One deferred establishment waiting in, or walking for, the worker.
///
/// A delayed item keeps its position and fences, but owns no resources.
///
/// Each item carries two generations. `parked` is set only by a capacity park
/// and binds the item itself: a replacement's discovery owns a capacity-parked
/// scope, so the worker drops it after a reattach. `provenance` is the
/// incarnation whose observation its fence and resume cursor are: the
/// attach's, until the item actually walks, then the walked one. The worker
/// still walks an unparked item under a replacement, but an `EstablishIfAbsent`
/// it raises is stamped with the provenance, so an old observation cannot
/// order a reset of a scope a replacement has staged its own obligation for.
struct QueuedEstablishment {
    inventory: DeferredInventory,
    until: tokio::time::Instant,
    parked: Option<crate::types::AccountGeneration>,
    provenance: crate::types::AccountGeneration,
    /// Position in the provider's discovery order, which is its
    /// establishment preference (`Account::discover_cursor_scopes`).
    rank: usize,
    /// Consecutive transient failures of this scope's walk, for its backoff.
    failures: u32,
    /// Set when a transient failure requeued the item: its walk may have
    /// durably advanced the scope's row, so the next attempt re-reads it
    /// rather than repeating its frozen input (a rewound snapshot baseline
    /// can lose a deletion, and a fresh start wastes acknowledged pages).
    reread: bool,
}

/// What one walk attempt hands back to the dispatcher.
enum Step {
    Requeue(Box<QueuedEstablishment>),
    Finished,
}

/// The first and largest delay between a deferred walk's transient failures.
const WALK_RETRY_BASE: Duration = Duration::from_secs(2);
const WALK_RETRY_CAP: Duration = Duration::from_secs(300);

/// Deferred inventory establishment for one attachment: every scope attach
/// handed over, walked under the account's budget until it holds a cursor or
/// recovery owns it.
///
/// Walks run concurrently, up to [`establishment_cap`]. An enterprise user on
/// a large mailbox expects new mail in Inbox while Archive is still listing,
/// so no walk waits for an unrelated folder's to finish. Among the items ready
/// to start, a scope the user is viewing goes first, then the provider's
/// discovery order (which puts Inbox at the head). In-flight walks are never
/// preempted for priority. All the per-item work, every wait and recovery
/// included, runs inside the item's own future, polled by this one task: one
/// walk waiting on the reopen lock or the listener never stops a sibling from
/// observing its own preemption and letting go of its scope, and detach still
/// has one task to abort for all of them.
pub(super) async fn run_deferred_inventory_establishment(
    ctx: SlotContext,
    scopes: Vec<DeferredInventory>,
    recorded: crate::types::AccountGeneration,
    reread: bool,
) {
    use futures::stream::FuturesUnordered;
    let now = tokio::time::Instant::now();
    let mut queue: Vec<QueuedEstablishment> = scopes
        .into_iter()
        .enumerate()
        .map(|(rank, inventory)| QueuedEstablishment {
            inventory,
            until: now,
            parked: None,
            provenance: recorded,
            rank,
            failures: 0,
            reread,
        })
        .collect();
    // Membership refreshes after an establishment are account-wide walks of
    // the same listing; concurrent walks take turns rather than running
    // several identical ones at once.
    let memberships = Arc::new(AsyncMutex::new(()));
    let mut running = FuturesUnordered::new();
    loop {
        let cap = establishment_cap(&ctx);
        let now = tokio::time::Instant::now();
        // Shutdown starts nothing new and leaves each walk in flight to end at
        // its own shutdown arms, as the walk would alone; detach's worker
        // deadline is what bounds one that has none (a membership refresh).
        if ctx.shutdown.is_cancelled() {
            queue.clear();
        }
        // Rank only once a reader is there: an item picked before then would
        // hold its place through the wait, ahead of a folder the user opened
        // meanwhile. Each item still waits for a reader itself, since one can
        // leave again.
        if running.is_empty()
            && !queue.is_empty()
            && !wait_for_real_subscriber(&ctx.delivery, &ctx.subscriber_notify, &ctx.shutdown).await
        {
            return;
        }
        while running.len() < cap && !ctx.shutdown.is_cancelled() {
            let viewed = ctx
                .viewed_scopes
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .scopes
                .clone();
            let Some(index) = queue
                .iter()
                .enumerate()
                .filter(|(_, item)| item.until <= now)
                .min_by_key(|(_, item)| {
                    let scope = item.inventory.scope();
                    (viewed.get(scope) != Some(&item.inventory.epoch), item.rank)
                })
                .map(|(index, _)| index)
            else {
                break;
            };
            let item = queue.swap_remove(index);
            running.push(walk_deferred_item(
                Arc::clone(&ctx),
                item,
                Arc::clone(&memberships),
            ));
        }
        if queue.is_empty() && running.is_empty() {
            return;
        }
        let wake = (running.len() < cap)
            .then(|| queue.iter().map(|item| item.until).min())
            .flatten();
        tokio::select! {
            () = ctx.shutdown.cancelled(), if running.is_empty() => return,
            Some(step) = running.next(), if !running.is_empty() => {
                if let Step::Requeue(item) = step {
                    queue.push(*item);
                }
            }
            () = async {
                match wake {
                    Some(until) => tokio::time::sleep_until(until).await,
                    None => std::future::pending().await,
                }
            } => {}
        }
    }
}

/// How many deferred walks of this account may run at once: the provider's
/// ceiling (`Account::establishment_concurrency`), and never so many that the
/// account's sync budget has no permit left for the live polls of scopes
/// already established.
fn establishment_cap(ctx: &SlotContext) -> usize {
    let engine = ctx
        .scheduler
        .budget()
        .config()
        .sync_permits()
        .saturating_sub(1)
        .max(1);
    let current = ctx.current.load_full();
    current
        .as_ref()
        .as_ref()
        .establishment_concurrency()
        .map_or(engine, |provider| provider.get().min(engine))
}

/// Start a deferred-inventory worker for a reattach's walking
/// establishments, owned by the incarnation the cutover installed. Each item
/// rereads its lane under its owner before it walks. Tracked with the slot's
/// workers so detach aborts it; a worker started after detach took the list
/// ends at its shutdown arms.
pub(super) fn spawn_deferred_walks(
    slot: &SlotContext,
    walks: Vec<DeferredInventory>,
    installed: crate::types::AccountGeneration,
) {
    let ctx = Arc::clone(slot);
    let join = tokio::spawn(crate::telemetry::worker(
        &slot.span,
        crate::engine::context::WorkerRole::DeferredInventory,
        async move {
            run_deferred_inventory_establishment(ctx, walks, installed, true).await;
        },
    ));
    let abort = join.abort_handle();
    slot.workers
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push(crate::engine::context::WorkerTask {
            role: crate::engine::context::WorkerRole::DeferredInventory,
            join,
            abort,
        });
}

/// One attempt at one deferred establishment.
#[allow(clippy::too_many_lines)]
async fn walk_deferred_item(
    ctx: SlotContext,
    item: QueuedEstablishment,
    memberships: Arc<AsyncMutex<()>>,
) -> Step {
    let account = Arc::clone(&ctx.current);
    let account_id = ctx.account_id.clone();
    let control = ctx.control.clone();
    let cursors = Arc::clone(&ctx.cursors);
    let coverage = Arc::clone(&ctx.coverage);
    let scheduler = ctx.scheduler.clone();
    let shutdown = ctx.shutdown.clone();
    let throttles = Arc::clone(&ctx.throttles);
    let writer_tx = ctx.writer();
    let QueuedEstablishment {
        mut inventory,
        parked: parked_generation,
        mut provenance,
        rank,
        failures,
        mut reread,
        ..
    } = item;
    let requeue = |inventory: DeferredInventory,
                   until: tokio::time::Instant,
                   parked: Option<crate::types::AccountGeneration>,
                   provenance: crate::types::AccountGeneration,
                   failures: u32,
                   reread: bool| {
        Step::Requeue(Box::new(QueuedEstablishment {
            inventory,
            until,
            parked,
            provenance,
            rank,
            failures,
            reread,
        }))
    };
    // Subscription is not permanent: the last reader may leave during a
    // walk or between scopes. Keep undelivered work here until a reader
    // joins, without spending recovery retries or polling the provider.
    if !wait_for_real_subscriber(&ctx.delivery, &ctx.subscriber_notify, &shutdown).await {
        return Step::Finished;
    }
    let scope = inventory.scope().clone();
    if shutdown.is_cancelled() {
        return Step::Finished;
    }
    if cursors.lifecycle_epoch(&scope) != inventory.epoch
        || parked_generation.is_some_and(|generation| generation != account.load().generation())
    {
        return Step::Finished;
    }
    {
        // Superseded before it was popped: a reset or deletion of this scope
        // closed since attach recorded the item. Skip the walk and hand the
        // scope to the listener, which establishes it only if it is still
        // absent and was not deleted since (`epoch`). Re-checked after
        // admission below, and again once the walk has returned: a sibling
        // walk's recovery can move this fence at any point in between.
        //
        // The request is a `Restart` even when an account schema clear is
        // what moved the fence and the reset is therefore redundant. A moved
        // fence does not say which operation moved it or whether its purge
        // committed, and no counter of completed clears proves that nothing
        // condemned the row after the clear (an item can adopt a fence after
        // one and then be invalidated by a scoped restart). The redundant
        // reset costs one re-walk of one folder after a rare schema clear; a
        // wrong resume would serve the user a condemned position. Considered
        // and refused on that asymmetry.
        //
        // It goes as a `SupersededWalk`, which yields to an obligation that
        // already owns the scope (a clear's post-clear park) and joins a pending
        // account clear, rather than run a scope restart that clear would undo.
        if coverage.scope_fence(&scope) != inventory.fence {
            let request = SupervisorRequest::SupersededWalk {
                scope,
                epoch: inventory.epoch,
                generation: provenance,
                walked_fence: None,
            };
            tokio::select! {
                () = shutdown.cancelled() => {}
                _ = ctx.reopen_tx.send(request) => {},
            }
            return Step::Finished;
        }
        // The generation of the incarnation the walk last ran against. A
        // terminated walk's recovery is stamped with it: dispatched in-task, it
        // can still reach the listener's arms after a reattach, and must not act
        // on the replacement, whose own reattach discovery establishes the
        // scope afresh.
        let mut walked_generation: crate::types::AccountGeneration;
        // The account resets completed when the walk was admitted: what its
        // failure is an observation of.
        let mut observed_reset: super::recovery::ResetCount;
        let (outcome, stamp) = loop {
            if !control.wait_until_running(&shutdown).await {
                return Step::Finished;
            }
            // The scope's establishment owner, before admission (the lock
            // order every establishment keeps) and held through the walk's
            // cursor install. It is released when this loop body ends, so the
            // follow-ups below - an `EstablishIfAbsent` request, a recovery
            // dispatch - never wait while holding it. Held PREEMPTIBLY: a
            // recovery path that needs the scope cancels `walk`, and this
            // walk stops at its next provider poll and queues the scope again
            // rather than holding the reopen lock hostage on a stream that may
            // never yield (see `EstablishmentOwner`).
            let owner = coverage.establishment_owner(&scope);
            let (owner_guard, walk) = tokio::select! {
                biased;
                () = shutdown.cancelled() => return Step::Finished,
                held = owner.acquire_preemptible(&shutdown) => held,
            };
            // Another establishment (a reattach's, a restart's) may have
            // installed the scope while this waited: nothing is left to do.
            if cursors.snapshot(&scope).is_some() {
                return Step::Finished;
            }
            let ledger = writer_tx.get_ledger().await;
            if matches!(ledger, Err(Error::ShuttingDown)) {
                return Step::Finished;
            }
            if let Err(error) = &ledger {
                tracing::warn!(%error, ?scope, "deferred inventory barrier query failed");
            }
            let Some(ledger) = ledger
                .ok()
                .filter(|ledger| !ledger.scope_has_blocked_barrier(&scope))
            else {
                // Keep ownership of a blocked scope so releasing or
                // waiving its barrier lets it continue on the next check.
                return requeue(
                    inventory,
                    tokio::time::Instant::now() + walk_retry_delay(failures, None),
                    parked_generation,
                    provenance,
                    failures.saturating_add(1),
                    true,
                );
            };
            // A clean resumed suffix cannot prove the region behind a
            // barrier. Revisit the whole scope while re-observation is owed.
            let reobserve_barrier = ledger.barriers().any(|barrier| {
                barrier.domain.scope == scope
                    && matches!(barrier.policy, crate::cursor::BarrierPolicy::Undecided)
            });
            drop(ledger);
            // A retry after a transient failure starts from the scope's
            // durable row as it stands now, read under the owner.
            if reread {
                let observed_reset = ctx.deferred_schema_reset.completed();
                let current = account.load_full();
                match reread_deferred(current.as_ref().as_ref(), &ctx, &scope, inventory.fence)
                    .await
                {
                    Reread::Walk(lane_generations, kind) => {
                        inventory.lane_generations = lane_generations;
                        inventory.kind = kind;
                        reread = false;
                    }
                    found @ (Reread::Listener | Reread::Unreadable | Reread::Invalidated) => {
                        drop(owner_guard);
                        let request = SupervisorRequest::EstablishIfAbsent {
                            scope,
                            epoch: inventory.epoch,
                            generation: Some(provenance),
                            observed_reset,
                            repair: if matches!(found, Reread::Listener | Reread::Unreadable) {
                                super::recovery::ScopeRepair::Resume
                            } else {
                                super::recovery::ScopeRepair::Restart
                            },
                        };
                        tokio::select! {
                            () = shutdown.cancelled() => {}
                            _ = ctx.reopen_tx.send(request) => {},
                        }
                        return Step::Finished;
                    }
                    Reread::Superseded => {
                        drop(owner_guard);
                        let request = SupervisorRequest::SupersededWalk {
                            scope,
                            epoch: inventory.epoch,
                            generation: provenance,
                            walked_fence: None,
                        };
                        tokio::select! {
                            () = shutdown.cancelled() => {}
                            _ = ctx.reopen_tx.send(request) => {},
                        }
                        return Step::Finished;
                    }
                    Reread::Pending => {
                        drop(owner_guard);
                        return requeue(
                            inventory,
                            tokio::time::Instant::now() + super::recovery::CAPACITY_RECHECK,
                            parked_generation,
                            provenance,
                            failures,
                            true,
                        );
                    }
                    Reread::Failed => {
                        drop(owner_guard);
                        return requeue(
                            inventory,
                            tokio::time::Instant::now() + walk_retry_delay(failures, None),
                            parked_generation,
                            provenance,
                            failures.saturating_add(1),
                            true,
                        );
                    }
                }
            }
            let gate = super::drive_start::DriveStart {
                current: &account,
                control: &control,
                scheduler: &scheduler,
                throttles: &throttles,
                account_id: &account_id,
                shutdown: &shutdown,
            };
            // The admission wait races the preemption: a recovery path that
            // needs the scope must not wait out this worker's queue position.
            let admission = tokio::select! {
                biased;
                () = walk.cancelled(), if !shutdown.is_cancelled() => None,
                admission = gate.admit_drive(
                    bifrost_types::ThrottleWork::Scope(&scope),
                    crate::scheduler::WorkKind::Backfill,
                ) => Some(admission),
            };
            let Some(admission) = admission else {
                drop(owner_guard);
                return requeue(
                    inventory,
                    tokio::time::Instant::now(),
                    parked_generation,
                    provenance,
                    failures,
                    reread,
                );
            };
            let admitted = match admission {
                Ok(admitted) => admitted,
                Err(super::drive_start::StartRefused::ShuttingDown) => return Step::Finished,
                Err(super::drive_start::StartRefused::Paused) => continue,
                Err(super::drive_start::StartRefused::Held { until, .. }) => {
                    // Never sleep out a hold while owning the scope.
                    drop(owner_guard);
                    return requeue(
                        inventory,
                        until,
                        parked_generation,
                        provenance,
                        failures,
                        reread,
                    );
                }
            };
            // Preempted while waiting for admission: give the scope up to the
            // recovery path and come back to it.
            if walk.is_cancelled() && !shutdown.is_cancelled() {
                drop(admitted);
                return requeue(
                    inventory,
                    tokio::time::Instant::now(),
                    parked_generation,
                    provenance,
                    failures,
                    reread,
                );
            }
            observed_reset = ctx.deferred_schema_reset.completed();
            let acc_arc = &admitted.incarnation;
            walked_generation = acc_arc.generation();
            let acc: &dyn Account = acc_arc.as_ref().as_ref();
            if cursors.lifecycle_epoch(&scope) != inventory.epoch
                || parked_generation.is_some_and(|generation| generation != walked_generation)
            {
                return Step::Finished;
            }
            // Admitted against a replacement the item's lane read predates:
            // its cached kind (a fresh start, a resume position, a provisional
            // row the cutover's commit may have condemned) belongs to the
            // retired incarnation. Read the lane again under the owner, as the
            // replacement's own worker does, before walking anything.
            if walked_generation != provenance {
                drop(admitted);
                drop(owner_guard);
                return requeue(
                    inventory,
                    tokio::time::Instant::now(),
                    parked_generation,
                    walked_generation,
                    failures,
                    true,
                );
            }
            // Attribute the walk under its establishment owner. A healthy
            // folder installed after its verdict keeps syncing, even if a
            // later restart removes that cursor before recovery dispatch.
            let stamp = Stamp::for_scope(walked_generation, &cursors, &scope, inventory.epoch);
            // The pre-walk fence check again, now that every wait above - a
            // pause, a throttle, admission - is behind us. A reset can commit
            // inside any of them (a schema reset parked under a pause runs the
            // moment the account resumes), and a queued `Resume` holds a cursor
            // of the encoding that reset disowned: opening its stream is the
            // likeliest thing to fail with the same schema error and run a
            // second complete account reset. The in-fusion guard would refuse
            // the walk's first publication, but only after that provider call.
            // Admission is released first: the follow-up `EstablishIfAbsent`
            // must not be sent while holding it.
            if coverage.scope_fence(&scope) != inventory.fence {
                drop(admitted);
                break (Ok(crate::multiplexer::FusionOutcome::Invalidated), stamp);
            }
            // A restart condemned this scope's row and its purge has not
            // committed: a `Resume` item holds a cursor of that row, and a
            // `Start` walk could install over it unpurged. Hand the scope to
            // recovery, which resets before it walks. Checked here, holding
            // the scope's establishment owner, after every wait.
            if ctx.deferred_repairs.owes_purge(&scope, inventory.epoch) {
                drop(admitted);
                break (Ok(crate::multiplexer::FusionOutcome::Invalidated), stamp);
            }
            if acc.defer_establishment(&scope) {
                return requeue(
                    inventory,
                    tokio::time::Instant::now() + super::recovery::CAPACITY_RECHECK,
                    Some(walked_generation),
                    provenance,
                    failures,
                    reread,
                );
            }
            let fusion = crate::multiplexer::InventoryFusion {
                expected_fence: inventory.fence,
                cursors: Arc::clone(&cursors),
                publisher: crate::delivery::PagePublisher::new(
                    Arc::clone(&ctx.delivery),
                    control.clone(),
                    writer_tx.clone(),
                    walk.clone(),
                ),
                generation: coverage.next_generation(),
                lane_generations: inventory.lane_generations,
                adopted: std::sync::Mutex::new(None),
            };
            let admission = Some(crate::engine::drive_start::StreamAdmission {
                scheduler: &ctx.scheduler,
                account_id: &account_id,
                control: &control,
                permit: Some(admitted.permit),
                kind: crate::scheduler::WorkKind::Backfill,
            });
            // The walk was admitted as backfill, so its provider calls run as
            // backfill in net admission too: an open the user makes meanwhile
            // goes ahead of its pages.
            let result = crate::scheduler::WorkKind::Backfill
                .class()
                .scope(async {
                    match (&inventory.kind, reobserve_barrier) {
                        (DeferredKind::Start(_), _) | (_, true) => {
                            fusion.run_admitted(acc, scope.clone(), admission).await
                        }
                        (DeferredKind::Resume(cursor), false) => {
                            fusion
                                .run_resume_admitted(acc, cursor.clone(), admission)
                                .await
                        }
                    }
                })
                .await;
            // The item has walked: what it holds now is this incarnation's
            // observation.
            provenance = walked_generation;
            // A lineage begin by this walk moved the fence itself; the queued
            // retry continues under it rather than reading it as a reset.
            if let Some((fence, generations)) = fusion.adopted_lineage() {
                inventory.fence = fence;
                if let Some(generations) = generations {
                    // A deleting begin retired the stored resume row. On a
                    // retry, enumerate the prefix again under the new lineage.
                    inventory.lane_generations = generations;
                    inventory.kind = DeferredKind::Start(scope.clone());
                }
            }
            if matches!(result, Ok(crate::multiplexer::FusionOutcome::Established)) {
                // Outlook users expect push as soon as the folder starts
                // syncing, even if a push refusal excluded it while it
                // had no cursor. Restore on the same account under the
                // establishment owner, before refreshing memberships.
                cursors.with_live_scope(&scope, inventory.epoch, || {
                    if account.load().generation() == walked_generation && !shutdown.is_cancelled()
                    {
                        acc.push_restore_scope(&scope);
                    }
                });
            }
            drop(admitted.activity);
            if matches!(result, Err(Error::Paused)) {
                continue;
            }
            if matches!(result, Err(Error::ShuttingDown)) {
                if shutdown.is_cancelled() {
                    return Step::Finished;
                }
                // Preempted mid-walk by a recovery path. It owns the scope
                // now; this item comes back round and finds it established,
                // or walks it again.
                return requeue(
                    inventory,
                    tokio::time::Instant::now(),
                    parked_generation,
                    provenance,
                    failures,
                    reread,
                );
            }
            break (result, stamp);
        };
        // A sibling walk's recovery, or any other reset or repair, can have
        // superseded this scope while the walk ran. Its outcome is then an
        // observation of a lineage nobody owns any more: whatever it reports,
        // the scope goes to the listener as an invalidated walk, which
        // establishes it only if still absent under the item's epoch.
        let outcome = match outcome {
            Ok(crate::multiplexer::FusionOutcome::Established) => outcome,
            _ if coverage.scope_fence(&scope) != inventory.fence => {
                Ok(crate::multiplexer::FusionOutcome::Invalidated)
            }
            other => other,
        };
        match outcome {
            Ok(crate::multiplexer::FusionOutcome::Undelivered) => {
                // Keep the queued walk authority. If a reset or
                // deletion superseded this walk, the next queue turn hands it
                // to the listener instead of resurrecting an obsolete cursor.
                requeue(
                    inventory,
                    tokio::time::Instant::now(),
                    parked_generation,
                    provenance,
                    failures,
                    reread,
                )
            }
            // The walk's lineage begin found the item's lane read stale (a
            // lane retirement pending, registered or settled since it): no
            // verdict about the row and no lost ownership, so the item waits
            // out the retirement and reads the lane again under its owner. A
            // moved fence was answered as `Invalidated` above.
            Ok(crate::multiplexer::FusionOutcome::Deferred) => requeue(
                inventory,
                tokio::time::Instant::now() + super::recovery::CAPACITY_RECHECK,
                parked_generation,
                provenance,
                failures,
                true,
            ),
            // A reset or deletion superseded the walk. Hand it to the listener
            // with no admission or activity held; it establishes only if the
            // scope is absent and its lifecycle epoch has not moved since attach.
            // A moved fence goes as a `SupersededWalk` (see the pre-walk
            // check); an owed purge alone keeps the plain `Restart`, the
            // condemnation being the evidence that the row must go.
            Ok(crate::multiplexer::FusionOutcome::Invalidated) => {
                let request = if coverage.scope_fence(&scope) != inventory.fence {
                    SupervisorRequest::SupersededWalk {
                        scope,
                        epoch: inventory.epoch,
                        generation: provenance,
                        walked_fence: None,
                    }
                } else {
                    SupervisorRequest::EstablishIfAbsent {
                        scope,
                        epoch: inventory.epoch,
                        generation: Some(provenance),
                        observed_reset,
                        repair: super::recovery::ScopeRepair::Restart,
                    }
                };
                tokio::select! {
                    () = shutdown.cancelled() => {}
                    _ = ctx.reopen_tx.send(request) => {},
                }
                Step::Finished
            }
            Ok(crate::multiplexer::FusionOutcome::Established) => {
                let _turn = memberships.lock().await;
                // The account and the topology it belongs to, read in one
                // cut: a cutover swaps the handle and advances the
                // generation together, so this refresh can never link an
                // old account's memberships into the replaced topology.
                let (generation, current) =
                    cursors.topology_generation_with(|| account.load_full());
                // No shutdown arm on this provider poll, unlike the walk above:
                // a wedged `discover_memberships` keeps this worker alive until
                // detach aborts it at its worker deadline. The detach teardown
                // tests rely on exactly that to stage a straggler, so arming it
                // means restaging them - with the `Drop`-instant probe kept.
                if let Err(err) =
                    link_discovered_memberships_at(current.as_ref().as_ref(), &cursors, generation)
                        .await
                {
                    tracing::warn!(
                        target: "bifrost.sync.changes",
                        account = ?account_id,
                        scope = ?scope,
                        error = %err,
                        "deferred inventory: membership refresh failed"
                    );
                }
                Step::Finished
            }
            Ok(crate::multiplexer::FusionOutcome::NoCursor) => {
                // A persisted barrier made this inventory incomplete. Keep
                // the folder queued so an operator can say "look again"
                // without detaching the account. A failed ledger read also
                // leaves the worker without a verdict about completion.
                match writer_tx.get_ledger().await {
                    Ok(ledger)
                        if !ledger
                            .barriers()
                            .any(|barrier| barrier.domain.scope == scope) => {}
                    Err(Error::ShuttingDown) => return Step::Finished,
                    _ => {
                        return requeue(
                            inventory,
                            tokio::time::Instant::now() + walk_retry_delay(failures, None),
                            parked_generation,
                            provenance,
                            failures.saturating_add(1),
                            true,
                        );
                    }
                }
                tracing::warn!(
                    target: "bifrost.sync.changes",
                    account = ?account_id,
                    scope = ?scope,
                    "deferred inventory completed without a cursor"
                );
                Step::Finished
            }
            Ok(crate::multiplexer::FusionOutcome::Terminated(error)) => {
                // Fusion publishes the termination; this owner records its
                // recovery effects once, and owns the retry of a transient
                // one. The reopen listener only logs a retry it is handed
                // ("caller owns the retry"), so forwarding one there left the
                // folder cursorless for the rest of the attachment: an
                // enterprise user who loses the network mid-listing expects
                // the folder to finish once it returns, not to stay empty
                // until the next restart. The retry is unbounded, like a
                // poll's, and paced by the item's own backoff, with any
                // provider hint as the floor. Engine directives and terminal
                // failures still go to recovery.
                match crate::recovery::dispatch_stream_failure(
                    error.clone(),
                    &ctx.throttles,
                    &account_id,
                ) {
                    plan @ (crate::recovery::RecoveryPlan::Retry(_)
                    | crate::recovery::RecoveryPlan::Reconcile(_)) => {
                        let hint = match plan {
                            crate::recovery::RecoveryPlan::Retry(advice) => advice
                                .retry_hint
                                .map(|hint| hint.min_delay(std::time::SystemTime::now())),
                            _ => None,
                        };
                        requeue(
                            inventory,
                            tokio::time::Instant::now() + walk_retry_delay(failures, hint),
                            parked_generation,
                            provenance,
                            failures.saturating_add(1),
                            true,
                        )
                    }
                    _ => {
                        ctx.recover_walk(
                            error,
                            walked_generation,
                            (scope, inventory.epoch, stamp),
                            inventory.fence,
                            observed_reset,
                        )
                        .await;
                        Step::Finished
                    }
                }
            }
            Err(err) => {
                tracing::warn!(
                    target: "bifrost.sync.changes",
                    account = ?account_id,
                    scope = ?scope,
                    error = %err,
                    "deferred inventory failed; restarting the scope"
                );
                // Dropping the item would leave the scope with no cursor and
                // nothing to establish it for the rest of the attachment - a
                // transient store failure (a lineage begin's, say) must not
                // cost a folder its sync. The scoped restart retries under its
                // own bounded budget and terminates the scope when spent.
                ctx.recover_walk(
                    crate::engine_errors::restart_scope_error(
                        scope.clone(),
                        bifrost_types::AccountOperation::EstablishCursor,
                    ),
                    walked_generation,
                    (scope, inventory.epoch, stamp),
                    inventory.fence,
                    observed_reset,
                )
                .await;
                Step::Finished
            }
        }
    }
}

/// The delay before a transiently failed walk's next attempt: doubling from
/// [`WALK_RETRY_BASE`] per consecutive failure up to [`WALK_RETRY_CAP`], and
/// never shorter than the provider's own hint.
fn walk_retry_delay(failures: u32, hint: Option<Duration>) -> Duration {
    let local = WALK_RETRY_BASE
        .saturating_mul(1u32.checked_shl(failures.min(16)).unwrap_or(u32::MAX))
        .min(WALK_RETRY_CAP);
    hint.map_or(local, |hint| hint.max(local))
}

/// What a retry found in the scope's durable row.
enum Reread {
    /// Walk again: resume the in-progress row, or start fresh without one.
    Walk(crate::ScopeGenerations, DeferredKind),
    /// The row is a settled change cursor (the failed attempt's terminal
    /// write landed): the listener's stored-cursor path owns it.
    Listener,
    /// The row is condemned and unpurged: the scope needs a restart.
    Invalidated,
    /// The scope's fence moved past the item's (a reset or repair superseded
    /// it): handed on as a `SupersededWalk`, like any fence-moved walk.
    Superseded,
    /// A lane retirement still awaiting its store confirmation refused the
    /// read: the writer finishes it on its own, so wait it out and read again.
    /// A restart requested over it carried no fence and could condemn the
    /// scope again for a retirement already in flight.
    Pending,
    /// The stored row is unreadable. Handed to the listener as a `Resume`,
    /// exactly as `Listener` is: its scoped establishment reads the row again
    /// under the reopen lock and the scope's owner and escalates it to the
    /// account schema clear on the incarnation then live, so no verdict
    /// travels with the request. Retried here instead, the item backed off on
    /// the same row forever and the clear never ran.
    Unreadable,
    /// The read failed; try again later.
    Failed,
}

/// Re-read the scope's change row for a retry, held under its establishment
/// owner, and decide how the next attempt starts from it.
async fn reread_deferred(
    account: &dyn Account,
    ctx: &SlotContext,
    scope: &CursorScope,
    fence: crate::cursor::ScopeFence,
) -> Reread {
    let writer = ctx.writer();
    let lane = match writer
        .get_change_cursor_classified(scope.clone(), None)
        .await
    {
        Ok(lane) => lane,
        // A retirement in flight: nothing to condemn again. (An owed restart
        // of this item's own is caught by the walk loop's `owes_purge` check
        // once the read succeeds.)
        Err(ChangeRead::Pending(_)) => return Reread::Pending,
        // A condemned row whose bare purge the store refuses: a restart owns
        // the scope.
        Err(ChangeRead::PurgeBlocked(_)) => return Reread::Invalidated,
        // Only an unsettled backfill retirement refused the read: the row is
        // not condemned, so retry the walk later rather than restart it.
        Err(ChangeRead::BackfillDeferred(_)) => return Reread::Failed,
        Err(ChangeRead::Failed(Error::SchemaIncompatible)) => return Reread::Unreadable,
        Err(ChangeRead::Failed(_)) => return Reread::Failed,
    };
    // A row outside the migration window is as unreadable as one that failed
    // to decode, and must not reach the provider's inventory hooks.
    if lane.checkpoint.as_ref().is_some_and(|cursor| {
        crate::engine_errors::classify_envelope(
            cursor,
            crate::engine_errors::CursorOrigin::Stored,
            bifrost_types::AccountOperation::EstablishCursor,
            scope,
        )
        .is_err()
    }) {
        return Reread::Unreadable;
    }
    let generations = lane.generations();
    let (kind, reason) = match lane.checkpoint {
        None => (
            DeferredKind::Start(scope.clone()),
            Some(crate::RebaselineReason::MissingCheckpoint),
        ),
        Some(cursor) => {
            let resumable = account.is_inventory_cursor(&cursor)
                || account.inventory_resume_stream(cursor.clone()).is_some();
            if !resumable {
                return Reread::Listener;
            }
            let reason = super::establish::inventory_resume_demand(&cursor);
            (DeferredKind::Resume(cursor), reason)
        }
    };
    if let Some(reason) = reason
        && let Err(error) = writer
            .ensure_rebaseline_demand(scope.clone(), fence, reason, None)
            .await
    {
        return match error {
            Error::Superseded => Reread::Superseded,
            _ => Reread::Failed,
        };
    }
    Reread::Walk(generations, kind)
}

/// Park until a NUMBERED subscriber - one that can acknowledge - is present
/// on the account's change stream.
///
/// Asked of the delivery gate, which holds the live numbered set, and not of
/// the broadcast's receiver count: the count includes the slot's sentinel and
/// every observer, and an observer opened the gate once - the walk ran its
/// pages into a reader that never acknowledges, and the acknowledger, joining
/// at the ring's tail afterwards, could never see them. We use the slot's
/// `subscriber_notify` (fired by `SyncEngine::account_changes_stream`, and
/// deliberately NOT by `account_changes_observer`) so this waits without
/// hot-polling. (sync-N3)
///
/// The `Notified` future is created BEFORE the predicate is checked, on every
/// turn of the loop. `Notify::notify_waiters` stores no permit: it wakes only
/// the `Notified` futures that already exist. So a check that found nobody,
/// followed by a subscribe-and-notify on another thread, followed by creating
/// the future, slept for ever with the acknowledger already subscribed - cold
/// start never began until a SECOND subscription happened to arrive. A future
/// that exists before the check is guaranteed to observe a `notify_waiters`
/// issued after it was created, even if it has not been polled yet, which
/// closes the window. Structural rather than tested: the interleaving sits
/// between two statements of one poll, and no test can preempt a poll there.
pub(in crate::engine) async fn wait_for_real_subscriber(
    delivery: &crate::delivery::ChangeDelivery,
    subscriber_notify: &Notify,
    shutdown: &CancellationToken,
) -> bool {
    loop {
        let notified = subscriber_notify.notified();
        tokio::pin!(notified);
        // Register interest before checking, so a notify that lands between the
        // check and the wait is still delivered to this future.
        notified.as_mut().enable();
        if delivery.has_numbered_subscriber() {
            return true;
        }
        tokio::select! {
            () = shutdown.cancelled() => return false,
            () = &mut notified => {
                // Loop and re-check; the notification might have been
                // spurious or a subscriber may have left between the
                // notify and our check.
            }
        }
    }
}

/// [`link_discovered_memberships_at`] fenced on the topology generation
/// current at entry. That pairing is only as sound as the caller's account
/// selection: it holds for a private registry nobody replaces (reattach
/// staging, first attach) and for a caller that holds the engine's
/// `reopen_lock` from loading `account` through this refresh, since a
/// reattach takes that lock before its cutover. Any other caller samples the
/// generation together with its account load and calls the `_at` form.
pub(super) async fn link_discovered_memberships(
    account: &dyn Account,
    cursors: &CursorRegistry,
) -> Result<(), Error> {
    let (generation, ()) = cursors.topology_generation_with(|| ());
    link_discovered_memberships_at(account, cursors, generation).await
}

/// Refresh the membership index from `account.discover_memberships()`.
///
/// Each batch is linked against the scope incarnations live when it arrived,
/// in one registry cut that refuses it whole if `generation` (the topology
/// `account` belongs to) has moved and skips edges to a scope deleted or
/// re-established meanwhile. A moved generation ends the refresh with `Ok`,
/// a stale stream's `Terminated` included: the refresh is best-effort and the
/// replacement topology owns its own, so a retired account's failure must
/// not reach the caller's logging or recovery pacing.
pub(super) async fn link_discovered_memberships_at(
    account: &dyn Account,
    cursors: &CursorRegistry,
    generation: crate::cursor::TopologyGeneration,
) -> Result<(), Error> {
    let mut stream = account.discover_memberships();
    while let Some(event) = stream.next().await {
        match event {
            SyncEvent::Batch(batch) => {
                let known_scopes = cursors.all_scope_incarnations();
                let mut edges = Vec::new();
                for membership in batch.items {
                    for (scope, incarnation) in &known_scopes {
                        if scope.covers(&membership) {
                            edges.push((membership.clone(), scope.clone(), *incarnation));
                        }
                    }
                }
                if !cursors.link_memberships_if(generation, edges) {
                    return Ok(());
                }
            }
            SyncEvent::Done(_) => break,
            SyncEvent::Terminated(_) if cursors.topology_generation_with(|| ()).0 != generation => {
                return Ok(());
            }
            SyncEvent::Terminated(err) => {
                // Surface the structured error to the caller instead
                // of returning `Ok(())` with an empty membership index.
                // A silent return here left the push reconciler routing
                // hints to "every registered scope" because the index
                // was never populated. Callers log the error and may
                // route via `reopen_tx` for terminal / engine-action
                // classes; auth-lost etc. then escalates rather than
                // silently degrading routing for the session lifetime.
                return Err(Error::Account(err));
            }
            SyncEvent::Progress(_) | SyncEvent::Warning(_) => {}
            _ => {}
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cursor::CheckpointStore;
    use crate::test_common as common;

    #[tokio::test(start_paused = true)]
    async fn failed_attach_cleanup_bounds_a_writer_with_a_retained_sender() {
        let id = AccountId("failed-attach-retained-sender".into());
        let lifecycle = Arc::new(AsyncMutex::new(std::collections::HashSet::from([
            id.clone()
        ])));
        let (sender, mut receiver) = mpsc::channel::<()>(1);
        let writer = tokio::spawn(async move { while receiver.recv().await.is_some() {} });
        let abort = writer.abort_handle();
        let mut cleanup = AttachingWriter {
            lifecycle: Some((Arc::clone(&lifecycle), id.clone())),
            account: None,
            claim: None,
            writer: Some(writer),
            close_timeout: Duration::from_secs(1),
            runtime: tokio::runtime::Handle::current(),
            bandwidth_budget: None,
            attachment: 0,
            span: tracing::Span::none(),
            trace: None,
        };
        let bounded = cleanup.launch_cleanup();
        tokio::time::timeout(Duration::from_secs(2), bounded)
            .await
            .expect("retained sender must not block cleanup")
            .expect("cleanup task");
        // The reservation is released once the aborted writer has exited.
        tokio::time::timeout(Duration::from_secs(1), async {
            while lifecycle.lock().await.contains(&id) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("reservation released after the writer exits");
        assert!(abort.is_finished(), "writer exited before the release");
        drop(sender);
    }

    /// A deferred-inventory retry that rereads an unreadable row hands the
    /// scope to the listener's live resume, which escalates it, instead of
    /// backing off on the same row forever. Bites: the reread answered
    /// `Failed` and the item requeued on its backoff.
    #[tokio::test(start_paused = true)]
    async fn a_deferred_reread_of_an_unreadable_row_goes_to_the_listener() {
        let scope = CursorScope::Folder(bifrost_types::FolderId("hidden".into()));
        let store = Arc::new(crate::InMemoryCheckpointStore::new());
        let id = AccountId("reread-unreadable".into());
        let fence = store.claim_attachment(&id).await.expect("seed ownership");
        let mut invalid = common::cursor_for(&scope, b"legacy");
        invalid.envelope_version = bifrost_types::TraitEnvelopeVersion::new(u32::MAX);
        store
            .put_change_cursor(&id, fence, invalid)
            .await
            .expect("seed unreadable row");
        let engine =
            SyncEngine::builder(Arc::clone(&store) as Arc<crate::cursor::DynCheckpointStore>)
                .build()
                .expect("engine");
        let account = Arc::new(common::StubAccount::new(vec![]));
        engine
            .attach(
                id.clone(),
                Arc::new(common::StubFactory::queue(vec![Arc::clone(&account)])),
            )
            .await
            .expect("attach");
        let slot = Arc::clone(engine.accounts.get(&id).expect("slot").value());
        let reread = reread_deferred(
            account.as_ref(),
            &slot,
            &scope,
            slot.coverage.scope_fence(&scope),
        )
        .await;
        assert!(matches!(reread, Reread::Unreadable));
        engine.detach(&id).await.expect("detach");
    }

    /// Records, when dropped, whether the account id was still reserved.
    struct ReservedAtDrop {
        lifecycle: Arc<AsyncMutex<std::collections::HashSet<AccountId>>>,
        id: AccountId,
        reserved: Arc<std::sync::Mutex<Option<bool>>>,
    }

    impl Drop for ReservedAtDrop {
        fn drop(&mut self) {
            let reserved = self
                .lifecycle
                .try_lock()
                .map(|held| held.contains(&self.id))
                .ok();
            *self
                .reserved
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = reserved;
        }
    }

    /// An aborted writer's future is dropped - and with it any store call it
    /// was parked in - while the id is still reserved, so a successor attach
    /// cannot start before the old writer is gone. Bites: releasing the
    /// reservation right after `abort()` without awaiting the join lets the
    /// cleanup task release first on the current-thread runtime, and the probe
    /// then records `Some(false)`.
    #[tokio::test(start_paused = true)]
    async fn failed_attach_holds_the_id_until_an_aborted_writer_has_exited() {
        let id = AccountId("failed-attach-aborted-writer-exit".into());
        let lifecycle = Arc::new(AsyncMutex::new(std::collections::HashSet::from([
            id.clone()
        ])));
        let reserved = Arc::new(std::sync::Mutex::new(None));
        let probe = ReservedAtDrop {
            lifecycle: Arc::clone(&lifecycle),
            id: id.clone(),
            reserved: Arc::clone(&reserved),
        };
        let writer = tokio::spawn(async move {
            let _probe = probe;
            std::future::pending::<()>().await;
        });
        let mut cleanup = AttachingWriter {
            lifecycle: Some((Arc::clone(&lifecycle), id.clone())),
            account: None,
            claim: None,
            writer: Some(writer),
            close_timeout: Duration::from_secs(1),
            runtime: tokio::runtime::Handle::current(),
            bandwidth_budget: None,
            attachment: 0,
            span: tracing::Span::none(),
            trace: None,
        };
        let _ = cleanup.launch_cleanup().await;
        tokio::time::timeout(Duration::from_secs(1), async {
            while lifecycle.lock().await.contains(&id) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("reservation released");
        assert_eq!(
            *reserved
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
            Some(true),
            "the aborted writer was dropped while the id was still reserved"
        );
    }

    /// A store claim still pending when attach is dropped keeps the id
    /// reserved until it answers, so a retry cannot claim first and then be
    /// fenced out by the abandoned claim landing late. Bites: releasing the
    /// reservation without joining the claim frees the id while the reply is
    /// still held back.
    #[tokio::test(start_paused = true)]
    async fn a_cancelled_attach_holds_the_id_until_its_claim_answers() {
        let id = AccountId("cancelled-attach-pending-claim".into());
        let lifecycle = Arc::new(AsyncMutex::new(std::collections::HashSet::from([
            id.clone()
        ])));
        let (reply, answered) = tokio::sync::oneshot::channel::<()>();
        let claim = tokio::spawn(async move {
            let _ = answered.await;
            Err::<writer::FencedStore, _>(Error::ShuttingDown)
        });
        let mut cleanup = AttachingWriter {
            lifecycle: Some((Arc::clone(&lifecycle), id.clone())),
            account: None,
            claim: Some(claim),
            writer: None,
            close_timeout: Duration::from_secs(1),
            runtime: tokio::runtime::Handle::current(),
            bandwidth_budget: None,
            attachment: 0,
            span: tracing::Span::none(),
            trace: None,
        };
        let _ = cleanup.launch_cleanup().await;
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        assert!(
            lifecycle.lock().await.contains(&id),
            "the id was released while the claim was unanswered"
        );
        reply.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while lifecycle.lock().await.contains(&id) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("reservation released once the claim answered");
    }

    #[tokio::test]
    async fn attaching_cleanup_can_be_dropped_outside_an_entered_runtime() {
        let id = AccountId("attach-drop-outside-runtime".into());
        let lifecycle = Arc::new(AsyncMutex::new(std::collections::HashSet::from([
            id.clone()
        ])));
        let cleanup = AttachingWriter {
            lifecycle: Some((Arc::clone(&lifecycle), id.clone())),
            account: None,
            claim: None,
            writer: None,
            close_timeout: Duration::from_secs(1),
            runtime: tokio::runtime::Handle::current(),
            bandwidth_budget: None,
            attachment: 0,
            span: tracing::Span::none(),
            trace: None,
        };
        std::thread::spawn(move || drop(cleanup))
            .join()
            .expect("drop must not panic");
        tokio::time::timeout(Duration::from_secs(5), async {
            while lifecycle.lock().await.contains(&id) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("captured runtime executes cleanup");
    }

    #[tokio::test]
    async fn attach_defers_a_resume_stream_rejected_by_its_classifier() {
        let account_id = AccountId("attach-resume-contract".into());
        let scope = CursorScope::Type(bifrost_types::ObjectType::Email);
        let cursor = common::cursor_for(&scope, b"inventory-page");
        let store = Arc::new(crate::InMemoryCheckpointStore::new());
        let fence = store
            .claim_attachment(&account_id)
            .await
            .expect("claim seed ownership");
        store
            .apply_transition(
                &account_id,
                fence,
                CheckpointTransition {
                    row_tag: None,
                    expected_generation: None,
                    checkpoint: Checkpoint::Change(cursor.clone()),
                    ledger: crate::cursor::DebtLedger::default(),
                },
            )
            .await
            .expect("seed stored cursor");
        let mut account = common::StubAccount::new(Vec::new());
        account.resume_inventory = true;
        account.resume_inventory_classifier = Some(false);
        let cursors = Arc::new(CursorRegistry::new());

        let (writer_tx, mut writer_rx) = mpsc::channel(1);
        let writer = WriterHandle::new(writer_tx);
        let control = crate::delivery::tests::lag_test_control();
        let establish = SyncEngine::establish_one(
            &control,
            &writer,
            &account,
            scope.clone(),
            crate::ChangeLaneRead {
                backfill_generation: crate::LaneGeneration::default(),
                row_tag: None,
                generation: crate::LaneGeneration::default(),
                checkpoint: Some(cursor.clone()),
            },
            Arc::clone(&cursors),
            crate::cursor::PendingCoverage::initial_fence(),
        );
        tokio::pin!(establish);
        let request = tokio::select! {
            request = writer_rx.recv() => request.expect("demand before deferred publication"),
            _ = &mut establish => panic!("establishment returned before recording the demand"),
        };
        let writer::WriterRequest::EnsureRebaselineDemand { reason, done, .. } = request else {
            panic!("expected a demand");
        };
        assert_eq!(reason, crate::RebaselineReason::UntrustedInventoryResume);
        done.send(Ok(())).expect("establishment awaits persistence");
        let established = establish
            .await
            .expect("stored cursor is deferred for the resume guard");

        let Established::Scope(InitialScope::DeferredInventory(DeferredInventory {
            kind: DeferredKind::Resume(resumed),
            ..
        })) = established
        else {
            panic!("a supplied resume stream must stay out of the changes registry")
        };
        assert_eq!(resumed, cursor);
        assert!(cursors.snapshot(&scope).is_none());
        assert_eq!(
            account
                .inventory_calls
                .load(std::sync::atomic::Ordering::SeqCst),
            0
        );
    }
}
