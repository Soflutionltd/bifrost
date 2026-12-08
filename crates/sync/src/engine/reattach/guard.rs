//! Replacement ownership, provisional compensation and cancellation cleanup.

use super::*;

/// Tear down the subscriptions already created on a replacement connection
/// that is about to be discarded.
///
/// Any handle whose delete did not succeed is registered against the account
/// as an orphan (`teardown_unconfirmed`, not `desired`), because the
/// replacement is closed immediately after and `Account::close()` is not
/// contracted to delete server-side subscriptions. It is not `desired`
/// because the consumer's desire still lives in the record it was recreated
/// from, which the abort leaves in the registry untouched.
/// Without that record the engine would forget the handle entirely and
/// recreate exactly the orphaned-webhook leak the retained-handle rule exists
/// to prevent - a provider like Graph keeps delivering to the endpoint until
/// the subscription expires on its own.
///
/// Cancellation-safe: a record leaves `replacements` only AFTER its delete has
/// answered, and a refusal is restored to the registry in the same
/// synchronous step that removes it. A drop parked inside a delete therefore
/// leaves that record (and every later one) in the guard, whose `Drop` retires
/// them; nothing is ever held only by a local that a drop would discard.
///
/// Bounded: the whole delete phase shares ONE deadline of `ctx.close_wait`,
/// because every caller holds the slot's reopen lock, and a provider whose
/// `push_unsubscribe` never answers would otherwise keep the reattach from
/// reaching its close, hold detach off the lock, and wedge `restart_account`'s
/// retry loop. A per-delete bound would not do: a replacement can hold two
/// handles (the RECREATE and the RETRY asks), so two parked deletes would
/// spend two intervals under the lock. A delete that times out or panics, and
/// every handle the deadline leaves untried, is retained as an orphan exactly
/// like a refused one (or, once detach has sealed the registry, counted as
/// stranded for the departure to report unconfirmed), so the obligation moves
/// to the orphan retrier rather than being abandoned. The retention runs here,
/// under the lock this reattach already holds, which is what orders it against
/// a later reattach's snapshot. Only an answered refusal carries a local hold
/// into `pacing`; an unanswered delete supplies none.
pub(super) async fn unwind_replacement_subscriptions(
    ctx: &AccountSlot,
    next: &dyn Account,
    replacements: &mut ReattachGuard,
    pacing: &mut RepairPacing,
) {
    // An ask this attempt stopped waiting for is still running on the
    // replacement. Its retirement owns the replacement's close and deletes
    // every handle here too, while the issuer is still open; publishing a
    // refusal as an orphan now would let the timer retry it on another
    // instance, whose permitted unknown-handle `Ok` would erase the only
    // record while the issuer still serves it. Handed over HERE, before the
    // abort's other awaits (the writer rollback), so a stalled writer cannot
    // also hold up the deletes. See `ReattachGuard::close_owed`.
    if !replacements.asks.is_empty() {
        // The hold a refusal of this attempt recorded (the old handle's that
        // aborted it, say) paces the retirement's retries too.
        replacements.retire_detached(pacing.local_deadline);
        return;
    }
    let teardown = ctx.subscriptions.teardown(&ctx.account_id, &ctx.throttles);
    let deadline = tokio::time::Instant::now() + ctx.close_wait;
    while let Some(front) = replacements.live.first() {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            // Taken and transferred in one synchronous step, one debt unit
            // per handle, so a drop cannot see the tail half-moved.
            let tail = std::mem::take(&mut replacements.live);
            let owed = tail.len();
            teardown.retain_orphans(tail, owed);
            return;
        }
        let deleted =
            crate::engine::within_caught(deadline - now, || teardown.delete(next, &front.handle))
                .await;
        // Out of the guard before its debt unit is settled, so a panic in the
        // settlement (a log line) cannot leave the record for the guard's
        // `Drop` to settle a second time.
        let record = replacements.live.remove(0);
        match deleted {
            crate::engine::Caught::Answered(result) => {
                teardown.settle_replacement(record, &result);
                if let Err(refusal) = result {
                    pacing.local_deadline = pacing.local_deadline.max(refusal.local_deadline);
                }
            }
            crate::engine::Caught::TimedOut | crate::engine::Caught::Panicked => {
                tracing::warn!(
                    target: "bifrost.sync.reopen",
                    account = ?&ctx.account_id,
                    timeout = ?ctx.close_wait,
                    "replacement push teardown did not answer in time; retaining the handle as an orphan"
                );
                teardown.retain_orphans(vec![record], 1);
            }
        }
    }
}

/// Everything a reattach owes for the replacement connection it holds, until the
/// step that settles each debt has answered.
///
/// `Account::close()` does not delete server-side subscriptions, and the
/// registry does not know a replacement's handles until the cutover commits
/// them, so a reattach future dropped anywhere (a consumer timing out
/// `SyncEngine::reattach`, a worker abort at the detach deadline) would strand
/// the replacement connection, its subscriptions, and any cursor rows it had
/// persisted provisionally.
///
/// The guard is armed at CONSTRUCTION, never inside an async body a poll late:
/// `open_replacement_admitted` builds it synchronously on receiving the
/// replacement from the factory, and it travels with the replacement into
/// `reattach_account`, so there is no interval, a drop before that function's
/// first poll included, in which a live replacement is owned only by a local. It
/// tracks four debts:
///
/// - `live`, the push handles the replacement created. A handle is pushed here
///   in the same poll that `push_subscribe` returned it. The commit `disarm`s
///   them into the registry with no await between the two; an ordinary abort
///   empties them through `unwind_replacement_subscriptions`, which removes a
///   record only after its delete answered.
/// - `close_owed`, the account whose `close()` is still owed: the replacement
///   until the swap, and from `swapped` on the previous account. It is closed
///   through [`Self::close_owed`], which moves the debt into a spawned close
///   task in one synchronous step, so the debt is always owned by either the
///   guard or that task.
/// - `rollback_owed`, the compensation for rows `reattach_insert` may have
///   written. Armed synchronously before the first insert, cleared in the
///   step that posts the abort to the writer (`rollback_reattach_inserts`).
/// - `commit_owed`, which `swapped` converts the rollback into. Past the swap an
///   abort would delete cursors belonging to a reattach that succeeded, so a drop
///   there must promote the rows instead. Cleared in the step that posts the
///   commit.
///
/// On drop, the writer request is enqueued SYNCHRONOUSLY with `try_send`: it
/// lands in the writer's queue ahead of anything a later reattach could insert,
/// which a spawned task would not guarantee, and the abort only ever deletes rows
/// still provisional. On a full channel the request is posted to the writer's
/// verdicts, which no later claiming read can overtake and which the writer
/// serves even if no task ever delivers it (see `writer::Verdicts`). Then a task is
/// spawned to delete the remaining `live` handles on the replacement (the only
/// account that can be trusted to know them), record every refusal as an orphan,
/// and close what is owed. The runtime captured at construction owns this
/// cleanup even if a plain thread drops the reattach future.
///
/// Orphan retries use whichever account instance is current. The cleanup task
/// tries the replacement first because IMAP and JMAP only recognize random
/// handles in their owning instance. Graph webhook handles can still reach
/// server rows through their subscription ids and factory-shared leases.
/// Unknown EWS handles are a no-op. See `reference/sync/page-loss.md`.
///
/// A fifth debt, `asks`: the replacement's push asks this attempt stopped
/// waiting for (`super::ask`). The provider call runs on its own task, so a
/// drop never cancels it. Before the swap, an abort or a drop hands the asks,
/// the live handles and the replacement's close to ONE retirement
/// (`retire_stranded`), which settles every ask and deletes what it created
/// on the still-open replacement before it closes it: there is no second
/// owner of that close to coordinate with. After the swap the replacement is
/// the installed account, so its asks carry no close authority; they are
/// settled and deleted on it while the previous account's close proceeds on
/// its own.
pub(in crate::engine) struct ReattachGuard {
    /// The replacement connection. Deletes of `live` run against it.
    pub(super) account: Arc<dyn Account>,
    subscriptions: Arc<SubscriptionRegistry>,
    account_id: AccountId,
    throttles: Arc<crate::throttle::ThrottleBucket>,
    /// The slot's reopen lock, for the spawned cleanup's registry write.
    reopen_lock: Arc<AsyncMutex<()>>,
    /// The account's writer queue, for the synchronous compensation on drop.
    writer: WriterHandle,
    runtime: tokio::runtime::Handle,
    trace: Option<bifrost_types::TraceContext>,
    span: tracing::Span,
    /// This attempt's unique id. It rides every provisional insert and the
    /// abort or commit that settles them, so the writer touches only rows this
    /// attempt owns, even when a delayed send from a dropped attempt arrives
    /// after a later attempt has inserted.
    pub(super) attempt: crate::engine::ReattachAttempt,
    pub(super) live: Vec<RegisteredSubscription>,
    pub(super) push_refused: Vec<CursorScope>,
    close_owed: Option<Arc<dyn Account>>,
    pub(super) rollback_owed: bool,
    pub(super) commit_owed: bool,
    /// Starts the walks the cutover deferred. Armed once the swap is visible
    /// and taken by the normal path after the commit; a reattach dropped in
    /// between starts them from `Drop`, or a scope that needs an inventory
    /// walk would stay cursorless with nothing to resume it.
    pub(super) deferred_start: Option<Box<dyn FnOnce() + Send>>,
    /// The established scopes whose staged cursor the cutover installed, set
    /// in the same synchronous step as the swap. The commit promotes only
    /// these of the attempt's rows and deletes the rest, on a drop as on the
    /// ordinary path, so it never promotes a cursor of a deleted or
    /// quarantined scope, or a row the attempt claimed and then skipped.
    pub(super) admitted: HashSet<CursorScope>,
    /// Bound on each subscription delete a dropped reattach's cleanup runs,
    /// so a wedged delete cannot keep the owed close from ever starting.
    delete_wait: Duration,
    /// Push asks on the replacement this attempt stopped waiting for.
    pub(super) asks: Vec<super::ask::PushAsk>,
    pub(super) ask_ctx: super::ask::AskContext,
}

/// Durable owner of staging writes, minted by replacement-account attempts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ReattachAttempt(uuid::Uuid);

impl ReattachAttempt {
    pub(super) fn mint() -> Self {
        Self(uuid::Uuid::new_v4())
    }

    pub(crate) const fn durable_id(self) -> uuid::Uuid {
        self.0
    }

    #[cfg(test)]
    pub(crate) const fn for_test(value: u64) -> Self {
        Self(uuid::Uuid::from_u128(value as u128))
    }
}

impl ReattachGuard {
    pub(super) fn new(ctx: &RecoveryContext<'_>, account: Arc<dyn Account>) -> Self {
        Self {
            attempt: ReattachAttempt::mint(),
            close_owed: Some(Arc::clone(&account)),
            account,
            subscriptions: Arc::clone(&ctx.subscriptions),
            account_id: ctx.account_id.clone(),
            throttles: Arc::clone(&ctx.throttles),
            reopen_lock: Arc::clone(&ctx.reopen_lock),
            writer: ctx.writer.clone(),
            runtime: tokio::runtime::Handle::current(),
            trace: bifrost_types::TraceContext::current(),
            span: tracing::Span::current(),
            live: Vec::new(),
            push_refused: Vec::new(),
            rollback_owed: false,
            commit_owed: false,
            deferred_start: None,
            admitted: HashSet::new(),
            delete_wait: ctx.close_wait,
            asks: Vec::new(),
            ask_ctx: super::ask::AskContext::of(ctx),
        }
    }

    /// Take ownership of a replacement handle an ask answered with. Its
    /// pending debt unit was counted when the ask answered (the ask's own
    /// unit, converted), so this owes nothing new: the guard now holds that
    /// unit, and `disarm` or the unwind settles it.
    pub(super) fn adopt(&mut self, record: RegisteredSubscription) {
        self.live.push(record);
    }

    /// Hand the guard a handle that did not come from an ask, counting its
    /// pending debt unit here.
    #[cfg(test)]
    pub(super) fn push(&mut self, record: RegisteredSubscription) {
        self.subscriptions.owe(1);
        self.live.push(record);
    }

    /// Hand the asks this attempt abandoned to their own settlement once the
    /// cutover installed the replacement: each late handle is deleted on the
    /// replacement (the installed account, so open) and a refusal retained as
    /// an orphan. Nothing here closes anything.
    pub(super) fn release_installed_asks(&mut self) {
        let asks = std::mem::take(&mut self.asks);
        if asks.is_empty() {
            return;
        }
        let issuer = Arc::clone(&self.account);
        let ctx = self.ask_ctx.clone();
        let mut debt = super::ask::DebtUnits::new(Arc::clone(&self.subscriptions), 0);
        self.runtime.spawn(tracing::Instrument::instrument(
            bifrost_types::TraceContext::scope_optional(self.trace.clone(), async move {
                // The installed account is current: a refusal is retained as an
                // orphan, whose timer retries it there and honours any hold.
                let abandoned =
                    super::ask::settle_abandoned(asks, issuer.as_ref(), &ctx, &mut debt).await;
                if !abandoned.refused.is_empty() {
                    super::ask::retain_ordered(&ctx, abandoned.refused, &mut debt).await;
                }
                drop(abandoned.permits);
            }),
            self.span.clone(),
        ));
    }

    /// The commit exit, called only AFTER the registry has accepted clones of
    /// `live`: ownership passes by the registry taking copies first and the
    /// guard letting go second, so no panic or drop between can leave a
    /// replacement handle owned by nothing.
    pub(super) fn disarm(&mut self) -> Vec<RegisteredSubscription> {
        let live = std::mem::take(&mut self.live);
        self.subscriptions.settle(live.len());
        live
    }

    /// The cutover happened: the replacement is now the live account and the
    /// previous one is what needs closing, and the provisional rows are now the
    /// installed topology's, to be promoted rather than rolled back. Called
    /// synchronously right after the swap, with no await in between.
    pub(super) fn swapped(&mut self, previous: Arc<dyn Account>) {
        self.close_owed = Some(previous);
        self.rollback_owed = false;
        self.commit_owed = true;
    }

    pub(super) fn release_writer(&mut self) {
        debug_assert!(!self.commit_owed && !self.rollback_owed);
        self.writer = WriterHandle::closed();
    }

    /// Close whatever account is owed without letting a wedged provider close
    /// hold the reattach (and the reopen lock it carries) forever.
    ///
    /// The obligation is never abandoned, only handed over: the debt leaves
    /// the guard in the same synchronous step that spawns the close onto the
    /// runtime, so from then on the task owns it and a drop of this future
    /// owes nothing. Until this future is first polled the guard is still
    /// armed and its `Drop` closes instead. The task records any throttle
    /// evidence the close reports in the shared bucket and logs a failure
    /// once; this waits for it up to `wait` and returns the hold deadline it
    /// recorded, for the repair's own pacing. On timeout the close carries on
    /// detached, like detach's timed-out close, without being cancelled.
    pub(super) async fn close_owed(
        &mut self,
        wait: Duration,
        failure: &'static str,
    ) -> Option<tokio::time::Instant> {
        if !self.commit_owed && !self.asks.is_empty() {
            // Before the swap the account owed the close is the replacement,
            // which an abandoned ask is still using. One retirement owns the
            // asks, the live handles and the close together, and closes only
            // after the asks settled and their handles were deleted on it.
            // Nothing to wait for here: the abort is not held by a provider
            // that never answers.
            self.retire_detached(None);
            return None;
        }
        let account = self.close_owed.take()?;
        let close = spawn_owed_close(
            account,
            Arc::clone(&self.throttles),
            self.account_id.clone(),
            failure,
        );
        match tokio::time::timeout(wait, close).await {
            Ok(Ok(deadline)) => deadline,
            Ok(Err(join)) => {
                tracing::warn!(
                    target: "bifrost.sync.reopen",
                    account = ?self.account_id,
                    error = %join,
                    "owed account close task failed; the close did not complete"
                );
                None
            }
            Err(_) => {
                tracing::warn!(
                    target: "bifrost.sync.reopen",
                    account = ?self.account_id,
                    timeout = ?wait,
                    "owed account close is still running; continuing while it finishes"
                );
                None
            }
        }
    }
}

/// Run one owed `close()` as its own task, which owns the obligation from the
/// moment it is spawned. A close failure is recorded as throttle evidence and
/// logged here, exactly once, whoever is (or is no longer) waiting.
///
/// `close()` is CALLED here, synchronously, and only its future runs on the
/// task: the closed-account gate shuts admission at the call, so a caller that
/// publishes orphans right after this returns publishes them for an account
/// that already refuses new work, never for one still open.
fn spawn_owed_close(
    account: Arc<dyn Account>,
    throttles: Arc<crate::throttle::ThrottleBucket>,
    account_id: AccountId,
    failure: &'static str,
) -> tokio::task::JoinHandle<Option<tokio::time::Instant>> {
    // A provider whose `close()` panics while building its future must not
    // unwind into the caller, which may still hold records it has yet to
    // retain; it is contained and logged like a panic inside the future.
    let closing = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| account.close()));
    tokio::spawn(tracing::Instrument::in_current_span(
        bifrost_types::TraceContext::capture(async move {
            let _account = account;
            let Ok(closing) = closing else {
                tracing::error!(
                    target: "bifrost.sync.reopen",
                    account = ?account_id,
                    "account close panicked; {failure}"
                );
                return None;
            };
            let error = closing.await.err()?;
            let deadline = crate::throttle::record_repair_throttle(&throttles, &account_id, &error);
            tracing::warn!(
                target: "bifrost.sync.reopen",
                account = ?account_id,
                error = %error,
                "{failure}"
            );
            deadline
        }),
    ))
}

impl Drop for ReattachGuard {
    fn drop(&mut self) {
        if self.rollback_owed {
            self.writer
                .abort_reattach_on_drop(self.attempt, &self.runtime);
        }
        if self.commit_owed {
            self.writer.commit_reattach_on_drop(
                self.attempt,
                std::mem::take(&mut self.admitted),
                &self.runtime,
            );
        }
        if let Some(start) = self.deferred_start.take() {
            start();
        }
        self.retire_detached(None);
    }
}

impl ReattachGuard {
    /// Move every subscription debt and the owed close into one detached
    /// retirement task (`retire_stranded`), in one synchronous step. Used by
    /// the guard's `Drop`, and by the unwind and `close_owed` when an
    /// abandoned ask is still running on the replacement. `hold` is a provider
    /// hold this attempt already recorded, which paces the retirement's
    /// deletes on the replacement.
    pub(super) fn retire_detached(&mut self, hold: Option<tokio::time::Instant>) {
        let live = std::mem::take(&mut self.live);
        let asks = std::mem::take(&mut self.asks);
        let close = self.close_owed.take();
        if live.is_empty() && asks.is_empty() && close.is_none() {
            return;
        }
        let debt = super::ask::DebtUnits::new(Arc::clone(&self.subscriptions), live.len());
        // Drop can run outside the initiating operation's poll or runtime.
        self.runtime.spawn(tracing::Instrument::instrument(
            bifrost_types::TraceContext::scope_optional(
                self.trace.clone(),
                retire_stranded(Stranded {
                    account: Arc::clone(&self.account),
                    subscriptions: Arc::clone(&self.subscriptions),
                    account_id: self.account_id.clone(),
                    throttles: Arc::clone(&self.throttles),
                    reopen_lock: Arc::clone(&self.reopen_lock),
                    live,
                    debt,
                    close,
                    delete_wait: self.delete_wait,
                    asks,
                    // Past the swap the account owed the close is the previous one,
                    // which the replacement's asks have nothing to do with.
                    close_after_asks: !self.commit_owed,
                    ask_ctx: self.ask_ctx.clone(),
                    hold,
                }),
            ),
            self.span.clone(),
        ));
    }
}

/// What a dropped reattach's cleanup task needs, gathered by the guard's `Drop`.
struct Stranded {
    /// The replacement, which the `live` deletes run against.
    pub(super) account: Arc<dyn Account>,
    subscriptions: Arc<SubscriptionRegistry>,
    account_id: AccountId,
    throttles: Arc<crate::throttle::ThrottleBucket>,
    reopen_lock: Arc<AsyncMutex<()>>,
    pub(super) live: Vec<RegisteredSubscription>,
    /// The pending push debt `live` carries, one unit per handle.
    debt: super::ask::DebtUnits,
    /// The account still owed a `close()`: the replacement before the swap, the
    /// previous account after it.
    close: Option<Arc<dyn Account>>,
    delete_wait: Duration,
    /// Push asks on the replacement the reattach stopped waiting for.
    asks: Vec<super::ask::PushAsk>,
    /// `close` is the replacement the asks run on (the reattach had not
    /// swapped), so it waits for them.
    close_after_asks: bool,
    ask_ctx: super::ask::AskContext,
    /// A provider hold the reattach recorded before handing over.
    hold: Option<tokio::time::Instant>,
}

/// Cleanup for a reattach future that was dropped while owing something, or
/// for an aborted reattach whose replacement still runs an abandoned ask.
/// Runs detached from the reattach.
///
/// The deletes and the close run WITHOUT the slot's reopen lock, so a concurrent
/// reattach never waits on this task's network calls. Only the registry write
/// takes it. A reattach snapshots the registry and later overwrites it with
/// `replace`, built from that snapshot alone: a refusal restored between the two
/// (this task's delete failing while a later reattach is mid-flight) would be
/// erased, and the provider subscription could never be retried. Under the lock
/// the restore lands either before that reattach snapshots (which then carries it
/// as it carries any orphan) or after it commits (`restore_orphans` merges into
/// what it installed). The lock is for THAT ordering only.
///
/// Detach does take the lock, and a teardown departure
/// (`detach_with_teardown`, `remove_account`) holding it reads what this task
/// could not delete. That read cannot rely on the lock, since the deletes run
/// outside it: every handle here is counted as pending push debt from the
/// moment the reattach received it, a confirmed delete releases its unit, and
/// a refusal releases or strands its unit in the same update that retains or
/// refuses the record. The departure waits on that debt within its own budget.
/// Because it waits while holding the lock, the lock wait below races the
/// registry's seal: once sealed, `restore_orphans` refuses whatever arrives,
/// so the restore needs no ordering against a reattach and goes ahead without
/// the lock, rather than deadlocking with the departure until its budget runs
/// out.
///
/// The dropped reattach's own reopen guard cannot deadlock this: the guard is
/// released by the drop, independently of this task, and this task only ever
/// waits on the lock asynchronously.
///
/// Order: the deletes run first, against the replacement (which may itself be
/// the account owed the close, so closing first would strand them). Each is
/// bounded, and a delete that does not answer in time is retained as an orphan
/// exactly like a refused one. The owed close is then STARTED in its own task
/// before the reopen lock is awaited, so neither a wedged delete nor another
/// reattach holding the lock in a provider call can keep it from starting.
/// The close itself stays unbounded: its task is the obligation's owner.
///
/// Abandoned asks change only the order. Before the swap the close is owed
/// for the replacement the asks run on, so the task waits for every ask to
/// settle (unbounded: it is the asks' owner and answers to nobody), deletes
/// each late handle on the still-open replacement, retries once every known
/// handle whose first delete failed while the replacement was kept open for
/// the asks, and only then calls the close. After the swap the close is the
/// previous account's, unrelated to the asks, so it is started first and the
/// asks settle against the installed replacement afterwards. Either way the
/// refusals are published only after the close was called.
async fn retire_stranded(stranded: Stranded) {
    let Stranded {
        account,
        subscriptions,
        account_id,
        throttles,
        reopen_lock,
        live,
        mut debt,
        close,
        delete_wait,
        asks,
        close_after_asks,
        ask_ctx,
        hold: handed_hold,
    } = stranded;
    let teardown = subscriptions.teardown(&account_id, &throttles);
    // Settled at once, so a departure waiting on the debt is not held, nor
    // told "unconfirmed", by a delete that already landed. Every handle gets
    // this first attempt, as the unwind under the lock gave it.
    let (mut refused, mut hold) =
        delete_each_on_issuer(live, &teardown, account.as_ref(), delete_wait, &mut debt).await;
    hold = hold.max(handed_hold);
    let mut last_try = tokio::time::Instant::now();
    let start_close = |close: Option<Arc<dyn Account>>| {
        if let Some(owed) = close {
            drop(spawn_owed_close(
                owed,
                Arc::clone(&throttles),
                account_id.clone(),
                "account close failed after a dropped reattach",
            ));
        }
    };
    let mut close = close;
    if !close_after_asks || asks.is_empty() {
        start_close(close.take());
    }
    let mut permits = Vec::new();
    if !asks.is_empty() {
        // A known handle whose delete failed is not published while the
        // replacement is kept open for the asks (the orphan timer would retry
        // it on the old account, whose permitted unknown-handle `Ok` would
        // erase the only record). So it is retried here instead, on the
        // issuer, for as long as the asks take: an ask that never answers
        // must not also leave a known subscription undeleted on a transient
        // refusal. Paced by the close budget, the provider's hold on a
        // refusal, and the account-wide hold (the old handle's refusal that
        // aborted the attempt may have recorded one), and retried once more
        // after the asks settled, once any hold has run out: the close waits
        // for that, since after it the issuer can no longer be asked.
        let held_until = |hold: Option<tokio::time::Instant>| {
            let now = tokio::time::Instant::now();
            let account_hold = crate::throttle::account_throttle_wait(&throttles, &account_id)
                .map(|wait| now + wait);
            hold.max(account_hold).filter(|until| *until > now)
        };
        // One delete at a time, each a scheduling step of its own. A bounded
        // delete's timeout runs on the clock whether or not its future is
        // polled, and providers serialize teardowns behind a lock, actor or
        // shared exchange, so a late handle's delete must neither sit
        // unpolled behind a retry nor queue behind one inside the provider:
        // either spends its budget before it is tried. Waiting for an answer
        // costs nothing (no timer runs), so receiving stays live across
        // retries, and an answer ready at a step boundary is taken before
        // the next retry is admitted, folding its hold first.
        let mut late = super::ask::Abandoned {
            refused: Vec::new(),
            permits: Vec::new(),
            hold: None,
        };
        let mut pending = asks.into_iter();
        let mut receiving = pending.next().map(|ask| Box::pin(ask.settle()));
        // The retry pass in progress, one handle per step.
        let mut pass = std::collections::VecDeque::new();
        while let Some(answer_in) = receiving.as_mut() {
            let retrying = close.is_some() && !refused.is_empty() && pass.is_empty();
            let paced = last_try + delete_wait;
            let next = held_until(hold).map_or(paced, |until| until.max(paced));
            tokio::select! {
                biased;
                answer = answer_in => {
                    receiving = pending.next().map(|ask| Box::pin(ask.settle()));
                    let Some(answer) = answer else {
                        continue;
                    };
                    let failed = super::ask::take_late(
                        answer,
                        account.as_ref(),
                        &ask_ctx,
                        &mut debt,
                        &mut late,
                    )
                    .await;
                    hold = hold.max(late.hold);
                    refused.append(&mut late.refused);
                    // A late handle that failed has had its first attempt:
                    // its retry is spaced from it like any other.
                    if failed {
                        last_try = tokio::time::Instant::now();
                    }
                }
                () = std::future::ready(()), if !pass.is_empty() => {
                    // A hold recorded since the pass began (by a refusal in
                    // it, or by an answer taken between its steps) leaves
                    // the rest of the pass untried.
                    if held_until(hold).is_some() {
                        refused.extend(pass.drain(..));
                        continue;
                    }
                    let Some(record) = pass.pop_front() else {
                        continue;
                    };
                    match delete_within(&teardown, account.as_ref(), &record, delete_wait).await {
                        Ok(()) => teardown.settle_units(debt.hand_over(1)),
                        Err(recorded) => {
                            hold = hold.max(recorded);
                            refused.push(record);
                        }
                    }
                    last_try = tokio::time::Instant::now();
                }
                () = tokio::time::sleep_until(next), if retrying => {
                    // A hold recorded while this slept defers the retry.
                    if held_until(hold).is_some() {
                        continue;
                    }
                    pass.extend(refused.drain(..));
                }
            }
        }
        // The asks are all settled: an untried rest of a pass goes to the
        // final retry with the others.
        refused.extend(pass);
        permits = late.permits;
        if close.is_some() && !refused.is_empty() {
            // The last chance on the issuer: spaced from the previous attempt
            // and past every hold, then one delete per handle, stopping at a
            // hold recorded since (by a refusal in this pass, or account-wide
            // by another task): the untried rest is retained.
            tokio::time::sleep_until(last_try + delete_wait).await;
            while let Some(until) = held_until(hold) {
                tokio::time::sleep_until(until).await;
            }
            let mut still = Vec::new();
            for record in std::mem::take(&mut refused) {
                if held_until(hold).is_some() {
                    still.push(record);
                    continue;
                }
                match delete_within(&teardown, account.as_ref(), &record, delete_wait).await {
                    Ok(()) => teardown.settle_units(debt.hand_over(1)),
                    Err(recorded) => {
                        hold = hold.max(recorded);
                        still.push(record);
                    }
                }
            }
            refused = still;
        }
        start_close(close.take());
    }
    if !refused.is_empty() {
        // The units are handed over only inside the arm that transfers the
        // records, so a drop while waiting for the lock strands them.
        tokio::select! {
            biased;
            () = subscriptions.sealed() => {
                let owed = debt.hand_over(refused.len());
                teardown.retain_orphans(refused, owed);
            }
            reopen_guard = reopen_lock.lock() => {
                let owed = debt.hand_over(refused.len());
                teardown.retain_orphans(refused, owed);
                drop(reopen_guard);
            }
        }
    }
    // The ask slot is held until every late handle is settled or retained.
    drop(permits);
}

/// Delete each handle once on its issuer, settling a confirmed delete's unit
/// from `debt`. Returns the ones still unconfirmed, and the latest hold a
/// refusal recorded, if any. Every handle is tried: this is the first
/// attempt, which a hold does not defer (the retries in [`retire_stranded`]
/// check the holds before each delete).
async fn delete_each_on_issuer(
    refused: Vec<RegisteredSubscription>,
    teardown: &crate::push::teardown::SubscriptionTeardown<'_>,
    issuer: &dyn Account,
    wait: Duration,
    debt: &mut super::ask::DebtUnits,
) -> (Vec<RegisteredSubscription>, Option<tokio::time::Instant>) {
    let mut still = Vec::new();
    let mut hold = None;
    for record in refused {
        match delete_within(teardown, issuer, &record, wait).await {
            Ok(()) => teardown.settle_units(debt.hand_over(1)),
            Err(recorded) => {
                hold = hold.max(recorded);
                still.push(record);
            }
        }
    }
    (still, hold)
}

/// One bounded delete of `record` on `account`: `Ok` when confirmed, else the
/// hold a provider refusal recorded, if it recorded one. Panic-contained like
/// every engine-owned provider teardown: a delete that panics is retained as
/// an orphan like a refused one, rather than ending its task and losing the
/// tail, the refusals already collected and the owed close.
async fn delete_within(
    teardown: &crate::push::teardown::SubscriptionTeardown<'_>,
    account: &dyn Account,
    record: &RegisteredSubscription,
    wait: Duration,
) -> Result<(), Option<tokio::time::Instant>> {
    match crate::engine::within_caught(wait, || teardown.delete(account, &record.handle)).await {
        crate::engine::Caught::Answered(Ok(())) => Ok(()),
        crate::engine::Caught::Answered(Err(refusal)) => Err(refusal.local_deadline),
        crate::engine::Caught::TimedOut | crate::engine::Caught::Panicked => Err(None),
    }
}

/// Delete the durable cursor rows an aborted reattach created.
///
/// This is deliberately the ONLY durable compensation the reopen path has,
/// and it only ever deletes rows whose scope had no stored cursor before
/// this reattach began. Preexisting rows are never deleted, snapshotted, or
/// restored here: the old account's ack writer keeps persisting checkpoints
/// concurrently (nothing serializes it against a reopen), so any
/// snapshot-and-restore of a preexisting row could overwrite a newer
/// consumer-acknowledged checkpoint. Deleting only rows this reattach itself
/// created cannot destroy preexisting data - the worst outcome of a failed
/// delete is a leaked cursor for a topology that was never installed.
///
///
/// The set of rows is NOT passed in. The account's writer tracks which scopes
/// are still provisional - inserted by this reattach and not since claimed by a
/// consumer acknowledgement - and deletes exactly those. Passing a list
/// computed here would reintroduce the bug: this task cannot see whether an ack
/// landed for one of those scopes in the meantime, and a replacement inventory
/// pass broadcasts acknowledgeable checkpoints before the cutover, so the list
/// goes stale the moment a consumer acts on one.
///
/// Serializing the delete behind the writer is necessary but not sufficient on
/// its own; a plain FIFO queue would order the acknowledged write first and
/// then faithfully destroy it. The provisional set is what makes this a
/// conditional delete.
///
/// Bounded by the close budget: the abort runs under the reopen lock, and a
/// stalled checkpoint store would otherwise hold the reopen listener,
/// detach's lock wait and `restart_account` behind it. A healthy writer
/// answers in time and the rows are gone when the reattach returns. One that
/// does not is handed the abort again synchronously, by the route a dropped
/// guard uses (enqueued when the channel has room, else posted to the
/// writer's verdicts), still under the reopen lock, which is what orders it
/// ahead of the next attempt: every later claiming read flushes posted
/// verdicts before it enqueues itself. If the first abort was already queued
/// the second deletes only what the attempt still owns (a refused delete,
/// retried), never a row a live write or a later attempt took over. Either
/// way `rollback_owed` is cleared in this step, and until the writer applies
/// the abort each row still carries its purge mark.
///
/// A writer detach already stopped never receives the abort. The next
/// writer recovers staged demands from the undo records on its first ledger
/// load and purges the provisional rows on their first lane read (see the
/// writer's `ProvisionalRows`).
pub(super) async fn rollback_reattach_inserts(
    ctx: &RecoveryContext<'_>,
    guard: &mut ReattachGuard,
) {
    let answered = matches!(
        tokio::time::timeout(ctx.close_wait, ctx.writer.reattach_abort(guard.attempt)).await,
        Ok(true)
    );
    if !answered {
        tracing::warn!(
            target: "bifrost.sync.reopen",
            account = ?&ctx.account_id,
            timeout = ?ctx.close_wait,
            "the account writer did not complete a reopen's rollback; posting it"
        );
        guard
            .writer
            .abort_reattach_on_drop(guard.attempt, &guard.runtime);
    }
    guard.rollback_owed = false;
}

/// Promote this reattach's provisional rows that its cutover installed to
/// ordinary durable state, and delete the rest it owns.
///
/// Called after the cutover commits, past the last point an abort can occur.
/// Without it the scopes stay marked provisional and the NEXT reattach's abort
/// would delete cursors belonging to a reattach that succeeded.
///
/// A `reattach_commit` is only a channel send, but a full channel (a stalled
/// checkpoint store) would hold the reopen lock past the cutover, so the send
/// is bounded by the close budget. A send that times out was never enqueued
/// (a bounded send enqueues in the same poll it gets capacity), so the commit
/// is then handed over synchronously by the route a dropped guard uses,
/// posted to the writer's verdicts, which no later attempt's claiming read
/// can overtake: exactly one commit either way. `commit_owed` is cleared in
/// this step.
///
/// A commit lost to a closed writer leaves every row's purge mark durable, so
/// the next attachment re-establishes those scopes rather than resuming rows no
/// verdict confirmed.
pub(super) async fn commit_reattach_inserts(ctx: &RecoveryContext<'_>, guard: &mut ReattachGuard) {
    let admitted = guard.admitted.clone();
    let handoff = tokio::select! {
        biased;
        () = ctx.shutdown.cancelled() => None,
        result = tokio::time::timeout(ctx.close_wait, ctx.writer.reattach_commit(guard.attempt, admitted)) => result.ok(),
    };
    match handoff {
        Some(Ok(())) => {}
        Some(Err(_)) => {
            tracing::error!(
                target: "bifrost.sync.reopen",
                account = ?&ctx.account_id,
                "writer channel closed before the reattach could be committed"
            );
        }
        None => {
            if !ctx.shutdown.is_cancelled() {
                tracing::warn!(
                    target: "bifrost.sync.reopen",
                    account = ?&ctx.account_id,
                    timeout = ?ctx.close_wait,
                    "the account writer had no room for a reopen's commit in time; posting it"
                );
            }
            guard.writer.commit_reattach_on_drop(
                guard.attempt,
                guard.admitted.clone(),
                &guard.runtime,
            );
        }
    }
    guard.commit_owed = false;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_common::{StubAccount, StubFactory};
    use std::sync::atomic::Ordering;

    #[tokio::test(start_paused = true)]
    async fn off_runtime_reattach_drop_closes_and_restores_orphans_under_the_lock() {
        let engine = SyncEngine::builder(Arc::new(crate::InMemoryCheckpointStore::new()))
            .build()
            .expect("engine");
        let id = AccountId("dropped-cleanup".into());
        engine
            .attach(
                id.clone(),
                Arc::new(StubFactory::queue(vec![Arc::new(StubAccount::new(vec![]))])),
            )
            .await
            .expect("attach");
        let slot = Arc::clone(engine.accounts.get(&id).expect("slot").value());
        let error = bifrost_types::AccountErrorBuilder::new(bifrost_types::PrimaryCause::Server(
            bifrost_types::ServerCause::RateLimited {
                throttle: Default::default(),
                retry_hint: Some(bifrost_types::RetryHint::After(Duration::from_secs(37))),
            },
        ))
        .with_throttle(|throttle| throttle.scope = Some(bifrost_types::ThrottleScope::Account))
        .try_build()
        .expect("throttle");
        let mut replacement = StubAccount::new(vec![]);
        replacement.unsubscribe_error_hook = Some(Arc::new(move |_| Some(error.clone())));
        let replacement = Arc::new(replacement);
        let writer = slot.writer();
        let reopen = slot.reopen_lock.lock().await;
        let mut guard = ReattachGuard::new(
            &slot.recovery(&writer),
            Arc::<StubAccount>::clone(&replacement),
        );
        guard.push(RegisteredSubscription {
            handle: bifrost_types::SubscriptionHandle("replacement".into()),
            scopes: vec![],
            state: crate::push::subscription::SubscriptionState::Live,
        });
        std::thread::spawn(move || {
            assert!(tokio::runtime::Handle::try_current().is_err());
            drop(guard);
        })
        .join()
        .expect("drop on plain thread");
        for _ in 0..1000 {
            if replacement.close_returned.load(Ordering::SeqCst) > 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(replacement.close_returned.load(Ordering::SeqCst), 1);
        assert_eq!(
            crate::throttle::account_throttle_wait(&slot.throttles, &id),
            Some(Duration::from_secs(37))
        );
        assert!(slot.subscriptions.orphans().is_empty());
        drop(reopen);
        for _ in 0..1000 {
            if !slot.subscriptions.orphans().is_empty() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(slot.subscriptions.orphans().len(), 1);
        engine.detach(&id).await.expect("detach");
    }

    /// A provider whose `close()` panics while building its future does not
    /// take the retirement down with it: the refused handle the retirement
    /// still holds is retained as an orphan after the close was called.
    ///
    /// Ablation: calling `close()` outside the panic containment ends the
    /// retirement task before the restore, and no orphan is retained.
    #[tokio::test(start_paused = true)]
    async fn a_close_that_panics_synchronously_still_retains_refused_handles() {
        let engine = SyncEngine::builder(Arc::new(crate::InMemoryCheckpointStore::new()))
            .build()
            .expect("engine");
        let id = AccountId("close-panics".into());
        engine
            .attach(
                id.clone(),
                Arc::new(StubFactory::queue(vec![Arc::new(StubAccount::new(vec![]))])),
            )
            .await
            .expect("attach");
        let slot = Arc::clone(engine.accounts.get(&id).expect("slot").value());
        let mut replacement = StubAccount::new(vec![]);
        replacement.unsubscribe_error_hook = Some(Arc::new(|_| {
            Some(crate::test_common::push_teardown_refused())
        }));
        replacement.lanes.lifecycle.close = Some(Arc::new(|| panic!("close panicked")));
        let replacement = Arc::new(replacement);
        let writer = slot.writer();
        let mut guard = ReattachGuard::new(
            &slot.recovery(&writer),
            Arc::<StubAccount>::clone(&replacement),
        );
        guard.push(RegisteredSubscription {
            handle: bifrost_types::SubscriptionHandle("replacement".into()),
            scopes: vec![],
            state: crate::push::subscription::SubscriptionState::Live,
        });
        drop(guard);
        for _ in 0..1000 {
            if !slot.subscriptions.orphans().is_empty() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(slot.subscriptions.orphans().len(), 1);
        drop(writer);
        engine.detach(&id).await.expect("detach");
    }

    /// An abort's unwind runs under the reopen lock, so a replacement
    /// `push_unsubscribe` that never answers must not hold it forever. The
    /// whole delete phase shares one close budget: the parked first delete
    /// spends it, the second handle is transferred untried, and both stay
    /// obligations as orphans rather than vanishing.
    #[tokio::test(start_paused = true)]
    async fn a_parked_replacement_unsubscribe_bounds_the_unwind_and_retains_every_handle() {
        let engine = SyncEngine::builder(Arc::new(crate::InMemoryCheckpointStore::new()))
            .build()
            .expect("engine");
        let id = AccountId("parked-unwind".into());
        engine
            .attach(
                id.clone(),
                Arc::new(StubFactory::queue(vec![Arc::new(StubAccount::new(vec![]))])),
            )
            .await
            .expect("attach");
        let slot = Arc::clone(engine.accounts.get(&id).expect("slot").value());
        let replacement = Arc::new(StubAccount::new(vec![]));
        *replacement.push_unsubscribe_park.lock().expect("park lock") =
            Some(Arc::new(tokio::sync::Notify::new()));
        let writer = slot.writer();
        let reopen = slot.reopen_lock.lock().await;
        let ctx = slot.recovery(&writer);
        let mut guard = ReattachGuard::new(&ctx, Arc::<StubAccount>::clone(&replacement));
        for name in ["first", "second"] {
            guard.push(RegisteredSubscription {
                handle: bifrost_types::SubscriptionHandle(name.into()),
                scopes: vec![],
                state: crate::push::subscription::SubscriptionState::Live,
            });
        }
        let started = tokio::time::Instant::now();
        let mut pacing = RepairPacing::default();
        unwind_replacement_subscriptions(ctx.slot, replacement.as_ref(), &mut guard, &mut pacing)
            .await;
        assert_eq!(started.elapsed(), ctx.close_wait);
        assert!(guard.live.is_empty());
        assert_eq!(replacement.push_log.unsubscribed().len(), 1);
        let mut orphans: Vec<_> = slot
            .subscriptions
            .orphans()
            .into_iter()
            .map(|record| record.handle.0)
            .collect();
        orphans.sort();
        assert_eq!(orphans, ["first", "second"]);
        assert!(pacing.local_deadline.is_none());
        drop(guard);
        drop(reopen);
        engine.detach(&id).await.expect("detach");
    }
}
