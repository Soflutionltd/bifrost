//! Engine push subscription asks, bounded for their caller and never cancelled.
//!
//! An ask in flight is never dropped: a provider call abandoned mid-flight may
//! have created a subscription it never returned, and nothing could then
//! delete it. So the provider call runs on its own task, and the engine caller
//! only WAITS for it, within a bound. A caller that stops waiting (its bound
//! ran out, the slot is detaching, or its future was dropped) leaves the ask
//! running, and whatever handle it eventually returns is deleted rather than
//! adopted: the engine already told its caller the ask did not answer.
//!
//! Ownership has exactly one holder at every point:
//!
//! - the task, from spawn until its answer is sent;
//! - the [`PushAsk`] receiver, from the send until the caller takes the
//!   answer, and an [`Answer`] once taken;
//! - the caller, once it [`Answer::take`]s the result: a handle then carries
//!   one unit of the registry's pending push debt, and the caller adopts it
//!   (a reattach guard's `live`, or the registry through `record`).
//!
//! An [`Answer`] dropped while it still holds a handle deletes it on the
//! account that issued it (`retire_late`), and a refusal is retained as an
//! orphan under the reopen lock, or after the registry's seal, exactly as a
//! dropped reattach's cleanup does. A [`PushAsk`] relinquished before its
//! answer arrived closes its receiver and drains it, so an answer racing the
//! relinquishment is never lost: either it was already sent and is drained
//! here (and dropped, which retires it), or the close won and the task's send
//! fails and hands the answer back to the task, which drops it the same way.
//!
//! Accounting: an ask counts one `asks` unit of the registry's push debt from
//! spawn, so a teardown departure waits for it and reports it unconfirmed if
//! it outlasts the departure's budget. An answer with a handle converts that
//! unit into one `pending` handle unit in the same update; an answer without
//! one releases it; a task torn down before it entered the provider releases
//! it too, and a provider call that panicked (or whose task was torn down
//! after entering it) moves it to `lost`, which no later event releases.
//!
//! Admission: one ask per account id at a time, across every attachment of
//! that id, held from spawn until its disposition is settled (taken by its
//! caller, answered without a handle, or its late handle deleted or retained
//! as an orphan). An abandoned ask that never answers therefore costs one
//! task, and for a reattach one retained replacement connection, per account,
//! never one per retry or per detach-and-attach cycle. A caller that finds
//! the slot held does not start a provider call at all (`NotAdmitted::Busy`),
//! and says so distinctly from a timeout. Every ask, the consumer's
//! `subscribe_push` and a reopen's RECREATE and RETRY alike, is also refused
//! while a hold is pending on the registration it would send (see
//! `PushAskAdmission`).
//!
//! The task holds no sync activity. It can only settle provider work already
//! admitted and delete what that work created; it never delivers changes, so
//! a pause or checkpoint quiescence it outlives certifies nothing false. The
//! provider may still deliver to a late subscription until its delete lands.

use super::*;
use std::panic::AssertUnwindSafe;

use bifrost_types::{PushSubscription, TraceContext};
use futures::FutureExt as _;
use tokio::sync::oneshot;
use tracing::Instrument as _;

/// Everything an ask's late cleanup needs, independent of its caller.
#[derive(Clone)]
pub(in crate::engine) struct AskContext {
    pub(in crate::engine) registry: Arc<SubscriptionRegistry>,
    pub(in crate::engine) account_id: AccountId,
    pub(in crate::engine) throttles: Arc<crate::throttle::ThrottleBucket>,
    pub(in crate::engine) reopen_lock: Arc<AsyncMutex<()>>,
    pub(in crate::engine) topology: watch::Sender<crate::engine::PushTopologyGeneration>,
    attachment_span: tracing::Span,
    /// Bound on a late handle's delete.
    pub(in crate::engine) delete_wait: Duration,
}

impl AskContext {
    pub(in crate::engine) fn of(ctx: &RecoveryContext<'_>) -> Self {
        Self {
            registry: Arc::clone(&ctx.subscriptions),
            account_id: ctx.account_id.clone(),
            throttles: Arc::clone(&ctx.throttles),
            reopen_lock: Arc::clone(&ctx.reopen_lock),
            topology: ctx.push_topology_tx.clone(),
            attachment_span: ctx.slot.span.clone(),
            delete_wait: ctx.close_wait,
        }
    }

    pub(in crate::engine) fn of_slot(slot: &AccountSlot) -> Self {
        Self {
            registry: Arc::clone(&slot.subscriptions),
            account_id: slot.account_id.clone(),
            throttles: Arc::clone(&slot.throttles),
            reopen_lock: Arc::clone(&slot.reopen_lock),
            topology: slot.push_topology_tx.clone(),
            attachment_span: slot.span.clone(),
            delete_wait: slot.close_wait,
        }
    }
}

/// The latest deadline among a push subscribe refusal's account-wide holds,
/// anchored as the throttle bucket anchors them. Budget holds are left to the
/// bucket, which records them even after the attachment retired; admission
/// reads them back through the keys the account declares for the next
/// registration, so a refusal on budget A never holds an ask that spends
/// only budget B.
fn admission_hold(error: &AccountError) -> Option<tokio::time::Instant> {
    let now = tokio::time::Instant::now();
    let wall = std::time::SystemTime::now();
    error
        .throttle_holds()
        .into_iter()
        .filter(|(target, _)| matches!(target, bifrost_types::HoldTarget::Account))
        .map(|(_, hint)| hint.deadline(wall, now))
        .max()
}

/// The account id's single ask slot, released on drop.
pub(in crate::engine) struct AskPermit(Arc<SubscriptionRegistry>);

impl Drop for AskPermit {
    fn drop(&mut self) {
        self.0.release_ask();
    }
}

/// The task's `asks` debt unit until the provider answers.
struct Reservation {
    registry: Arc<SubscriptionRegistry>,
    entered: bool,
    armed: bool,
}

impl Reservation {
    fn settle(&mut self, handle: bool) {
        self.armed = false;
        self.registry.settle_ask(handle);
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if self.entered {
            // A panic inside the provider call, or the task torn down while
            // in it: nobody can know what it created.
            self.registry.lose_ask();
        } else {
            self.registry.settle_ask(false);
        }
    }
}

/// A started push ask. See the module documentation.
pub(in crate::engine) struct PushAsk {
    rx: Option<oneshot::Receiver<Answer>>,
    local_hold: Option<LateHold>,
}

/// Timing evidence for the batch inheriting a timed-out reopen ask.
pub(super) type LateHold = oneshot::Receiver<Option<tokio::time::Instant>>;

/// What a bounded wait on an ask saw.
pub(in crate::engine) enum Waited {
    Answered(Box<Answer>),
    /// The bound or the cancellation came first. The ask keeps running.
    Unanswered,
    /// The task ended without an answer: the provider call panicked. Its
    /// unit is already `lost`; nothing is left to own.
    Lost,
}

impl PushAsk {
    /// Start `issuer.push_subscribe(scopes)` on its own task, or refuse
    /// without starting a provider call: `Busy` when the account id's ask
    /// slot is held, `Held` while a hold is pending (the last push refusal's
    /// account-wide deadline on this account id, or `account_hold`, which the
    /// caller reads through the keys `issuer` declares for this registration).
    /// Synchronous up to the spawn, so the caller (which holds the reopen
    /// lock) has counted the ask before it can release the lock.
    ///
    /// The one door for every engine ask. A reopen's asks come here too:
    /// repair pacing waits only scope keys and the account-wide hold before
    /// the replacement opens, so a budget a sibling account, this account's
    /// polling, or a late refusal held after that would otherwise be spent.
    pub(in crate::engine) fn spawn_unless_held(
        ctx: &AskContext,
        issuer: Arc<dyn Account>,
        scopes: Vec<CursorScope>,
        account_hold: impl FnOnce() -> Option<Duration>,
    ) -> Result<Self, crate::push::subscription::NotAdmitted> {
        ctx.registry.admission().admit(account_hold)?;
        Ok(Self::spawn_reserved(ctx, issuer, scopes))
    }

    fn spawn_reserved(
        ctx: &AskContext,
        issuer: Arc<dyn Account>,
        scopes: Vec<CursorScope>,
    ) -> Self {
        let permit = AskPermit(Arc::clone(&ctx.registry));
        ctx.registry.owe_ask();
        let mut reservation = Reservation {
            registry: Arc::clone(&ctx.registry),
            entered: false,
            armed: true,
        };
        let (tx, rx) = oneshot::channel();
        let (hold_tx, local_hold) = oneshot::channel();
        let ctx = ctx.clone();
        let runtime = tokio::runtime::Handle::current();
        let trace = TraceContext::current();
        let answer_trace = trace.clone();
        let span = crate::telemetry::push_operation_span(
            &ctx.attachment_span,
            &tracing::Span::current(),
            "subscribe",
        );
        let ask_span = span.clone();
        tokio::spawn(
            TraceContext::scope_optional(trace, async move {
                // Relinquished before the provider was entered, or the registry
                // sealed by a detach since the caller checked it: nothing was
                // sent anywhere, so nothing is owed. Releases the unit and the
                // slot. Checked here, at the last moment before the provider
                // call, because detach seals without the reopen lock its
                // caller holds; a subscription created after the account
                // departed would be only cleanup racing its close. The caller
                // sees the ask end with no answer.
                if tx.is_closed() || ctx.registry.is_sealed() {
                    ask_span.record("outcome", "withdrawn");
                    return;
                }
                reservation.entered = true;
                let caught = AssertUnwindSafe(async {
                    let _topology = crate::engine::TopologyBump(&ctx.topology);
                    issuer.push_subscribe(&scopes).await
                })
                .catch_unwind()
                .await;
                let Ok(result) = caught else {
                    ask_span.record("outcome", "panicked");
                    tracing::error!(
                        target: "bifrost.sync.push",
                        account = ?ctx.account_id,
                        "push subscribe panicked; whatever it created is unknown"
                    );
                    return;
                };
                // A refusal's throttle evidence is recorded here, whoever is (or
                // is no longer) waiting, so a late refusal still holds off the
                // next ask. A caller that took the answer in time records it
                // again; a recorded hold keeps the later deadline, so a relative
                // hint is at most extended by the hand-off delay, which is
                // accepted.
                let now = tokio::time::Instant::now();
                let wall = std::time::SystemTime::now();
                let local = result.as_ref().err().and_then(|error| {
                    error
                        .throttle_holds()
                        .into_iter()
                        .filter(|(target, _)| {
                            matches!(target, bifrost_types::HoldTarget::CurrentOperation)
                        })
                        .map(|(_, hint)| hint.deadline(wall, now))
                        .max()
                });
                let hold = result
                    .as_ref()
                    .err()
                    .and_then(|error| ctx.throttles.observe(&ctx.account_id, error));
                // Its account-wide hold also goes on the account id's admission,
                // before the slot can be released, so the next consumer ask is
                // held off by it even when this attachment retired (the bucket
                // write above is fenced for account keys after retirement; its
                // budget keys are not, and are read back through declarations).
                // See `PushAskAdmission` for what is left out.
                if let Some(until) = result.as_ref().err().and_then(admission_hold) {
                    ctx.registry.admission().note_refusal(until);
                }
                let handle = result.as_ref().ok().and_then(|ok| ok.handle()).is_some();
                let outcome = if result.is_err() {
                    "refused"
                } else if handle {
                    "handle_returned"
                } else {
                    "no_handle"
                };
                ask_span.record("outcome", outcome);
                reservation.settle(handle);
                let answer = Answer {
                    result: Some(result),
                    handle,
                    hold,
                    permit: Some(permit),
                    issuer,
                    ctx,
                    runtime,
                    trace: answer_trace,
                    ask_span,
                };
                // A refused send hands the answer back; dropping it retires any
                // handle it holds.
                drop(tx.send(answer));
                let _ = hold_tx.send(local);
            })
            .instrument(span),
        );
        Self {
            rx: Some(rx),
            local_hold: Some(local_hold),
        }
    }

    pub(super) fn take_late_hold(&mut self) -> Option<LateHold> {
        self.local_hold.take()
    }

    /// Wait for the answer up to `bound`, or until `cancel` fires. The ask
    /// keeps running on [`Waited::Unanswered`]; this value still owns it.
    pub(in crate::engine) async fn wait(
        &mut self,
        bound: Duration,
        cancel: &CancellationToken,
    ) -> Waited {
        let Some(rx) = self.rx.as_mut() else {
            return Waited::Lost;
        };
        // Biased to the answer: one ready in the same poll as the bound is
        // taken, since the caller is still waiting and adopting a handle
        // beats deleting it.
        let answered = tokio::select! {
            biased;
            answered = rx => answered,
            () = tokio::time::sleep(bound) => return Waited::Unanswered,
            () = cancel.cancelled() => return Waited::Unanswered,
        };
        self.rx = None;
        match answered {
            Ok(answer) => Waited::Answered(Box::new(answer)),
            Err(_) => Waited::Lost,
        }
    }

    /// Wait for the answer with no bound: the caller owns the ask's
    /// disposition and has no one to answer to. `None` when it was lost.
    pub(in crate::engine) async fn settle(mut self) -> Option<Answer> {
        let rx = self.rx.take()?;
        rx.await.ok()
    }
}

impl Drop for PushAsk {
    fn drop(&mut self) {
        let Some(mut rx) = self.rx.take() else {
            return;
        };
        // Close first, then drain: an answer already sent is taken here and
        // retired by its own drop; one not yet sent is refused and retired by
        // the task.
        rx.close();
        if let Ok(answer) = rx.try_recv() {
            drop(answer);
        }
    }
}

/// An ask's answer. Owns any handle it carries until [`Answer::take`]; dropped
/// before that, it deletes the handle on the account that issued it.
pub(in crate::engine) struct Answer {
    result: Option<Result<PushSubscription, AccountError>>,
    /// The result holds a handle that carries one pending debt unit.
    handle: bool,
    /// The latest hold the provider's refusal recorded, if it refused.
    hold: Option<tokio::time::Instant>,
    permit: Option<AskPermit>,
    issuer: Arc<dyn Account>,
    ctx: AskContext,
    runtime: tokio::runtime::Handle,
    // The initiating ask owns the compensating delete, whichever side drops the answer.
    trace: Option<TraceContext>,
    ask_span: tracing::Span,
}

impl Answer {
    /// The latest hold the provider's refusal recorded, anchored once when
    /// the ask task observed it, operation-local holds included. Read this
    /// rather than resolving the error's hints again: a relative hint
    /// resolved late would turn an expired hold into a fresh one.
    pub(in crate::engine) fn hold(&self) -> Option<tokio::time::Instant> {
        self.hold
    }

    /// Whether the provider refused the ask (an `Err` result).
    pub(in crate::engine) fn is_refusal(&self) -> bool {
        matches!(self.result, Some(Err(_)))
    }

    /// Take the result. A handle in it now carries one unit of the registry's
    /// pending push debt that the caller owns and must settle: adopt it into
    /// a reattach guard, or settle it once the registry recorded the handle.
    /// Releases the ask slot.
    pub(in crate::engine) fn take(mut self) -> Result<PushSubscription, AccountError> {
        self.handle = false;
        self.permit = None;
        self.result
            .take()
            .expect("an answer's result is taken only once")
    }

    /// Take the handle the answer carries, if any, as a replacement record,
    /// keeping the ask slot until `permit` is dropped. For a retirement that
    /// deletes it itself; the record carries one pending debt unit.
    fn take_record(mut self) -> (Option<RegisteredSubscription>, Option<AskPermit>) {
        self.handle = false;
        let permit = self.permit.take();
        let record = match self.result.take() {
            Some(Ok(result)) => result
                .handle()
                .cloned()
                .map(|handle| RegisteredSubscription {
                    handle,
                    scopes: super::accepted_push_scopes(&result),
                    state: crate::push::subscription::SubscriptionState::Live,
                }),
            _ => None,
        };
        (record, permit)
    }
}

impl Drop for Answer {
    fn drop(&mut self) {
        if !self.handle {
            return;
        }
        let Some(Ok(result)) = self.result.take() else {
            return;
        };
        let Some(handle) = result.handle().cloned() else {
            return;
        };
        let record = RegisteredSubscription {
            handle,
            scopes: super::accepted_push_scopes(&result),
            state: crate::push::subscription::SubscriptionState::Live,
        };
        // The unit is owned by the task's future from here: a runtime that
        // drops it unpolled strands the unit rather than leaving it pending.
        let debt = DebtUnits::new(Arc::clone(&self.ctx.registry), 1);
        let span = crate::telemetry::push_operation_span(
            &self.ctx.attachment_span,
            &self.ask_span,
            "retire_unadopted",
        );
        self.runtime.spawn(
            TraceContext::scope_optional(
                self.trace.take(),
                retire_late(
                    record,
                    debt,
                    Arc::clone(&self.issuer),
                    self.ctx.clone(),
                    self.permit.take(),
                ),
            )
            .instrument(span),
        );
    }
}

/// Pending handle debt units a cleanup task owns. Units are handed over as
/// the task settles each handle; whatever is left when this is dropped (the
/// task cancelled, or panicking past its containment) moves to the registry's
/// stranded tally, so a teardown departure waiting on the debt reports the
/// handles as unconfirmed rather than seeing them vanish or wait forever.
pub(in crate::engine) struct DebtUnits {
    registry: Arc<SubscriptionRegistry>,
    owed: usize,
}

impl DebtUnits {
    pub(in crate::engine) fn new(registry: Arc<SubscriptionRegistry>, owed: usize) -> Self {
        Self { registry, owed }
    }

    /// Take ownership of `count` more units.
    pub(in crate::engine) fn add(&mut self, count: usize) {
        self.owed += count;
    }

    /// Hand `count` units to a step that settles them itself.
    pub(in crate::engine) fn hand_over(&mut self, count: usize) -> usize {
        let count = count.min(self.owed);
        self.owed -= count;
        count
    }
}

impl Drop for DebtUnits {
    fn drop(&mut self) {
        self.registry.strand(self.owed);
    }
}

/// A late handle's cleanup: delete it on its issuer, bounded, and retain a
/// refusal (or a delete that did not answer) as an orphan under the reopen
/// lock or after the seal. The record carries one pending debt unit, settled
/// either way; the ask slot is released only once that is done.
async fn retire_late(
    record: RegisteredSubscription,
    mut debt: DebtUnits,
    issuer: Arc<dyn Account>,
    ctx: AskContext,
    permit: Option<AskPermit>,
) {
    let teardown = ctx.registry.teardown(&ctx.account_id, &ctx.throttles);
    let deleted = {
        let _topology = crate::engine::TopologyBump(&ctx.topology);
        crate::engine::within_caught(ctx.delete_wait, || {
            teardown.delete(issuer.as_ref(), &record.handle)
        })
        .await
    };
    if matches!(deleted, crate::engine::Caught::Answered(Ok(()))) {
        tracing::Span::current().record("outcome", "deleted");
        ctx.registry.settle(debt.hand_over(1));
    } else {
        tracing::warn!(
            target: "bifrost.sync.push",
            account = ?ctx.account_id,
            "a push subscription that answered after its caller stopped waiting \
             could not be deleted; retaining it as an orphan"
        );
        retain_ordered(&ctx, vec![record], &mut debt).await;
        tracing::Span::current().record("outcome", "retained");
    }
    drop(permit);
}

/// Retain refused handles as orphans, ordered against a reattach's snapshot
/// and replace by the reopen lock, or past the seal once detach sealed the
/// registry (detach may hold the lock while it waits on this very debt). Their
/// units leave `debt` only inside the arm that transfers them, so a drop while
/// waiting for the lock strands them rather than leaving them pending.
pub(in crate::engine) async fn retain_ordered(
    ctx: &AskContext,
    records: Vec<RegisteredSubscription>,
    debt: &mut DebtUnits,
) {
    let teardown = ctx.registry.teardown(&ctx.account_id, &ctx.throttles);
    tokio::select! {
        biased;
        () = ctx.registry.sealed() => {
            let owed = debt.hand_over(records.len());
            teardown.retain_orphans(records, owed);
        }
        reopen_guard = ctx.reopen_lock.lock() => {
            let owed = debt.hand_over(records.len());
            teardown.retain_orphans(records, owed);
            drop(reopen_guard);
        }
    }
}

/// What [`settle_abandoned`] leaves its caller.
pub(in crate::engine) struct Abandoned {
    /// Late handles whose delete did not confirm.
    pub(in crate::engine) refused: Vec<RegisteredSubscription>,
    /// The ask slot, kept until those are retained.
    pub(in crate::engine) permits: Vec<AskPermit>,
    /// The latest hold a refusal recorded, of an ask or of a late handle's
    /// delete, if any.
    pub(in crate::engine) hold: Option<tokio::time::Instant>,
}

/// Settle every ask a reattach abandoned, deleting each late handle on
/// `issuer` while it is still open. Each refused handle's pending debt unit is
/// in `debt`, taken there in the same step the handle left its answer, so a
/// drop of this future at any await strands the unit instead of leaving it
/// pending.
pub(in crate::engine) async fn settle_abandoned(
    asks: Vec<PushAsk>,
    issuer: &dyn Account,
    ctx: &AskContext,
    debt: &mut DebtUnits,
) -> Abandoned {
    let mut abandoned = Abandoned {
        refused: Vec::new(),
        permits: Vec::new(),
        hold: None,
    };
    for ask in asks {
        let Some(answer) = ask.settle().await else {
            continue;
        };
        take_late(answer, issuer, ctx, debt, &mut abandoned).await;
    }
    abandoned
}

/// Dispose of one abandoned ask's answer: fold its hold into `into.hold`,
/// keep its permit in `into.permits`, and delete any handle it carries on
/// `issuer` with one bounded attempt, pushing it to `into.refused` unless the
/// delete confirmed. The handle's pending unit moves into `debt` before the
/// first await. Returns whether a delete was attempted and did not confirm.
///
/// The bounded delete is driven to its outcome before anything else the
/// caller does: the timeout runs on the clock whether or not the future is
/// polled, so a caller must not interleave other awaits with it.
pub(in crate::engine) async fn take_late(
    mut answer: Answer,
    issuer: &dyn Account,
    ctx: &AskContext,
    debt: &mut DebtUnits,
    into: &mut Abandoned,
) -> bool {
    // A refused ask's hold paces the caller's own retries on the issuer.
    into.hold = into.hold.max(answer.hold);
    let trace = answer.trace.take();
    let ask_span = answer.ask_span.clone();
    let (record, permit) = answer.take_record();
    into.permits.extend(permit);
    let Some(record) = record else {
        return false;
    };
    debt.add(1);
    let span =
        crate::telemetry::push_operation_span(&ctx.attachment_span, &ask_span, "retire_unadopted");
    let teardown = ctx.registry.teardown(&ctx.account_id, &ctx.throttles);
    let deleted = TraceContext::scope_optional(trace, async {
        let _topology = crate::engine::TopologyBump(&ctx.topology);
        crate::engine::within_caught(ctx.delete_wait, || teardown.delete(issuer, &record.handle))
            .await
    })
    .instrument(span.clone())
    .await;
    span.record(
        "outcome",
        if matches!(deleted, crate::engine::Caught::Answered(Ok(()))) {
            "deleted"
        } else {
            "unconfirmed"
        },
    );
    match deleted {
        crate::engine::Caught::Answered(Ok(())) => {
            ctx.registry.settle(debt.hand_over(1));
            return false;
        }
        crate::engine::Caught::Answered(Err(refusal)) => {
            into.hold = into.hold.max(refusal.local_deadline);
        }
        crate::engine::Caught::TimedOut | crate::engine::Caught::Panicked => {}
    }
    into.refused.push(record);
    true
}
