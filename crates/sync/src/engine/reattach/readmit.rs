//! Push re-admission for live scopes with uncovered consumer intent.
//!
//! A reopen that commits with push coverage owed (its RECREATE ask was
//! withheld by a pending hold, refused with one, or failed on a restart's
//! final attempt) or with a best-effort RETRY ask held, arms one task bound to
//! the generation it installed. The task waits out the hold (or a backoff,
//! when the failure named none), then asks again through the same admission
//! every engine ask uses. An enterprise user whose live updates paused behind
//! a server's "not now" expects them back once the server's wait is over,
//! without a reconnect, while mail kept arriving by polling meanwhile.
//!
//! Each round is serialized like a consumer `subscribe_push`: under the reopen
//! lock (so no reopen, unsubscribe or consumer subscribe interleaves between
//! choosing the scopes and recording the answer), with a sync activity held
//! through the ask (so a pause either sees it or is seen by it), and rechecking
//! under the lock that the slot is not detaching and the installed generation
//! is still the one the task was armed for. A newer reopen owns the coverage
//! from then on and the task ends. The scopes are re-read under the lock: owed
//! coverage from the registry, a held RETRY batch as the part of it still in
//! intent and still uncovered, both limited to scopes with a cursor that is
//! not terminally parked. Owed coverage is asked first and on its own, so a
//! hold or fault on the RETRY scopes never delays or fails it.
//!
//! Once the reopen's timed batches are settled, cursor installation and new
//! intent wake admission. Definitively refused scopes stay polled for the
//! lifetime of their cursor incarnation.

use super::*;

/// The backoff between rounds whose failure named no server wait: a busy ask
/// slot, an ask that did not answer in time, or a retryable fault without a
/// hint. Each round that reaches the provider bumps the push topology, which
/// can re-wake a parked lane, so this is also that wake's cadence.
const READMIT_BACKOFF: bifrost_types::BackoffPolicy =
    bifrost_types::BackoffPolicy::new(Duration::from_secs(30), Duration::from_secs(30 * 60), true);

/// One request to make again.
pub(in crate::engine) struct Batch {
    /// Owed coverage (the registry's `owed`), or a held RETRY ask's scopes.
    owed: bool,
    /// For a RETRY batch, the scopes the held ask named.
    scopes: Option<Vec<CursorScope>>,
    /// Not before this: the hold the reopen saw, or its backoff.
    not_before: tokio::time::Instant,
    pub(super) late_hold: Option<super::ask::LateHold>,
}

impl Batch {
    pub(in crate::engine) fn owed(not_before: tokio::time::Instant) -> Self {
        Self {
            owed: true,
            scopes: None,
            not_before,
            late_hold: None,
        }
    }

    pub(in crate::engine) fn retry(
        scopes: Vec<CursorScope>,
        not_before: tokio::time::Instant,
    ) -> Self {
        Self {
            owed: false,
            scopes: Some(scopes),
            not_before,
            late_hold: None,
        }
    }
}

/// The deadline a reopen arms owed coverage with when its failure named no
/// hold.
pub(in crate::engine) fn backoff_deadline() -> tokio::time::Instant {
    tokio::time::Instant::now() + READMIT_BACKOFF.initial()
}

/// Arm one worker for this generation, from cutover or a consumer request.
/// Reopen batches with owed coverage run before RETRY batches.
pub(in crate::engine) fn arm(
    slot: &AccountSlot,
    generation: crate::types::AccountGeneration,
    mut batches: Vec<Batch>,
) {
    if !slot.subscriptions.arm_readmission(generation) {
        return;
    }
    batches.sort_by_key(|batch| !batch.owed);
    let weak = std::sync::Weak::clone(&slot.self_ref);
    let shutdown = slot.shutdown.clone();
    let installed = slot.account_generation_tx.subscribe();
    let span = slot.span.clone();
    let eligibility = slot.cursors.watch_push_eligibility();
    tokio::spawn(tracing::Instrument::instrument(
        run(weak, shutdown, installed, eligibility, generation, batches),
        span,
    ));
}

enum Step {
    /// The batch is settled, or has nothing eligible left.
    Done,
    /// Nothing more to do: detached, superseded, or no push lanes.
    Stop,
    /// Try again no earlier than this.
    Again(tokio::time::Instant),
    /// Try again at the next server-named deadline, with backoff added for a
    /// failure that named none.
    Backoff(Option<tokio::time::Instant>),
}

async fn run(
    weak: std::sync::Weak<AccountSlot>,
    shutdown: CancellationToken,
    mut installed: watch::Receiver<crate::types::AccountGeneration>,
    mut eligibility: watch::Receiver<()>,
    generation: crate::types::AccountGeneration,
    batches: Vec<Batch>,
) {
    for mut batch in batches {
        let mut backoff = crate::backoff::ReconnectBackoff::new(READMIT_BACKOFF);
        let mut not_before = batch.not_before;
        if let Some(late_hold) = batch.late_hold.take() {
            // The request's own wait follows it into this generation. An
            // enterprise user gets live updates back after the server's wait,
            // without holding the reopen lock or delaying unrelated asks.
            let hold = tokio::select! {
                () = shutdown.cancelled() => return,
                _ = installed.wait_for(|installed| *installed > generation) => return,
                hold = late_hold => hold.ok().flatten(),
            };
            not_before = not_before.max(hold.unwrap_or(not_before));
        }
        loop {
            tokio::select! {
                () = shutdown.cancelled() => return,
                // Later than ours only: the task is armed before the cutover
                // publishes its own generation on this watch.
                _ = installed.wait_for(|installed| *installed > generation) => return,
                () = tokio::time::sleep_until(not_before) => {}
            }
            let Some(slot) = weak.upgrade() else {
                return;
            };
            match round(&slot, generation, &batch).await {
                Step::Done => break,
                Step::Stop => return,
                Step::Again(at) => not_before = at,
                Step::Backoff(hold) => {
                    let wait = tokio::time::Instant::now()
                        + backoff.record_failure(crate::backoff::jitter_seed());
                    not_before = hold.map_or(wait, |hold| hold.max(wait));
                }
            }
        }
    }

    let mut backoff = crate::backoff::ReconnectBackoff::new(READMIT_BACKOFF);
    loop {
        eligibility.borrow_and_update();
        let step = {
            let Some(slot) = weak.upgrade() else {
                return;
            };
            let now = tokio::time::Instant::now();
            match round(&slot, generation, &Batch::owed(now)).await {
                Step::Done => {
                    let ordinary = Batch {
                        owed: false,
                        scopes: None,
                        not_before: now,
                        late_hold: None,
                    };
                    round(&slot, generation, &ordinary).await
                }
                pending => pending,
            }
        };
        let wake = async {
            match step {
                Step::Stop => return false,
                Step::Done => {
                    backoff = crate::backoff::ReconnectBackoff::new(READMIT_BACKOFF);
                    return eligibility.changed().await.is_ok();
                }
                Step::Again(at) => tokio::time::sleep_until(at).await,
                Step::Backoff(hold) => {
                    let wait = tokio::time::Instant::now()
                        + backoff.record_failure(crate::backoff::jitter_seed());
                    tokio::time::sleep_until(hold.map_or(wait, |hold| hold.max(wait))).await;
                }
            }
            true
        };
        tokio::select! {
            () = shutdown.cancelled() => return,
            _ = installed.wait_for(|installed| *installed > generation) => return,
            keep_running = wake => if !keep_running { return; }
        }
    }
}

/// A standing refusal is only evidence about this provider view of the
/// folder. Keep it polled until a fresh establishment or reopen. Temporary
/// failures, including hintless failures, stay eligible with pacing.
pub(in crate::engine) fn definitive(error: &AccountError) -> bool {
    !matches!(
        error.recovery(),
        bifrost_types::RecoveryClass::Retry(_) | bifrost_types::RecoveryClass::Reconcile(_)
    )
}

/// Scopes whose result suppresses automatic replay. An uncertain result
/// can already have created coverage, so polling is safer than reissuing it.
pub(in crate::engine) fn suppressed_scopes<'a>(
    scopes: &'a [CursorScope],
    result: &'a bifrost_types::PushSubscription,
) -> impl Iterator<Item = &'a CursorScope> {
    result
        .outcomes()
        .failed()
        .iter()
        .filter(|failure| definitive(&failure.error))
        .map(|failure| failure.item)
        .chain(result.outcomes().uncertain().iter().map(|item| item.item))
        .filter_map(|item| scopes.get(item.0))
}

/// What a refused re-admission ask, answered in time or late, does next.
fn refused(
    slot: &AccountSlot,
    result: Result<bifrost_types::PushSubscription, AccountError>,
    hold: Option<tokio::time::Instant>,
    requested: Vec<(CursorScope, crate::cursor::ScopeIncarnation)>,
) -> Step {
    let Err(error) = result else {
        return Step::Backoff(hold);
    };
    tracing::warn!(
        target: "bifrost.sync.push",
        account = ?&slot.account_id,
        error = %error,
        "push re-admission ask failed; push stays polled"
    );
    if let Some(hold) = hold.filter(|hold| *hold > tokio::time::Instant::now()) {
        return Step::Backoff(Some(hold));
    }
    if definitive(&error) {
        slot.subscriptions.note_push_refusals(requested);
        Step::Done
    } else {
        Step::Backoff(hold)
    }
}

async fn round(
    slot: &Arc<AccountSlot>,
    generation: crate::types::AccountGeneration,
    batch: &Batch,
) -> Step {
    // Waited before the lock, so a paused account holds no lock here.
    if !slot.control.wait_until_running(&slot.shutdown).await {
        return Step::Stop;
    }
    let reopen_guard = tokio::select! {
        () = slot.shutdown.cancelled() => return Step::Stop,
        guard = Arc::clone(&slot.reopen_lock).lock_owned() => guard,
    };
    if slot.shutdown.is_cancelled() || slot.current.load().generation() != generation {
        return Step::Stop;
    }
    // Held through the ask and the recording of its answer. A pause that
    // landed since the wait above refuses it; the next round waits again.
    let Some(activity) = slot.control.begin_activity() else {
        return Step::Again(tokio::time::Instant::now());
    };
    let owed = slot.subscriptions.owed();
    let candidates = if batch.owed {
        owed.clone()
    } else {
        slot.subscriptions
            .uncovered_intent()
            .into_iter()
            .filter(|scope| {
                batch
                    .scopes
                    .as_ref()
                    .is_none_or(|scopes| scopes.contains(scope))
                    && !owed.contains(scope)
            })
            .collect()
    };
    let requested: Vec<_> = candidates
        .into_iter()
        .filter_map(|scope| {
            let incarnation = slot.cursors.push_incarnation(&scope)?;
            (!slot.subscriptions.push_refused(&scope, incarnation)).then_some((scope, incarnation))
        })
        .collect();
    if requested.is_empty() {
        return Step::Done;
    }
    let scopes: Vec<_> = requested.iter().map(|(scope, _)| scope.clone()).collect();
    let account = slot.current.load_full();
    if bifrost_types::effective_push_lanes(account.as_ref().as_ref()).is_empty() {
        return Step::Stop;
    }
    let declared = crate::throttle::declared_keys(
        account.account().as_ref(),
        &slot.account_id,
        bifrost_types::ThrottleWork::PushRegistration(&scopes),
    );
    let mut ask = match super::ask::PushAsk::spawn_unless_held(
        &super::ask::AskContext::of_slot(slot),
        Arc::clone(account.account()),
        scopes.clone(),
        || crate::throttle::throttle_wait(&slot.throttles, &slot.account_id, &declared),
    ) {
        Ok(ask) => ask,
        Err(crate::push::subscription::NotAdmitted::Busy) => return Step::Backoff(None),
        // No provider call was made: wait exactly what is left of the hold.
        Err(crate::push::subscription::NotAdmitted::Held(wait)) => {
            return Step::Again(tokio::time::Instant::now() + wait);
        }
    };
    // A detach cancels only this wait; the ask keeps running and its late
    // answer is deleted by its own owner, as any unadopted answer is.
    let answer = match ask.wait(slot.close_wait, &slot.shutdown).await {
        super::ask::Waited::Answered(answer) => answer,
        super::ask::Waited::Unanswered if slot.shutdown.is_cancelled() => return Step::Stop,
        super::ask::Waited::Unanswered => {
            // Let go of the lock and the activity, then wait out the ask:
            // a late refusal can name an operation-local hold the bucket and
            // admission never keep, and the next round must not ask before
            // it. A late handle is deleted by the answer's own drop.
            drop(activity);
            drop(reopen_guard);
            let mut installed = slot.account_generation_tx.subscribe();
            let settled = tokio::select! {
                _ = installed.wait_for(|installed| *installed > generation) => return Step::Stop,
                () = slot.shutdown.cancelled() => return Step::Stop,
                answer = ask.settle() => answer,
            };
            let Some(answer) = settled else {
                return Step::Backoff(None);
            };
            let hold = answer.hold();
            // A late refusal is classified as an on-time one is, so a provider
            // answering a terminal refusal just past the bound is not asked
            // forever; a late success is not adopted (its drop deletes it).
            if answer.is_refusal() {
                let _guard = tokio::select! {
                    () = slot.shutdown.cancelled() => return Step::Stop,
                    guard = slot.reopen_lock.lock() => guard,
                };
                if slot.current.load().generation() != generation {
                    return Step::Stop;
                }
                return refused(slot, answer.take(), hold, requested);
            }
            return Step::Backoff(hold);
        }
        super::ask::Waited::Lost => return Step::Backoff(None),
    };
    let hold = answer.hold();
    let result = match answer.take() {
        Ok(result) => result,
        refusal @ Err(_) => return refused(slot, refusal, hold, requested),
    };
    let covered = accepted_push_scopes(&result);
    let suppressed: Vec<_> = suppressed_scopes(&scopes, &result).cloned().collect();
    let retry = scopes
        .iter()
        .any(|scope| !covered.contains(scope) && !suppressed.contains(scope));
    let recorded = slot.subscriptions.record_readmitted(
        result.handle().cloned(),
        covered.clone(),
        &suppressed,
    );
    if recorded {
        slot.subscriptions.note_push_refusals(
            requested
                .into_iter()
                .filter(|(scope, _)| suppressed.contains(scope)),
        );
    }
    if result.handle().is_some() {
        // Registered, or about to be owned by the compensating delete below.
        slot.subscriptions.settle(1);
    }
    for failure in result.outcomes().failed() {
        tracing::warn!(
            target: "bifrost.sync.reconcile",
            error = ?failure.error,
            "push scope rejected on re-admission; retaining polling coverage"
        );
    }
    drop(activity);
    if !recorded && let Some(handle) = result.handle() {
        // Detach sealed the registry while the ask was in flight: nothing
        // could reach this subscription, so it is deleted, as the consumer
        // door deletes one it could not register.
        let record = RegisteredSubscription {
            handle: handle.clone(),
            scopes: covered,
            state: crate::push::subscription::SubscriptionState::Orphan,
        };
        let deadline = tokio::time::Instant::now() + slot.close_wait;
        let span = crate::telemetry::push_operation_span(
            &slot.span,
            &tracing::Span::current(),
            "retire_unadopted",
        );
        let settled = crate::engine::spawn_push_deletes(
            slot,
            reopen_guard,
            account,
            vec![record],
            deadline,
            span,
        )
        .await
        .ok();
        if !matches!(
            settled,
            Some(crate::engine::PushDeletes {
                first_refusal: None,
                unconfirmed: 0,
            })
        ) {
            tracing::warn!(
                target: "bifrost.sync.push",
                account = ?&slot.account_id,
                "a push subscription re-admitted as the account detached could not be \
                 deleted; the provider may deliver to it until it expires"
            );
        }
        return Step::Stop;
    }
    if !recorded {
        Step::Stop
    } else if retry {
        Step::Backoff(hold)
    } else {
        Step::Done
    }
}
