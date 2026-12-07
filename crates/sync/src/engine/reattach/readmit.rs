//! Push re-admission between reopens, for requests a committed reopen could
//! not make and knows when to make again.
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
//! Left to the next reopen, and only there: a scope without a cursor when the
//! task runs (nothing wakes re-admission when one is installed later), a
//! scope refused with no hold to wait out, and a scope that returns to
//! discovery during a steady attachment.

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
    scopes: Vec<CursorScope>,
    /// Not before this: the hold the reopen saw, or its backoff.
    not_before: tokio::time::Instant,
    pub(super) late_hold: Option<super::ask::LateHold>,
}

impl Batch {
    pub(in crate::engine) fn owed(not_before: tokio::time::Instant) -> Self {
        Self {
            owed: true,
            scopes: Vec::new(),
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
            scopes,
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

/// Arm re-admission for the generation a reopen just installed. Owed batches
/// run before RETRY batches whatever order they are passed in.
pub(in crate::engine) fn arm(
    slot: &AccountSlot,
    generation: crate::types::AccountGeneration,
    mut batches: Vec<Batch>,
) {
    if batches.is_empty() {
        return;
    }
    batches.sort_by_key(|batch| !batch.owed);
    let weak = std::sync::Weak::clone(&slot.self_ref);
    let shutdown = slot.shutdown.clone();
    let installed = slot.account_generation_tx.subscribe();
    let span = slot.span.clone();
    tokio::spawn(tracing::Instrument::instrument(
        run(weak, shutdown, installed, generation, batches),
        span,
    ));
}

enum Step {
    /// The batch is settled, or has nothing eligible left.
    Done,
    /// Nothing more to do: detached, superseded, or a terminal answer.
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
}

/// What a refused re-admission ask, answered in time or late, does next.
fn refused(
    slot: &AccountSlot,
    result: Result<bifrost_types::PushSubscription, AccountError>,
    hold: Option<tokio::time::Instant>,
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
    match crate::recovery::plan_recovery(error) {
        crate::recovery::RecoveryPlan::Retry(_) | crate::recovery::RecoveryPlan::Reconcile(_) => {
            Step::Backoff(hold)
        }
        // A terminal fault is not this batch's to retry: its scopes wait for
        // the next reopen, and a separate batch still gets its own ask (an
        // account-wide refusal will refuse that one too, and end there).
        crate::recovery::RecoveryPlan::Terminal(_) => Step::Done,
        // An engine directive is the reopen listener's; nothing more here.
        _ => Step::Stop,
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
    let present: Vec<CursorScope> = slot
        .cursors
        .all_scopes()
        .into_iter()
        .filter(|scope| !slot.cursors.scope_is_parked(scope))
        .collect();
    let owed = slot.subscriptions.owed();
    let scopes: Vec<CursorScope> = if batch.owed {
        owed.into_iter()
            .filter(|scope| present.contains(scope))
            .collect()
    } else {
        slot.subscriptions
            .uncovered_intent()
            .into_iter()
            .filter(|scope| {
                batch.scopes.contains(scope) && !owed.contains(scope) && present.contains(scope)
            })
            .collect()
    };
    if scopes.is_empty() {
        return Step::Done;
    }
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
            let settled = tokio::select! {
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
                return refused(slot, answer.take(), hold);
            }
            return Step::Backoff(hold);
        }
        super::ask::Waited::Lost => return Step::Backoff(None),
    };
    let hold = answer.hold();
    let result = match answer.take() {
        Ok(result) => result,
        refusal @ Err(_) => return refused(slot, refusal, hold),
    };
    let covered = accepted_push_scopes(&result);
    let settled: &[CursorScope] = if batch.owed { &scopes } else { &[] };
    let recorded =
        slot.subscriptions
            .record_readmitted(result.handle().cloned(), covered.clone(), settled);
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
    if recorded { Step::Done } else { Step::Stop }
}
