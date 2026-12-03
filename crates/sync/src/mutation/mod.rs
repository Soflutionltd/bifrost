//! Mutation pipeline.
//!
//! The engine deduplicates campaign targets into throttle cohorts and schedules
//! one ready submission, retry, read-back, or desired-state reassertion action
//! at a time. It wraps each `Account::bulk_*` call with:
//! - one frozen, vended `IdempotencyKey` per cohort (run_id + monotonic
//!   sequence + protocol salt),
//! - per-id accumulation through `ItemOutcome<MutationSuccess>` lanes
//!   into one final `TargetOutcome` per target, reported with its id,
//! - append-only partial-commit observations, independent of requested-state
//!   satisfaction and retained across attempts,
//! - retry on `RecoveryPlan::Retry`, respecting each cohort's `RetryAdvice`
//!   deadline and resubmitting with its frozen key, within a campaign-wide
//!   retry target allowance,
//! - the read-back guard, which re-fetches each pending-readback id via
//!   `account.get_stream` (`FlagsOnly` for flags, `Metadata` for moves and
//!   destroys) and reconciles apparent failures against actual server state,
//!   judging flags through `Account::flag_target`,
//! - bounded reassertion of declared unversioned flag and destroy targets after
//!   valid unsatisfied observations, sharing the retry budget and target slots.
//!   Moves, caller guards and consumer dedupe guidance never authorize it.

pub(crate) mod campaign;
pub mod idempotency;
pub mod readback;

pub use idempotency::{
    IdempotencyKey, IdempotencyVendor, MutationCampaignId, ProtocolSalt, SaltPayloadFactory,
};
pub use readback::{
    ReadbackOutcome, run_destroy_readback_guard, run_move_readback_guard, run_readback_guard,
};

/// The result of one bulk mutation campaign: one final outcome per distinct
/// selected target, with the counts derived from those rows.
///
/// A user who moved forty messages and saw three fail expects to be told
/// which three, and a client that offers "retry the failed ones" needs their
/// ids. So the report keeps every target's id and the reason it ended where
/// it did, and the counts are a summary of the same rows rather than a
/// second record that could disagree with them.
///
/// `dedupe_by_client_id` counts per-item answers and stream terminations
/// with [`ReconcileAction::DedupeByClientId`] guidance. The consumer owns
/// dedupe because it owns the client IDs. A stream termination with this
/// guidance also emits `WarningKind::Engine(EngineNotice::DedupeByClientId)`.
#[derive(Debug, Default, Clone)]
pub struct MutationReport {
    /// One row per distinct selected target, in first-occurrence selection
    /// order. A target selected twice appears once.
    pub targets: Vec<MutationTargetReport>,
    /// Engine-local identities allocated for the campaign, in allocation order.
    /// Retries and reassertions reuse a cohort identity; rerouting unsent work
    /// may allocate another. These keys never cross the Account boundary.
    pub cohort_keys: Vec<IdempotencyKey>,
    /// Append-only observations, not unique effects. Repeated attempts may
    /// report the same effect; requested-state satisfaction never clears these.
    pub partial_commit_observations: Vec<PartialCommitObservation>,
    /// First campaign failure, with all counters retained. Preflight failures
    /// (such as an unattached account) still use the method's `Err` return.
    pub error: Option<std::sync::Arc<crate::error::Error>>,
    pub dedupe_by_client_id: u64,
}

/// One selected target's outcome and the error that stopped work on it.
#[derive(Debug, Clone)]
pub struct MutationTargetReport {
    pub id: bifrost_types::ObjectId,
    pub outcome: TargetOutcome,
    /// The terminal item error or the engine error that blocked this target.
    pub error: Option<bifrost_types::AccountError>,
}

/// Where one campaign target ended.
///
/// The lanes record what the campaign knows, not what it hoped. A target that
/// was ever handed to the provider is never reported `Unsent`, and is
/// `BlockedByEngine` only when the provider explicitly refused it: a target a
/// round left unanswered may have landed, so it is `Unconfirmed` unless an
/// observation settled it.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TargetOutcome {
    /// The provider reported the requested change applied.
    Applied,
    /// An acknowledged move, with the destination id if the provider returned one.
    Moved {
        replacement: Option<bifrost_types::ObjectId>,
    },
    /// The provider changed the target in a weaker way than requested. The
    /// request is not claimed satisfied.
    Downgraded(bifrost_types::MutationEffect),
    /// The target already had the requested state, as answered by the
    /// provider or observed by read-back.
    Skipped,
    /// The campaign stopped work on the target after a terminal item failure
    /// or a caller-guard conflict. This does not claim that no earlier attempt
    /// landed; `partial_commit_observations` holds what providers recorded.
    FailedTerminal,
    /// An engine directive (`RestartScope`, `SchemaIncompatible` and the like)
    /// stopped work on the target, either before its first submission or right
    /// after the provider explicitly refused it in the `Failed` lane, with no
    /// round having left it unanswered. Its fate is decoupled from any per-item
    /// classification, unlike `FailedTerminal`; this makes no claim about
    /// effects of earlier legs, which `partial_commit_observations` records.
    BlockedByEngine,
    /// Never handed to the provider: the campaign failed, shut down or was
    /// interrupted before this target's first submission. May coexist with an
    /// engine directive that the campaign did not get to record.
    Unsent,
    /// Read-back observed the target without the requested state, and the
    /// campaign had no authority (or budget) left to reassert it.
    ObservedUnsatisfied,
    /// The target was submitted and its fate could not be established:
    /// unanswered, inconclusively observed, guarded by a caller version, or
    /// stopped by a retryable or engine failure after submission.
    Unconfirmed,
}

impl TargetOutcome {
    /// Whether the target is unresolved work a consumer may report or retry:
    /// `Unsent`, `ObservedUnsatisfied` or `Unconfirmed`.
    pub fn is_pending(&self) -> bool {
        matches!(
            self,
            Self::Unsent | Self::ObservedUnsatisfied | Self::Unconfirmed
        )
    }
}

impl MutationReport {
    fn count(&self, pick: impl Fn(&TargetOutcome) -> bool) -> u64 {
        self.targets.iter().filter(|row| pick(&row.outcome)).count() as u64
    }
    pub fn applied(&self) -> u64 {
        self.count(|outcome| {
            matches!(
                outcome,
                TargetOutcome::Applied | TargetOutcome::Moved { .. }
            )
        })
    }
    /// Targets successfully changed in a weaker way than requested.
    pub fn downgraded(&self) -> u64 {
        self.count(|outcome| matches!(outcome, TargetOutcome::Downgraded(_)))
    }
    pub fn skipped(&self) -> u64 {
        self.count(|outcome| matches!(outcome, TargetOutcome::Skipped))
    }
    pub fn failed_terminal(&self) -> u64 {
        self.count(|outcome| matches!(outcome, TargetOutcome::FailedTerminal))
    }
    pub fn blocked_by_engine(&self) -> u64 {
        self.count(|outcome| matches!(outcome, TargetOutcome::BlockedByEngine))
    }
    /// Unresolved targets: unsent, observed unsatisfied, or unconfirmed. A
    /// reporting subtotal; it does not say the campaign may replay them.
    pub fn pending(&self) -> u64 {
        self.count(TargetOutcome::is_pending)
    }
    /// Provider-reported weaker effects, in selection order.
    pub fn effects(
        &self,
    ) -> impl Iterator<Item = (&bifrost_types::ObjectId, &bifrost_types::MutationEffect)> {
        self.targets.iter().filter_map(|row| match &row.outcome {
            TargetOutcome::Downgraded(effect) => Some((&row.id, effect)),
            _ => None,
        })
    }
}

/// Cross-account fanout partitioner.
///
/// Single-pass and bounded: partitions a stream of `(AccountId, T)`
/// pairs into per-account sub-channels of `T`. The caller pre-builds
/// the receivers map (one `mpsc::Sender<T>` per attached account) and
/// hands it to `partition_by_account`; items addressed to accounts
/// not in the map are dropped silently (the consumer-facing contract
/// is "you addressed an unattached account, that is your bug, not
/// the engine's").
///
/// Returns a `JoinHandle` the caller can `await` on to know when the
/// input stream has terminated.
pub mod fanout {
    use std::collections::HashMap;

    use bifrost_types::AccountId;
    use futures::stream::{Stream, StreamExt};
    use tokio::sync::mpsc;

    /// Drive `input` onto pre-built per-account receivers. Returns a
    /// `JoinHandle<()>` that completes when `input` ends.
    pub fn partition_by_account<S, T>(
        mut input: S,
        receivers: HashMap<AccountId, mpsc::Sender<T>>,
    ) -> tokio::task::JoinHandle<()>
    where
        S: Stream<Item = (AccountId, T)> + Unpin + Send + 'static,
        T: Send + 'static,
    {
        tokio::spawn(async move {
            while let Some((account, item)) = input.next().await {
                if let Some(tx) = receivers.get(&account) {
                    let _ = tx.send(item).await;
                }
            }
        })
    }
}

/// A partial write observed during a campaign, retained even after read-back.
#[derive(Debug, Clone)]
pub struct PartialCommitObservation {
    pub target: Option<bifrost_types::ObjectId>,
    pub error: bifrost_types::AccountError,
}
