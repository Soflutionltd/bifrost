//! Consumer controls, durable boundaries, and injected push ingress.

use bifrost_types::{
    AccountError, AccountId, Checkpoint, CursorScope, InvalidationHint, Partition, Priority,
    Warning,
};

/// Complete durable checkpoint boundary for one account.
///
/// One account may have several cursor scopes and several concurrently driven
/// backfill partitions. A single [`Checkpoint`] cannot describe that state, so
/// control boundaries return this collection instead. There is at most one
/// entry for each change scope and each `(scope, partition)` backfill lane -
/// [`DurableCheckpointSet::new`] enforces that, so a duplicate lane is not
/// representable and equality cannot depend on which side of the comparison a
/// repeated entry landed on.
#[derive(Debug, Clone, Default)]
pub struct DurableCheckpointSet {
    checkpoints: Vec<Checkpoint>,
}

/// Durable row identity for the checkpoint kinds supported by this engine.
#[derive(PartialEq)]
enum CheckpointLane<'a> {
    Change(&'a CursorScope),
    Backfill(&'a CursorScope, &'a Partition),
}

impl<'a> CheckpointLane<'a> {
    fn of(checkpoint: &'a Checkpoint) -> Self {
        match checkpoint {
            Checkpoint::Change(cursor) => Self::Change(&cursor.scope),
            Checkpoint::Backfill(backfill) => Self::Backfill(&backfill.scope, &backfill.partition),
            // Checkpoint is non-exhaustive across crates. A new kind needs an
            // explicit durable row identity before this engine can retain it.
            _ => unreachable!("checkpoint kind requires a durable lane mapping"),
        }
    }
}

impl PartialEq for DurableCheckpointSet {
    /// Order-insensitive, and symmetric because it compares multiplicities in
    /// both directions rather than one-way containment.
    fn eq(&self, other: &Self) -> bool {
        fn count(haystack: &[Checkpoint], needle: &Checkpoint) -> usize {
            haystack.iter().filter(|entry| *entry == needle).count()
        }
        self.checkpoints.len() == other.checkpoints.len()
            && self
                .checkpoints
                .iter()
                .all(|entry| count(&self.checkpoints, entry) == count(&other.checkpoints, entry))
    }
}

impl Eq for DurableCheckpointSet {}

impl DurableCheckpointSet {
    /// Normalizes to at most one entry per durable lane, keeping the last
    /// occurrence of each - callers build the vector in publication order, so
    /// the last one is the most recently made durable.
    #[must_use]
    pub fn new(checkpoints: Vec<Checkpoint>) -> Self {
        let mut normalized: Vec<Checkpoint> = Vec::with_capacity(checkpoints.len());
        for checkpoint in checkpoints {
            let lane = CheckpointLane::of(&checkpoint);
            let existing = normalized
                .iter()
                .position(|candidate| CheckpointLane::of(candidate) == lane);
            match existing {
                Some(slot) => normalized[slot] = checkpoint,
                None => normalized.push(checkpoint),
            }
        }
        Self {
            checkpoints: normalized,
        }
    }

    #[must_use]
    pub fn checkpoints(&self) -> &[Checkpoint] {
        &self.checkpoints
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.checkpoints.is_empty()
    }
}

/// Consumer-injected push vocabulary for `InvalidationSink::push`.
/// Invalidations may coalesce into wider reconciles. Health and advisory
/// events are broadcast synchronously; classified failures route through
/// engine recovery. A refused directive is returned to the caller to retry.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum WatchEvent {
    Invalidated { hint: InvalidationHint },
    Disconnected,
    Reconnected,
    Terminated(AccountError),
    Warning(Warning),
}

/// Sink for out-of-process push events (Gmail Pub/Sub listeners,
/// Graph webhook receivers). The consumer wires its receiver to
/// invoke `push` on every event. Invalidations enter bounded pending state;
/// control events are acted on synchronously. Callers must retain and retry
/// `SinkPush::Refused`, including through a consumer pause.
pub trait InvalidationSink: Send + Sync + 'static {
    /// Unattributed door: the event acts on whichever incarnation is
    /// installed when it is handled. A termination from a watch set up
    /// before a reattach (or before a detach and re-attach of the same id)
    /// can therefore restart, reset or disable the replacement; a receiver
    /// that can bind its watch to a revision should use
    /// [`Self::push_attributed`].
    fn push(&self, account: AccountId, event: WatchEvent) -> SinkPush;

    /// Attributed door: `revision` names the incarnation the consumer's
    /// watch was established against, read from `SyncEngine::topology` or
    /// `AccountControl::Replaced` when the watch (webhook subscription,
    /// Pub/Sub subscriber) was set up, and kept with it. Resubmit a
    /// `Refused` event with the same revision, never a newer one: the
    /// revision is the watch's, not the retry's.
    ///
    /// A revision of another attachment returns [`SinkPush::Superseded`]
    /// for every event, with no effect. A revision of an earlier cutover of
    /// this attachment returns `Superseded` for `Terminated`,
    /// `Disconnected` and `Warning` (no recovery, no throttle, no banner
    /// about a retired watch), while `Invalidated` and `Reconnected` still
    /// wake a full reconcile: they report real changes on the same account
    /// and a user must not miss mail because the subscription that saw it
    /// predates a reconnect. A current revision routes as [`Self::push`],
    /// except that an engine directive carries the revision's incarnation.
    /// A scoped directive also carries the scope's identity at ingress, so
    /// queued recovery leaves a cursor restored since ingress alone.
    fn push_attributed(
        &self,
        account: AccountId,
        revision: TopologyRevision,
        event: WatchEvent,
    ) -> SinkPush;
}

/// Result of synchronous consumer push delivery.
#[must_use = "a refused event is handed back for the caller to retry"]
#[derive(Debug)]
#[non_exhaustive]
pub enum SinkPush {
    /// Recorded or acted on, possibly as a wider invalidation.
    Accepted,
    /// A directive could not be queued: the account is paused or
    /// checkpointing, or its recovery queue is full. Resubmit after resume
    /// or once the queue drains. Refusals may persist through a pause.
    Refused(WatchEvent),
    /// No such account is attached.
    NotAttached,
    /// `push_attributed` only: the revision names an incarnation that is no
    /// longer installed, and the event was dropped. Do not resubmit it; the
    /// watch that produced it belongs to a retired connection.
    Superseded,
}

/// Consumer-to-producer control handle returned alongside every
/// engine-driven stream.
///
/// `pause` and `checkpoint_now` are async because they must wait for
/// "stream is at a safe boundary, here is the latest checkpoint if
/// one exists, you can now drop." The returned set is empty when an idle
/// account has never produced a checkpoint. `resume`, `priority`,
/// `bandwidth_cap`, and
/// `bandwidth_observed` stay synchronous (fire-and-forget signals or
/// pure reads).
pub trait Control: Send + Sync {
    fn pause(
        &self,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<DurableCheckpointSet, AccountError>>
                + Send
                + '_,
        >,
    >;
    fn checkpoint_now(
        &self,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<DurableCheckpointSet, AccountError>>
                + Send
                + '_,
        >,
    >;
    fn resume(&self);
    fn priority(&self, p: Priority);
    fn bandwidth_cap(&self, bps: Option<bifrost_types::BandwidthCap>);
    fn bandwidth_observed(&self) -> u64;
}

/// Per-account control signal exchanged between the engine and the
/// consumer. Carried on `AccountControlEvent` channels so the consumer
/// can pause an account (e.g. on operator-override directives) or
/// resume it after intervention.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum AccountControl {
    /// Negotiated capabilities changed at a committed replacement open.
    CapabilitiesChanged(bifrost_types::CapabilityDelta),
    Pause(PauseReason),
    Resume,
    /// A replacement account (automatic recovery or `SyncEngine::reattach`)
    /// committed its cutover. Published at every cutover, whether or not
    /// capabilities changed, once `SyncEngine::topology` already answers the
    /// carried revision. The cutover cleared the view set: a consumer that
    /// keeps a folder open reads the topology and asserts its view again
    /// with that revision. The channel is lossy; after a lag, read
    /// `SyncEngine::topology` instead.
    Replaced(TopologyRevision),
}

/// Identifies one topology snapshot of one attachment: the attachment it
/// belongs to and the cutover that produced it. Two attachments of the same
/// account never share a revision, so a view decided against an earlier
/// attachment cannot be applied to a later one.
///
/// It is also the consumer's name for one installed incarnation: `cutover`
/// is the [`crate::types::AccountGeneration`] of the incarnation the snapshot was
/// installed with. Both start at the initial generation at attach and both
/// advance by one `successor` in the single cutover critical section of a
/// committed replacement, so they move together. The push sink relies on
/// this to turn an attributed push into a recovery stamp
/// ([`InvalidationSink::push_attributed`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TopologyRevision {
    attachment: u64,
    cutover: crate::types::AccountGeneration,
}

impl TopologyRevision {
    pub(crate) fn first() -> Self {
        static NEXT_ATTACHMENT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        Self {
            attachment: NEXT_ATTACHMENT.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            cutover: crate::types::Incarnation::initial_generation(),
        }
    }

    pub(crate) fn successor(self) -> Self {
        Self {
            attachment: self.attachment,
            cutover: self.cutover.successor(),
        }
    }

    pub(crate) fn attachment(self) -> u64 {
        self.attachment
    }

    /// The generation of the incarnation this revision was installed with.
    pub(crate) fn generation(self) -> crate::types::AccountGeneration {
        self.cutover
    }
}

/// The scope topology an account's installed incarnation was attached or
/// replaced with, as of its latest cutover.
///
/// It changes only at attach and at a committed replacement: a deferred
/// scope becoming ready later is not a topology change for the view.
/// `vanished` and `refused` are reasons to reconsider a view, never proof
/// that a folder was deleted: a scope can be missing from one discovery and
/// return on the next.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct AccountTopology {
    pub revision: TopologyRevision,
    /// Scopes the installed incarnation discovered.
    pub discovered: Vec<bifrost_types::CursorScope>,
    /// Provider-certified namespace coverage from the same discovery.
    pub evidence: bifrost_types::TopologyEvidence,
    /// Scopes the previous incarnation tracked that this one did not
    /// discover. Empty at attach.
    pub vanished: Vec<bifrost_types::CursorScope>,
    /// Discovered scopes retired during the replacement, whose staged cursor
    /// was not installed. Empty at attach.
    pub refused: Vec<bifrost_types::CursorScope>,
    /// The open's skip lane (`SyncEngine::open_skipped_scopes`).
    pub skipped: Vec<bifrost_types::SkippedScope>,
}

/// The engine's view state: the viewed scopes and the topology they were
/// asserted against, under one lock so a cutover and a view update are
/// totally ordered.
#[derive(Debug)]
pub(crate) struct ViewState {
    pub(crate) scopes:
        std::collections::HashMap<bifrost_types::CursorScope, crate::cursor::LifecycleEpoch>,
    pub(crate) topology: AccountTopology,
}

impl ViewState {
    pub(crate) fn attached(
        revision: TopologyRevision,
        discovered: Vec<bifrost_types::CursorScope>,
        skipped: Vec<bifrost_types::SkippedScope>,
        evidence: bifrost_types::TopologyEvidence,
    ) -> Self {
        Self {
            scopes: std::collections::HashMap::new(),
            topology: AccountTopology {
                revision,
                discovered,
                evidence,
                vanished: Vec::new(),
                refused: Vec::new(),
                skipped,
            },
        }
    }
}

impl Default for ViewState {
    fn default() -> Self {
        Self::attached(
            TopologyRevision::first(),
            Vec::new(),
            Vec::new(),
            Default::default(),
        )
    }
}

/// Reason an account is paused. Bounded enum, not a free-form string
/// or `DiagnosticText`: the engine is the producer and the set of
/// pause causes is enumerable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum PauseReason {
    /// The protocol or engine surfaced `EngineDirective::
    /// OperatorOverrideRequired`. Consumer must resolve the underlying
    /// issue (typically reachable through the account stream's prior
    /// `EngineNotice::OperatorOverrideRequired`) before resuming.
    OperatorOverrideRequired,
    /// Consumer-initiated pause via `Control::pause` or equivalent.
    ConsumerRequested,
    /// Reserved for tenant-throttle pauses. The engine never emits this
    /// reason. Tenant throttles are enforced through throttle holds.
    TenantThrottle,
    /// Engine exhausted its retry budget for a recurring failure;
    /// consumer intervention required before further attempts.
    RetryBudgetExhausted,
}

#[cfg(test)]
mod tests {
    use super::Checkpoint;
    use bifrost_types::{ChangeCursor, CursorScope, OpaqueChangeState, ProtocolKind};

    fn cursor(scope: CursorScope, bytes: &[u8]) -> Checkpoint {
        Checkpoint::Change(ChangeCursor {
            scope,
            server_state: OpaqueChangeState {
                protocol: ProtocolKind::Imap,
                envelope_version: bifrost_types::PayloadVersion::new(1),
                bytes: bytes.to_vec(),
            },
            advanced_through: None,
            envelope_version: bifrost_types::TraitEnvelopeVersion::new(1),
        })
    }

    /// A set built from a repeated lane must not compare equal to one built
    /// from two distinct lanes, in EITHER order.
    ///
    /// The first implementation compared equal lengths and then checked one-way
    /// containment, which made `[a, a] == [a, b]` while `[a, b] != [a, a]` - an
    /// asymmetric `PartialEq`, which is undefined behaviour as far as every
    /// generic container that relies on the contract is concerned.
    #[test]
    fn a_repeated_lane_is_never_equal_to_two_distinct_lanes() {
        let a = cursor(CursorScope::Account, b"a");
        let b = cursor(CursorScope::Type(bifrost_types::ObjectType::Email), b"b");

        let repeated = super::DurableCheckpointSet::new(vec![a.clone(), a.clone()]);
        let distinct = super::DurableCheckpointSet::new(vec![a.clone(), b]);

        assert_ne!(repeated, distinct);
        assert_ne!(distinct, repeated);
        assert_eq!(
            repeated,
            super::DurableCheckpointSet::new(vec![a]),
            "a repeated lane normalizes to a single entry"
        );
    }

    /// Order is not part of the value: the same lanes in either order are the
    /// same durable boundary.
    #[test]
    fn lane_order_does_not_change_the_boundary() {
        let a = cursor(CursorScope::Account, b"a");
        let b = cursor(CursorScope::Type(bifrost_types::ObjectType::Email), b"b");
        assert_eq!(
            super::DurableCheckpointSet::new(vec![a.clone(), b.clone()]),
            super::DurableCheckpointSet::new(vec![b, a])
        );
    }

    /// The later entry for a lane wins: callers build the vector in publication
    /// order, so keeping the earlier one would report a superseded checkpoint as
    /// the durable boundary.
    #[test]
    fn the_last_entry_for_a_lane_is_the_one_retained() {
        let older = cursor(CursorScope::Account, b"older");
        let newer = cursor(CursorScope::Account, b"newer");
        let set = super::DurableCheckpointSet::new(vec![older, newer.clone()]);
        assert_eq!(set.checkpoints(), &[newer]);
    }
}
