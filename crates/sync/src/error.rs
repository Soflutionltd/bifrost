//! Engine-side error vocabulary.
//!
//! Distinct from `bifrost_types::AccountError` (the per-operation,
//! protocol-facing failure type) and from `bifrost_types::Fatal` (the
//! terminal-only newtype the engine's `RecoveryPlan::Terminal` arm
//! emits). `engine::Error` wraps an `AccountError` when one crosses a
//! sync boundary, plus the engine's own failure modes (account not
//! attached, checkpoint store rejected the write, shutdown in
//! progress).

use bifrost_types::{AccountError, AccountId, CursorScope, ObjectId, Priority};

/// Engine-side failure type.
///
/// Returned from `SyncEngine` orchestration calls (`attach`, `detach`,
/// `bulk_set_flags`, `checkpoint_now`, etc.). The `Account` variant
/// carries the protocol-facing `AccountError` verbatim so callers see
/// the same recovery and diagnostics the protocol crate produced.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// Caller addressed an account that was never attached or has
    /// already been detached.
    #[error("account {0:?} is not attached to this engine")]
    AccountNotAttached(AccountId),
    /// `SyncEngine::set_viewed_scopes` named a topology revision that is no
    /// longer installed: a replacement committed (or the account was
    /// detached and attached again) after the consumer read it. Read
    /// `SyncEngine::topology` and decide the view again.
    #[error("account {0:?} topology moved past the revision the view was decided against")]
    StaleTopology(AccountId),
    /// `attach` was called twice for the same account id without an
    /// intervening `detach`.
    #[error("account {0:?} is already attached")]
    AccountAlreadyAttached(AccountId),
    /// `AccountFactory::open` returned an error during `attach`. A
    /// caller seeing this knows the account never reached the running
    /// state. Recovery paths after attach use `Account` instead.
    #[error("failed to open account")]
    OpenFailed(#[source] AccountError),
    /// `establish_initial_cursor` returned an error.
    #[error("failed to establish initial cursor: {0}")]
    EstablishCursorFailed(EstablishFailure),
    /// Cursor-establishing inventory ended in a terminal account
    /// error. The full `AccountError` is preserved so callers can
    /// inspect recovery, scope, operation, provider, and diagnostics.
    #[error("cursor establishment terminated")]
    EstablishCursorTerminated(#[source] AccountError),
    /// Cursor-establishing inventory reached no numbered receiver. The walk
    /// remains unfinished and is replayed once a reader exists: the deferred
    /// attach worker, supervisor recovery and reattach all wait for a numbered
    /// subscriber rather than spending retries on it.
    #[error("inventory publication reached no numbered receiver")]
    InventoryUndelivered,
    /// A publication was refused because the delivery gate counts its
    /// receivers against a different coverage ledger than the one that
    /// minted it: lag and departure would act on one ledger while the claim
    /// lived on the other. Nothing was sent and nothing was charged; this is
    /// a wiring fault in the caller, not a delivery outcome.
    #[error("delivery gate is bound to a different coverage ledger")]
    DeliveryLedgerMismatch,
    /// Checkpoint persistence failed.
    #[error("checkpoint store rejected the write: {0}")]
    CheckpointStore(String),
    /// The checkpoint store refused a write because a later attachment
    /// claimed the account (`CheckpointStore::claim_attachment`). Nothing was
    /// written, and the writer that met it has lost its authority for good:
    /// it never claims again, since two writers re-claiming would displace
    /// each other indefinitely.
    #[error("account {0:?} was claimed by a later attachment; this writer's authority ended")]
    AttachmentFenced(AccountId),
    /// A caller's acknowledgement was rejected before a store write.
    #[error("acknowledgement rejected: {0}")]
    AckRejected(AckRejection),
    /// A stored acknowledgement token could not be opened. A token whose
    /// authenticated contents use a schema this engine cannot read is
    /// `SchemaIncompatible` instead.
    #[error("acknowledgement token unreadable: {0}")]
    AckToken(AckTokenFault),
    /// A valid acknowledgement reached the store, which failed. Preserve its
    /// original error without confusing it with a rejected publication token.
    #[error("acknowledgement persistence failed: {0}")]
    AckStore(#[source] Box<Error>),
    #[error("scheduler admission failed: {0}")]
    Admission(#[from] AdmissionFailure),
    #[error("mutation target {0:?} has conflicting caller versions")]
    ConflictingCallerVersions(ObjectId),
    /// A cursor handed to or produced for one scope names another: an
    /// inventory `Done` cursor, or a live drive's input cursor.
    #[error("cursor has scope {actual:?}; expected {expected:?}")]
    CursorScopeMismatch {
        expected: CursorScope,
        actual: CursorScope,
    },
    #[error("inventory fusion carried an unsupported checkpoint")]
    InventoryCheckpointUnsupported,
    #[error("inventory Done carried no checkpoint for establishment")]
    InventoryCheckpointMissing,
    /// Cursor envelope on disk uses a schema this engine cannot read.
    /// Local-only: when this would cross into recovery dispatch, the
    /// engine converts it into an `AccountError` with
    /// `SyncStateErrorKind::SchemaIncompatible` so derivation yields
    /// `EngineDirective::SchemaIncompatible`.
    #[error("checkpoint envelope schema is incompatible")]
    SchemaIncompatible,
    /// The account's debt ledger row was read in full and its bytes do not
    /// decode: [`crate::cursor::decode_ledger`] returns this, and only this,
    /// for every row it refuses. A store returns it from `get_ledger` only
    /// when it obtained the complete row; a failed retrieval, decryption or
    /// backend read is a store error, never this, because attach answers this
    /// one by discarding the row (see `SyncEngine::attach`).
    #[error("debt ledger row is unreadable: {0}")]
    LedgerUnreadable(LedgerFault),
    /// Engine is shutting down; no new work accepted.
    #[error("engine is shutting down")]
    ShuttingDown,
    /// Recovery holds consumed the cumulative wait allowance.
    #[error("recovery wait budget exhausted")]
    WaitBudgetExhausted,
    /// Account is paused.
    #[error("account is paused")]
    Paused,
    /// The work was invalidated by a reset or deletion of its scope that
    /// closed while it ran; whoever closed it owns the follow-up. Not an
    /// `AccountError`, and never routed through recovery dispatch.
    #[error("work superseded by a reset or deletion")]
    Superseded,
    /// A checkpoint lane is being retired. Retry the operation from a fresh read.
    #[error("checkpoint lane retirement pending or authority changed")]
    LaneRetirementPending,
    /// Account operation surfaced through an engine path that is not
    /// `attach`. The carried error has its derived `RecoveryClass`
    /// intact; consumers route through it the same way they route any
    /// other `AccountError`.
    #[error("account operation failed")]
    Account(#[from] AccountError),
    /// The deletion of some server-side push subscriptions was not confirmed,
    /// and the provider may keep delivering to them until it expires them.
    /// Returned by:
    ///
    /// - `SyncEngine::detach_with_teardown` and `SyncEngine::remove_account`:
    ///   no provider refusal explains it;
    ///   the teardown budget ran out, a reattach held the reopen lock past it,
    ///   a provider call panicked, or a racing reattach or subscribe could not
    ///   hand a handle back to the sealed registry. The account is detached
    ///   either way, and a removal still forgets it.
    /// - `SyncEngine::unsubscribe_push`: a delete timed out, panicked, or was
    ///   not reached within the call's budget, with no provider refusal. The
    ///   handles are retained for retry, unless a detach sealed the registry
    ///   meanwhile, in which case a `detach_with_teardown` or
    ///   `remove_account` counts them. Also returned, with no refusal, when an
    ///   earlier push request the engine stopped waiting for (see
    ///   [`Error::PushSubscribeStalled`]) has not answered or its late
    ///   subscription's delete has not settled yet: a subscription it creates
    ///   is deleted by the engine, but the caller cannot be told it is gone.
    /// - `SyncEngine::subscribe_push`: the account detached while the
    ///   subscription was being created, so it could not be registered, and
    ///   the engine's compensating delete did not confirm (whether refused,
    ///   timed out or panicked). The caller never received the handle.
    /// - `SyncEngine::reattach`: the old account's push teardown ran out of
    ///   its close budget on a live subscription (a delete timed out, panicked
    ///   or was never started), with no provider refusal. Nothing was
    ///   swapped: the old account stays installed and syncing, every wanted
    ///   subscription keeps its desire, every handle whose delete is not
    ///   confirmed stays registered, and the next reopen retries them.
    ///   A handle whose delete did not answer may already be gone at the
    ///   provider.
    ///
    /// `known` counts the handles known to be affected and is a lower bound:
    /// when a reattach or subscribe held the reopen lock past the budget, a
    /// subscription it was still creating has no handle yet, so `known` may
    /// be zero.
    #[error("push subscription teardown for account {account:?} unconfirmed ({known} known)")]
    PushTeardownUnconfirmed { account: AccountId, known: usize },
    /// A push subscription request produced no answer the engine could use;
    /// `stall` says why. Push was not enabled by this request, no push intent
    /// was recorded, and polling continues. A request that was sent keeps
    /// running: it is never cancelled, because a dropped call may have
    /// created a subscription it never returned. Whatever subscription it
    /// creates is deleted by the engine as soon as it answers, and the
    /// provider may deliver to it until that delete lands (or, if the delete
    /// is refused, until a retry or the provider's own expiry removes it).
    ///
    /// Returned by `SyncEngine::subscribe_push`, and by
    /// `SyncEngine::reattach` when the replacement's request to restore the
    /// push the user had stalled, in which case nothing was swapped and the
    /// old account stays installed.
    #[error("push subscription request for account {account:?} stalled: {stall}")]
    PushSubscribeStalled {
        account: AccountId,
        stall: PushAskStall,
    },
    /// `SyncEngine::subscribe_push`, `SyncEngine::unsubscribe_push` or
    /// `SyncEngine::reattach` waited `EngineConfig::reopen_step_timeout` for
    /// the account's reopen lock and did not get it: a reconnect or a repair,
    /// or one held up by a stalled checkpoint store, owns the account. This
    /// is lock contention, not a verdict on the store: a healthy reconnect
    /// whose steps together outlast one step budget produces it too. The call
    /// touched nothing: no subscription was created or deleted, push intent
    /// is unchanged, and no replacement was opened. Retry later. An
    /// enterprise user toggling push or reconnecting a stuck account expects
    /// an answer, not a spinner that never ends.
    #[error("account {account:?} is busy reconnecting or repairing; the request was not started")]
    AccountBusy { account: AccountId },
    /// The owned teardown task of a detach panicked. The engine salvaged
    /// what it could reach and the account is detached. The id is released
    /// before this is returned, except for a `remove_account` whose forget is
    /// deferred behind a held reopen lock, where it is released once the
    /// forget runs, and except while the account's aborted checkpoint writer
    /// has not yet exited, where it is released once it has. The panic
    /// message is in the log.
    #[error("teardown of account {0:?} panicked; the account is detached")]
    TeardownPanicked(AccountId),
    /// Catch-all for engine-internal errors that have no account
    /// counterpart (config validation, malformed checkpoint type, etc.).
    #[error("{0}")]
    Other(String),
}

/// Why a push subscription request produced no usable answer. See
/// [`Error::PushSubscribeStalled`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum PushAskStall {
    /// The request was sent and did not answer within the engine's wait
    /// (the account's detach timeout), or the account began detaching
    /// meanwhile. It keeps running.
    #[error("no answer in time")]
    TimedOut,
    /// The request was NOT sent: an earlier request on the same account id,
    /// possibly made before a detach and re-attach, was still unanswered or
    /// still being cleaned up, and the engine runs one at a time so that a
    /// provider that never answers costs one pending request per account
    /// rather than one per retry.
    #[error("an earlier request is still unanswered")]
    Backpressure,
    /// The engine withheld the request because a provider hold applied to
    /// this registration. The hold had `wait` remaining when the request
    /// was made. Ask again after that interval.
    #[error("the provider asked to wait {wait:?} before asking again")]
    Held { wait: std::time::Duration },
    /// The provider call panicked. Whether it created a subscription is
    /// unknown; a teardown departure reports the account's push teardown as
    /// unconfirmed.
    #[error("the provider call panicked")]
    Panicked,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum EstablishFailure {
    #[error("unknown CursorEstablishment variant")]
    UnsupportedVariant,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum AdmissionFailure {
    #[error("lane {priority:?} is full (capacity {capacity})")]
    LaneFull { priority: Priority, capacity: usize },
    #[error("account {0:?} budget was forgotten")]
    AccountForgotten(AccountId),
    #[error("account budget lock was poisoned")]
    BudgetPoisoned,
    #[error("account semaphore closed")]
    AccountPoolClosed,
    #[error("global semaphore closed")]
    GlobalPoolClosed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum AckRejection {
    #[error("unknown publication")]
    UnknownPublication,
    #[error("scope does not match checkpoint")]
    ScopeMismatch,
    #[error("unsupported checkpoint")]
    UnsupportedCheckpoint,
    #[error("invalid checkpoint envelope")]
    InvalidEnvelope,
    /// The publication belongs to a scope lineage the engine has since
    /// replaced: the membership was renumbered (or its renumbering repaired)
    /// after it was published, and its position describes rows the consumer
    /// was told to retire. Nothing durable changed. The consumer keeps the
    /// batch's data subject to its membership predicate and carries on; the
    /// current lineage's own publications advance the cursor.
    #[error("publication of a retired scope lineage")]
    RetiredLineage,
}

/// Why a debt ledger row did not decode. Every variant is answered the same
/// way at attach (the row is discarded with the account's checkpoints); the
/// split keeps a downgrade, which discards a newer build's ledger, nameable
/// apart from corruption in logs and in a consumer's own handling.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum LedgerFault {
    /// Written by an envelope version older than this build reads.
    #[error("written by ledger envelope version {found}, older than this build reads")]
    TooOld { found: u32 },
    /// Written by a newer build: a downgrade.
    #[error("written by ledger envelope version {found}, newer than this build reads")]
    TooNew { found: u32 },
    /// Framing, a tag, or a validation rule failed.
    #[error("corrupt: {0}")]
    Corrupt(String),
}

/// Why a stored acknowledgement token did not open.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum AckTokenFault {
    /// The token names a key id the supplied keyring does not hold. The id is
    /// read before authentication: this means "the claimed key is not
    /// available", not proof of a rotation, since corruption can change that
    /// byte too. Do not discard the batch on it; supply the retired key.
    #[error("no key with id {key_id} in the keyring")]
    KeyUnknown { key_id: u8 },
    /// The bytes fail authentication under the named key, or their framing is
    /// malformed. For a version 2 token, which names no key, this also covers
    /// a key the keyring no longer holds; the two are indistinguishable there.
    #[error("corrupt or tampered token")]
    Corrupt,
}

/// Successful acknowledgement does not necessarily advance a checkpoint.
/// Enterprise consumers need the distinction before claiming sync is durable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
#[must_use = "inspect whether acknowledgement became durable or completion was withheld"]
pub enum AckOutcome {
    /// Checkpoint-free repair delivery accepted; no checkpoint was offered.
    RepairAccepted,
    /// The checkpoint write committed. Its lane may have retired before the reply.
    Durable,
    Withheld(CompletionRefusal),
    /// A complete rebaseline End was acknowledged and its scope demand
    /// settled; `account_settled` says whether the account demand cleared in
    /// the same write.
    RebaselineSettled {
        account_settled: bool,
    },
    /// A complete rebaseline End was accepted, but the change position its
    /// certificate stands on is not durable yet. It settles when the
    /// acknowledgement of that position lands; acknowledge it as usual.
    RebaselinePending,
    /// The End is no longer current (a reset, a superseded attempt, a
    /// replaced continuation, or a restart since it was issued): nothing was
    /// settled and the engine sweeps the scope again.
    RebaselineStale,
}

/// What `SyncEngine::ack_topology` did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
#[must_use = "a stale acknowledgement settled nothing"]
pub enum TopologyAckOutcome {
    /// The verdict was recorded against the current discovery, the removals
    /// it authorizes are durable, and `account_settled` says whether the
    /// account demand cleared in the same write.
    Recorded { account_settled: bool },
    /// The marker is no longer current (a later discovery, a reissue, a
    /// superseded demand, or a replacement being staged): nothing was
    /// settled. Act on the newer marker the stream carries.
    Stale,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum CompletionRefusal {
    /// Repair or waive the scope's outstanding obligations before completion.
    OpenDebt,
    /// Some pages were lost; restart the inventory walk.
    WalkNotWhole,
    /// This attachment cannot vouch for the offered publication. Either it was
    /// minted by a prior attachment (a token replayed across a detach or
    /// restart), whose position, change cursor or backfill row, is not
    /// written (an unfenced change token still contributes its debt); or it is a completion marker whose walk
    /// this attachment can no longer judge. The stored position is unchanged.
    Unvouchable,
    /// Live change data of the scope was lost before any consumer committed
    /// it, and a replacement being staged owns the scope's rebaseline demand,
    /// so the repair cannot be made durable yet. The position is not written
    /// (it would stand past the lost data with no repair owed); acknowledge
    /// a later batch once the replacement has settled.
    DeliveryGapPending,
}

/// Re-export of `bifrost_types::Warning`. Engine callers continue to
/// refer to it as `bifrost_sync::Warning` so a later change to the
/// engine's warning surface (currently identical to the types surface)
/// does not churn import paths.
pub type Warning = bifrost_types::Warning;

impl From<bifrost_types::wire::DecodeError> for Error {
    fn from(error: bifrost_types::wire::DecodeError) -> Self {
        match error {
            bifrost_types::wire::DecodeError::SchemaIncompatible => Self::SchemaIncompatible,
            // Preserve malformed-input classification for future shared faults.
            other => Self::Other(other.to_string()),
        }
    }
}
