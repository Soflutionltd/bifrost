//! `bifrost-types` is the trait crate every other bifrost workspace
//! crate depends on.
//!
//! It defines the `Account` trait protocol crates implement, the
//! sync-engine event vocabulary (`SyncEvent`, `Batch`, `Change`,
//! `Checkpoint`), the capability snapshot the engine reads at open,
//! the unified PIM surface (containers, send, search, drafts,
//! settings, hydration), and the error / recovery taxonomy used to
//! wire fault recovery between protocol crates and the engine.
//!
//! Zero workspace-internal dependencies. The engine, every protocol
//! crate, and `bifrost-net` depend on this crate; this crate depends
//! on nothing else in the workspace.

#![forbid(unsafe_code)]

pub mod account;
pub mod account_compose;
pub mod blob;
pub mod calendar;
pub mod capabilities;
pub mod closing;
pub use closing::ClosingAccount;
pub mod cloud;
pub mod compose;
pub mod contact;
pub mod container;
pub mod conveniences;
pub mod coverage;
pub mod created;
pub use created::Created;
pub mod updated;
pub use updated::{ContactUpdated, EventUpdated, Updated};
pub mod cursor;
pub mod directory;
pub mod error;
pub mod events;
pub mod filter;
pub mod flag;
pub use flag::{Flag, FlagSet};
pub mod hydration;
pub mod ids;
pub mod message_id;
pub mod mutation;
pub mod page;
pub mod push;
pub use push::{
    BackoffPolicy, LaneLease, LaneLeaseGuard, PushGate, PushLane, PushLaneKind, PushLaneSpec,
    PushScopeObservation, PushSessionEnd, PushSessionEvent, SessionStop, SessionStopper,
    effective_push_lanes, leased_push_session, push_lane_contract_error,
};
pub mod rebaseline;
pub mod repair;
pub mod search;
pub mod settings;
pub mod trace_context;
pub mod wire;
pub use trace_context::{TraceContext, TraceContextError};
pub mod work_class;
pub use work_class::{ClassedAccount, WorkClass};

// Account trait + factory + erased return aliases.
pub use account::{
    Account, AccountFactory, AccountFuture, AccountStream, CategoryDefinition,
    MessageReactionState, OpenedAccount, PushSubscription, unsupported_inventory_stream,
};

pub use conveniences::AccountConveniences;

// Blob types.
pub use blob::{BlobCapabilities, BlobEncoding, BlobHandle, ByteRange, Digest, DigestAlgorithm};

// Capability snapshot + per-method support flags.
pub use capabilities::{
    AccountCapabilities, BatchingPolicy, BlobRangeSupport, CapabilityChange, CapabilityDelta,
    CapabilityKey, CapabilityValue, ConvenienceShape, CursorFreshness, ForwardedFlagShape,
    LabelShape, MutationCapabilities, MutationConcurrency, MutationReassertion,
    MutationReplaySafety, PimMethodSupport, PushCapability, QuotaSignal, RateLimitClass,
    RepliedFlagShape, StarredFlagShape, VersionedDoors,
};

// Calendar primitives.
pub use calendar::{
    AttendeeRole, Calendar, CalendarAddress, CalendarEvent, CalendarId, CalendarProvenance,
    EventAttendee, EventAvailability, EventCreate, EventId, EventOrganizer, EventPatch, EventRange,
    EventRecurrence, EventReminder, EventSearchRequest, EventStatus, EventTime, EventTimeError,
    EventTimeKind, EventVisibility, RecurrenceDay, RecurrenceEdit, RecurrenceEnd,
    RecurrenceEndKind, RecurrenceRule, RecurrenceRuleError, RecurrenceUntil, ReminderOffset,
    ReminderRelativeTo, ReminderTrigger, RsvpStatus, is_scheduling_uri,
};

// Cloud-storage attachment hosting.
pub use cloud::{CloudUploadMeta, HostedAttachment, ShareScope};

// Server-side filter rules and scripts.
pub use filter::{
    FilterAction, FilterCondition, FilterDiagnostic, FilterDiagnosticSeverity, FilterRule,
    FilterRuleCreate, FilterRulePatch, FilterRuleShape, FilterScript, FilterScriptCreate,
    FilterScriptPatch, FilterValidation, ScriptLanguage, ServerFilter, ServerFilterCreate,
    ServerFilterId, ServerFilterPatch,
};

// Mail composition types.
pub use compose::{
    Address, AttachmentHandle, AttachmentInline, CancelSendReceipt, CorrelationToken,
    DraftDiscardFailure, DraftEdit, DraftHandle, DraftPatch, DraftRestoration, DraftUpdated,
    IdentityId, OriginalDraft, RecipientNotAccepted, RecipientOutcome, ScheduledSend,
    ScheduledSendHandle, SendAs, SendReceipt, SendRequest, SentCopy, SentCopyNotFiled,
    StagingAction, StagingEmail, StagingOutcome, SubmissionRef, validate_scheduled,
};

// Container / label / mutation-target types.
pub use container::{
    Container, ContainerContentClass, ContainerId, ContainerKind, ContainerList,
    ContainerNamespace, ContainerRights, ContainerStyle, FolderRole, Label, MutationTarget,
    Provenance,
};

// Address book and contact-card primitives.
pub use contact::{
    AddressBook, AddressBookId, ContactAddress, ContactCard, ContactCorpus, ContactCreate,
    ContactEmail, ContactId, ContactOrganization, ContactPatch, ContactPhone, ContactPhoto,
    ContactPhotoState, ContactProvenance, ContactSearchRequest,
};

// Organization-directory (GAL) result type.
pub use directory::DirectoryCard;
// Organization-directory group types.
pub use directory::{DirectoryGroup, DirectoryGroupId, DirectoryGroupKind, DirectoryGroupMember};

// Cursor + scope types.
pub use cursor::{
    CHANGE_CURSOR_ENVELOPE_VERSION, ChangeCursor, ChangeCursorEnvelopeMismatch, CostClass,
    CursorDecodeFault, CursorDescriptor, CursorEstablishment, CursorScope, MembershipScope,
    ObjectType, OpaqueChangeState, OpaqueProgressBytes, PayloadVersion, ProtocolKind,
    RemovalProjection, ScopeLifecycle, ScopeLifecycleEvent, ScopeShapes, SyncStrategy,
    TraitEnvelopeVersion,
};

pub use error::partial::{
    Application, Compensation, CompensationExport, CompensationOutcome, OperationPlan,
    PartialCommit, PartialCommitBuilder, PartialCommitExport, PartialCommitTelemetry,
    PlannedDirective, Prerequisites, PrimaryLeg, ReplaySafety, Step, StepEffect, StepExport,
    StepId, StepOutcome, StepReplay, StepTargets, TargetCorrelation, TargetRef, TargetRole,
};

// Error + recovery vocabulary.
pub use error::{
    AbsenceEvidence, AccessCause, AccessErrorKind, AccountError, AccountErrorBuildError,
    AccountErrorBuilder, AccountErrorContext, AccountErrorKind, AccountOperation, AnswerEvidence,
    AttemptCause, AuthCause, AuthErrorKind, BatchFailure, BatchInputInvalidItem,
    BatchInputInvalidReason, BatchInvariantError, BatchItem, BatchItemId, BatchItemOutcome,
    BatchOutcome, BatchOutcomeBuilder, BatchSuccess, BatchUncertain, Cause, CauseChain,
    ClaimsChallenge, ClaimsDefect, ContactSlot, DetailVisibility, DiagnosticInfo, DiagnosticText,
    EngineDirective, EngineDirectiveIdentity, EngineNotice, EnhancedStatusCode, ErrorScope, Fatal,
    FieldConstraint, FieldViolation, GmailSignal, GraphSignal, HINTLESS_HOLD_WAIT, HoldTarget,
    ImapResponseCode, InternalCause, InternalErrorKind, ItemOutcome, JmapMethod,
    MailboxUnavailableKind, MutationEffect, MutationSuccess, OperatorOverrideReason, PayloadField,
    PrimaryCause, Protocol, ProtocolErrorKind, Provider, ReconcileAction, ReconcileAdvice,
    ReconcileGuidance, ReconcileReason, RecoveryClass, RemediationAction, RequestCause,
    RequestErrorKind, ResourceKind, RetryAdvice, RetryDisposition, RetryHint, RetryReason,
    ServerCause, ServerErrorKind, StateCause, StrategyDowngrade, SubmissionIndex,
    SupportExportConsented, SupportExportInternal, SupportExportMinimal, SyncStateErrorKind,
    TelemetryToken, TelemetryView, Throttle, ThrottleBudget, ThrottleKey, ThrottleScope,
    ThrottleWork, TransmissionState, TransportCause, TransportErrorKind, UnsupportedReason,
    Warning, WarningKind, WireCause, validate_batch_input,
};

// Stream-event types.
pub use events::{
    BackfillCheckpoint, BackfillProgress, Batch, BatchBoundaryError, Change, Checkpoint,
    HintPayload, IdentityGeneration, InvalidationHint, InventoryBatch, InventoryCompletion,
    InventoryEntry, InventoryEvent, InventoryPartition, InventoryPartitioning,
    MembershipGeneration, ObjectChange, ObjectChangeKind, Observation, PageBoundary,
    PageCheckpoint, Partition, PartitionEnd, Priority, Progress, PushSource, ScopeChange,
    ScopeChangeKind, SyncEvent, lift_complete_walk,
};

pub use rebaseline::{
    LiveFrontier, NamespaceDisposition, NamespaceFamily, NamespaceId, Rebaseline, RebaselineDomain,
    RebaselineNamespace, ScopePresence, TopologyDiscovery, TopologyEvidence, TopologyVerdict,
};

// Provider-native repair of coverage debt.
pub use repair::{
    DefinitiveIrrelevance, InventoryRepairEvent, InventoryRepairOutcome, InventoryRepairRequest,
    InventoryRepairTarget, RegionRepairProof, RepairAttemptId,
};

// Inventory coverage: what an enumeration proved, and about which region of
// which snapshot. Kept out of `events` because the coverage lattice is a
// domain of its own, not stream plumbing.
pub use coverage::{
    CoverageCoordinate, CoverageDomain, CoverageOutcome, InventoryCoverageReport,
    InventoryObligation, NonEmptyInventoryObligations, ObligationKey, RegionRecovery,
    SnapshotIdentity, TransientReplayHint,
};

// Threading + hydration types.
pub use hydration::{
    AttachmentPart, AttachmentSource, DraftPart, HydrationProjection, Importance, Message,
    MessageAttachment, ThreadHydration,
};

// Newtype ids.
pub use ids::{
    AccountId, BlobId, FolderId, LabelId, MailboxId, ObjectId, PrincipalId, QueryId, RunId,
    SubscriptionHandle, ThreadId,
};

// Mutation + projection + hydration types.
pub use mutation::{BulkAdmissionGate, BulkMutationOutcome, BulkMutationStream, BulkStop};
pub use mutation::{
    EntityVersion, Fingerprint, FlagOp, FlagOpValidationError, FlagTargetState, HydratedObject,
    HydratedObjectKind, JmapStateVersion, MailMutationTarget, Projection, ServerVersion,
    canonical_flags_hash, flag_target_state,
};

// Pagination.
pub use page::{Page, PageCursor, SkippedScope, ThreadSearchPage, UnplacedHit};

// Search request AST.
pub use search::{
    AttachmentFilter, MediaTypePattern, SearchFilter, SearchRequest, embeddable_raw_query,
};

// Settings: identities, vacation, quota.
pub use settings::{Identity, IdentityPatch, QuotaInfo, VacationConfig};

/// Compile-time dyn-safety check for `Account`. If this function
/// fails to compile, the trait has gained a non-dyn-safe method
/// signature and the workspace will not link.
#[allow(dead_code)]
fn _dyn_safe(_: &dyn Account) {}

mod etag;
pub use etag::{EntityTag, StrongTag};

pub use coverage::{ImapMessageView, LegacyUidWindow, PageWindow, TimeWindow, UidWindow};

/// Positive payload bytes per second. `None` at a cap setter means unlimited.
/// Use `BandwidthCap::new` to reject zero instead of silently selecting a trickle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BandwidthCap(std::num::NonZeroU64);

impl BandwidthCap {
    #[must_use]
    pub const fn new(bytes_per_second: u64) -> Option<Self> {
        match std::num::NonZeroU64::new(bytes_per_second) {
            Some(rate) => Some(Self(rate)),
            None => None,
        }
    }

    #[must_use]
    pub const fn get(self) -> u64 {
        self.0.get()
    }
}
