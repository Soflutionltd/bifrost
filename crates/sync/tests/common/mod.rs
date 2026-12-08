//! Reusable in-crate `Account` double for bifrost-sync integration tests.
//!
//! The `Account` trait is wide enough (~60 methods) that every integration
//! test used to re-implement a full stub, and a whole bug-hunt round could
//! not write an end-to-end orchestrator test at all for that reason. This is
//! the seam: `StubAccount` answers every method the engine never drives with
//! `Unsupported` (exactly what a protocol crate returns for an operation it
//! does not offer) or an empty stream (exactly what an idle account yields),
//! and exposes closure hooks for the surfaces the sync pipeline actually
//! exercises - discovery, establishment, inventory, partitioned inventory,
//! and the changes stream.
//!
//! Hermetic by construction: no socket, no port, no sleeps. Keep the double
//! honest - a hook must hand back only shapes a production protocol crate can
//! produce (`validate_boundary`-clean batches, envelope-valid cursors), or
//! every test built on it is confidently wrong.

#![allow(dead_code)]

use std::sync::Arc;
use std::sync::Mutex;

use bifrost_types::{
    Account, AccountCapabilities, AccountError, AccountErrorBuilder, AccountFactory, AccountFuture,
    AccountId, AccountStream, AttachmentHandle, Batch, BatchingPolicy, BlobHandle,
    BlobRangeSupport, ByteRange, Change, ChangeCursor, Checkpoint, CloudUploadMeta, ContactCard,
    ContactCreate, ContactId, ContactPatch, ContactSearchRequest, ContainerId, ContainerKind,
    ConvenienceShape, CursorDescriptor, CursorEstablishment, CursorFreshness, CursorScope,
    DraftHandle, DraftPatch, EventCreate, EventId, EventPatch, EventRange, EventSearchRequest,
    FilterRuleShape, FilterValidation, FlagOp, HostedAttachment, HydratedObject,
    HydrationProjection, Identity, IdentityId, IdentityPatch, Importance, InventoryEvent,
    InventoryPartition, InventoryPartitioning, ItemOutcome, MembershipScope, Message,
    MutationCapabilities, MutationConcurrency, MutationReplaySafety, MutationSuccess,
    MutationTarget, ObjectId, OpaqueChangeState, Page, PrimaryCause, Priority, Projection,
    ProtocolKind, PushCapability, QuotaInfo, QuotaSignal, RateLimitClass, RsvpStatus,
    ScopeLifecycleEvent, SearchRequest, SendReceipt, SendRequest, ServerFilter, ServerFilterCreate,
    ServerFilterId, ServerFilterPatch, SubscriptionHandle, SyncEvent, ThreadHydration, ThreadId,
    VacationConfig,
};
use bifrost_types::{AddressBook, AddressBookId};
use bifrost_types::{Calendar, CalendarEvent};
use bytes::Bytes;
use futures::StreamExt;
use futures::stream;

pub fn unsupported(op: bifrost_types::AccountOperation) -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Request(
        bifrost_types::RequestCause::Unsupported { operation: op },
    ))
    .operation(op)
    .try_build()
    .expect("valid account error classification")
}

/// A classified transport failure for a provider that refuses to close. There
/// is no `AccountOperation::Close`, so this is tagged by its cause alone.
pub fn close_refused() -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Transport(bifrost_types::TransportCause::new(
        bifrost_types::TransportErrorKind::Network,
        None,
    )))
    .try_build()
    .expect("valid account error classification")
}

/// A classified transport failure for a provider that could not delete a push
/// subscription - a Graph 503 on the DELETE, a JMAP socket that died.
pub fn push_teardown_refused() -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Transport(bifrost_types::TransportCause::new(
        bifrost_types::TransportErrorKind::Network,
        None,
    )))
    .try_build()
    .expect("valid account error classification")
}

/// A provider's per-scope refusal of a push subscribe for `scope`.
pub fn push_scope_refused(scope: &CursorScope) -> AccountError {
    let operation = bifrost_types::AccountOperation::PushSubscribe;
    AccountErrorBuilder::new(PrimaryCause::Request(
        bifrost_types::RequestCause::Unsupported { operation },
    ))
    .operation(operation)
    .scope(bifrost_types::ErrorScope::Cursor(scope.clone()))
    .try_build()
    .expect("valid push refusal")
}

/// Every `push_subscribe` ask a [`scripted_push_subscribe`] hook received,
/// with the label of the account asked.
pub type PushAsks = Arc<Mutex<Vec<(String, Vec<CursorScope>)>>>;

/// A `push_subscribe` hook that refuses every scope in `refused` per scope and
/// accepts the rest under the handle `label` (then `label-2`, ...). When
/// nothing is accepted, `fail_without_coverage` injects a whole-request network
/// failure before anything is committed. Otherwise, an all-refused ask returns
/// a handle-less `Ok`. Every ask is logged in `asks`.
pub fn scripted_push_subscribe(
    label: &str,
    refused: Vec<CursorScope>,
    fail_without_coverage: bool,
    asks: &PushAsks,
) -> PushSubscribeHook {
    let asks = Arc::clone(asks);
    let label = label.to_owned();
    Arc::new(move |scopes: &[CursorScope]| {
        let count = {
            let mut asks = asks.lock().expect("asks lock");
            asks.push((label.clone(), scopes.to_vec()));
            asks.iter().filter(|(called, _)| called == &label).count()
        };
        let expected: Vec<_> = (0..scopes.len())
            .map(bifrost_types::SubmissionIndex)
            .collect();
        let mut builder = bifrost_types::BatchOutcomeBuilder::new();
        let mut accepted = 0;
        for (item, scope) in expected.iter().copied().zip(scopes.iter()) {
            if refused.contains(scope) {
                builder.push_failed(item, push_scope_refused(scope));
            } else {
                accepted += 1;
                builder.push_succeeded(item, scope.clone());
            }
        }
        let outcomes = builder.finalize(&expected).expect("complete accounting");
        let result = if accepted == 0 {
            if fail_without_coverage {
                Err(AccountErrorBuilder::new(PrimaryCause::Transport(
                    bifrost_types::TransportCause::new(
                        bifrost_types::TransportErrorKind::Network,
                        None,
                    ),
                ))
                .operation(bifrost_types::AccountOperation::PushSubscribe)
                .try_build()
                .expect("valid push subscribe transport error"))
            } else {
                Ok(bifrost_types::PushSubscription::new(None, outcomes).expect("no handle"))
            }
        } else {
            let handle = if count == 1 {
                SubscriptionHandle(label.clone())
            } else {
                SubscriptionHandle(format!("{label}-{count}"))
            };
            Ok(bifrost_types::PushSubscription::new(Some(handle), outcomes).expect("handle"))
        };
        Box::pin(async move { result })
    })
}

/// Push traffic recorded by every `StubAccount` sharing it, so a test can see
/// which connection each subscribe and unsubscribe reached.
#[derive(Debug, Default)]
pub struct PushLog {
    /// `(push_label of the account called, scopes)` per `push_subscribe`.
    pub subscribed: Mutex<Vec<(String, Vec<CursorScope>)>>,
    /// `(push_label of the account called, handle)` per `push_unsubscribe`,
    /// failed calls included.
    pub unsubscribed: Mutex<Vec<(String, SubscriptionHandle)>>,
    /// Every `push_withdraw_scope` (`true`) and `push_restore_scope`
    /// (`false`) call, in call order.
    pub eligibility: Mutex<Vec<(CursorScope, bool)>>,
}

impl PushLog {
    #[must_use]
    pub fn subscribed(&self) -> Vec<(String, Vec<CursorScope>)> {
        self.subscribed.lock().expect("push log lock").clone()
    }

    #[must_use]
    pub fn unsubscribed(&self) -> Vec<(String, SubscriptionHandle)> {
        self.unsubscribed.lock().expect("push log lock").clone()
    }
}

/// Neutral capability set: no push, no blob ranges, generous rate class.
pub fn caps() -> AccountCapabilities {
    AccountCapabilities {
        cursor_freshness: CursorFreshness::ServerIssued,
        blob_range: BlobRangeSupport::No,
        blob_digest_pre_download: false,
        push: PushCapability::None,
        mutation: MutationCapabilities {
            concurrency: MutationConcurrency::ExpectedVersion(bifrost_types::VersionedDoors::NONE),
            replay_safety: MutationReplaySafety::None,
            reassertion: bifrost_types::MutationReassertion::NONE,
        },
        batching_policy: BatchingPolicy {
            max_items: 100,
            max_wait: std::time::Duration::from_millis(50),
            flush_on_input_close: true,
        },
        rate_limit_class: RateLimitClass::Generous,
        quota_signal: QuotaSignal::None,
        requires_uidvalidity_recheck: false,
        historyid_expires_after: None,
        delta_token_expires_after: None,
        pim_methods: bifrost_types::PimMethodSupport::default(),
        filter_rule_shape: FilterRuleShape::None,
        conveniences: ConvenienceShape::default(),
        discovers_foreign_namespaces_on_rediscovery: false,
    }
}

/// An envelope-valid change cursor for `scope` carrying `state` bytes.
pub fn cursor_for(scope: &CursorScope, state: &[u8]) -> ChangeCursor {
    ChangeCursor {
        scope: scope.clone(),
        server_state: OpaqueChangeState {
            protocol: ProtocolKind::Jmap,
            envelope_version: bifrost_types::PayloadVersion::new(1),
            bytes: state.to_vec(),
        },
        advanced_through: None,
        envelope_version: bifrost_types::TraitEnvelopeVersion::new(1),
    }
}

/// An inventory walk that ESTABLISHES: its `Done` carries a change cursor for
/// the scope, so fusion reports `Established` and the deferred-inventory worker
/// goes on to its membership refresh - which is where `memberships_stall` holds
/// it.
#[must_use]
pub fn establishing_inventory() -> InventoryHook {
    Arc::new(|scope| {
        vec![InventoryEvent::Done(
            bifrost_types::InventoryCompletion::complete(
                bifrost_types::CoverageDomain::full(scope.clone()),
                Some(Checkpoint::Change(cursor_for(
                    scope,
                    b"inventory-established",
                ))),
                bifrost_types::PartitionEnd::Exhausted,
            ),
        )]
    })
}

/// Produces the `InventoryEvent`s one partition pass yields.
pub type PartitionHook =
    Arc<dyn Fn(&CursorScope, &InventoryPartition) -> Vec<InventoryEvent> + Send + Sync>;

/// Produces the `InventoryEvent`s a whole-scope inventory walk yields.
pub type InventoryHook = Arc<dyn Fn(&CursorScope) -> Vec<InventoryEvent> + Send + Sync>;

/// Answers one inventory repair request.
pub type RepairHook = Arc<
    dyn Fn(&bifrost_types::InventoryRepairRequest) -> bifrost_types::InventoryRepairEvent
        + Send
        + Sync,
>;

/// Produces the `SyncEvent<Change>`s one changes drive yields.
pub type ChangesHook = Arc<dyn Fn(&ChangeCursor) -> Vec<SyncEvent<Change>> + Send + Sync>;
pub type ScopeDeferralHook = Arc<dyn Fn(&CursorScope) -> bool + Send + Sync>;
pub type DeferChangesHook = Arc<dyn Fn(&ChangeCursor) -> bool + Send + Sync>;

/// The throttle keys a scope drive consumes.
pub type ScopeKeysHook = Arc<dyn Fn(&CursorScope) -> Vec<bifrost_types::ThrottleKey> + Send + Sync>;

/// The throttle keys a mutation target set consumes.
pub type ObjectKeysHook = Arc<dyn Fn(&[ObjectId]) -> Vec<bifrost_types::ThrottleKey> + Send + Sync>;

/// Optional per-handle classified failure for push teardown.
pub type UnsubscribeErrorHook =
    Arc<dyn Fn(&SubscriptionHandle) -> Option<AccountError> + Send + Sync>;

/// One step of a scripted push session (`StubAccount::push_sessions`).
#[derive(Clone)]
pub enum SessionStep {
    /// Yield this item; a `Failed` or `Ended` marks the session ended.
    Emit(bifrost_types::PushSessionEvent),
    /// Wait for the notify before the next step.
    Park(Arc<tokio::sync::Notify>),
    /// Observe an engine scope, wait, then return the provider refusal.
    FailObserved {
        scope: CursorScope,
        error: AccountError,
        observed: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    },
    /// Wait for stop, then end `Stopped`.
    AwaitStop,
    /// Wait for stop, spend the duration on cleanup, then end `Stopped`.
    AwaitStopFor(std::time::Duration),
    /// Await `gate.clear()` and record the instant it cleared.
    AwaitGate,
}

/// What one `push_stream` call of the stub did.
#[derive(Debug, Clone)]
pub struct SessionRecord {
    pub lane: bifrost_types::PushLane,
    pub opened: tokio::time::Instant,
    pub stopped: bool,
    pub ended: bool,
    pub gates: Vec<tokio::time::Instant>,
}

pub type FiltersListHook =
    Arc<dyn Fn() -> AccountFuture<Result<Vec<ServerFilter>, AccountError>> + Send + Sync>;

pub type FilterCreateHook = Arc<
    dyn Fn(
            ServerFilterCreate,
        ) -> AccountFuture<Result<bifrost_types::Created<ServerFilterId>, AccountError>>
        + Send
        + Sync,
>;

pub type FilterUpdateHook = Arc<
    dyn Fn(
            ServerFilterId,
            ServerFilterPatch,
        ) -> AccountFuture<Result<bifrost_types::Updated, AccountError>>
        + Send
        + Sync,
>;

pub type FilterDeleteHook =
    Arc<dyn Fn(ServerFilterId) -> AccountFuture<Result<(), AccountError>> + Send + Sync>;

pub type FilterValidateHook = Arc<
    dyn Fn(ServerFilterCreate) -> AccountFuture<Result<FilterValidation, AccountError>>
        + Send
        + Sync,
>;

pub type IdentitiesListHook =
    Arc<dyn Fn() -> AccountFuture<Result<Vec<Identity>, AccountError>> + Send + Sync>;

pub type IdentityUpdateHook =
    Arc<dyn Fn(IdentityId, IdentityPatch) -> AccountFuture<Result<(), AccountError>> + Send + Sync>;

pub type VacationGetHook =
    Arc<dyn Fn() -> AccountFuture<Result<Option<VacationConfig>, AccountError>> + Send + Sync>;

pub type VacationSetHook =
    Arc<dyn Fn(VacationConfig) -> AccountFuture<Result<(), AccountError>> + Send + Sync>;

pub type QuotaGetHook =
    Arc<dyn Fn() -> AccountFuture<Result<Option<QuotaInfo>, AccountError>> + Send + Sync>;

pub type ChangesStreamHook =
    Arc<dyn Fn(ChangeCursor) -> AccountStream<SyncEvent<Change>> + Send + Sync>;

pub type ScopeLifecycleStreamHook =
    Arc<dyn Fn() -> AccountStream<ScopeLifecycleEvent> + Send + Sync>;

pub type CloseHook = Arc<dyn Fn() -> AccountFuture<Result<(), AccountError>> + Send + Sync>;

pub type PushSubscribeHook = Arc<
    dyn Fn(&[CursorScope]) -> AccountFuture<Result<bifrost_types::PushSubscription, AccountError>>
        + Send
        + Sync,
>;

pub type PushUnsubscribeHook =
    Arc<dyn Fn(SubscriptionHandle) -> AccountFuture<Result<(), AccountError>> + Send + Sync>;

pub type ContactsListHook = Arc<
    dyn Fn(
            Option<AddressBookId>,
            Option<bifrost_types::PageCursor>,
        ) -> AccountFuture<Result<Page<ContactCard>, AccountError>>
        + Send
        + Sync,
>;

pub type GetStreamHook = Arc<
    dyn Fn(
            AccountStream<ObjectId>,
            Projection,
        ) -> AccountStream<SyncEvent<ItemOutcome<HydratedObject>>>
        + Send
        + Sync,
>;

pub type FlagTargetHook = Arc<
    dyn Fn(&ObjectId, &bifrost_types::FlagSet, &FlagOp) -> bifrost_types::FlagTargetState
        + Send
        + Sync,
>;

/// Independent provider lanes composed into the shared account double.
/// Hooks return streams directly so infinite transcripts and construction-time
/// observations keep the same semantics as a purpose-built account.
#[derive(Default)]
pub struct AccountLanes {
    pub settings: SettingsLane,
    pub filters: FilterLane,
    pub changes: ChangesLane,
    pub lifecycle: LifecycleLane,
    pub push: PushRegistrationLane,
    pub pages: PageLane,
    pub mutation: MutationLane,
}

#[derive(Default)]
pub struct ChangesLane {
    pub changes_stream: Option<ChangesStreamHook>,
}

#[derive(Default)]
pub struct LifecycleLane {
    pub scope_lifecycle_stream: Option<ScopeLifecycleStreamHook>,
    pub scope_wakes: Option<tokio::sync::broadcast::Sender<CursorScope>>,
    pub viewed_scopes: Mutex<Vec<Vec<CursorScope>>>,
    pub close: Option<CloseHook>,
}

#[derive(Default)]
pub struct PushRegistrationLane {
    pub push_subscribe: Option<PushSubscribeHook>,
    pub push_unsubscribe: Option<PushUnsubscribeHook>,
}

#[derive(Default)]
pub struct PageLane {
    pub contacts_list: Option<ContactsListHook>,
    pub scheduled_sends_list: Option<ScheduledSendsListHook>,
}

pub type ScheduledSendsListHook = Arc<
    dyn Fn() -> AccountFuture<Result<Page<bifrost_types::ScheduledSend>, AccountError>>
        + Send
        + Sync,
>;

pub type BulkMoveHook = Arc<
    dyn Fn(AccountStream<ObjectId>, bifrost_types::BulkStop) -> bifrost_types::BulkMutationStream
        + Send
        + Sync,
>;

#[derive(Default)]
pub struct MutationLane {
    pub bulk_move: Option<BulkMoveHook>,
    pub get_stream: Option<GetStreamHook>,
    pub flag_target: Option<FlagTargetHook>,
}

#[derive(Default)]
pub struct FilterLane {
    pub filters_list: Option<FiltersListHook>,
    pub filter_create: Option<FilterCreateHook>,
    pub filter_update: Option<FilterUpdateHook>,
    pub filter_delete: Option<FilterDeleteHook>,
    pub filter_validate: Option<FilterValidateHook>,
}

#[derive(Default)]
pub struct SettingsLane {
    pub identities_list: Option<IdentitiesListHook>,
    pub identity_update: Option<IdentityUpdateHook>,
    pub vacation_get: Option<VacationGetHook>,
    pub vacation_set: Option<VacationSetHook>,
    pub quota_get: Option<QuotaGetHook>,
}

/// Configurable `Account` double. Construct with [`StubAccount::new`], then
/// set hooks for the surfaces the test drives; everything else answers
/// `Unsupported` or an empty stream.
pub struct StubAccount {
    pub protocol: bifrost_types::Protocol,
    pub lanes: AccountLanes,
    /// Returned by `push_lanes`; a lane not in it gets the S11 failure.
    pub push_lane_specs: Vec<bifrost_types::PushLaneSpec>,
    /// One script per `push_stream` call on a declared lane; an empty queue
    /// parks until stop and ends `Stopped`.
    pub push_sessions: Mutex<std::collections::VecDeque<Vec<SessionStep>>>,
    /// One record per `push_stream` call on a declared lane.
    pub push_session_log: Arc<Mutex<Vec<SessionRecord>>>,
    pub caps: AccountCapabilities,
    /// Optional failure returned by the caller-version flag door.
    pub versioned_flags_error: Option<AccountError>,
    /// Optional one-shot provider transcript for an ordinary flag campaign.
    pub bulk_flags_script: Mutex<Option<Vec<SyncEvent<ItemOutcome<MutationSuccess>>>>>,
    /// Targets delivered to that door, including their original tokens.
    pub versioned_flags_seen: Arc<Mutex<Vec<bifrost_types::MailMutationTarget>>>,
    /// Every value handed to `set_priority`, in order.
    pub priorities_set: Mutex<Vec<Priority>>,
    pub caps_set: Mutex<Vec<Option<bifrost_types::BandwidthCap>>>,
    /// Scopes yielded by `discover_cursor_scopes`.
    pub scopes: Vec<CursorScope>,
    /// How `establish_initial_cursor` answers. Default: `Ready` with a fresh
    /// envelope-valid cursor.
    pub establishment: fn(&CursorScope) -> CursorEstablishment,
    pub cursor_selection_changed: fn(&ChangeCursor) -> bool,
    /// Answer for `cursor_continuity_lost`. Default: no cursor lost it.
    pub cursor_continuity_lost: fn(&ChangeCursor) -> bool,
    /// Answer for `inventory_partitioning(scope)`.
    pub partitioning: InventoryPartitioning,
    /// Hook for `inventory_partition_stream`. Default: empty stream.
    pub partition_hook: Option<PartitionHook>,
    /// Hook for `inventory_stream`. Default: empty stream.
    pub inventory_hook: Option<InventoryHook>,
    /// Treat stored cursors as resumable inventory positions.
    pub resume_inventory: bool,
    /// Optional classifier override for testing disagreement with the resume
    /// stream hook. `None` keeps both answers aligned through `resume_inventory`.
    pub resume_inventory_classifier: Option<bool>,
    /// Hook for `changes_stream`. Default: empty stream.
    pub changes_hook: Option<ChangesHook>,
    /// Local capacity check before a registered changes drive.
    pub defer_establishment_hook: Option<ScopeDeferralHook>,
    /// The answer to `Account::establishment_concurrency`.
    pub establishment_concurrency: Option<std::num::NonZeroUsize>,
    /// Every whole-scope inventory walk opened, in order.
    pub inventory_opened: Arc<Mutex<Vec<CursorScope>>>,
    pub defer_changes_hook: Option<DeferChangesHook>,
    /// Throttle keys `throttle_keys` declares for a scope drive. Default:
    /// none, so the engine waits on account-wide holds only - exactly the
    /// trait's own default.
    pub scope_keys: Option<ScopeKeysHook>,
    /// Optional per-target mutation declarations, including replacement routing.
    pub object_keys: Option<ObjectKeysHook>,
    /// Throttle keys declared for a push registration. Default: none.
    pub push_keys: Vec<bifrost_types::ThrottleKey>,
    /// Answers one `repair_inventory` request. Mapped over the request
    /// stream, so an answer always carries the attempt id it belongs to -
    /// which a canned outcome list cannot, since attempt ids are minted at
    /// plan time. Default: empty stream, i.e. every request falls through to
    /// a local deferral.
    pub repair_hook: Option<RepairHook>,
    /// Memberships yielded by `discover_memberships`. Empty means an empty
    /// stream, which is what an account with no folder topology reports.
    ///
    /// The engine's membership INDEX is built from this, and a folder
    /// deletion resolves through that index - so a lifecycle deletion fired
    /// at an account that discovered no memberships silently deletes nothing.
    pub memberships: Vec<MembershipScope>,
    /// Fail the next membership discovery; arm after attach when needed.
    pub memberships_error: Mutex<Option<AccountError>>,
    /// Scripted lifecycle streams: while non-empty, each
    /// `scope_lifecycle_stream` call pops one and yields exactly its events,
    /// taking precedence over `lifecycle_rx`.
    pub lifecycle_scripts: Mutex<std::collections::VecDeque<Vec<ScopeLifecycleEvent>>>,
    /// The instant of every `scope_lifecycle_stream` call.
    pub lifecycle_opens: Arc<Mutex<Vec<tokio::time::Instant>>>,
    /// Lifecycle events fired on demand, taken by the FIRST
    /// `scope_lifecycle_stream` call; later calls (a reopen re-subscribes)
    /// get an empty stream. Holding the sender keeps the stream open, which
    /// is what an idle provider poll looks like; dropping it ends it.
    pub lifecycle_rx: Mutex<Option<tokio::sync::mpsc::Receiver<ScopeLifecycleEvent>>>,
    /// Every partition the engine asked this account to walk, in call order.
    pub walked: Arc<Mutex<Vec<(CursorScope, InventoryPartition)>>>,
    /// Every scope the engine asked to establish, in call order.
    pub established: Arc<Mutex<Vec<CursorScope>>>,
    /// `close()` call count. Incremented on ENTRY, before `close_gate` is
    /// awaited, so a test can tell "close was reached" from "close returned".
    pub closed: Arc<std::sync::atomic::AtomicUsize>,
    /// `close()` completion count: bumped only once the future has passed
    /// `close_gate` and is about to answer. A caller that abandoned the close
    /// (drop at a timeout) leaves this behind `closed`.
    pub close_returned: Arc<std::sync::atomic::AtomicUsize>,
    /// When set, `close()` parks on this `Notify` before answering - a
    /// provider whose connection teardown hangs. Never notifying it is the
    /// hang-forever case; `notify_waiters` releases it.
    pub close_gate: Option<Arc<tokio::sync::Notify>>,
    /// When true, `close()` answers a classified transport error instead of
    /// `Ok`. Distinct from `close_gate`: a refusal, not a hang.
    pub close_fails: bool,
    /// Optional classified close error instead of the default transport error.
    pub close_error: Option<AccountError>,
    /// When set, `inventory_stream` yields whatever `inventory_hook` produced
    /// and then PARKS on this `Notify` before ending; `notify_waiters` lets the
    /// stream finish.
    ///
    /// This does NOT make a straggler worker. `InventoryFusion::run_stream`
    /// polls the provider stream under the walk's shutdown token, so a detach
    /// drops a parked inventory stream as soon as it cancels the slot. Tests
    /// that need a worker `detach` must wait on use `memberships_stall`.
    ///
    /// The deferred-inventory worker waits for a real subscriber before walking
    /// anything, so a test that wants this stream parked must subscribe first.
    pub inventory_stall: Option<Arc<tokio::sync::Notify>>,
    /// Instrumentation for the stalled stream above, taken by the first stalling
    /// inventory walk. See [`StallProbe`].
    pub inventory_stall_probe: Arc<Mutex<Option<StallProbe>>>,
    /// A stall for the NEXT `discover_memberships` call, armed at runtime and
    /// taken by the call it stalls. That call yields `memberships` and then
    /// parks on the `Notify`; the optional probe observes the parked stream.
    ///
    /// Armed after attach because attach walks memberships itself. The call it
    /// is aimed at is the deferred-inventory worker's membership refresh after
    /// a successful inventory establishment: that walk polls the provider with
    /// no shutdown arm, so a parked one keeps the worker a STRAGGLER that
    /// `detach` can only abort at its worker deadline. It needs the inventory
    /// walk to establish a cursor first - an `inventory_hook` whose `Done`
    /// carries a change checkpoint for the scope.
    ///
    /// Parking a CHANGES stream does NOT make a straggler, which was
    /// established by measurement: the multiplexer owns its per-scope poll
    /// tasks and retires them itself in its shutdown tail (it CANCELS their
    /// tokens; the explicit abort there is for the lifecycle task), so they are
    /// not among the workers `detach` waits on.
    pub memberships_stall: Mutex<Option<(Arc<tokio::sync::Notify>, Option<StallProbe>)>>,
    /// Number of resume streams that were polled.
    pub inventory_resume_calls: Arc<std::sync::atomic::AtomicUsize>,
    /// Number of inventory walks whose stream has begun, including resumed walks.
    pub inventory_calls: Arc<std::sync::atomic::AtomicUsize>,
    /// How many times `discover_cursor_scopes` was called.
    pub discover_calls: Arc<std::sync::atomic::AtomicUsize>,
    /// While set, `discover_cursor_scopes` terminates with an error.
    pub discover_fail: Arc<std::sync::atomic::AtomicBool>,
    /// When set, `changes_stream` yields `changes_hook`'s events and then
    /// parks forever instead of ending.
    ///
    /// The shape a provider wedge actually takes: the stream neither yields nor
    /// ends, so a driver with no arm on its poll waits on it indefinitely. The
    /// notify is the release valve, so a test can also prove the park was real
    /// by letting it go.
    pub changes_stall: Option<Arc<tokio::sync::Notify>>,
    /// Same wedge for `inventory_partition_stream`, for the backfill runner's
    /// poll arm.
    pub partition_stall: Option<Arc<tokio::sync::Notify>>,
    /// Names this account in `push_log`, and is the handle `push_subscribe`
    /// mints, so a handle says which connection created it. Default `"stub"`.
    pub push_label: String,
    /// Where this account records its push traffic. Share one across the
    /// accounts a factory hands out to see a reopen's calls in order.
    pub push_log: Arc<PushLog>,
    /// How many upcoming `push_unsubscribe` calls on THIS account fail with
    /// [`push_teardown_refused`] before it starts succeeding. Default 0.
    pub push_unsubscribe_failures: std::sync::atomic::AtomicUsize,
    /// Handles whose `push_unsubscribe` on THIS account always fails, however
    /// many times it is retried. Lets a test make some subscriptions refuse and
    /// others succeed within one reopen. Default empty.
    pub push_unsubscribe_refused: Vec<String>,
    /// Classified teardown failures chosen per handle, after logging the call.
    pub unsubscribe_error_hook: Option<UnsubscribeErrorHook>,
    /// A provider that errors on a handle it no longer knows: a successful
    /// `push_unsubscribe` remembers the handle, and a second call for it fails
    /// with [`push_teardown_refused`]. Default false.
    pub push_unsubscribe_strict: bool,
    /// Handles deleted by a successful `push_unsubscribe` on THIS account.
    pub push_deleted: Mutex<Vec<String>>,
    /// Parks ONE `push_subscribe` call on the `Notify` once `n` subscriptions
    /// under this account's label have already been made, then disarms. The
    /// call is logged and its handle minted before it parks, so a caller that
    /// drops it there has a provider-side subscription it never learned of.
    pub push_subscribe_park: Mutex<Option<(usize, Arc<tokio::sync::Notify>)>>,
    /// Parks the NEXT `push_unsubscribe` call on the `Notify`, then disarms.
    /// The call is logged (and, on a strict provider, remembered) on entry.
    pub push_unsubscribe_park: Mutex<Option<Arc<tokio::sync::Notify>>>,
    /// While set, `capabilities()` panics, standing in for a provider
    /// accessor that panics. Default unset.
    pub capabilities_panic: std::sync::atomic::AtomicBool,
    /// How many upcoming `establish_initial_cursor` calls on THIS account fail
    /// with [`push_teardown_refused`] (a classified, retryable transport
    /// error) before it starts succeeding. Default 0. The call is still
    /// recorded in `established`. Set it AFTER attach, which establishes too.
    pub establish_failures: std::sync::atomic::AtomicUsize,
    /// Notified (`notify_one`, so a permit is stored if nobody waits yet) each
    /// time an `establish_initial_cursor` call fails on account of
    /// `establish_failures`. Lets a test act between an establishment attempt
    /// and its retry.
    pub establish_failed: Arc<tokio::sync::Notify>,
    /// When set, every `establish_initial_cursor` call (after any
    /// `establish_failures`) fails with this error. Default `None`.
    pub establish_error: Option<fn() -> AccountError>,
    /// When set, `discover_topology` answers this namespace evidence instead
    /// of adapting `scopes` as unclassified. Default `None`.
    pub topology: Option<Vec<bifrost_types::TopologyDiscovery>>,
    /// Answers `cursor_identity`. Default `None`: a provider without identity
    /// generations.
    pub cursor_identity: Option<fn(&ChangeCursor) -> Option<bifrost_types::IdentityGeneration>>,
    /// When set, the account rebaselines: `rebaseline_domain` answers the
    /// cursor scope's folder domain and `rebaseline_stream` yields this.
    /// Default `None`: both answer Unsupported.
    pub rebaseline_hook: Option<RebaselineHook>,
    /// How many rebaseline enumerations were opened.
    pub rebaseline_calls: Arc<std::sync::atomic::AtomicUsize>,
    /// While the watched value is false, `rebaseline_stream` yields nothing;
    /// it releases its items once the value turns true. Level-triggered, so a
    /// stream opened after the release does not park. Default `None`.
    pub rebaseline_hold: Option<tokio::sync::watch::Receiver<bool>>,
    /// The same hold in front of `inventory_partition_stream`, so a backfill
    /// page can be made to arrive after a point the test chooses.
    pub partition_hold: Option<tokio::sync::watch::Receiver<bool>>,
    /// A hold AFTER the rebaseline items: the stream yields them, then waits
    /// for the value to turn true before it ends.
    pub rebaseline_tail_hold: Option<tokio::sync::watch::Receiver<bool>>,
}

/// A stream that waits for `hold` to turn true before yielding `items`.
fn held<T: Send + 'static>(
    hold: Option<tokio::sync::watch::Receiver<bool>>,
    items: Vec<T>,
) -> AccountStream<T> {
    let Some(mut hold) = hold else {
        return Box::pin(stream::iter(items));
    };
    let wait = stream::once(async move {
        let _ = hold.wait_for(|open| *open).await;
    })
    .filter_map(|()| async move { None::<T> });
    Box::pin(wait.chain(stream::iter(items)))
}

pub type RebaselineHook = Arc<dyn Fn(&ChangeCursor) -> Vec<InventoryEvent> + Send + Sync>;

/// Observes the LIFETIME of a stalled provider stream, not just its effects.
///
/// Two signals, both one-shot so a test can await either whenever it likes
/// rather than having to be waiting at the moment it fires:
///
/// - `parked`: sent from inside the stalled tail the first time it is polled,
///   immediately before it parks. This is what tells a test the straggler is
///   really staged, rather than merely that `inventory_stream` was called.
/// - `destroyed`: sent from inside `Drop` with the instant of destruction. The
///   timestamp is taken INSIDE the drop, not when the test receives it, because
///   the receive is subject to scheduling delay and the whole point of the
///   signal is to measure WHEN the provider stream went away.
///
/// The drop stamp is captured by the tail future at construction, so it is
/// dropped with the stream whether or not the tail was ever polled.
pub struct StallProbe {
    parked: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    destroyed: Mutex<Option<tokio::sync::oneshot::Sender<tokio::time::Instant>>>,
}

/// Fires its instant from `Drop`. Held by the stalled stream's tail future.
struct DropStamp(Option<tokio::sync::oneshot::Sender<tokio::time::Instant>>);

impl Drop for DropStamp {
    fn drop(&mut self) {
        if let Some(tx) = self.0.take() {
            let _ = tx.send(tokio::time::Instant::now());
        }
    }
}

impl StallProbe {
    /// Build a probe plus its two receivers: the parked signal and the
    /// destruction instant.
    #[must_use]
    pub fn install() -> (
        Self,
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Receiver<tokio::time::Instant>,
    ) {
        let (parked_tx, parked_rx) = tokio::sync::oneshot::channel();
        let (destroyed_tx, destroyed_rx) = tokio::sync::oneshot::channel();
        (
            Self {
                parked: Mutex::new(Some(parked_tx)),
                destroyed: Mutex::new(Some(destroyed_tx)),
            },
            parked_rx,
            destroyed_rx,
        )
    }

    fn take_parked(&self) -> Option<tokio::sync::oneshot::Sender<()>> {
        self.parked.lock().expect("parked lock").take()
    }

    fn take_stamp(&self) -> DropStamp {
        DropStamp(self.destroyed.lock().expect("destroyed lock").take())
    }
}

/// `items`, then a tail that parks on `gate` and ends without yielding.
///
/// The probe's drop stamp is captured at CONSTRUCTION so it lives in the tail
/// future from the moment the stream exists, and therefore fires when the
/// stream is destroyed whether or not the tail was ever polled.
fn stalled<T: Send + 'static>(
    items: Vec<T>,
    gate: Arc<tokio::sync::Notify>,
    probe: Option<&StallProbe>,
) -> AccountStream<T> {
    let stamp = probe.map(StallProbe::take_stamp);
    let parked_tx = probe.and_then(StallProbe::take_parked);
    let tail = stream::once(async move {
        let _stamp = stamp;
        // The park future is created before the signal is sent, so a releaser
        // reacting to it cannot notify into the gap.
        let waiter = gate.notified();
        if let Some(tx) = parked_tx {
            let _ = tx.send(());
        }
        waiter.await;
    })
    .filter_map(|()| async move { None::<T> });
    Box::pin(stream::iter(items).chain(tail))
}

fn stub_inventory_stream(
    calls: Arc<std::sync::atomic::AtomicUsize>,
    hook: Option<InventoryHook>,
    stall: Option<Arc<tokio::sync::Notify>>,
    probe: Arc<Mutex<Option<StallProbe>>>,
    scope: CursorScope,
) -> AccountStream<InventoryEvent> {
    calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let items = match hook {
        Some(hook) => hook(&scope),
        None => Vec::new(),
    };
    if let Some(gate) = stall {
        let probe = probe.lock().expect("inventory stall probe lock");
        return stalled(items, gate, probe.as_ref());
    }
    Box::pin(stream::iter(items))
}

impl StubAccount {
    /// A declared registration slot for subscription and teardown fixtures.
    /// The default capability still disables it until a test enables push.
    pub fn registration_lanes() -> Vec<bifrost_types::PushLaneSpec> {
        vec![bifrost_types::PushLaneSpec {
            lane: bifrost_types::PushLane(0),
            kind: bifrost_types::PushLaneKind::Registration,
            backoff: bifrost_types::BackoffPolicy::new(
                std::time::Duration::from_secs(5),
                std::time::Duration::from_secs(40),
                false,
            ),
        }]
    }

    #[must_use]
    pub fn new(scopes: Vec<CursorScope>) -> Self {
        Self {
            protocol: bifrost_types::Protocol::Jmap,
            lanes: AccountLanes::default(),
            push_lane_specs: Vec::new(),
            push_sessions: Mutex::new(Default::default()),
            push_session_log: Arc::new(Mutex::new(Vec::new())),
            caps: caps(),
            scopes,
            establishment: |scope| CursorEstablishment::Ready(cursor_for(scope, b"stub-ready")),
            cursor_selection_changed: |_| false,
            cursor_continuity_lost: |_| false,
            partitioning: InventoryPartitioning::Full,
            versioned_flags_error: None,
            bulk_flags_script: Mutex::new(None),
            versioned_flags_seen: Arc::new(Mutex::new(Vec::new())),
            priorities_set: Mutex::new(Vec::new()),
            caps_set: Mutex::new(Vec::new()),
            partition_hook: None,
            inventory_hook: None,
            resume_inventory: false,
            resume_inventory_classifier: None,
            changes_hook: None,
            defer_establishment_hook: None,
            establishment_concurrency: None,
            inventory_opened: Arc::new(Mutex::new(Vec::new())),
            defer_changes_hook: None,
            scope_keys: None,
            object_keys: None,
            push_keys: Vec::new(),
            repair_hook: None,
            memberships: Vec::new(),
            memberships_error: Mutex::new(None),
            lifecycle_rx: Mutex::new(None),
            lifecycle_scripts: Mutex::new(Default::default()),
            lifecycle_opens: Arc::new(Mutex::new(Vec::new())),
            walked: Arc::new(Mutex::new(Vec::new())),
            established: Arc::new(Mutex::new(Vec::new())),
            closed: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            close_returned: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            close_gate: None,
            close_fails: false,
            close_error: None,
            inventory_stall: None,
            inventory_stall_probe: Arc::new(Mutex::new(None)),
            memberships_stall: Mutex::new(None),
            inventory_resume_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            inventory_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            discover_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            discover_fail: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            changes_stall: None,
            partition_stall: None,
            push_label: "stub".to_owned(),
            push_log: Arc::new(PushLog::default()),
            push_unsubscribe_failures: std::sync::atomic::AtomicUsize::new(0),
            push_unsubscribe_refused: Vec::new(),
            unsubscribe_error_hook: None,
            push_unsubscribe_strict: false,
            push_deleted: Mutex::new(Vec::new()),
            push_subscribe_park: Mutex::new(None),
            push_unsubscribe_park: Mutex::new(None),
            capabilities_panic: std::sync::atomic::AtomicBool::new(false),
            establish_failures: std::sync::atomic::AtomicUsize::new(0),
            establish_error: None,
            topology: None,
            establish_failed: Arc::new(tokio::sync::Notify::new()),
            cursor_identity: None,
            rebaseline_hook: None,
            rebaseline_hold: None,
            partition_hold: None,
            rebaseline_tail_hold: None,
            rebaseline_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }
    }

    /// Partitions walked so far, in call order.
    #[must_use]
    pub fn walked_partitions(&self) -> Vec<(CursorScope, InventoryPartition)> {
        self.walked.lock().expect("walked lock").clone()
    }
}

/// Factory serving one pre-built `StubAccount` per `open` from a queue, or a
/// closure-built one when the queue is empty.
pub struct StubFactory {
    accounts: Mutex<Vec<Arc<StubAccount>>>,
}

impl StubFactory {
    /// A factory whose successive `open` calls hand out `accounts` in order.
    /// Opening more times than accounts were supplied panics, loudly naming
    /// the miscounted expectation.
    #[must_use]
    pub fn queue(accounts: Vec<Arc<StubAccount>>) -> Self {
        let mut accounts = accounts;
        accounts.reverse();
        Self {
            accounts: Mutex::new(accounts),
        }
    }
}

impl AccountFactory for StubFactory {
    fn open(
        &self,
        _account_id: AccountId,
    ) -> AccountFuture<Result<bifrost_types::OpenedAccount, AccountError>> {
        let account = self
            .accounts
            .lock()
            .expect("factory queue lock")
            .pop()
            .expect("StubFactory::queue ran out of accounts: one per expected open");
        Box::pin(async move {
            let account: Arc<dyn Account> = account;
            Ok(bifrost_types::OpenedAccount::complete(account))
        })
    }
}

impl Account for StubAccount {
    fn flag_target(
        &self,
        target: &ObjectId,
        observed: &bifrost_types::FlagSet,
        op: &FlagOp,
    ) -> bifrost_types::FlagTargetState {
        if let Some(hook) = &self.lanes.mutation.flag_target {
            return hook(target, observed, op);
        }
        bifrost_types::flag_target_state(observed, op)
    }

    fn cursor_selection_changed(&self, cursor: &ChangeCursor) -> bool {
        (self.cursor_selection_changed)(cursor)
    }

    fn cursor_continuity_lost(&self, cursor: &ChangeCursor) -> bool {
        (self.cursor_continuity_lost)(cursor)
    }

    fn protocol(&self) -> bifrost_types::Protocol {
        self.protocol
    }

    fn capabilities(&self) -> &AccountCapabilities {
        assert!(
            !self
                .capabilities_panic
                .load(std::sync::atomic::Ordering::SeqCst),
            "provider capabilities accessor panicked"
        );
        &self.caps
    }

    fn set_priority(&self, priority: Priority) {
        self.priorities_set
            .lock()
            .expect("priority log")
            .push(priority);
    }

    fn set_bandwidth_cap(&self, bps: Option<bifrost_types::BandwidthCap>) {
        self.caps_set.lock().expect("bandwidth caps").push(bps);
    }

    fn throttle_keys(
        &self,
        _account: &AccountId,
        work: bifrost_types::ThrottleWork<'_>,
    ) -> Vec<bifrost_types::ThrottleKey> {
        match work {
            bifrost_types::ThrottleWork::Scope(scope) => self
                .scope_keys
                .as_ref()
                .map(|hook| hook(scope))
                .unwrap_or_default(),
            bifrost_types::ThrottleWork::Objects(ids) => self
                .object_keys
                .as_ref()
                .map(|hook| hook(ids))
                .unwrap_or_default(),
            bifrost_types::ThrottleWork::PushRegistration(_) => self.push_keys.clone(),
            _ => Vec::new(),
        }
    }

    fn describe_cursor(&self, _cursor: &ChangeCursor) -> CursorDescriptor {
        unreachable!("describe_cursor not exercised by StubAccount tests")
    }

    fn discover_cursor_scopes(&self) -> AccountStream<SyncEvent<CursorScope>> {
        self.discover_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if self.discover_fail.load(std::sync::atomic::Ordering::SeqCst) {
            return Box::pin(stream::iter(vec![SyncEvent::Terminated(close_refused())]));
        }
        let items: Vec<SyncEvent<CursorScope>> = vec![
            SyncEvent::Batch(Batch {
                items: self.scopes.clone(),
                page_boundary: bifrost_types::PageBoundary::Final,
                server_latency: std::time::Duration::ZERO,
                bytes_in: 0,
                checkpoint: None,
            }),
            SyncEvent::Done(None),
        ];
        Box::pin(stream::iter(items))
    }

    fn discover_topology(&self) -> AccountStream<SyncEvent<bifrost_types::TopologyDiscovery>> {
        let Some(topology) = &self.topology else {
            use futures::StreamExt as _;
            return Box::pin(self.discover_cursor_scopes().map(|event| {
                match event {
                    SyncEvent::Batch(batch) => SyncEvent::Batch(Batch {
                        items: batch
                            .items
                            .into_iter()
                            .map(bifrost_types::TopologyDiscovery::Unclassified)
                            .collect(),
                        page_boundary: batch.page_boundary,
                        server_latency: batch.server_latency,
                        bytes_in: batch.bytes_in,
                        checkpoint: batch.checkpoint,
                    }),
                    SyncEvent::Terminated(error) => SyncEvent::Terminated(error),
                    _ => SyncEvent::Done(None),
                }
            }));
        };
        self.discover_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(stream::iter(vec![
            SyncEvent::Batch(Batch {
                items: topology.clone(),
                page_boundary: bifrost_types::PageBoundary::Final,
                server_latency: std::time::Duration::ZERO,
                bytes_in: 0,
                checkpoint: None,
            }),
            SyncEvent::Done(None),
        ]))
    }

    fn discover_memberships(&self) -> AccountStream<SyncEvent<MembershipScope>> {
        if let Some(error) = self
            .memberships_error
            .lock()
            .expect("memberships error lock")
            .take()
        {
            return Box::pin(stream::iter(vec![SyncEvent::Terminated(error)]));
        }
        let items: Vec<SyncEvent<MembershipScope>> = if self.memberships.is_empty() {
            Vec::new()
        } else {
            vec![
                SyncEvent::Batch(Batch {
                    items: self.memberships.clone(),
                    page_boundary: bifrost_types::PageBoundary::Final,
                    server_latency: std::time::Duration::ZERO,
                    bytes_in: 0,
                    checkpoint: None,
                }),
                SyncEvent::Done(None),
            ]
        };
        if let Some((gate, probe)) = self
            .memberships_stall
            .lock()
            .expect("memberships stall lock")
            .take()
        {
            // No `Done` before the park: a `Done` ends the engine's walk, and
            // the stall is meant to hold it.
            let items = items
                .into_iter()
                .filter(|event| !matches!(event, SyncEvent::Done(_)))
                .collect();
            return stalled(items, gate, probe.as_ref());
        }
        Box::pin(stream::iter(items))
    }

    fn scope_wakes(&self) -> Option<AccountStream<CursorScope>> {
        let receiver = self.lanes.lifecycle.scope_wakes.as_ref()?.subscribe();
        Some(Box::pin(stream::unfold(receiver, |mut receiver| async {
            loop {
                match receiver.recv().await {
                    Ok(scope) => return Some((scope, receiver)),
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => return None,
                }
            }
        })))
    }

    fn scope_lifecycle_stream(&self) -> AccountStream<ScopeLifecycleEvent> {
        if let Some(hook) = &self.lanes.lifecycle.scope_lifecycle_stream {
            return hook();
        }
        self.lifecycle_opens
            .lock()
            .expect("lifecycle opens lock")
            .push(tokio::time::Instant::now());
        if let Some(events) = self
            .lifecycle_scripts
            .lock()
            .expect("lifecycle scripts lock")
            .pop_front()
        {
            return Box::pin(stream::iter(events));
        }
        match self.lifecycle_rx.lock().expect("lifecycle lock").take() {
            Some(rx) => Box::pin(stream::unfold(rx, |mut rx| async move {
                rx.recv().await.map(|event| (event, rx))
            })),
            None => Box::pin(stream::empty()),
        }
    }

    fn is_inventory_cursor(&self, _: &ChangeCursor) -> bool {
        self.resume_inventory_classifier
            .unwrap_or(self.resume_inventory)
    }

    fn cursor_identity(&self, cursor: &ChangeCursor) -> Option<bifrost_types::IdentityGeneration> {
        self.cursor_identity.and_then(|classify| classify(cursor))
    }

    fn inventory_resume_stream(
        &self,
        cursor: ChangeCursor,
    ) -> Option<AccountStream<InventoryEvent>> {
        self.resume_inventory.then(|| {
            // Construction is also the classifier path, so defer inventory
            // work and its instrumentation until the first poll.
            let calls = Arc::clone(&self.inventory_calls);
            let resume_calls = Arc::clone(&self.inventory_resume_calls);
            let hook = self.inventory_hook.clone();
            let stall = self.inventory_stall.clone();
            let probe = Arc::clone(&self.inventory_stall_probe);
            let scope = cursor.scope;
            let stream = stream::once(async move {
                resume_calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                stub_inventory_stream(calls, hook, stall, probe, scope)
            })
            .flatten();
            Box::pin(stream) as AccountStream<InventoryEvent>
        })
    }

    fn establish_initial_cursor(
        &self,
        scope: CursorScope,
    ) -> AccountFuture<Result<CursorEstablishment, AccountError>> {
        self.established
            .lock()
            .expect("established lock")
            .push(scope.clone());
        let failing = self
            .establish_failures
            .try_update(
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
                |remaining| remaining.checked_sub(1),
            )
            .is_ok();
        if failing {
            self.establish_failed.notify_one();
            return Box::pin(async { Err(push_teardown_refused()) });
        }
        if let Some(error) = self.establish_error {
            return Box::pin(async move { Err(error()) });
        }
        let establishment = (self.establishment)(&scope);
        Box::pin(async move { Ok(establishment) })
    }

    fn inventory_partitioning(&self, _scope: &CursorScope) -> InventoryPartitioning {
        self.partitioning.clone()
    }

    fn inventory_stream(&self, scope: CursorScope) -> AccountStream<InventoryEvent> {
        self.inventory_opened
            .lock()
            .expect("inventory opened lock")
            .push(scope.clone());
        stub_inventory_stream(
            Arc::clone(&self.inventory_calls),
            self.inventory_hook.clone(),
            self.inventory_stall.clone(),
            Arc::clone(&self.inventory_stall_probe),
            scope,
        )
    }

    fn inventory_partition_stream(
        &self,
        scope: CursorScope,
        partition: InventoryPartition,
    ) -> AccountStream<InventoryEvent> {
        self.walked
            .lock()
            .expect("walked lock")
            .push((scope.clone(), partition.clone()));
        let items = match &self.partition_hook {
            Some(hook) => hook(&scope, &partition),
            None => Vec::new(),
        };
        if let Some(gate) = &self.partition_stall {
            let gate = Arc::clone(gate);
            let tail = stream::once(async move { gate.notified().await })
                .filter_map(|()| async move { None::<InventoryEvent> });
            return Box::pin(stream::iter(items).chain(tail));
        }
        held(self.partition_hold.clone(), items)
    }

    fn get_stream(
        &self,
        _ids: AccountStream<ObjectId>,
        _projection: Projection,
    ) -> AccountStream<SyncEvent<ItemOutcome<HydratedObject>>> {
        if let Some(hook) = &self.lanes.mutation.get_stream {
            return hook(_ids, _projection);
        }
        Box::pin(stream::empty())
    }

    fn repair_inventory(
        &self,
        requests: AccountStream<bifrost_types::InventoryRepairRequest>,
    ) -> AccountStream<bifrost_types::InventoryRepairEvent> {
        match &self.repair_hook {
            Some(hook) => {
                let hook = Arc::clone(hook);
                Box::pin(requests.map(move |request| hook(&request)))
            }
            None => Box::pin(stream::empty()),
        }
    }

    fn set_viewed_scopes(&self, scopes: &[CursorScope]) {
        self.lanes
            .lifecycle
            .viewed_scopes
            .lock()
            .expect("viewed scopes")
            .push(scopes.to_vec());
    }

    fn defer_establishment(&self, scope: &CursorScope) -> bool {
        self.defer_establishment_hook
            .as_ref()
            .is_some_and(|hook| hook(scope))
    }

    fn establishment_concurrency(&self) -> Option<std::num::NonZeroUsize> {
        self.establishment_concurrency
    }

    fn defer_changes(&self, cursor: &ChangeCursor) -> bool {
        self.defer_changes_hook
            .as_ref()
            .is_some_and(|hook| hook(cursor))
    }

    fn rebaseline_domain(
        &self,
        cursor: &ChangeCursor,
    ) -> Result<bifrost_types::RebaselineDomain, AccountError> {
        match (&self.rebaseline_hook, &cursor.scope) {
            (Some(_), CursorScope::Folder(folder)) => Ok(bifrost_types::RebaselineDomain::Folder {
                folder: folder.clone(),
                ty: bifrost_types::ObjectType::Email,
            }),
            (Some(_), _) => Ok(bifrost_types::RebaselineDomain::AccountType {
                ty: bifrost_types::ObjectType::Email,
                authoritative_memberships: false,
            }),
            (None, _) => Err(AccountError::unsupported(
                bifrost_types::AccountOperation::SyncInventory,
                self.protocol,
            )),
        }
    }

    fn rebaseline_stream(&self, cursor: &ChangeCursor) -> AccountStream<InventoryEvent> {
        self.rebaseline_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let items = self
            .rebaseline_hook
            .as_ref()
            .map(|hook| hook(cursor))
            .unwrap_or_default();
        let stream = held(self.rebaseline_hold.clone(), items);
        let Some(mut tail) = self.rebaseline_tail_hold.clone() else {
            return stream;
        };
        let wait = stream::once(async move {
            let _ = tail.wait_for(|open| *open).await;
        })
        .filter_map(|()| async move { None::<InventoryEvent> });
        Box::pin(stream.chain(wait))
    }

    fn changes_stream(&self, cursor: ChangeCursor) -> AccountStream<SyncEvent<Change>> {
        if let Some(hook) = &self.lanes.changes.changes_stream {
            return hook(cursor);
        }
        let items = match &self.changes_hook {
            Some(hook) => hook(&cursor),
            None => Vec::new(),
        };
        if let Some(gate) = &self.changes_stall {
            let gate = Arc::clone(gate);
            let tail = stream::once(async move { gate.notified().await })
                .filter_map(|()| async move { None::<SyncEvent<Change>> });
            return Box::pin(stream::iter(items).chain(tail));
        }
        Box::pin(stream::iter(items))
    }

    fn push_subscribe(
        &self,
        scopes: &[CursorScope],
    ) -> AccountFuture<Result<bifrost_types::PushSubscription, AccountError>> {
        if let Some(hook) = &self.lanes.push.push_subscribe {
            return hook(scopes);
        }
        // The first subscription on an account is named by its label, so a
        // single-subscription test reads `call("old", "old")`. Further ones
        // get `label-2`, `label-3`, ...: a test holding several subscriptions
        // on one account needs handles it can tell apart.
        let (handle, park) = {
            let mut subscribed = self.push_log.subscribed.lock().expect("push log lock");
            let prior = subscribed
                .iter()
                .filter(|(label, _)| label == &self.push_label)
                .count();
            subscribed.push((self.push_label.clone(), scopes.to_vec()));
            let mut armed = self
                .push_subscribe_park
                .lock()
                .expect("subscribe park lock");
            let park = match armed.as_ref() {
                Some((after, _)) if *after == prior => armed.take().map(|(_, gate)| gate),
                _ => None,
            };
            let handle = if prior == 0 {
                SubscriptionHandle(self.push_label.clone())
            } else {
                SubscriptionHandle(format!("{}-{}", self.push_label, prior + 1))
            };
            (handle, park)
        };
        let scopes = scopes.to_vec();
        Box::pin(async move {
            if let Some(gate) = park {
                gate.notified().await;
            }
            Ok(
                bifrost_types::PushSubscription::all_succeeded(handle, &scopes)
                    .expect("test push subscription covers every requested scope"),
            )
        })
    }

    fn push_unsubscribe(
        &self,
        handle: SubscriptionHandle,
    ) -> AccountFuture<Result<(), AccountError>> {
        if let Some(hook) = &self.lanes.push.push_unsubscribe {
            return hook(handle);
        }
        self.push_log
            .unsubscribed
            .lock()
            .expect("push log lock")
            .push((self.push_label.clone(), handle.clone()));
        let scripted_error = self
            .unsubscribe_error_hook
            .as_ref()
            .and_then(|hook| hook(&handle));
        let counted = self
            .push_unsubscribe_failures
            .try_update(
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
                |remaining| remaining.checked_sub(1),
            )
            .is_ok();
        let refused = self.push_unsubscribe_refused.contains(&handle.0);
        let mut deleted = self.push_deleted.lock().expect("push deleted lock");
        let unknown = self.push_unsubscribe_strict && deleted.contains(&handle.0);
        let fail = scripted_error.is_some() || counted || refused || unknown;
        if !fail {
            deleted.push(handle.0);
        }
        drop(deleted);
        let park = self
            .push_unsubscribe_park
            .lock()
            .expect("unsubscribe park lock")
            .take();
        Box::pin(async move {
            if let Some(gate) = park {
                gate.notified().await;
            }
            if let Some(error) = scripted_error {
                Err(error)
            } else if fail {
                Err(push_teardown_refused())
            } else {
                Ok(())
            }
        })
    }

    fn push_withdraw_scope(&self, scope: &CursorScope) {
        self.push_log
            .eligibility
            .lock()
            .expect("push log lock")
            .push((scope.clone(), true));
    }

    fn push_restore_scope(&self, scope: &CursorScope) {
        self.push_log
            .eligibility
            .lock()
            .expect("push log lock")
            .push((scope.clone(), false));
    }

    fn push_lanes(&self) -> Vec<bifrost_types::PushLaneSpec> {
        self.push_lane_specs.clone()
    }
    fn push_stream(
        &self,
        lane: bifrost_types::PushLane,
        stop: bifrost_types::SessionStop,
        gate: bifrost_types::PushGate,
    ) -> AccountStream<bifrost_types::PushSessionEvent> {
        use bifrost_types::{PushSessionEnd as End, PushSessionEvent as E};
        if !self.push_lane_specs.iter().any(|s| s.lane == lane) {
            return Box::pin(stream::iter([E::Failed(
                bifrost_types::push_lane_contract_error(
                    self.protocol(),
                    lane,
                    "not a lane of this account",
                ),
            )]));
        }
        let steps = self
            .push_sessions
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| vec![SessionStep::AwaitStop]);
        let log = Arc::clone(&self.push_session_log);
        let index = {
            let mut log = log.lock().unwrap();
            let index = log.len();
            log.push(SessionRecord {
                lane,
                opened: tokio::time::Instant::now(),
                stopped: false,
                ended: false,
                gates: Vec::new(),
            });
            index
        };
        Box::pin(async_stream::stream! {
            for step in steps {
                match step {
                    SessionStep::Emit(event) => {
                        if matches!(event, E::Failed(_) | E::Ended(_)) { log.lock().unwrap()[index].ended = true; }
                        yield event;
                    }
                    SessionStep::Park(notify) => notify.notified().await,
                    SessionStep::FailObserved { scope, error, observed, release } => {
                        let observation = gate.observe_scope(&scope);
                        observed.notify_one();
                        release.notified().await;
                        yield bifrost_types::PushScopeObservation::unit_failed(observation, error);
                    }
                    SessionStep::AwaitStop | SessionStep::AwaitStopFor(_) => {
                        stop.stopped().await;
                        log.lock().unwrap()[index].stopped = true;
                        if let SessionStep::AwaitStopFor(delay) = step { tokio::time::sleep(delay).await; }
                        log.lock().unwrap()[index].ended = true;
                        yield E::Ended(End::Stopped);
                        return;
                    }
                    SessionStep::AwaitGate => {
                        gate.clear().await;
                        log.lock().unwrap()[index].gates.push(tokio::time::Instant::now());
                    }
                }
            }
        })
    }

    fn open_blob(&self, _handle: BlobHandle) -> AccountStream<SyncEvent<Bytes>> {
        Box::pin(stream::empty())
    }

    fn open_blob_range(
        &self,
        _handle: BlobHandle,
        _range: ByteRange,
    ) -> AccountStream<SyncEvent<Bytes>> {
        Box::pin(stream::empty())
    }

    fn open_raw_rfc822(&self, _message: ObjectId) -> AccountStream<SyncEvent<Bytes>> {
        Box::pin(stream::empty())
    }

    fn bulk_set_flags(
        &self,
        _targets: AccountStream<ObjectId>,
        _stop: bifrost_types::BulkStop,
        _op: FlagOp,
    ) -> bifrost_types::BulkMutationStream {
        bifrost_types::mutation::bulk_mutation_outcomes(Box::pin(stream::iter(
            self.bulk_flags_script
                .lock()
                .unwrap()
                .take()
                .unwrap_or_default(),
        )))
    }

    fn bulk_set_flags_if_version(
        self: Arc<Self>,
        targets: AccountStream<bifrost_types::MailMutationTarget>,
        stop: bifrost_types::BulkStop,
        op: FlagOp,
    ) -> bifrost_types::BulkMutationStream {
        bifrost_types::mutation::versioned_mail_stream(targets, stop, move |target, stop| {
            self.versioned_flags_seen
                .lock()
                .unwrap()
                .push(target.clone());
            if target.expected_version.is_some() {
                return bifrost_types::mutation::refused_mail_target(
                    target.id,
                    self.versioned_flags_error.clone().unwrap_or_else(|| {
                        AccountError::unsupported(
                            bifrost_types::AccountOperation::UpdateFlags,
                            self.protocol(),
                        )
                    }),
                );
            }
            self.bulk_set_flags(
                Box::pin(futures::stream::iter([target.id])),
                stop,
                op.clone(),
            )
        })
    }

    fn bulk_move(
        &self,
        targets: AccountStream<ObjectId>,
        stop: bifrost_types::BulkStop,
        _destination: MembershipScope,
    ) -> bifrost_types::BulkMutationStream {
        match &self.lanes.mutation.bulk_move {
            Some(hook) => hook(targets, stop),
            None => Box::pin(stream::empty()),
        }
    }

    fn bulk_destroy(
        &self,
        _targets: AccountStream<ObjectId>,
        _stop: bifrost_types::BulkStop,
    ) -> bifrost_types::BulkMutationStream {
        Box::pin(stream::empty())
    }

    fn close(&self) -> AccountFuture<Result<(), AccountError>> {
        if let Some(hook) = &self.lanes.lifecycle.close {
            return hook();
        }
        self.closed
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let gate = self.close_gate.clone();
        let fails = self.close_fails;
        let error = self.close_error.clone();
        let returned = Arc::clone(&self.close_returned);
        Box::pin(async move {
            if let Some(gate) = gate {
                gate.notified().await;
            }
            returned.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if let Some(error) = error {
                Err(error)
            } else if fails {
                Err(close_refused())
            } else {
                Ok(())
            }
        })
    }

    fn add_to_container(
        &self,
        _target: MutationTarget,
        _container: ContainerId,
    ) -> AccountFuture<Result<(), AccountError>> {
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::AddToContainer)) })
    }

    fn remove_from_container(
        &self,
        _target: MutationTarget,
        _container: ContainerId,
    ) -> AccountFuture<Result<(), AccountError>> {
        Box::pin(async {
            Err(unsupported(
                bifrost_types::AccountOperation::RemoveFromContainer,
            ))
        })
    }

    fn set_keyword(
        &self,
        _target: MutationTarget,
        _keyword: bifrost_types::Flag,
        _value: bool,
    ) -> AccountFuture<Result<(), AccountError>> {
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::SetKeyword)) })
    }

    fn set_label_membership(
        &self,
        _target: MutationTarget,
        _label: ContainerId,
        _value: bool,
    ) -> AccountFuture<Result<(), AccountError>> {
        Box::pin(async {
            Err(unsupported(
                bifrost_types::AccountOperation::SetLabelMembership,
            ))
        })
    }

    fn set_category(
        &self,
        _target: MutationTarget,
        _category: String,
        _value: bool,
    ) -> AccountFuture<Result<(), AccountError>> {
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::SetCategory)) })
    }

    fn set_extended_property(
        &self,
        _target: MutationTarget,
        _property_id: String,
        _value: Option<String>,
    ) -> AccountFuture<Result<(), AccountError>> {
        Box::pin(async {
            Err(unsupported(
                bifrost_types::AccountOperation::SetExtendedProperty,
            ))
        })
    }

    fn set_is_read(
        &self,
        _target: MutationTarget,
        _is_read: bool,
    ) -> AccountFuture<Result<(), AccountError>> {
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::SetIsRead)) })
    }

    fn set_importance(
        &self,
        _target: MutationTarget,
        _level: Importance,
    ) -> AccountFuture<Result<(), AccountError>> {
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::SetImportance)) })
    }

    fn send_message(
        &self,
        _request: SendRequest,
    ) -> AccountFuture<Result<SendReceipt, AccountError>> {
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::Send)) })
    }

    fn attachment_upload(
        &self,
        _bytes: AccountStream<Result<Bytes, AccountError>>,
        _mime: String,
    ) -> AccountFuture<Result<AttachmentHandle, AccountError>> {
        Box::pin(async {
            Err(unsupported(
                bifrost_types::AccountOperation::AttachmentUpload,
            ))
        })
    }

    fn host_attachment(
        &self,
        _bytes: Bytes,
        _meta: CloudUploadMeta,
    ) -> AccountFuture<Result<HostedAttachment, AccountError>> {
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::HostAttachment)) })
    }

    fn draft_create(
        &self,
        _patch: DraftPatch,
    ) -> AccountFuture<Result<bifrost_types::Created<DraftHandle>, AccountError>> {
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::DraftCreate)) })
    }

    fn draft_update(
        &self,
        _draft: DraftHandle,
        _patch: bifrost_types::DraftEdit,
    ) -> AccountFuture<Result<bifrost_types::DraftUpdated, AccountError>> {
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::DraftUpdate)) })
    }

    fn draft_discard(&self, _draft: DraftHandle) -> AccountFuture<Result<(), AccountError>> {
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::DraftDiscard)) })
    }

    fn draft_send(
        &self,
        _draft: DraftHandle,
        _save_to_sent: Option<bool>,
        _scheduled: Option<std::time::SystemTime>,
        _origination_date: Option<std::time::SystemTime>,
    ) -> AccountFuture<Result<SendReceipt, AccountError>> {
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::DraftSend)) })
    }

    fn cancel_scheduled_send(
        &self,
        _handle: bifrost_types::ScheduledSendHandle,
    ) -> AccountFuture<Result<bifrost_types::CancelSendReceipt, AccountError>> {
        Box::pin(async {
            Err(unsupported(
                bifrost_types::AccountOperation::CancelScheduledSend,
            ))
        })
    }

    fn reschedule_send(
        &self,
        _handle: bifrost_types::ScheduledSendHandle,
        _scheduled: std::time::SystemTime,
    ) -> AccountFuture<Result<bifrost_types::ScheduledSendHandle, AccountError>> {
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::RescheduleSend)) })
    }

    fn scheduled_sends_list(
        &self,
    ) -> AccountFuture<Result<Page<bifrost_types::ScheduledSend>, AccountError>> {
        if let Some(hook) = &self.lanes.pages.scheduled_sends_list {
            return hook();
        }
        Box::pin(async {
            Err(unsupported(
                bifrost_types::AccountOperation::ScheduledSendsList,
            ))
        })
    }

    fn search(
        &self,
        _request: SearchRequest,
    ) -> AccountFuture<Result<bifrost_types::ThreadSearchPage, AccountError>> {
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::Search)) })
    }

    fn search_messages(
        &self,
        _request: SearchRequest,
    ) -> AccountFuture<Result<Page<ObjectId>, AccountError>> {
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::SearchMessages)) })
    }

    fn containers_list(&self) -> AccountFuture<Result<bifrost_types::ContainerList, AccountError>> {
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::ContainersList)) })
    }

    fn container_create(
        &self,
        _kind: ContainerKind,
        _name: String,
        _parent: Option<ContainerId>,
        _style: Option<bifrost_types::ContainerStyle>,
    ) -> AccountFuture<Result<bifrost_types::Created<ContainerId>, AccountError>> {
        Box::pin(async {
            Err(unsupported(
                bifrost_types::AccountOperation::ContainerCreate,
            ))
        })
    }

    fn container_rename(
        &self,
        _container: ContainerId,
        _name: String,
        _style: Option<bifrost_types::ContainerStyle>,
    ) -> AccountFuture<Result<(), AccountError>> {
        Box::pin(async {
            Err(unsupported(
                bifrost_types::AccountOperation::ContainerRename,
            ))
        })
    }

    fn container_move(
        &self,
        _container: ContainerId,
        _new_parent: Option<ContainerId>,
    ) -> AccountFuture<Result<(), AccountError>> {
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::ContainerMove)) })
    }

    fn container_delete(&self, _container: ContainerId) -> AccountFuture<Result<(), AccountError>> {
        Box::pin(async {
            Err(unsupported(
                bifrost_types::AccountOperation::ContainerDelete,
            ))
        })
    }

    fn identities_list(&self) -> AccountFuture<Result<Vec<Identity>, AccountError>> {
        if let Some(hook) = &self.lanes.settings.identities_list {
            return hook();
        }
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::IdentitiesList)) })
    }

    fn identity_update(
        &self,
        _identity: IdentityId,
        _patch: IdentityPatch,
    ) -> AccountFuture<Result<(), AccountError>> {
        if let Some(hook) = &self.lanes.settings.identity_update {
            return hook(_identity, _patch);
        }
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::IdentityUpdate)) })
    }

    fn vacation_get(&self) -> AccountFuture<Result<Option<VacationConfig>, AccountError>> {
        if let Some(hook) = &self.lanes.settings.vacation_get {
            return hook();
        }
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::VacationGet)) })
    }

    fn vacation_set(&self, _config: VacationConfig) -> AccountFuture<Result<(), AccountError>> {
        if let Some(hook) = &self.lanes.settings.vacation_set {
            return hook(_config);
        }
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::VacationSet)) })
    }

    fn quota_get(&self) -> AccountFuture<Result<Option<QuotaInfo>, AccountError>> {
        if let Some(hook) = &self.lanes.settings.quota_get {
            return hook();
        }
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::QuotaGet)) })
    }

    fn filters_list(&self) -> AccountFuture<Result<Vec<ServerFilter>, AccountError>> {
        if let Some(hook) = &self.lanes.filters.filters_list {
            return hook();
        }
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::FiltersList)) })
    }

    fn filter_create(
        &self,
        _filter: ServerFilterCreate,
    ) -> AccountFuture<Result<bifrost_types::Created<ServerFilterId>, AccountError>> {
        if let Some(hook) = &self.lanes.filters.filter_create {
            return hook(_filter);
        }
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::FilterCreate)) })
    }

    fn filter_update(
        &self,
        _filter: ServerFilterId,
        _patch: ServerFilterPatch,
    ) -> AccountFuture<Result<bifrost_types::Updated, AccountError>> {
        if let Some(hook) = &self.lanes.filters.filter_update {
            return hook(_filter, _patch);
        }
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::FilterUpdate)) })
    }

    fn filter_delete(&self, _filter: ServerFilterId) -> AccountFuture<Result<(), AccountError>> {
        if let Some(hook) = &self.lanes.filters.filter_delete {
            return hook(_filter);
        }
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::FilterDelete)) })
    }

    fn filter_validate(
        &self,
        _filter: ServerFilterCreate,
    ) -> AccountFuture<Result<FilterValidation, AccountError>> {
        if let Some(hook) = &self.lanes.filters.filter_validate {
            return hook(_filter);
        }
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::FilterValidate)) })
    }

    fn address_books_list(&self) -> AccountFuture<Result<Vec<AddressBook>, AccountError>> {
        Box::pin(async {
            Err(unsupported(
                bifrost_types::AccountOperation::AddressBooksList,
            ))
        })
    }

    fn contacts_list(
        &self,
        _address_book: Option<AddressBookId>,
        _page_cursor: Option<bifrost_types::PageCursor>,
    ) -> AccountFuture<Result<Page<ContactCard>, AccountError>> {
        if let Some(hook) = &self.lanes.pages.contacts_list {
            return hook(_address_book, _page_cursor);
        }
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::ContactsList)) })
    }

    fn contact_get(&self, _contact: ContactId) -> AccountFuture<Result<ContactCard, AccountError>> {
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::ContactGet)) })
    }

    fn contact_create(
        &self,
        _contact: ContactCreate,
    ) -> AccountFuture<Result<bifrost_types::Created<ContactId>, AccountError>> {
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::ContactCreate)) })
    }

    fn contact_create_preflight(
        &self,
        _contact: ContactCreate,
    ) -> AccountFuture<Result<(), AccountError>> {
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::ContactCreate)) })
    }

    fn contact_update(
        &self,
        _contact: ContactId,
        _patch: ContactPatch,
    ) -> AccountFuture<Result<bifrost_types::ContactUpdated, AccountError>> {
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::ContactUpdate)) })
    }

    fn contact_delete(&self, _contact: ContactId) -> AccountFuture<Result<(), AccountError>> {
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::ContactDelete)) })
    }

    fn contact_search(
        &self,
        _request: ContactSearchRequest,
    ) -> AccountFuture<Result<Page<ContactCard>, AccountError>> {
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::ContactSearch)) })
    }

    fn directory_search(
        &self,
        _query: String,
        _limit: Option<u32>,
        _page_cursor: Option<bifrost_types::PageCursor>,
    ) -> AccountFuture<Result<Page<bifrost_types::DirectoryCard>, AccountError>> {
        Box::pin(async {
            Err(unsupported(
                bifrost_types::AccountOperation::DirectorySearch,
            ))
        })
    }

    fn directory_groups_list(
        &self,
        _page_cursor: Option<bifrost_types::PageCursor>,
    ) -> AccountFuture<Result<Page<bifrost_types::DirectoryGroup>, AccountError>> {
        Box::pin(async {
            Err(unsupported(
                bifrost_types::AccountOperation::DirectoryGroupsList,
            ))
        })
    }

    fn directory_group_expand(
        &self,
        _group: bifrost_types::DirectoryGroupId,
        _page_cursor: Option<bifrost_types::PageCursor>,
    ) -> AccountFuture<Result<Page<bifrost_types::DirectoryGroupMember>, AccountError>> {
        Box::pin(async {
            Err(unsupported(
                bifrost_types::AccountOperation::DirectoryGroupExpand,
            ))
        })
    }

    fn calendars_list(&self) -> AccountFuture<Result<Vec<Calendar>, AccountError>> {
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::CalendarsList)) })
    }

    fn events_in_range(
        &self,
        _range: EventRange,
    ) -> AccountFuture<Result<Page<CalendarEvent>, AccountError>> {
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::EventsInRange)) })
    }

    fn event_get(&self, _event: EventId) -> AccountFuture<Result<CalendarEvent, AccountError>> {
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::EventGet)) })
    }

    fn event_create(
        &self,
        _event: EventCreate,
    ) -> AccountFuture<Result<bifrost_types::Created<EventId>, AccountError>> {
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::EventCreate)) })
    }

    fn event_update(
        &self,
        _event: EventId,
        _patch: EventPatch,
    ) -> AccountFuture<Result<bifrost_types::EventUpdated, AccountError>> {
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::EventUpdate)) })
    }

    fn event_delete(&self, _event: EventId) -> AccountFuture<Result<(), AccountError>> {
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::EventDelete)) })
    }

    fn event_rsvp(
        &self,
        _event: EventId,
        _status: RsvpStatus,
    ) -> AccountFuture<Result<(), AccountError>> {
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::EventRsvp)) })
    }

    fn event_search(
        &self,
        _request: EventSearchRequest,
    ) -> AccountFuture<Result<Page<CalendarEvent>, AccountError>> {
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::EventSearch)) })
    }

    fn thread_hydrate(
        &self,
        _thread: ThreadId,
    ) -> AccountFuture<Result<ThreadHydration, AccountError>> {
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::HydrateThread)) })
    }

    fn message_hydrate(
        &self,
        _message: ObjectId,
        _projection: HydrationProjection,
    ) -> AccountFuture<Result<Message, AccountError>> {
        Box::pin(async { Err(unsupported(bifrost_types::AccountOperation::HydrateMessage)) })
    }
}

// Silence Checkpoint import when a consumer test only uses the account half.
const _: Option<Checkpoint> = None;
