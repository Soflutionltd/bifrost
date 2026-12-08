//! The `Account` trait and the `AccountFactory` companion trait.
//!
//! The trait is dyn-safe by construction: all stream and future
//! returns are erased through `AccountStream<T>` / `AccountFuture<T>`,
//! the cursor state is a concrete tagged blob rather than an
//! associated type, and `close` takes `&self` so it composes with
//! `Arc<dyn Account>`. A compile-time `_dyn_safe` check in
//! `lib.rs` verifies this at every build.
//!
//! Provider operations live here; shared mail convenience policy lives in
//! [`crate::conveniences::AccountConveniences`]. Composite operations with
//! provider overrides remain contract doors on Account.

use std::pin::Pin;
use std::sync::Arc;

use bytes::Bytes;
use futures::future::Future;
use futures::stream::Stream;

use crate::blob::{BlobHandle, ByteRange};
use crate::calendar::{
    Calendar, CalendarEvent, EventCreate, EventId, EventPatch, EventRange, EventSearchRequest,
    RsvpStatus,
};
use crate::capabilities::AccountCapabilities;
use crate::cloud::{CloudUploadMeta, HostedAttachment};
use crate::compose::{
    AttachmentHandle, DraftHandle, DraftPatch, IdentityId, SendReceipt, SendRequest,
};
use crate::contact::{
    AddressBook, AddressBookId, ContactCard, ContactCreate, ContactId, ContactPatch,
    ContactSearchRequest,
};
use crate::container::{ContainerId, ContainerKind, ContainerList, ContainerStyle, MutationTarget};
use crate::cursor::{
    ChangeCursor, CursorDescriptor, CursorEstablishment, CursorScope, MembershipScope,
    ScopeLifecycleEvent,
};
use crate::directory::{DirectoryCard, DirectoryGroup, DirectoryGroupId, DirectoryGroupMember};
use crate::error::{AccountError, AccountOperation, ItemOutcome};
use crate::events::{
    Change, IdentityGeneration, InventoryEvent, InventoryPartition, InventoryPartitioning,
    Priority, SyncEvent,
};
use crate::filter::{
    FilterValidation, ServerFilter, ServerFilterCreate, ServerFilterId, ServerFilterPatch,
};
use crate::hydration::{HydrationProjection, Importance, Message, ThreadHydration};
use crate::ids::{AccountId, ObjectId, SubscriptionHandle, ThreadId};
use crate::mutation::{FlagOp, HydratedObject, Projection};
use crate::page::{Page, SkippedScope};
use crate::repair::{InventoryRepairEvent, InventoryRepairOutcome, InventoryRepairRequest};
use crate::search::SearchRequest;
use crate::settings::{Identity, IdentityPatch, QuotaInfo, VacationConfig};

/// Result of creating a server-side push subscription.
///
/// Only scopes in `outcomes`' succeeded lane are covered by `handle`.
/// Failed scopes remain available to the consumer's polling path. The handle
/// is present exactly when at least one requested scope was accepted.
/// Private fields keep the constructor-validated relationship intact.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct PushSubscription {
    handle: Option<SubscriptionHandle>,
    outcomes: crate::error::BatchOutcome<CursorScope, crate::SubmissionIndex>,
}

/// A mismatch between a push subscription handle and its succeeded scopes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum PushSubscriptionBuildError {
    /// A handle cannot cover an empty succeeded lane.
    #[error("a push handle requires at least one succeeded scope")]
    HandleWithoutSucceededScopes,
    /// Succeeded scopes must be covered by a subscription handle.
    #[error("succeeded push scopes require a subscription handle")]
    SucceededScopesWithoutHandle,
    /// The common constructor could not close its internally built outcome ledger.
    #[error("push subscription outcome ledger violated its accounting invariant")]
    OutcomeLedgerInvariant,
}

impl PushSubscription {
    /// The handle covering the succeeded scopes, if any.
    pub fn handle(&self) -> Option<&SubscriptionHandle> {
        self.handle.as_ref()
    }

    /// Per-scope subscription results.
    pub fn outcomes(&self) -> &crate::error::BatchOutcome<CursorScope, crate::SubmissionIndex> {
        &self.outcomes
    }

    /// Consume the result to recover both owned values.
    pub fn into_parts(
        self,
    ) -> (
        Option<SubscriptionHandle>,
        crate::error::BatchOutcome<CursorScope, crate::SubmissionIndex>,
    ) {
        (self.handle, self.outcomes)
    }

    /// Build a result only when the handle agrees with the succeeded lane.
    pub fn new(
        handle: Option<SubscriptionHandle>,
        outcomes: crate::error::BatchOutcome<CursorScope, crate::SubmissionIndex>,
    ) -> Result<Self, PushSubscriptionBuildError> {
        match (handle.is_some(), !outcomes.succeeded().is_empty()) {
            (true, false) => Err(PushSubscriptionBuildError::HandleWithoutSucceededScopes),
            (false, true) => Err(PushSubscriptionBuildError::SucceededScopesWithoutHandle),
            (false, false) => {
                // No accepted scope means no handle. An all-failed ledger is
                // still a valid value; Account implementations may promote
                // that whole-request condition to Err at their policy seam.
                Ok(Self { handle, outcomes })
            }
            (true, true) => Ok(Self { handle, outcomes }),
        }
    }

    /// Build the common result where one handle covers every requested scope.
    ///
    /// An empty scope list is rejected because it cannot have a succeeded
    /// scope for the handle to cover.
    pub fn all_succeeded(
        handle: SubscriptionHandle,
        scopes: &[CursorScope],
    ) -> Result<Self, PushSubscriptionBuildError> {
        let expected: Vec<_> = (0..scopes.len())
            .map(crate::error::SubmissionIndex)
            .collect();
        let mut builder = crate::error::BatchOutcomeBuilder::new();
        for (item, scope) in expected.iter().copied().zip(scopes.iter().cloned()) {
            builder.push_succeeded(item, scope);
        }
        let outcomes = builder
            .finalize(&expected)
            .map_err(|_| PushSubscriptionBuildError::OutcomeLedgerInvariant)?;
        Self::new(Some(handle), outcomes)
    }
}

/// A provider category definition. Color is the protocol token, not a UI color.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CategoryDefinition {
    pub name: String,
    pub color: Option<String>,
}

/// Exchange-native reaction state for one message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessageReactionState {
    pub id: ObjectId,
    pub owner_reaction: Option<String>,
    pub reactions_count: Option<i64>,
}

/// Erased streaming return type for `Account` methods.
///
/// Each Account method that streams returns a boxed `Stream`. The
/// erasure is required for `dyn Account` to be reachable.
pub type AccountStream<T> = Pin<Box<dyn Stream<Item = T> + Send + 'static>>;

/// Erased async return type for `Account` methods.
///
/// `'static` because the returned future may outlive the Account
/// handle's local borrow.
pub type AccountFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

/// An inventory stream that refuses `operation` and ends.
///
/// Shared rather than reimplemented per crate: six protocol crates need the
/// same three lines, and six copies of a shared shape is how this workspace
/// accumulated seven CalDAV/CardDAV divergences.
///
/// The stream yields exactly one event, `Terminated`, and ends. It emits no
/// `Done`, and in particular no completeness claim.
///
/// It used to close with `Done(InventoryCompletion::complete(scope, None))`, on
/// the reasoning that a walk enumerating nothing leaves nothing unaccounted
/// for. That was wrong twice over. The claim is scoped to the whole of `scope`
/// while the refusal is usually about one PARTITION of it - the default
/// `inventory_partition_stream` routes every non-`Full` partition request
/// through here - so a refused `Uid` window discharged the coverage debt for
/// the entire scope, which is precisely the ledger lie `coverage.rs` exists to
/// prevent. And a stream carrying both `Terminated` and `Done` contradicts
/// `InventoryEvent`'s own contract, where `Terminated` means the walk cannot
/// continue at all: a consumer reading last-event-wins saw success, one reading
/// first-event-wins saw failure.
///
/// The caller supplies protocol identity explicitly, including `Unknown` for
/// a provider-neutral refusal. No scope is needed because a refusal makes no
/// completeness claim.
pub fn unsupported_inventory_stream(
    operation: AccountOperation,
    protocol: crate::Protocol,
) -> AccountStream<InventoryEvent> {
    let error = AccountError::unsupported(operation, protocol);
    Box::pin(futures::stream::once(async move {
        InventoryEvent::Terminated(error)
    }))
}

/// The contract every protocol crate implements and the engine drives.
///
/// All implementations are `Send + Sync`. Construction is consumer-
/// side via an `AccountFactory`; the engine owns the open
/// `Arc<dyn Account>` and calls the factory on reopen.
#[bifrost_types_macros::closing_account]
pub trait Account: Send + Sync {
    /// Primary account protocol used to stamp inherited default refusals.
    /// Composed implementations retain the actual protocol on errors from
    /// their other legs; this is not a blanket override for every account error.
    #[admission(exempt)]
    fn protocol(&self) -> crate::Protocol;

    /// Read-once snapshot of the account's capabilities. Mid-session
    /// transitions are signaled by ending streams with
    /// a capability-change error that causes an account reopen, never through
    /// a live channel here.
    #[admission(exempt)]
    fn capabilities(&self) -> &AccountCapabilities;

    /// List provider category definitions when the protocol supports them.
    #[admission(CategoryDefinitionsList)]
    fn category_definitions_list(
        &self,
    ) -> AccountFuture<Result<Vec<CategoryDefinition>, AccountError>> {
        let error =
            AccountError::unsupported(AccountOperation::CategoryDefinitionsList, self.protocol());
        Box::pin(async move { Err(error) })
    }

    /// Read reaction state. Providers preserving per-item failures override this.
    #[admission(MessageReactionsRead)]
    fn message_reactions(
        &self,
        _ids: &[ObjectId],
    ) -> AccountFuture<Result<crate::BatchOutcome<MessageReactionState, ObjectId>, AccountError>>
    {
        let error =
            AccountError::unsupported(AccountOperation::MessageReactionsRead, self.protocol());
        Box::pin(async move { Err(error) })
    }

    /// Apply the engine's current priority to this account.
    ///
    /// It ranks the account's non-interactive work: a request runs at
    /// [`crate::WorkClass::priority`] of its class and this value, so live
    /// work runs at it, backfill below it, and interactive work (a call no
    /// class was installed for) at `Foreground` whatever it is.
    /// Implementations that own a `bifrost_net::AccountNet` forward it to
    /// `AccountNet::set_priority`, whose HTTP admission orders by it, and
    /// forward it to any account they compose. An implementation with no
    /// priority-aware admission of its own ignores it.
    #[admission(exempt)]
    fn set_priority(&self, priority: Priority);

    /// Apply a payload-byte cap in bytes per second, independently per direction.
    ///
    /// Each direction has ONE budget shared by every connection, stream,
    /// request and protocol leg of the account, including composed sub-accounts
    /// (for example IMAP with SMTP submission, ManageSieve, CardDAV and CalDAV).
    /// The consumer must wire one `bifrost_net::BandwidthRegistry` into every
    /// `Net`, the engine and the IMAP factory for that sharing to hold.
    /// Implementations owning an `AccountNet` forward to its cap setter.
    ///
    /// This governs payload bytes above TLS, not wire rate. `None` is unlimited;
    /// a finite cap must be positive. See `reference/net/admission.md` ("Bandwidth
    /// cap") for the smoothing bound and the allowance for outstanding admissions and lower buffering.
    #[admission(exempt)]
    fn set_bandwidth_cap(&self, bps: Option<crate::BandwidthCap>);

    /// The throttle keys `work` consumes, so the engine can hold it while a
    /// provider deadline recorded under any of them is pending.
    ///
    /// The engine calls this at every wait site before driving work - a scope
    /// drive, a mutation attempt, a read-back - and waits out the longest
    /// pending deadline across the returned keys plus the account-wide ones
    /// it always consults. Lookup is literal: a returned key is consulted
    /// directly, with no enrollment step, so the very first deadline any
    /// account records under a shared key reaches every account that
    /// declares it.
    ///
    /// The answer must follow the same routing decision the operation itself
    /// makes (a composed sub-account's scope answers for the sub-account), and
    /// must include every [`ThrottleBudget`](crate::ThrottleBudget) this
    /// implementation's errors stamp for the same work - a stamped budget no
    /// declaration names is a hold no wait site honours. `account` is the id
    /// the engine records under, passed in so an account-local key
    /// (`ThrottleKey::Folder`) matches the recorded one exactly.
    ///
    /// The default declares nothing: the work waits on account-wide holds
    /// only.
    #[admission(exempt)]
    fn throttle_keys(
        &self,
        _account: &AccountId,
        _work: crate::ThrottleWork<'_>,
    ) -> Vec<crate::ThrottleKey> {
        Vec::new()
    }

    /// Cursor introspection. Account-aware because cost depends on
    /// capability state, not the cursor in isolation.
    #[admission(exempt)]
    fn describe_cursor(&self, cursor: &ChangeCursor) -> CursorDescriptor;

    /// Cursor-scope discovery: what scopes does the engine multiplex
    /// `changes_stream` over? Bounded; terminates with `Done`.
    ///
    /// The order is the provider's establishment preference: on cold start
    /// the engine starts earlier scopes' establishment walks first, so a
    /// provider puts the scope the user reads first (the primary Inbox) at
    /// the head. It is a preference among scopes ready to walk, not a promise
    /// about which walk finishes first. A scope the user is viewing
    /// (`SyncEngine::set_viewed_scopes`) is started ahead of this order.
    #[admission(DiscoverCursorScopes)]
    fn discover_cursor_scopes(&self) -> AccountStream<SyncEvent<CursorScope>>;

    /// Discover cursor scopes with explicit namespace dispositions. The
    /// fallback keeps legacy discovery order and certifies no absence.
    #[admission(DiscoverCursorScopes)]
    fn discover_topology(&self) -> AccountStream<SyncEvent<crate::TopologyDiscovery>> {
        use futures::StreamExt as _;

        Box::pin(self.discover_cursor_scopes().map(|event| {
            match event {
                SyncEvent::Batch(batch) => SyncEvent::Batch(crate::Batch {
                    items: batch
                        .items
                        .into_iter()
                        .map(crate::TopologyDiscovery::Unclassified)
                        .collect(),
                    page_boundary: batch.page_boundary,
                    server_latency: batch.server_latency,
                    bytes_in: batch.bytes_in,
                    checkpoint: batch.checkpoint,
                }),
                SyncEvent::Progress(progress) => SyncEvent::Progress(progress),
                SyncEvent::Warning(warning) => SyncEvent::Warning(warning),
                SyncEvent::Terminated(error) => SyncEvent::Terminated(error),
                SyncEvent::Done(checkpoint) => SyncEvent::Done(checkpoint),
                SyncEvent::CaughtUp { checkpoint, .. } => SyncEvent::Done(checkpoint),
            }
        }))
    }

    /// Membership-scope discovery: what containers can the consumer
    /// ask about (folder trees, labels, mailboxes, queries)? Bounded.
    #[admission(DiscoverMemberships)]
    fn discover_memberships(&self) -> AccountStream<SyncEvent<MembershipScope>>;

    /// Ongoing scope changes and `Polled` heartbeats after complete successful
    /// polls. The provider owns healthy poll cadence. The first failure yields
    /// `Terminated` and ends; no provider retry follows it. The engine owns
    /// reconnect, backoff, throttle holds and directive routing. Only `Polled`
    /// or `Lifecycle` resets backoff; account replacement carries the count.
    #[admission(ScopeLifecycle)]
    fn scope_lifecycle_stream(&self) -> AccountStream<ScopeLifecycleEvent>;

    /// Establish a cursor for a scope that needs one before streaming changes.
    /// The engine may call this again for the same account and scope, such as
    /// when reattaching a cursorless scope, retrying establishment, or restarting
    /// the scope. Providers must support repeated calls. A provider may use
    /// state captured at account open as the delta origin when it is still
    /// usable. See `CursorEstablishment` for the two outcomes.
    #[admission(EstablishCursor)]
    fn establish_initial_cursor(
        &self,
        scope: CursorScope,
    ) -> AccountFuture<Result<CursorEstablishment, AccountError>>;

    /// Inventory: projection-only cold-start primitive. Also the
    /// cursor-establishment pass for scopes that returned
    /// `CursorEstablishment::EstablishViaInventory`; for those scopes
    /// the terminal `SyncEvent::Done` carries the established cursor
    /// in its checkpoint.
    #[admission(SyncInventory)]
    fn inventory_stream(&self, scope: CursorScope) -> AccountStream<InventoryEvent>;

    /// Whether this cursor still addresses the native selection behind its
    /// scope key. This is a pure classifier. Return true only on a proven
    /// selection change. Cursor decoding faults keep their usual recovery.
    #[admission(exempt)]
    fn cursor_selection_changed(&self, _cursor: &ChangeCursor) -> bool {
        false
    }

    /// Whether this cursor cannot carry a continuation proof: its baseline no
    /// longer stands for everything the consumer was told, so no live poll
    /// from it may end in `SyncEvent::CaughtUp`, and a repaired scope holding
    /// it must be swept again while an account rebaseline is owed. A pure,
    /// local classifier with no provider I/O. `false` means no known loss,
    /// and is the answer for a cursor that does not decode.
    #[admission(exempt)]
    fn cursor_continuity_lost(&self, _cursor: &ChangeCursor) -> bool {
        false
    }

    /// Describe the exact domain of the installed cursor before opening an
    /// authoritative consumer rebaseline walk. This is a local cursor
    /// classification with no provider I/O. A provider that cannot recover
    /// the exact domain from this cursor must refuse.
    #[admission(exempt)]
    fn rebaseline_domain(
        &self,
        cursor: &ChangeCursor,
    ) -> Result<crate::RebaselineDomain, AccountError> {
        Err(AccountError::unsupported(
            AccountOperation::SyncInventory,
            cursor.server_state.protocol.into(),
        ))
    }

    /// Enumerate the domain described by `rebaseline_domain` for this same
    /// installed cursor, and rebase it. Pages carry no checkpoint. A complete
    /// `Done` carries `Checkpoint::Change(R)`: a cursor for the same scope
    /// and domain that the engine installs in place of the old one.
    ///
    /// R must close over the walk's entries minus its removals. A listing
    /// at one provider state can supply that state's membership, with any
    /// stale content replayed by the continuation from R. A paged read can
    /// instead use the walk's sightings as R's baseline if it covers items
    /// that stay in the domain throughout the walk and the first poll from
    /// R starts reconciliation of membership and content. Reconciliation
    /// must admit members absent from the baseline, retract sightings that
    /// have since left the domain, and refresh stale observations. An
    /// incomplete poll must preserve outstanding reconciliation for retry.
    /// If neither form of sighting closure can be proven, report degraded
    /// coverage or omit the checkpoint so the demand stays owed.
    ///
    /// The engine holds the scope's live drive lease for the whole walk.
    /// See "Rebaseline sweeps" in `reference/sync/rebaseline.md`.
    #[admission(SyncInventory)]
    fn rebaseline_stream(&self, cursor: &ChangeCursor) -> AccountStream<InventoryEvent> {
        unsupported_inventory_stream(
            AccountOperation::SyncInventory,
            cursor.server_state.protocol.into(),
        )
    }

    /// Resume an in-progress inventory cursor that was consumer-acknowledged
    /// at a page boundary. `None` means this protocol has no resumable
    /// inventory state and the engine must use its normal establishment path.
    ///
    /// The `Some`/`None` answer is also how the engine ASKS whether a stored
    /// cursor is a mid-inventory position, so building the stream must be
    /// free of I/O and of observable side effects: the engine may construct
    /// one purely to classify the cursor and drop it without polling.
    /// The closed-account gate relies on this too: it calls the provider
    /// synchronously even after close, keeps its answer, and refuses only the
    /// stream inside `Some` at its first poll.
    #[admission(classify, SyncInventory)]
    fn inventory_resume_stream(
        &self,
        _cursor: ChangeCursor,
    ) -> Option<AccountStream<InventoryEvent>> {
        None
    }

    /// Whether `cursor` is an in-progress inventory position accepted by
    /// `inventory_resume_stream`. This method performs pure classification.
    ///
    /// The default derives its answer from the resume hook; providers should
    /// override only that hook. Graph follows this path, so its classification
    /// and acceptance cannot drift through separately maintained predicates.
    /// An override must preserve this equivalence. The engine checks both
    /// answers and routes disagreement through scoped cursor recovery.
    #[admission(exempt)]
    fn is_inventory_cursor(&self, cursor: &ChangeCursor) -> bool {
        self.inventory_resume_stream(cursor.clone()).is_some()
    }

    /// The membership and identity generation `id` was minted under, for a
    /// provider whose ids change identity when a membership is renumbered
    /// (IMAP: the folder and its UIDVALIDITY).
    ///
    /// Pure classification of the id's own spelling, free of I/O: it says
    /// which generation the id belongs to, never which generation the
    /// membership uses now. `None` means the id carries no generation this
    /// provider recognizes. Consumers use it to apply a
    /// [`crate::MembershipGeneration`] to rows they already hold, so it must
    /// accept every spelling the provider has ever minted.
    #[admission(exempt)]
    fn identity_generation(&self, _id: &ObjectId) -> Option<(MembershipScope, IdentityGeneration)> {
        None
    }

    /// The identity generation a change cursor was established under, as
    /// [`Self::identity_generation`] classifies ids. Pure; `None` when the
    /// cursor carries none.
    ///
    /// A provider whose cursors classify must establish through inventory
    /// (`CursorEstablishment::EstablishViaInventory`) and stamp every page:
    /// the engine announces the generation a walk selected, and refuses a
    /// fresh `Ready` cursor carrying one, which could reconstruct none of the
    /// baseline a consumer of another generation lacks.
    #[admission(exempt)]
    fn cursor_identity(&self, _cursor: &ChangeCursor) -> Option<IdentityGeneration> {
        None
    }

    /// Subscribe to advisory requests to bring a scope's next sync attempt
    /// forward. Returns `None` if the provider has no such signal.
    ///
    /// Subscriptions receive future hints only. Hints may be dropped under
    /// load or become stale before delivery. They convey neither a scope
    /// lifecycle change nor a failure, and consumers must keep normal
    /// polling in place. Subscribing does no provider I/O.
    #[admission(exempt)]
    fn scope_wakes(&self) -> Option<AccountStream<CursorScope>> {
        None
    }

    /// Which inventory partition shape this account can serve for
    /// `scope`. Implementations that do not override this keep the
    /// original full-pass behavior.
    #[admission(exempt)]
    fn inventory_partitioning(&self, _scope: &CursorScope) -> InventoryPartitioning {
        InventoryPartitioning::Full
    }

    /// Inventory for a single partition. The default implementation
    /// supports only `InventoryPartition::Full`; protocol crates that
    /// advertise a stronger `inventory_partitioning` must override
    /// this to honor the matching partition variants.
    #[admission(SyncInventory)]
    fn inventory_partition_stream(
        &self,
        scope: CursorScope,
        partition: InventoryPartition,
    ) -> AccountStream<InventoryEvent> {
        match partition {
            InventoryPartition::Full => self.inventory_stream(scope),
            _ => unsupported_inventory_stream(AccountOperation::SyncInventory, self.protocol()),
        }
    }

    /// Work off inventory coverage debt with a provider-native re-read.
    ///
    /// Deliberately not `get_stream`, which hydrates known ids at a projection
    /// and cannot express region replay, completeness proof, or authoritative
    /// absence. Requests stream so the engine can backpressure a long repair
    /// pass, mirroring `get_stream`'s input.
    ///
    /// The contract, all of which the engine enforces:
    ///
    /// - EXACTLY ONE terminal outcome per accepted request, correlated by
    ///   `RepairAttemptId`. Two outcomes for one attempt, an unknown attempt,
    ///   or an outcome whose kind does not match its request are all rejected.
    /// - `Terminated` explains why the stream stopped; it does NOT stand in for
    ///   the missing outcomes. The engine converts still-outstanding requests
    ///   to a local deferral rather than recording a conclusion the account
    ///   never reached.
    /// - A recovered object must be READ AUTHORITATIVELY AND CURRENTLY, not
    ///   replayed out of an old snapshot. `RegionRecovery::DurableReplay` means
    ///   the region can be re-read independently of the walk that found it; it
    ///   does not mean the bytes it returns are current. An account whose
    ///   replay is historical must follow it with current reads and emit only
    ///   current representations.
    /// - `ObjectRecovered` carries the rebuilt `InventoryEntry` because
    ///   constructing it is the proof that the representation failure which
    ///   raised the obligation has healed. Only its id reaches the consumer:
    ///   the engine validates the entry, keeps the id, and discards the rest,
    ///   exactly as a successful inventory walk does.
    ///
    /// The default implementation refuses PER REQUEST rather than terminating
    /// the stream, so every attempt gets its correlated answer and the engine
    /// can classify unsupported repair as `OperatorBlocked` immediately instead
    /// of spending a transient retry budget on a capability that will never
    /// exist.
    #[admission(SyncInventory)]
    fn repair_inventory(
        &self,
        requests: AccountStream<InventoryRepairRequest>,
    ) -> AccountStream<InventoryRepairEvent> {
        use futures::StreamExt;
        let protocol = self.protocol();
        Box::pin(requests.map(move |request| {
            let error = AccountError::unsupported(AccountOperation::SyncInventory, protocol);
            InventoryRepairEvent::Outcome(InventoryRepairOutcome::Deferred {
                attempt: request.attempt,
                error,
            })
        }))
    }

    /// Hydrate known ids at a chosen projection. Input ids are
    /// streamed so the engine can backpressure long fetch passes.
    /// Per-item outcomes flow through `ItemOutcome<HydratedObject>`:
    /// successful hydrations emit `Succeeded`, locally-invalid or
    /// remotely-rejected ids emit `Failed`, transport drops that
    /// leave the item state ambiguous emit `Uncertain`. This is the
    /// same lane shape every other streaming bulk surface uses. Every lane's
    /// key is the requested `ObjectId`, preserving its original qualification;
    /// a success payload's identity does not replace that correlation key.
    ///
    /// A `FlagsOnly` success carries the object's whole flag state. When the
    /// provider cannot establish the object's whole flag state from the
    /// response, the item is a per-item
    /// `Failed(Protocol(MissingField | ParseFailed))`, never an empty set. A
    /// provider whose wire legitimately omits an empty flag collection
    /// (Gmail's `labelIds`) reports that omission as the empty set it means.
    #[admission(Hydrate)]
    fn get_stream(
        &self,
        ids: AccountStream<ObjectId>,
        projection: Projection,
    ) -> AccountStream<SyncEvent<ItemOutcome<HydratedObject>>>;

    /// Judge one flag observation of `target`, already validated by the caller
    /// as a complete `Projection::FlagsOnly` hydration of that id, against
    /// `op`. `Satisfied` means the observed state, read in this provider's
    /// flag vocabulary, already is the state this provider's `bulk_set_flags`
    /// would establish. Return `Indeterminate` whenever `op` names a token the
    /// write does not model or the observation cannot see. Pure: no I/O, no
    /// blocking.
    ///
    /// The default is [`crate::flag_target_state`]. Providers whose write
    /// translates flags (aliases, label polarity, server-owned flags)
    /// override it.
    #[admission(exempt)]
    fn flag_target(
        &self,
        target: &ObjectId,
        observed: &crate::FlagSet,
        op: &FlagOp,
    ) -> crate::FlagTargetState {
        let _ = target;
        crate::flag_target_state(observed, op)
    }

    /// Whether an installed cursor's changes drive should wait for local
    /// provider capacity. The sync engine checks this before opening the
    /// stream. A true result keeps the position and retries at the next
    /// scheduled poll or advisory scope wake, without dispatching recovery.
    ///
    /// This synchronous check may record local demand for the resource. It
    /// must return promptly, do no provider I/O itself, and hold no lease
    /// after returning. It must return false after the provider closes.
    #[admission(exempt)]
    fn defer_changes(&self, _cursor: &ChangeCursor) -> bool {
        false
    }

    /// Whether a scope's cursor establishment should wait for local capacity.
    /// The engine can check before resetting a cursor, even when no cursor
    /// is installed. A deferred scope is rechecked outside the repair budget.
    /// The same prompt, no-I/O and post-close rules as `defer_changes` apply.
    /// For an installed cursor the regular changes drive must be able to
    /// raise the recovery again once capacity returns.
    #[admission(exempt)]
    fn defer_establishment(&self, _scope: &CursorScope) -> bool {
        false
    }

    /// How many inventory establishments this account can usefully run at
    /// once, as a ceiling on what cold start adds to provider contention.
    /// The engine runs at most this many deferred establishment walks of the
    /// account concurrently, and never more than its own budget allows.
    ///
    /// `None` leaves the decision to the engine. A provider whose walk pins a
    /// scarce local resource for its whole duration (an IMAP session) answers
    /// from that resource, keeping room for the live work of scopes already
    /// established. It is a ceiling, not a reservation: it does not stop other
    /// work from taking the same resource. Pure: no I/O, prompt, and the same
    /// post-close rules as `defer_changes`.
    #[admission(exempt)]
    fn establishment_concurrency(&self) -> Option<std::num::NonZeroUsize> {
        None
    }

    /// Replace the set of scopes the user is viewing now; an empty slice
    /// clears it, and several scopes may be viewed at once. A provider that
    /// rations a local resource between scopes may serve viewed scopes
    /// earlier, within whatever fairness bound it documents. Advisory: the
    /// set takes effect at the provider's next allocation decision, with no
    /// promise about when that is, and changes no scope's lifecycle.
    ///
    /// The same prompt, no-I/O and post-close rules as `defer_changes`
    /// apply. A provider binds each scope to the object it names at the
    /// call, so a scope later replaced under the same id is not served
    /// early on the strength of a view of its predecessor.
    #[admission(exempt)]
    fn set_viewed_scopes(&self, _scopes: &[CursorScope]) {}

    /// Post-cursor diff. Yields `Change` (the sum of `ObjectChange`
    /// and `ScopeChange`). A provider that can prove coverage to a live
    /// frontier may end with `SyncEvent::CaughtUp`. Plain `Done` carries
    /// no such proof.
    ///
    /// **The stream must tolerate being dropped while a poll is pending, and
    /// the account must remain usable afterwards.** This is not only a teardown
    /// concern: `bifrost-sync` cuts a pending poll whenever the account is
    /// asked to stop or pause, and it does so on a LIVE account that it then
    /// keeps driving, so the next `changes_stream` on the same account must
    /// succeed. Anything the abandoned stream borrowed - a pooled connection,
    /// an in-flight request identity, a permit - has to come back, and progress
    /// the provider made but never yielded has to be replayable from the last
    /// published cursor, because nothing durable advanced for an item the
    /// engine never saw. Losing an item that was never yielded is expected and
    /// fine; losing the ability to read it again is not.
    #[admission(SyncChanges)]
    fn changes_stream(&self, cursor: ChangeCursor) -> AccountStream<SyncEvent<Change>>;

    /// Server-side push subscription CRUD: create.
    ///
    /// **This answers per scope, not per request.** `PushSubscription` carries
    /// an optional handle plus a validated per-scope `BatchOutcome` over the
    /// three-lane model in `reference/error-model.md`, and its ids are
    /// submission positions. A single refused scope must NEVER fail its
    /// siblings, and that applies to every bail path - including ones that run
    /// before any translation or resolution step, which is where an
    /// all-or-nothing bail last survived a contract fix and kept the
    /// user-visible symptom alive on every path that mattered. A subscribe that
    /// accepts nothing returns no handle at all: a request whose every scope
    /// was refused for a reason of its own (a shape with no push resource, a
    /// departed share, a folder the user lacks consent for, the provider's
    /// verdict on that one id) is `Ok` with every scope on the failed lane,
    /// not `Err`. An enterprise user expects those folders shown as polled,
    /// not the account's push reported broken.
    ///
    /// `Err` is reserved for genuine whole-request faults, and means no
    /// subscription was committed for this request: an empty scope list, push
    /// unavailable on this account (no endpoint configured, no push
    /// capability), a closed
    /// account, an operational fault (an outage, lost authorization) that
    /// left nothing subscribed, or a create failure that was rolled back. A
    /// provider whose create may have succeeded unseen documents the cleanup
    /// debt that leaves.
    ///
    /// Implementors differ legitimately in how much of the list they cover.
    /// caldav, carddav and the IMAP `StubAccount` refuse push outright. Every
    /// other implementor reports per scope, so an `Ok` may cover only part of
    /// the list (or none of it) and the failed lane says which scopes it does
    /// not cover: a scope with no push resource in that provider, a departed
    /// share, and for imap, without RFC 5465 NOTIFY, the folders past its
    /// bounded budget of dedicated IDLE sessions.
    ///
    /// The coupling that makes partial coverage safe lives in `bifrost-sync`:
    /// push coverage never suppresses polling. `Engine::subscribe_push`
    /// registers the handle with the scopes in `outcomes.succeeded()`, and
    /// keeps every requested scope of an `Ok` answer, accepted or refused, as
    /// push intent that a reopen asks for again; an `Err` records nothing. No
    /// scheduler path consults either, so a refused scope stays polled rather
    /// than becoming invisible. Any future change that lets push coverage
    /// relax polling must first make the uncovered-scope lane explicit, or it
    /// silently reintroduces that hole.
    ///
    /// A handle must be safe to hand to any later instance of the same
    /// account: `bifrost-sync` retries an orphaned handle's
    /// `push_unsubscribe` on whichever instance is current. It may tear down
    /// its own durable registration there, or be a no-op, but it must never
    /// name a registration a different instance created. A handle that keys
    /// in-memory state must therefore be unique across instances (random,
    /// not a per-instance counter).
    #[admission(PushSubscribe)]
    fn push_subscribe(
        &self,
        scopes: &[CursorScope],
    ) -> AccountFuture<Result<PushSubscription, AccountError>>;

    /// Server-side push subscription CRUD: destroy.
    ///
    /// A handle this instance did not issue and cannot act on is `Ok` and
    /// touches nothing; see `push_subscribe` for why every handle must target
    /// safely across account instances.
    #[admission(PushUnsubscribe)]
    fn push_unsubscribe(
        &self,
        handle: SubscriptionHandle,
    ) -> AccountFuture<Result<(), AccountError>>;

    /// Withdraw `scope` from live push coverage on this account instance,
    /// because `bifrost-sync` quarantined it (`EngineDirective::DisableScope`).
    ///
    /// An enterprise user whose access to a shared folder was revoked expects
    /// the client to stop watching that folder, and expects it to resume
    /// pushing, without evicting any other folder, when access returns. So the
    /// scope stays in every subscription that named it: this is a change of
    /// eligibility, not of consumer desire, and a later
    /// [`push_restore_scope`](Self::push_restore_scope) brings the scope back
    /// with the coverage it had. A provider with a bounded push budget keeps
    /// the withdrawn scope's share of it reserved for that rejoin.
    ///
    /// A local commit, synchronous and infallible: the provider owns any
    /// remote reconciliation it does and that work's retries. Not persisted;
    /// a new account instance starts with nothing withdrawn, and the engine
    /// re-subscribes a reopened account only against what discovery found.
    ///
    /// The default is a no-op, which the contract allows: a provider may keep
    /// coverage at the granularity it supports. Google's `users.watch` is
    /// mailbox-wide and needs nothing. `bifrost-sync` discards hints for a
    /// scope without a cursor, so a retained watch costs provider resources,
    /// never wrong sync.
    #[admission(exempt)]
    fn push_withdraw_scope(&self, scope: &CursorScope) {
        let _ = scope;
    }

    /// Bifrost-sync installed a fresh live cursor for `scope` on this account
    /// instance. Restore eligibility after [`push_withdraw_scope`](Self::push_withdraw_scope)
    /// and clear any push exclusion based on the previous cursor's verdicts.
    #[admission(exempt)]
    fn push_restore_scope(&self, scope: &CursorScope) {
        let _ = scope;
    }

    /// The push lanes this account instance runs, constant for its life.
    /// Empty when push is unavailable. Consumers use [`crate::effective_push_lanes`]
    /// to apply the capability gate consistently for this account generation.
    #[admission(exempt)]
    fn push_lanes(&self) -> Vec<crate::PushLaneSpec> {
        Vec::new()
    }

    /// One push session on `lane`. The session contract:
    ///
    /// - S1. A session is re-runnable: every effect it may have committed
    ///   before failing or being dropped is idempotent under re-run,
    ///   self-expiring, or recorded in account state for the next session or
    ///   `close()` to settle. The engine therefore paces `Reconcile` exactly
    ///   like `Retry`.
    /// - S2. A session never retries after a failure. A `Connection` session
    ///   ends at its first failure (`Failed` or `Ended(Lost)`), except that a
    ///   failure local to one unit of its assignment is reported as
    ///   `UnitFailed` or `ObservedUnitFailed`, the unit is removed, and the
    ///   session ends `Ended(Reconfigure)`; and a retryable failure of an
    ///   optional coverage extension is reported as `UnitFailed` while the session
    ///   continues on its base coverage.
    /// - S3. A `Registration` session runs maintenance passes, the first at
    ///   session start. A pass attempts every due unit once, reports every
    ///   unit failure as `UnitFailed`, retires terminal units in provider
    ///   state, and ends `Ended(Incomplete)` if any unit failed
    ///   non-terminally or any unit is still retired; only a clean pass
    ///   yields `Healthy`. A whole-session fault ends `Failed`.
    /// - S4. `Healthy` means demonstrated healthy wire progress; setup alone
    ///   is not progress.
    /// - S5. Coverage gaps the provider learns of are invalidated by the
    ///   provider. A `Registration` session commits each gap to account
    ///   state with the effect that revealed it and removes one obligation
    ///   immediately before yielding its `Invalidated`, so a dropped session
    ///   leaves the rest for the next one.
    /// - S6. The terminal item (`Ended` or `Failed`) follows the session's
    ///   own cleanup, and the stream then ends.
    /// - S7. On `stop` the session performs bounded cleanup and ends
    ///   `Ended(Stopped)`; the caller keeps polling until then.
    /// - S8. Dropping a session never corrupts account state; effects that
    ///   must outlive a drop run in account-owned tasks, and `close()`
    ///   settles them, bounded.
    /// - S9. `Established` precedes any coverage-dependent progress.
    /// - S10. Unit failures carry their own error scope. A provider that
    ///   samples `PushGate::observe_scope` before a request returns that
    ///   observation with the matching unit failure.
    /// - S11. One live session per lane: a second concurrent session on a
    ///   driven lane, or a session on a lane not in `push_lanes()`, yields
    ///   one `Failed(push_lane_contract_error(..))` and ends.
    /// - S12. Without the engine nothing runs push: a direct consumer must
    ///   drive and pace every lane itself. `push_subscribe` only registers.
    /// - S13. A `Registration` session awaits `gate.clear()` before every
    ///   maintenance request; `Connection` sessions do not consult the gate.
    #[admission(PushStream)]
    fn push_stream(
        &self,
        lane: crate::PushLane,
        stop: crate::SessionStop,
        gate: crate::PushGate,
    ) -> AccountStream<crate::PushSessionEvent>;

    /// Open a blob for streaming download.
    #[admission(OpenBlob)]
    fn open_blob(&self, handle: BlobHandle) -> AccountStream<SyncEvent<Bytes>>;

    /// Open a byte range of a blob. Errors with
    /// `AccountErrorKind::Unsupported(OpenBlobRange)` where the blob's
    /// capability flag is false.
    #[admission(OpenBlobRange)]
    fn open_blob_range(
        &self,
        handle: BlobHandle,
        range: ByteRange,
    ) -> AccountStream<SyncEvent<Bytes>>;

    /// Open a message's assembled RFC822 octets for streaming download.
    /// Yields the verbatim server-assembled MIME bytes (never
    /// re-encoded, never lossy-decoded). `Bytes`, never `String`: 8-bit
    /// and binary MIME parts must survive intact for the body store,
    /// attachment dedup hashes, and the raw-source viewer. Gated by
    /// `capabilities().pim_methods.open_raw_rfc822`; an account whose
    /// flag is false terminates with `Unsupported(OpenRawRfc822)`.
    #[admission(OpenRawRfc822)]
    fn open_raw_rfc822(&self, message: ObjectId) -> AccountStream<SyncEvent<Bytes>>;

    /// Bulk flag mutation. `targets` is a streaming input so
    /// engine-driven mutation pipelines backpressure cleanly.
    /// `op` carries both the operation kind AND the flag set per
    /// variant; a `FlagOp::Set(HashSet)` pins the target flag set
    /// directly.
    ///
    /// Returns per-target [`BulkMutationOutcome`](crate::BulkMutationOutcome) envelopes.
    /// Stop fences admission while allowing already-decided verdicts to drain.
    /// Every pulled item produces exactly one outcome keyed by that requested
    /// `ObjectId`. Locally-invalid
    /// items emit `Failed` rather than poisoning the stream. Early
    /// termination via `SyncEvent::Terminated(AccountError)` covers
    /// only already-pulled items.
    #[admission(UpdateFlags)]
    fn bulk_set_flags(
        &self,
        targets: AccountStream<ObjectId>,
        stop: crate::BulkStop,
        op: FlagOp,
    ) -> crate::BulkMutationStream;

    /// Bulk move. Targets are moved into `destination`.
    ///
    /// Same streaming invariants as `bulk_set_flags`.
    ///
    /// Destination-only. On a label-model provider that is not enough
    /// to express "and leave the label it came from" - see
    /// [`bulk_move_from`](Self::bulk_move_from), which is the surface
    /// to reach for when the consumer knows the source.
    #[admission(BulkMove)]
    fn bulk_move(
        &self,
        targets: AccountStream<ObjectId>,
        stop: crate::BulkStop,
        destination: MembershipScope,
    ) -> crate::BulkMutationStream;

    /// Bulk move out of a known `source` container.
    ///
    /// Same contract and streaming invariants as
    /// [`bulk_move`](Self::bulk_move), plus: on completion the targets
    /// are no longer members of `source`. `None` is exactly
    /// `bulk_move`.
    ///
    /// The point is request count, not semantics. On the folder-model
    /// providers a move already vacates the source as part of the move
    /// itself (IMAP `MOVE`, Graph `POST /messages/{id}/move`, JMAP
    /// replacing `mailboxIds`), so the default impl below - forward to
    /// `bulk_move`, ignore `source` - already satisfies the contract
    /// for them. On the label-model provider it does not: Gmail's
    /// `batchModify` has to be told to remove the source label, and
    /// without this surface a consumer has to compose `bulk_move` plus
    /// one `remove_from_container` PER ID, which is O(n) requests
    /// against precisely the provider whose bulk endpoint could express
    /// add-and-remove in a single call. Gmail therefore overrides.
    ///
    /// Deliberately not capability-gated: every impl satisfies the
    /// post-condition, so a consumer never has to branch on which
    /// provider it is talking to.
    #[admission(BulkMove)]
    fn bulk_move_from(
        &self,
        targets: AccountStream<ObjectId>,
        stop: crate::BulkStop,
        destination: MembershipScope,
        source: Option<MembershipScope>,
    ) -> crate::BulkMutationStream {
        let _ = source;
        self.bulk_move(targets, stop, destination)
    }

    /// Bulk destroy.
    ///
    /// Same streaming invariants as `bulk_set_flags`.
    #[admission(BulkDestroy)]
    fn bulk_destroy(
        &self,
        targets: AccountStream<ObjectId>,
        stop: crate::BulkStop,
    ) -> crate::BulkMutationStream;

    /// Per-target caller-version form of [`Self::bulk_set_flags`].
    /// Supplied versions must be enforced atomically or refused per target.
    /// Providers may batch compatible targets without replacing caller versions.
    /// The default submits targets independently; the ordinary door retains batching.
    #[admission(UpdateFlags)]
    fn bulk_set_flags_if_version(
        self: Arc<Self>,
        targets: AccountStream<crate::MailMutationTarget>,
        stop: crate::BulkStop,
        op: FlagOp,
    ) -> crate::BulkMutationStream
    where
        Self: 'static,
    {
        crate::mutation::versioned_mail_stream(targets, stop, move |target, stop| {
            if target.expected_version.is_some() {
                return crate::mutation::refused_mail_target(
                    target.id,
                    AccountError::unsupported(AccountOperation::UpdateFlags, self.protocol()),
                );
            }
            self.bulk_set_flags(
                Box::pin(futures::stream::iter([target.id])),
                stop,
                op.clone(),
            )
        })
    }

    /// Per-target caller-version form of [`Self::bulk_move`].
    /// Supplied versions must be enforced atomically or refused per target.
    /// Providers may batch compatible targets without replacing caller versions.
    /// The default submits targets independently; the ordinary door retains batching.
    #[admission(BulkMove)]
    fn bulk_move_if_version(
        self: Arc<Self>,
        targets: AccountStream<crate::MailMutationTarget>,
        stop: crate::BulkStop,
        destination: MembershipScope,
    ) -> crate::BulkMutationStream
    where
        Self: 'static,
    {
        crate::mutation::versioned_mail_stream(targets, stop, move |target, stop| {
            if target.expected_version.is_some() {
                return crate::mutation::refused_mail_target(
                    target.id,
                    AccountError::unsupported(AccountOperation::BulkMove, self.protocol()),
                );
            }
            self.bulk_move(
                Box::pin(futures::stream::iter([target.id])),
                stop,
                destination.clone(),
            )
        })
    }

    /// Per-target caller-version form of [`Self::bulk_move_from`].
    /// Supplied versions must be enforced atomically or refused per target.
    /// Providers may batch compatible targets without replacing caller versions.
    /// The default submits targets independently; the ordinary door retains batching.
    #[admission(BulkMove)]
    fn bulk_move_from_if_version(
        self: Arc<Self>,
        targets: AccountStream<crate::MailMutationTarget>,
        stop: crate::BulkStop,
        destination: MembershipScope,
        source: Option<MembershipScope>,
    ) -> crate::BulkMutationStream
    where
        Self: 'static,
    {
        crate::mutation::versioned_mail_stream(targets, stop, move |target, stop| {
            if target.expected_version.is_some() {
                return crate::mutation::refused_mail_target(
                    target.id,
                    AccountError::unsupported(AccountOperation::BulkMove, self.protocol()),
                );
            }
            self.bulk_move_from(
                Box::pin(futures::stream::iter([target.id])),
                stop,
                destination.clone(),
                source.clone(),
            )
        })
    }

    /// Per-target caller-version form of [`Self::bulk_destroy`].
    /// Supplied versions must be enforced atomically or refused per target.
    /// Providers may batch compatible targets without replacing caller versions.
    /// The default submits targets independently; the ordinary door retains batching.
    #[admission(BulkDestroy)]
    fn bulk_destroy_if_version(
        self: Arc<Self>,
        targets: AccountStream<crate::MailMutationTarget>,
        stop: crate::BulkStop,
    ) -> crate::BulkMutationStream
    where
        Self: 'static,
    {
        crate::mutation::versioned_mail_stream(targets, stop, move |target, stop| {
            if target.expected_version.is_some() {
                return crate::mutation::refused_mail_target(
                    target.id,
                    AccountError::unsupported(AccountOperation::BulkDestroy, self.protocol()),
                );
            }
            self.bulk_destroy(Box::pin(futures::stream::iter([target.id])), stop)
        })
    }

    // ------------------------------------------------------------
    // Mail mutation primitives (S1-W1)
    //
    // Each maps to one wire-level operation. Account impls that do
    // not natively support a given primitive return
    // `Err(Error::Unsupported)` and clear the matching flag in
    // `capabilities().pim_methods`.
    // ------------------------------------------------------------

    /// Add `target` to `container`. JMAP `Email/set` mailboxIds add;
    /// IMAP `COPY`; Gmail `messages.modify` addLabels; Graph
    /// `POST /messages/{id}/move`.
    #[admission(AddToContainer)]
    fn add_to_container(
        &self,
        target: MutationTarget,
        container: ContainerId,
    ) -> AccountFuture<Result<(), AccountError>>;

    /// Remove `target` from `container`. JMAP `Email/set` mailboxIds
    /// remove; IMAP `+FLAGS \Deleted` + `EXPUNGE`; Gmail
    /// `messages.modify` removeLabels; Graph has no symmetric op
    /// (move replaces source).
    #[admission(RemoveFromContainer)]
    fn remove_from_container(
        &self,
        target: MutationTarget,
        container: ContainerId,
    ) -> AccountFuture<Result<(), AccountError>>;

    /// Set or clear a single IMAP / JMAP keyword. Gmail and Graph
    /// return `Err(AccountErrorKind::Unsupported)`; the convenience
    /// layer chooses an alternate primitive instead.
    #[admission(SetKeyword)]
    fn set_keyword(
        &self,
        target: MutationTarget,
        keyword: crate::Flag,
        value: bool,
    ) -> AccountFuture<Result<(), AccountError>>;

    /// Set or clear membership in a Gmail-style label. JMAP / IMAP /
    /// Graph return `Err(AccountErrorKind::Unsupported)`.
    #[admission(SetLabelMembership)]
    fn set_label_membership(
        &self,
        target: MutationTarget,
        label: ContainerId,
        value: bool,
    ) -> AccountFuture<Result<(), AccountError>>;

    /// Set or clear a Graph category. JMAP / IMAP / Gmail return
    /// `Err(AccountErrorKind::Unsupported)`.
    #[admission(SetCategory)]
    fn set_category(
        &self,
        target: MutationTarget,
        category: String,
        value: bool,
    ) -> AccountFuture<Result<(), AccountError>>;

    /// Set or clear a Graph singleValueExtendedProperty. JMAP / IMAP
    /// / Gmail return `Err(AccountErrorKind::Unsupported)`.
    #[admission(SetExtendedProperty)]
    fn set_extended_property(
        &self,
        target: MutationTarget,
        property_id: String,
        value: Option<String>,
    ) -> AccountFuture<Result<(), AccountError>>;

    /// Set a message's importance to exactly `level`. The primitive is
    /// *exclusive*: the implementation makes `level` the message's sole
    /// importance, clearing any prior value in the same wire operation.
    /// This exclusivity is the wart absorption - Graph's `importance` is a
    /// single-valued field, so the consumer issues one call, never an
    /// expand-into-two. JMAP/IMAP map `High` -> set `$important`,
    /// `Normal`/`Low` -> clear it. Accounts without an importance concept
    /// clear `set_importance` in `capabilities().pim_methods` and return
    /// `Unsupported(SetImportance)`.
    #[admission(SetImportance)]
    fn set_importance(
        &self,
        target: MutationTarget,
        level: Importance,
    ) -> AccountFuture<Result<(), AccountError>>;

    /// Mark read state. Every protocol implements this; canonical
    /// across the four.
    #[admission(SetIsRead)]
    fn set_is_read(
        &self,
        target: MutationTarget,
        is_read: bool,
    ) -> AccountFuture<Result<(), AccountError>>;

    // ------------------------------------------------------------
    // Mail composition primitives (S1-W1)
    // ------------------------------------------------------------

    /// Send an RFC 5322 message. JMAP `EmailSubmission/set`; Gmail
    /// `messages.send`; Graph `POST /me/sendMail`; IMAP via the
    /// configured `bifrost-smtp` transport.
    ///
    /// `Ok` means the submission was accepted. Follow-up steps that run as
    /// separate requests after it (IMAP's Sent APPEND) report through the
    /// [`SendReceipt`], never through `Err`.
    #[admission(Send)]
    fn send_message(
        &self,
        request: SendRequest,
    ) -> AccountFuture<Result<SendReceipt, AccountError>>;

    /// Send a pre-assembled RFC 5322 / RFC 8098 message verbatim. Unlike
    /// [`send_message`](Self::send_message), the caller hands over the
    /// already-serialized MIME octets and the provider routes them through
    /// its submission path without re-rendering: Gmail `messages.send`
    /// with `raw`; Graph create-from-MIME then send; JMAP `Email/import`
    /// of the blob then `EmailSubmission/set`; IMAP SMTP submission with
    /// the envelope parsed from the MIME headers. `save_to_sent` mirrors
    /// [`SendRequest::save_to_sent`]: `None` leaves the choice to the
    /// provider default.
    ///
    /// This is the lane for a structured `SendRequest` cannot express - a
    /// pre-built `multipart/report` MDN (RFC 8098 read receipt). The
    /// default impl returns `Unsupported(Send)` so non-mail accounts
    /// (CalDAV, CardDAV) inherit it; the four mail protocol crates
    /// override.
    #[admission(Send)]
    fn send_raw_message(
        &self,
        raw: Bytes,
        save_to_sent: Option<bool>,
    ) -> AccountFuture<Result<SendReceipt, AccountError>> {
        let _ = (raw, save_to_sent);
        let error = AccountError::unsupported(AccountOperation::Send, self.protocol());
        Box::pin(async move { Err(error) })
    }

    /// Streaming upload of an attachment. Returns a handle the
    /// consumer references in subsequent `SendRequest` /
    /// `DraftPatch` payloads. The `mime` argument is the
    /// Content-Type the server should record on the resulting
    /// attachment.
    // MIME remains the declared wire value; the tolerant inbound MIME parser
    // substitutes text/plain on invalid input and is not an outbound validator.
    #[admission(AttachmentUpload)]
    fn attachment_upload(
        &self,
        bytes: AccountStream<Result<Bytes, AccountError>>,
        mime: String,
    ) -> AccountFuture<Result<AttachmentHandle, AccountError>>;

    /// Host an over-limit attachment in the account's cloud drive and return a
    /// shareable link, in one call. Upload + link are atomic from the caller's
    /// view: this returns `Ok(HostedAttachment)` only when the file is on the
    /// drive AND a link exists; any failure (including a failed link step after
    /// a successful upload) returns `Err`. `bytes` is the whole payload;
    /// The upload length is derived from `bytes.len()`.
    ///
    /// Gated by `capabilities().pim_methods.host_attachment`. A `false` flag
    /// (JMAP, IMAP, CalDAV, CardDAV) means this returns
    /// `Unsupported(HostAttachment)`. Google -> Google Drive resumable upload +
    /// sharing permission; Graph -> OneDrive resumable upload + `createLink`.
    #[admission(HostAttachment)]
    fn host_attachment(
        &self,
        bytes: Bytes,
        meta: CloudUploadMeta,
    ) -> AccountFuture<Result<HostedAttachment, AccountError>>;

    /// Create a new draft. An acknowledged create is `Ok` even when the
    /// server did not identify the draft; see [`crate::Created`].
    #[admission(DraftCreate)]
    fn draft_create(
        &self,
        patch: DraftPatch,
    ) -> AccountFuture<Result<crate::Created<DraftHandle>, AccountError>>;

    /// Update an existing draft. The patch is partial: only `Some`
    /// fields are applied; [`crate::DraftEdit::remove_parts`] drops named
    /// stored parts. The result carries the handle the draft has
    /// afterwards, which differs from `draft` on a provider that saves an
    /// edit as a replacement; see [`crate::DraftUpdated`].
    #[admission(DraftUpdate)]
    fn draft_update(
        &self,
        draft: DraftHandle,
        edit: crate::DraftEdit,
    ) -> AccountFuture<Result<crate::DraftUpdated, AccountError>>;

    /// Discard (delete) a draft without sending.
    #[admission(DraftDiscard)]
    fn draft_discard(&self, draft: DraftHandle) -> AccountFuture<Result<(), AccountError>>;

    /// Convert a draft into a sent message. The provider chooses
    /// atomicity; protocols that don't support atomic draft->send
    /// implement this as draft fetch + send + discard. A discard that fails
    /// after the send commits is reported in
    /// [`SendReceipt::draft_discard`], not as `Err`. `save_to_sent` mirrors
    /// [`SendRequest::save_to_sent`]: `None` leaves the choice to the
    /// provider default. IMAP honours it; Gmail, Graph and JMAP file the Sent
    /// copy regardless (JMAP because declining would destroy the caller's own
    /// draft Email), and [`SendReceipt::sent_copy`] reports what happened.
    ///
    /// `scheduled` asks for deferred delivery of this draft, validated
    /// exactly as [`SendRequest::scheduled`] is, and the receipt then carries a
    /// [`crate::SubmissionRef::Scheduled`] handle. It is gated by
    /// `capabilities().pim_methods.scheduled_draft_send`; where that flag is
    /// `false`, `Some(..)` returns `Unsupported(DraftSend)` and nothing is sent.
    /// `None` sends the draft as it stands: it does not clear a deferred-send
    /// time the draft already carries, so such a draft can still be deferred
    /// by the server, and the receipt then holds no cancel handle.
    ///
    /// `origination_date` carries the instant the user pressed Send for
    /// an outbox replay. IMAP and Gmail use it for the submitted Date,
    /// preserving the bytes of a DKIM-signed draft. Graph leaves the
    /// date to Exchange. JMAP, whose stored Email is immutable, sends a
    /// restamped copy in the draft's place and retires the draft once the
    /// send is accepted; the receipt then names that copy. No provider
    /// refuses a draft send over a representable instant. The instant is
    /// independent of the delivery schedule.
    ///
    /// This is also the retry door for a `send_message` whose draft leg
    /// committed and whose later leg failed (Graph): the failure's
    /// partial-commit record names the created draft as its subject target,
    /// and re-sending that draft here, rather than calling `send_message`
    /// again, leaves exactly one draft however many attempts fail.
    #[admission(DraftSend)]
    fn draft_send(
        &self,
        draft: DraftHandle,
        save_to_sent: Option<bool>,
        scheduled: Option<std::time::SystemTime>,
        origination_date: Option<std::time::SystemTime>,
    ) -> AccountFuture<Result<SendReceipt, AccountError>>;

    /// Cancel a previously scheduled (not yet delivered) send. `handle`
    /// is the [`crate::SubmissionRef::Scheduled`] handle `send_message`
    /// returned. The receipt reports withdrawal evidence independently of
    /// draft restoration, so a stopped send can be reported even when the
    /// editable draft has yet to reappear. Returns
    /// `Unsupported(CancelScheduledSend)` where the provider has no
    /// scheduled-send model, and `NotFound` /
    /// `ConcurrencyConflict` where the send already left the queue. A
    /// provider that tells a vanished schedule apart from one it still holds
    /// but can no longer withdraw (JMAP `cannotUnsend`) reports the latter as
    /// a terminal `Request(PreconditionFailed)`: the server refused the
    /// withdrawal, which is "too late to cancel", not a promise that the
    /// message was delivered.
    ///
    /// Not gated by `capabilities().pim_methods.scheduled_send`, which
    /// describes scheduling new sends: a handle is answered by the account
    /// that queued it, so a send queued before scheduling was turned off
    /// can still be cancelled. A provider may still refuse `Unsupported`
    /// where it can never mint a handle.
    #[admission(CancelScheduledSend)]
    fn cancel_scheduled_send(
        &self,
        handle: crate::ScheduledSendHandle,
    ) -> AccountFuture<Result<crate::CancelSendReceipt, AccountError>>;

    /// Release an unresolved scheduled-send claim for this message after
    /// the user accepts the unknown send outcome. A pending or in-flight
    /// send can still take effect. Abandoning a cancellation claim also
    /// gives up automatic draft restoration. Returns whether the provider
    /// removed a claim. The call shares the reschedule admission policy.
    #[admission(RescheduleSend)]
    fn abandon_scheduled_send_claim(
        &self,
        _message: ObjectId,
    ) -> AccountFuture<Result<bool, AccountError>> {
        let error = AccountError::unsupported(AccountOperation::RescheduleSend, self.protocol());
        Box::pin(async move { Err(error) })
    }

    /// Reschedule a previously scheduled send to a new instant. Same
    /// `handle` semantics as `cancel_scheduled_send`; `scheduled` is
    /// the new absolute send time, validated exactly as
    /// `SendRequest::scheduled` is. Returns the (possibly new) handle of
    /// the rescheduled submission; the old one may no longer be valid.
    ///
    /// Not gated by `capabilities().pim_methods.scheduled_send`: the
    /// replacement is bounded by the scheduling window of the account that
    /// queued the send, which refuses `Unsupported` when that window is
    /// closed.
    #[admission(RescheduleSend)]
    fn reschedule_send(
        &self,
        handle: crate::ScheduledSendHandle,
        scheduled: std::time::SystemTime,
    ) -> AccountFuture<Result<crate::ScheduledSendHandle, AccountError>>;

    /// List the sends this account still holds queued, each with the handle
    /// `cancel_scheduled_send` and `reschedule_send` accept.
    ///
    /// This is how a consumer finds a pending send it holds no handle for
    /// (one queued by another client, or whose stored handle a provider's
    /// id change retired) and re-keys it: an Outlook user expects the outbox
    /// to show every scheduled message, wherever it was queued.
    ///
    /// The page is the whole listing (`next_cursor` is `None`). An owner
    /// whose queue could not be read is a `skipped_scopes` entry, so a
    /// consumer never clears its view of sends it did not see; `Err` means
    /// nothing could be read. Unflagged, like `send_raw_message`: a provider
    /// with no listing returns `Unsupported(ScheduledSendsList)`, which is
    /// the default.
    #[admission(ScheduledSendsList)]
    fn scheduled_sends_list(
        &self,
    ) -> AccountFuture<Result<Page<crate::ScheduledSend>, AccountError>> {
        let error =
            AccountError::unsupported(AccountOperation::ScheduledSendsList, self.protocol());
        Box::pin(async move { Err(error) })
    }

    // ------------------------------------------------------------
    // Search primitives (S1-W1)
    // ------------------------------------------------------------

    /// Thread-shaped search. Returns a page of `ThreadId` plus the
    /// matched messages the provider could not place in a thread
    /// (`ThreadSearchPage::unplaced`). Each call's page cursor is opaque;
    /// pass the previous page's `next_cursor` back to fetch the next page.
    #[admission(Search)]
    fn search(
        &self,
        request: SearchRequest,
    ) -> AccountFuture<Result<crate::page::ThreadSearchPage, AccountError>>;

    /// Message-shaped search using the same request AST.
    #[admission(SearchMessages)]
    fn search_messages(
        &self,
        request: SearchRequest,
    ) -> AccountFuture<Result<Page<ObjectId>, AccountError>>;

    // ------------------------------------------------------------
    // Container CRUD primitives (S1-W1)
    // ------------------------------------------------------------

    /// Enumerate containers (folders, labels, mailboxes).
    ///
    /// A multi-namespace provider that cannot enumerate one namespace
    /// (an unreachable shared account, a revoked grant) lists the
    /// namespaces it can and records the rest on
    /// [`ContainerList::skipped_scopes`] with their classified errors,
    /// rather than failing the whole enumeration or silently omitting
    /// them. `Err(_)` means the enumeration itself failed.
    #[admission(ContainersList)]
    fn containers_list(&self) -> AccountFuture<Result<ContainerList, AccountError>>;

    /// Create a new container of the given `kind` with `name` under
    /// `parent`. Returns the engine-facing id when the server identified the
    /// new container; see [`crate::Created`].
    ///
    /// `style` carries an optional initial color. Only Gmail honors it
    /// (labels are colorable); folder-shaped protocols with no color
    /// concept accept and ignore it.
    ///
    /// Contract: protocols that do not support nesting return
    /// `Err(AccountErrorKind::Unsupported)` when `parent` is `Some`.
    #[admission(ContainerCreate)]
    fn container_create(
        &self,
        kind: ContainerKind,
        name: String,
        parent: Option<ContainerId>,
        style: Option<ContainerStyle>,
    ) -> AccountFuture<Result<crate::Created<ContainerId>, AccountError>>;

    /// Rename a container.
    ///
    /// `style`, when `Some`, also recolors the container in the same
    /// call (a Gmail label recolor). Folder-shaped protocols with no
    /// color concept accept and ignore it.
    #[admission(ContainerRename)]
    fn container_rename(
        &self,
        container: ContainerId,
        name: String,
        style: Option<ContainerStyle>,
    ) -> AccountFuture<Result<(), AccountError>>;

    /// Move a container under a new parent. Folder-kind only;
    /// label-kind containers return `Err(AccountErrorKind::Unsupported)`.
    #[admission(ContainerMove)]
    fn container_move(
        &self,
        container: ContainerId,
        new_parent: Option<ContainerId>,
    ) -> AccountFuture<Result<(), AccountError>>;

    /// Delete a container. Contract: a non-empty container either
    /// fails or moves contents to Trash; protocols MUST NOT silently
    /// drop messages.
    #[admission(ContainerDelete)]
    fn container_delete(&self, container: ContainerId) -> AccountFuture<Result<(), AccountError>>;

    // ------------------------------------------------------------
    // Settings primitives (S1-W1)
    // ------------------------------------------------------------

    /// List all sending identities on this account.
    #[admission(IdentitiesList)]
    fn identities_list(&self) -> AccountFuture<Result<Vec<Identity>, AccountError>>;

    /// Update one identity. `patch` is partial; only `Some` fields
    /// are applied.
    #[admission(IdentityUpdate)]
    fn identity_update(
        &self,
        identity: IdentityId,
        patch: IdentityPatch,
    ) -> AccountFuture<Result<(), AccountError>>;

    /// Read the vacation responder config, when supported.
    #[admission(VacationGet)]
    fn vacation_get(&self) -> AccountFuture<Result<Option<VacationConfig>, AccountError>>;

    /// Replace the vacation responder config.
    #[admission(VacationSet)]
    fn vacation_set(&self, config: VacationConfig) -> AccountFuture<Result<(), AccountError>>;

    /// Read the storage quota readout, when supported.
    #[admission(QuotaGet)]
    fn quota_get(&self) -> AccountFuture<Result<Option<QuotaInfo>, AccountError>>;

    // ------------------------------------------------------------
    // Server-side filter primitives (S2-W1)
    //
    // Accounts advertise the supported model through
    // `capabilities().filter_rule_shape` and per-method support
    // through `capabilities().pim_methods`.
    // ------------------------------------------------------------

    /// List server-side filter rules or scripts.
    #[admission(FiltersList)]
    fn filters_list(&self) -> AccountFuture<Result<Vec<ServerFilter>, AccountError>>;

    /// Create a server-side filter rule or script. An acknowledged create is
    /// `Ok` even when the server did not identify it; see [`crate::Created`].
    #[admission(FilterCreate)]
    fn filter_create(
        &self,
        filter: ServerFilterCreate,
    ) -> AccountFuture<Result<crate::Created<ServerFilterId>, AccountError>>;

    /// Update a server-side filter rule or script. `Ok` means the server
    /// stored the edit; what did not go to plan after that (a server
    /// advisory, an activation change that did not complete) rides on the
    /// [`crate::Updated`] as warnings.
    #[admission(FilterUpdate)]
    fn filter_update(
        &self,
        filter: ServerFilterId,
        patch: ServerFilterPatch,
    ) -> AccountFuture<Result<crate::Updated, AccountError>>;

    /// Delete a server-side filter rule or script.
    #[admission(FilterDelete)]
    fn filter_delete(&self, filter: ServerFilterId) -> AccountFuture<Result<(), AccountError>>;

    /// Validate a server-side filter payload without storing it.
    #[admission(FilterValidate)]
    fn filter_validate(
        &self,
        filter: ServerFilterCreate,
    ) -> AccountFuture<Result<FilterValidation, AccountError>>;

    // ------------------------------------------------------------
    // Contact primitives (S3-W1)
    //
    // Providers advertise support through
    // `capabilities().pim_methods`. Accounts without a native or
    // configured contacts backend return `Err(Unsupported)`.
    // ------------------------------------------------------------

    /// List address books or contact folders.
    #[admission(AddressBooksList)]
    fn address_books_list(&self) -> AccountFuture<Result<Vec<AddressBook>, AccountError>>;

    /// List contacts, optionally scoped to one address book. Pagination
    /// cursor bytes are provider-owned and should be passed back from
    /// the previous `Page::next_cursor`.
    #[admission(ContactsList)]
    fn contacts_list(
        &self,
        address_book: Option<AddressBookId>,
        page_cursor: Option<crate::PageCursor>,
    ) -> AccountFuture<Result<Page<ContactCard>, AccountError>>;

    /// Fetch one contact card by engine-facing id.
    #[admission(ContactGet)]
    fn contact_get(&self, contact: ContactId) -> AccountFuture<Result<ContactCard, AccountError>>;

    /// Create one contact card. An acknowledged create is `Ok` even when the
    /// server did not identify the card; see [`crate::Created`].
    #[admission(ContactCreate)]
    fn contact_create(
        &self,
        contact: ContactCreate,
    ) -> AccountFuture<Result<crate::Created<ContactId>, AccountError>>;

    /// Preview a create without writing: runs exactly the destination routing
    /// and payload preparation `contact_create` runs before any I/O, and
    /// returns the same refusal it would for the same payload and account
    /// state (an ineligible destination first, then
    /// `AccountError::field_violations` naming every part the destination
    /// cannot store at its submitted position). It sends no request and
    /// persists nothing. `Ok` means only that local preparation passes: the
    /// transport and the server may still refuse the real create, and it
    /// reserves nothing. A copy flow shows the user what would be dropped
    /// before creating anything. Gated by the same capability as
    /// `contact_create`.
    #[admission(ContactCreate)]
    fn contact_create_preflight(
        &self,
        contact: ContactCreate,
    ) -> AccountFuture<Result<(), AccountError>>;

    /// Partially update one contact card. A stored update returns the
    /// contact's id afterwards, which a move or a provider-side relink can
    /// change; see [`crate::ContactUpdated`].
    #[admission(ContactUpdate)]
    fn contact_update(
        &self,
        contact: ContactId,
        patch: ContactPatch,
    ) -> AccountFuture<Result<crate::ContactUpdated, AccountError>>;

    /// Delete one contact card.
    #[admission(ContactDelete)]
    fn contact_delete(&self, contact: ContactId) -> AccountFuture<Result<(), AccountError>>;

    /// Delete with an optional caller version. A supplied version must be
    /// enforced or refused before I/O; it must never become a blind delete.
    /// With no version, delegates to the ordinary delete door.
    #[admission(ContactDelete)]
    fn contact_delete_if_version(
        &self,
        contact: ContactId,
        expected_version: Option<crate::mutation::ServerVersion>,
    ) -> AccountFuture<Result<(), AccountError>> {
        if expected_version.is_some() {
            let error = AccountError::unsupported(AccountOperation::ContactDelete, self.protocol());
            return Box::pin(async move { Err(error) });
        }
        self.contact_delete(contact)
    }

    /// Provider-side contact search.
    #[admission(ContactSearch)]
    fn contact_search(
        &self,
        request: ContactSearchRequest,
    ) -> AccountFuture<Result<Page<ContactCard>, AccountError>>;

    /// Search the organization directory (Global Address List). The directory
    /// is the org-wide, read-only address corpus - distinct from the per-account
    /// address books `contact_search` serves. When `directory_enumerate` is true,
    /// an empty `query` enumerates the directory (page through
    /// `Page::next_cursor` to exhaust it); a non-empty
    /// `query` is a provider-side lookup. `limit` caps the page; `page_cursor`
    /// resumes from a prior `Page::next_cursor`.
    ///
    /// Gated by `capabilities().pim_methods.directory_search` for non-empty
    /// lookups. An empty query without `directory_enumerate` returns classified
    /// `Unsupported(DirectorySearch)`. Accounts without directory support return
    /// Unsupported before validating a cursor or performing I/O. A provider
    /// without paging rejects a supplied cursor locally. Terminal results may
    /// still be incomplete: inspect `Page::truncated` and the failure lanes.
    #[admission(DirectorySearch)]
    fn directory_search(
        &self,
        query: String,
        limit: Option<u32>,
        page_cursor: Option<crate::PageCursor>,
    ) -> AccountFuture<Result<Page<DirectoryCard>, AccountError>>;

    /// List the mail-enabled organization-directory groups the
    /// authenticated mailbox belongs to (Microsoft 365 groups,
    /// distribution lists, mail-enabled security groups). Read-only, like
    /// `directory_search`; mail-disabled groups are dropped at the
    /// provider boundary. `page_cursor` resumes from a prior
    /// `Page::next_cursor`.
    ///
    /// Gated by `capabilities().pim_methods.directory_groups_list`.
    /// Accounts without a directory-group surface leave the flag `false`
    /// and return `Unsupported(DirectoryGroupsList)`. A supporting
    /// protocol on a tenant without directory-group read consent fails
    /// with a `NoPermission` error at call time.
    #[admission(DirectoryGroupsList)]
    fn directory_groups_list(
        &self,
        page_cursor: Option<crate::PageCursor>,
    ) -> AccountFuture<Result<Page<DirectoryGroup>, AccountError>>;

    /// Expand one directory group to its user members. Expansion is
    /// transitive and provider-side: nested groups are flattened to
    /// their users and never appear as members. Members without a
    /// resolvable email address are dropped. `page_cursor` resumes from
    /// a prior `Page::next_cursor`.
    ///
    /// Gated by `capabilities().pim_methods.directory_group_expand`,
    /// with the same consent caveat as `directory_groups_list`.
    #[admission(DirectoryGroupExpand)]
    fn directory_group_expand(
        &self,
        group: DirectoryGroupId,
        page_cursor: Option<crate::PageCursor>,
    ) -> AccountFuture<Result<Page<DirectoryGroupMember>, AccountError>>;

    // ------------------------------------------------------------
    // Calendar primitives (S4-W1)
    //
    // Providers advertise support through
    // `capabilities().pim_methods`. Accounts without a native or
    // configured calendar backend return `Err(Unsupported)`.
    // ------------------------------------------------------------

    /// List calendars exposed by this account.
    #[admission(CalendarsList)]
    fn calendars_list(&self) -> AccountFuture<Result<Vec<Calendar>, AccountError>>;

    /// List events in a provider-side time range.
    #[admission(EventsInRange)]
    fn events_in_range(
        &self,
        range: EventRange,
    ) -> AccountFuture<Result<Page<CalendarEvent>, AccountError>>;

    /// Fetch one event by engine-facing id.
    #[admission(EventGet)]
    fn event_get(&self, event: EventId) -> AccountFuture<Result<CalendarEvent, AccountError>>;

    /// Create one event. An acknowledged create is `Ok` even when the server
    /// did not identify the event; see [`crate::Created`].
    #[admission(EventCreate)]
    fn event_create(
        &self,
        event: EventCreate,
    ) -> AccountFuture<Result<crate::Created<EventId>, AccountError>>;

    /// Partially update one event. Adopt the id returned by
    /// [`crate::EventUpdated`] before addressing the event again. A stored
    /// update with no usable id is still a success with a warning.
    #[admission(EventUpdate)]
    fn event_update(
        &self,
        event: EventId,
        patch: EventPatch,
    ) -> AccountFuture<Result<crate::EventUpdated, AccountError>>;

    /// Delete one event.
    #[admission(EventDelete)]
    fn event_delete(&self, event: EventId) -> AccountFuture<Result<(), AccountError>>;

    /// Delete with an optional caller version. A supplied version must be
    /// enforced or refused before I/O; it must never become a blind delete.
    /// With no version, delegates to the ordinary delete door.
    #[admission(EventDelete)]
    fn event_delete_if_version(
        &self,
        event: EventId,
        expected_version: Option<crate::mutation::ServerVersion>,
    ) -> AccountFuture<Result<(), AccountError>> {
        if expected_version.is_some() {
            let error = AccountError::unsupported(AccountOperation::EventDelete, self.protocol());
            return Box::pin(async move { Err(error) });
        }
        self.event_delete(event)
    }

    /// Update the authenticated user's RSVP status for one event.
    #[admission(EventRsvp)]
    fn event_rsvp(
        &self,
        event: EventId,
        status: RsvpStatus,
    ) -> AccountFuture<Result<(), AccountError>>;

    /// Respond with a caller version, enforced atomically or refused before I/O.
    #[admission(EventRsvp)]
    fn event_rsvp_if_version(
        &self,
        event: EventId,
        status: RsvpStatus,
        expected_version: Option<crate::ServerVersion>,
    ) -> AccountFuture<Result<(), AccountError>> {
        if expected_version.is_some() {
            let protocol = self.protocol();
            return Box::pin(async move {
                Err(AccountError::unsupported(
                    AccountOperation::EventRsvp,
                    protocol,
                ))
            });
        }
        self.event_rsvp(event, status)
    }

    /// Provider-side event search.
    #[admission(EventSearch)]
    fn event_search(
        &self,
        request: EventSearchRequest,
    ) -> AccountFuture<Result<Page<CalendarEvent>, AccountError>>;

    // ------------------------------------------------------------
    // Threading + hydration primitives (S1-W1)
    // ------------------------------------------------------------

    /// Hydrate every message in a thread. JMAP `Thread/get` +
    /// `Email/get`; IMAP `THREAD REFERENCES` + per-message FETCH;
    /// Gmail `threads.get`; Graph conversation API.
    #[admission(HydrateThread)]
    fn thread_hydrate(
        &self,
        thread: ThreadId,
    ) -> AccountFuture<Result<ThreadHydration, AccountError>>;

    /// Hydrate one message at a specific projection level.
    #[admission(HydrateMessage)]
    fn message_hydrate(
        &self,
        message: ObjectId,
        projection: HydrationProjection,
    ) -> AccountFuture<Result<Message, AccountError>>;

    // Provider-owned composite doors retain overrides and their static futures.
    // Shared mail policy lives in the AccountConveniences extension.

    /// Move a thread between containers. `source` is the container
    /// being moved out of (`None` when the consumer is not tracking
    /// a source container, e.g. unifying a flat label-rendering UI).
    ///
    /// Default impl returns `Err(AccountErrorKind::Unsupported)`; protocol
    /// crates override with `add_to_container(target)` followed by
    /// `remove_from_container(source)`. Order: add-then-remove so a
    /// failure on the second step leaves the message in both
    /// containers (recoverable) rather than neither (lost).
    #[admission(MoveThread)]
    fn move_thread_provider(
        &self,
        _thread: ThreadId,
        _target: ContainerId,
        _source: Option<ContainerId>,
    ) -> AccountFuture<Result<(), AccountError>> {
        crate::conveniences::unsupported(self, AccountOperation::MoveThread)
    }

    /// Contact autocomplete convenience for recipient and attendee
    /// pickers. Default implementation returns the first page of
    /// `contact_search`.
    #[admission(ContactAutocomplete)]
    fn contact_autocomplete_provider(
        &self,
        query: String,
        limit: u32,
    ) -> AccountFuture<Result<Vec<ContactCard>, AccountError>> {
        crate::conveniences::default_contact_autocomplete(self, query, limit)
    }

    /// Event autocomplete convenience for calendar search boxes.
    /// Default implementation returns the first page of `event_search`.
    #[admission(EventAutocomplete)]
    fn event_autocomplete_provider(
        &self,
        query: String,
        limit: u32,
    ) -> AccountFuture<Result<Vec<CalendarEvent>, AccountError>> {
        crate::conveniences::default_event_autocomplete(self, query, limit)
    }

    /// Move a thread to Trash, or delete-permanently if already in
    /// Trash.
    ///
    /// Default impl returns `Err(Unsupported)`. The wire-level
    /// dispatch ("trash if elsewhere; expunge if in Trash") needs
    /// to read the current container set, which is a chained call;
    /// the default impl cannot perform a chained call without
    /// borrowing `&self` across the await boundary into a `'static`
    /// future. Protocol crates ship this convenience using their
    /// own `Arc<Self>`-shaped handle.
    #[admission(DeleteThread)]
    fn delete_thread_provider(
        &self,
        _thread: ThreadId,
        _current: Option<ContainerId>,
    ) -> AccountFuture<Result<(), AccountError>> {
        crate::conveniences::unsupported(self, AccountOperation::DeleteThread)
    }

    /// Graceful local-handle teardown. IMAP `LOGOUT` + pool drain,
    /// JMAP WebSocket close, Graph subscription stream end, local
    /// worker shutdown. Idempotent: takes `&self` so it composes
    /// with `Arc<dyn Account>` and is safe to call more than once.
    ///
    /// Does NOT destroy durable server-side push subscriptions; those
    /// go through `push_unsubscribe` explicitly.
    ///
    /// Post-close contract, owned by [`crate::ClosingAccount`] rather than by
    /// each provider: a user who removed an account expects its work to stop.
    /// Every future or stream first polled after `close` is CALLED refuses
    /// with `AccountClosed` before reaching the provider; work admitted before
    /// that keeps the provider's own result for futures, bulk mutations and
    /// push cleanup. Admitted read streams terminate with `AccountClosed`
    /// without completion when close wins their next poll. Synchronous accessors
    /// and cursor classification (`inventory_resume_stream`'s `Some`/`None`
    /// answer) stay live. See the `closing` module for the full statement.
    ///
    /// Providers also stop every registered bulk submission at close. The same
    /// admission gate orders close and per-submission stop against dispatch.
    ///
    /// Provider contract for completion: every awaited `close` observes the
    /// completion of the provider's shutdown attempt, within that provider's
    /// documented cancellation, timeout and late-work limits. A concurrent or
    /// repeated caller never bypasses cleanup still pending merely because
    /// another caller owns its wait: an enterprise client that exits after
    /// awaiting any close expects teardown to be over, not still running.
    #[admission(close)]
    fn close(&self) -> AccountFuture<Result<(), AccountError>>;
}

/// Engine-facing factory.
///
/// Consumers register one per account so the engine can perform
/// reopen cycles (capability change, transport reset) without
/// knowing protocol config. The engine owns the current open
/// `Arc<dyn Account>` and calls `open(account_id)` when it needs a
/// fresh one. The engine-minted `AccountId` is threaded through so
/// the protocol crate can attach to `bifrost-net` / `MeterSink` /
/// trace correlation under the right key on every reopen.
pub trait AccountFactory: Send + Sync + 'static {
    /// Open the account with the engine's identifier for it.
    ///
    /// The `AccountId` is the engine-minted handle the consumer
    /// passed to `SyncEngine::attach`. Protocol crates that wire
    /// `bifrost-net` (JMAP, Gmail, Graph), drive a `MeterSink`
    /// (IMAP, SMTP), or correlate logs to a per-account trace use
    /// it as the registration key. On reopen the engine calls
    /// `open` with the same id so attached resources can be
    /// re-registered against the same key.
    ///
    /// `Err(_)` means the account did not open: the primary surface
    /// is unavailable. A failure confined to an independently
    /// quarantinable part of the surface - a foreign (shared /
    /// delegate) namespace whose open-time probe failed - must NOT
    /// take that arm: the primary opens, the degraded part is left
    /// out of the handle's surface, and the omission is recorded on
    /// [`OpenedAccount::skipped_scopes`] with its classified error.
    ///
    /// The returned future may be dropped before it completes: the engine
    /// abandons an open that outlasts its reopen step budget or races a
    /// detach. Dropping it abandons the open. Resources it started and never
    /// returned in an `OpenedAccount` must retire on their own (a connection
    /// driver releasing its own session permit is fine), and nothing that
    /// survives the drop may publish or remove per-account factory state for
    /// `account_id` afterwards; such state is only written from within the
    /// future itself, so a later [`forget_account`](Self::forget_account)
    /// sees everything an abandoned open recorded.
    fn open(&self, account_id: AccountId) -> AccountFuture<Result<OpenedAccount, AccountError>>;

    /// Release state this factory retains for `account_id` across opens,
    /// because the account is being removed for good.
    ///
    /// Factories may keep per-account knowledge that outlives any one opened
    /// handle (JMAP remembers methods a server refused despite advertising
    /// them, so restarts converge instead of looping). Detach and reopen keep
    /// that knowledge: a reconnecting user keeps what was learned. Removal is
    /// the one point at which it is dropped, and `SyncEngine::remove_account`
    /// calls this after the account's teardown, once no reopen of it is in
    /// flight. A consumer calling it directly (after a plain detach, or for
    /// an account whose attach failed) must likewise ensure no `open` of the
    /// same id is outstanding or can start; a detach returning is not that
    /// signal, since a reopen that overran its budget may still be running.
    ///
    /// Must be idempotent, synchronous and cheap. The default does nothing,
    /// which is right for a factory that retains no per-account state.
    fn forget_account(&self, account_id: &AccountId) {
        let _ = account_id;
    }
}

/// The result of a successful [`AccountFactory::open`].
///
/// `account` is the live handle. `skipped_scopes` names the parts of
/// the account's potential surface that open discovered but could not
/// bring up and therefore left out of this handle - a shared JMAP
/// account whose seeding probe hit a 503 after retries, a delegate
/// grant the server now refuses. Each entry carries the classified
/// `AccountError`, so a consumer can tell a transient outage (a
/// reopen rediscovers the namespace) from a revoked grant, and can
/// surface either instead of learning about it from a support ticket.
///
/// The lane exists because neither of the alternative shapes is
/// acceptable: failing the whole open blocks the user's primary mail
/// on someone else's shared mailbox being down, and skipping silently
/// erases the share for the session with no signal anywhere.
///
/// Like `Page`, deliberately not `#[non_exhaustive]`: every factory
/// constructs it directly, so a future lane must break every
/// constructor and each protocol answers the new question instead of
/// silently defaulting it.
#[derive(Clone)]
pub struct OpenedAccount {
    /// The live account handle.
    pub account: Arc<dyn Account>,
    /// Parts of the account surface open skipped instead of bringing
    /// up, with their classified failures. Empty when the whole
    /// discovered surface opened.
    pub skipped_scopes: Vec<SkippedScope>,
}

impl OpenedAccount {
    /// An open with nothing skipped: the whole discovered surface is
    /// live on `account`.
    #[must_use]
    pub fn complete(account: Arc<dyn Account>) -> Self {
        Self {
            account,
            skipped_scopes: Vec::new(),
        }
    }
}

impl std::fmt::Debug for OpenedAccount {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpenedAccount")
            .field("account", &"Arc<dyn Account>")
            .field("skipped_scopes", &self.skipped_scopes)
            .finish()
    }
}

#[cfg(test)]
mod push_subscription_tests {
    use super::*;
    use crate::error::{
        AccountErrorBuilder, AccountErrorKind, BatchOutcome, BatchOutcomeBuilder, PrimaryCause,
        RequestCause, SubmissionIndex,
    };

    #[test]
    fn inventory_refusal_preserves_explicit_protocol_without_claiming_completion() {
        use futures::{FutureExt, StreamExt};

        for protocol in [
            crate::Protocol::CalDav,
            crate::Protocol::CardDav,
            crate::Protocol::Unknown,
        ] {
            let events = unsupported_inventory_stream(AccountOperation::SyncInventory, protocol)
                .collect::<Vec<_>>()
                .now_or_never()
                .expect("a local refusal is immediately ready");
            let [InventoryEvent::Terminated(error)] = events.as_slice() else {
                panic!("a refusal must terminate without a completeness claim");
            };
            assert_eq!(error.protocol(), Some(protocol));
            assert_eq!(
                error.kind(),
                &AccountErrorKind::Unsupported(AccountOperation::SyncInventory)
            );
        }
    }

    fn outcomes_with_success() -> BatchOutcome<CursorScope, crate::SubmissionIndex> {
        let item = SubmissionIndex(0);
        let mut builder = BatchOutcomeBuilder::new();
        builder.push_succeeded(item, CursorScope::Account);
        builder.finalize(&[item]).expect("complete outcomes")
    }

    fn outcomes_with_failure() -> BatchOutcome<CursorScope, crate::SubmissionIndex> {
        let operation = AccountOperation::PushSubscribe;
        let error = AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::Unsupported {
            operation,
        }))
        .try_build()
        .expect("valid unsupported error");
        let item = SubmissionIndex(0);
        let mut builder = BatchOutcomeBuilder::new();
        builder.push_failed(item, error);
        builder.finalize(&[item]).expect("complete outcomes")
    }

    fn empty_outcomes() -> BatchOutcome<CursorScope, crate::SubmissionIndex> {
        BatchOutcomeBuilder::new()
            .finalize(&[])
            .expect("empty outcomes")
    }

    #[test]
    fn new_rejects_mismatched_handle_and_success_lanes() {
        let with_handle = PushSubscription::new(
            Some(SubscriptionHandle("handle".to_string())),
            empty_outcomes(),
        );
        assert_eq!(
            with_handle.unwrap_err(),
            PushSubscriptionBuildError::HandleWithoutSucceededScopes
        );

        let without_handle = PushSubscription::new(None, outcomes_with_success());
        assert_eq!(
            without_handle.unwrap_err(),
            PushSubscriptionBuildError::SucceededScopesWithoutHandle
        );
    }

    #[test]
    fn new_accepts_a_handleless_all_failed_outcome() {
        let result = PushSubscription::new(None, outcomes_with_failure());
        assert!(result.is_ok());
    }

    #[test]
    fn all_succeeded_rejects_an_empty_scope_list() {
        let result = PushSubscription::all_succeeded(SubscriptionHandle("handle".to_string()), &[]);
        assert_eq!(
            result.unwrap_err(),
            PushSubscriptionBuildError::HandleWithoutSucceededScopes
        );
    }
}
