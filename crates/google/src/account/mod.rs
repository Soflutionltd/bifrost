mod blobs;
mod calendar;
mod capabilities;
#[cfg(test)]
mod capability_contract_tests;
mod changes;
mod cloud;
mod contacts;
mod created;
mod cursor;
pub(crate) mod error;
mod filters;
mod flags;
mod inventory;
mod mailbox;
mod mutation;
pub(crate) mod page_cursor;
mod pim;
mod push;
mod query;
mod scopes;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use bifrost_types::{
    Account, AccountCapabilities, AccountError, AccountFactory, AccountFuture, AccountId,
    AccountOperation, AccountStream, AddressBook, AddressBookId, AttachmentHandle, BlobHandle,
    ByteRange, Calendar, CalendarEvent, Change, ChangeCursor, CloudUploadMeta, ContactCard,
    ContactCreate, ContactId, ContactPatch, ContactSearchRequest, ContainerId, ContainerKind,
    ContainerList, CostClass, CursorDescriptor, CursorEstablishment, CursorScope, DirectoryCard,
    DirectoryGroup, DirectoryGroupId, DirectoryGroupMember, DraftHandle, DraftPatch, EventCreate,
    EventId, EventPatch, EventRange, EventSearchRequest, FilterValidation, FlagOp,
    HostedAttachment, HydratedObject, HydrationProjection, Identity, IdentityId, IdentityPatch,
    Importance, InventoryEvent, ItemOutcome, MembershipScope, Message, MutationTarget, ObjectId,
    OpaqueChangeState, OpenedAccount, Page, Priority, Projection, QuotaInfo, RsvpStatus,
    ScopeLifecycleEvent, SearchRequest, SendReceipt, SendRequest, ServerFilter, ServerFilterCreate,
    ServerFilterId, ServerFilterPatch, SubscriptionHandle, SyncEvent, SyncStrategy,
    ThreadHydration, ThreadId, VacationConfig,
};
use bytes::Bytes;
use futures::StreamExt;
use tokio_util::sync::CancellationToken;

use bifrost_net::TokenSource;

use crate::client::GmailClient;
use crate::types::GmailProfile;

pub use push::PubSubConfig;

use self::capabilities::gmail_capabilities;
use self::cursor::{
    GmailChangeState, cursor_from_state, decode_gmail_state_for_profile, encode_gmail_state,
};
use self::push::PubSubControl;
use self::scopes::{ScopeCache, ScopeCacheState, ScopeSnapshot};

fn non_empty<T>(iter: impl Iterator<Item = T>) -> Option<Vec<T>> {
    let values = iter.collect::<Vec<_>>();
    (!values.is_empty()).then_some(values)
}

/// Factory for opening Google accounts through the shared `Account` API.
pub struct GoogleAccountFactory {
    client: Arc<GmailClient>,
    pubsub: Option<PubSubConfig>,
}

impl GoogleAccountFactory {
    /// Group Gmail quota holds by the quota-consuming Cloud project.
    /// Use the canonical project NUMBER consistently across every factory.
    /// This identity does not send a billing or quota-project header.
    ///
    /// # Errors
    /// Rejects an empty or whitespace-only identity.
    pub fn with_quota_project(mut self, id: impl Into<String>) -> Result<Self, AccountError> {
        let id = id.into();
        if id.trim().is_empty() {
            return Err(error::into_account_error(
                crate::Error::invalid_request(
                    AccountOperation::Discover,
                    "quota project must not be empty",
                ),
                error::GmailErrorContext::open(),
            ));
        }
        self.client = Arc::new(self.client.with_quota_project(id));
        Ok(self)
    }

    fn from_client(client: GmailClient) -> Self {
        Self {
            client: Arc::new(client),
            pubsub: None,
        }
    }

    /// Construct a factory using the application's shared transport and token source.
    /// Account attachment is deferred until `open` supplies the engine account id.
    #[must_use]
    pub fn from_token_source_with_net(source: Arc<dyn TokenSource>, net: bifrost_net::Net) -> Self {
        Self::from_client(GmailClient::with_api_base_source_and_net(
            crate::client::GMAIL_API_BASE,
            source,
            net,
        ))
    }

    /// Construct a Google factory from a bearer access token.
    #[must_use]
    pub fn from_access_token(access_token: impl Into<String>) -> Self {
        Self::from_client(GmailClient::new(access_token))
    }

    /// Construct a Google factory from a shared token source. ratatoskr
    /// supplies an `Arc<dyn TokenSource>` (typically an `OAuthRefresher`
    /// over its own refresh-token store) so a refreshed-and-persisted
    /// token is read live at every Gmail/People request without reopen.
    #[must_use]
    pub fn from_token_source(source: Arc<dyn TokenSource>) -> Self {
        Self::from_client(GmailClient::with_source(source))
    }

    /// Construct a Google factory from a bearer access token, redirecting
    /// the Gmail API base. Test seam mirroring `bifrost-graph`'s
    /// `GraphClient::with_api_base`: lets a harness point Gmail requests at a
    /// mock endpoint instead of `www.googleapis.com`.
    #[must_use]
    pub fn from_access_token_with_api_base(
        access_token: impl Into<String>,
        api_base: impl Into<String>,
    ) -> Self {
        Self::from_client(GmailClient::with_api_base(api_base, access_token))
    }

    /// Construct a Google factory from a shared token source, redirecting the
    /// Gmail API base. Test seam mirroring `bifrost-graph`'s
    /// `GraphClient::with_source`: combines a live `OAuthRefresher` (or any
    /// `TokenSource`) with a mock Gmail endpoint.
    #[must_use]
    pub fn from_token_source_with_api_base(
        source: Arc<dyn TokenSource>,
        api_base: impl Into<String>,
    ) -> Self {
        Self::from_client(GmailClient::with_api_base_and_source(api_base, source))
    }

    /// Redirect the People/contacts API base for opened accounts. Test seam
    /// mirroring the Gmail-base overrides above, but for the third Google
    /// surface: contacts, `otherContacts`, contact groups, directory search,
    /// contact CRUD, and photo endpoints all live on `people.googleapis.com`
    /// in production, a different host from both the Gmail mail base and the
    /// Calendar base. This override is independent of those two, so a harness
    /// can point People traffic at its mock endpoint while leaving the Gmail
    /// and Calendar bases untouched. Composes with the `from_*_with_api_base`
    /// constructors: build the factory with a redirected Gmail base, then call
    /// this to also redirect People.
    #[must_use]
    pub fn with_people_api_base(self, people_base: impl Into<String>) -> Self {
        Self {
            client: Arc::new(self.client.with_people_base(people_base)),
            pubsub: self.pubsub,
        }
    }

    /// Redirect the Calendar API base for opened accounts. Test seam
    /// completing the set alongside the Gmail-base constructors and
    /// [`Self::with_people_api_base`]: Calendar lives under
    /// `www.googleapis.com/calendar/v3` in production - the same host as the
    /// Gmail mail base but a different path root - so it is configured
    /// independently of both. Composes with the other overrides: build the
    /// factory with a redirected Gmail base, then call this and/or
    /// `with_people_api_base` to redirect the others.
    #[must_use]
    pub fn with_calendar_api_base(self, calendar_base: impl Into<String>) -> Self {
        Self {
            client: Arc::new(self.client.with_calendar_base(calendar_base)),
            pubsub: self.pubsub,
        }
    }

    /// Override the Drive origin, independently of mail, contacts and calendars.
    #[must_use]
    pub fn with_drive_api_base(self, drive_base: impl Into<String>) -> Self {
        Self {
            client: Arc::new(self.client.with_drive_base(drive_base)),
            pubsub: self.pubsub,
        }
    }

    /// Configure Gmail Cloud Pub/Sub watch ownership for opened accounts.
    #[must_use]
    pub fn with_pubsub_config(mut self, config: PubSubConfig) -> Self {
        self.pubsub = Some(config);
        self
    }

    /// Configure an account-wide Gmail Cloud Pub/Sub watch topic.
    #[must_use]
    pub fn with_pubsub_topic(self, topic: impl Into<String>) -> Self {
        self.with_pubsub_config(PubSubConfig::new(topic))
    }
}

impl AccountFactory for GoogleAccountFactory {
    fn open(&self, account_id: AccountId) -> AccountFuture<Result<OpenedAccount, AccountError>> {
        let client = Arc::new(self.client.for_account(account_id));
        let pubsub = self.pubsub.clone();
        Box::pin(async move {
            match GoogleAccount::open(Arc::clone(&client), pubsub).await {
                // Single-namespace account: open probes only the
                // principal's own profile, so nothing can be skipped.
                Ok(account) => Ok(OpenedAccount::complete(
                    bifrost_types::ClosingAccount::wrap(account as Arc<dyn Account>),
                )),
                Err(error) => {
                    client.detach_account();
                    Err(error)
                }
            }
        })
    }
}

struct GoogleAccount {
    client: Arc<GmailClient>,
    capabilities: AccountCapabilities,
    profile: GmailProfile,
    /// The account every caller-owned page cursor is bound to, fixed at open.
    page_owner: page_cursor::PageOwner,
    seed_state: OpaqueChangeState,
    pubsub: Arc<PubSubControl>,
    scope_cache: ScopeCache,
    lifecycle_baseline: scopes::LifecycleBaseline,
    shutdown: CancellationToken,
    bulk_gate: Arc<bifrost_types::BulkAdmissionGate>,
    closed: AtomicBool,
    /// Flipped by the first close's `DetachOnDrop`, so a later `close()`
    /// waits for the first one's teardown instead of answering `Ok` while
    /// `users.stop` is still in flight.
    close_done: Arc<tokio::sync::watch::Sender<bool>>,
}

impl GoogleAccount {
    fn rebaseline_state(&self, cursor: &ChangeCursor) -> Result<GmailChangeState, AccountError> {
        let result = if matches!(cursor.scope, CursorScope::Account) {
            decode_gmail_state_for_profile(&cursor.server_state, &self.profile.email_address)
        } else {
            Err(crate::Error::unsupported(AccountOperation::SyncInventory))
        };
        result.map_err(|error| {
            error::into_account_error(error, error::GmailErrorContext::inventory())
        })
    }

    async fn open(
        client: Arc<GmailClient>,
        pubsub: Option<PubSubConfig>,
    ) -> Result<Arc<Self>, AccountError> {
        let profile = client
            .get_profile()
            .await
            .map_err(|error| error::into_account_error(error, error::GmailErrorContext::open()))?;
        let seed_state = encode_gmail_state(&GmailChangeState::new(
            profile.history_id.0,
            profile.email_address.clone(),
        ));
        let shutdown = CancellationToken::new();
        // Built before `profile` moves into the struct below; the mailbox is
        // the key under which account instances coordinate `users.stop`.
        let pubsub = Arc::new(PubSubControl::new(
            Arc::clone(&client),
            pubsub,
            shutdown.clone(),
            &profile.email_address,
        ));
        let page_owner = page_cursor::PageOwner::new(&client, &profile.email_address);
        Ok(Arc::new(Self {
            client: Arc::clone(&client),
            capabilities: gmail_capabilities(),
            profile,
            page_owner,
            seed_state,
            pubsub,
            scope_cache: Arc::new(ScopeCacheState::new(ScopeSnapshot::empty())),
            lifecycle_baseline: Default::default(),
            shutdown,
            bulk_gate: Arc::default(),
            closed: AtomicBool::new(false),
            close_done: Arc::new(tokio::sync::watch::channel(false).0),
        }))
    }

    fn shutdown_stream<T: Send + 'static>(&self, stream: AccountStream<T>) -> AccountStream<T> {
        shutdown_stream(self.shutdown.clone(), stream)
    }

    fn shutdown_future<T: Send + 'static>(
        &self,
        operation: AccountOperation,
        future: AccountFuture<Result<T, AccountError>>,
    ) -> AccountFuture<Result<T, AccountError>> {
        shutdown_future(self.shutdown.clone(), operation, future)
    }
}

/// End adapter-owned streams as soon as account shutdown is signalled.
/// Dropping the `next()` future also drops any provider request the stream is
/// currently waiting on; read streams do not emit a partial completion.
fn shutdown_stream<T: Send + 'static>(
    shutdown: CancellationToken,
    stream: AccountStream<T>,
) -> AccountStream<T> {
    Box::pin(futures::stream::unfold(
        (stream, shutdown),
        |(mut stream, shutdown)| async move {
            let item = tokio::select! {
                biased;
                () = shutdown.cancelled() => return None,
                item = stream.next() => item,
            };
            item.map(|item| (item, (stream, shutdown)))
        },
    ))
}

/// Race an account future against shutdown at the adapter boundary.
/// Before the inner future is polled, closure is a local refusal. Once it has
/// been polled, the adapter cannot prove that it remained before dispatch, so
/// the error is conservatively marked `InFlight` to protect non-idempotent
/// operations from blind replay. `AccountFuture` exposes neither request
/// progress nor a target continuation; multi-step writes need a richer
/// operation boundary to retain resource-specific recovery scope.
/// Gmail files the Sent copy itself (and ignores `save_to_sent = false`), so a
/// send receipt reports it as provider-managed. Gmail message ids are stable
/// and the sent message carries the SENT label, so the id `messages.send` or
/// `drafts.send` returns addresses the sent message through the message doors.
fn provider_managed(
    send: AccountFuture<Result<ObjectId, AccountError>>,
) -> AccountFuture<Result<SendReceipt, AccountError>> {
    Box::pin(async move {
        let id = send.await?;
        let submission = if id.0.is_empty() {
            // The user expects an acknowledged send to appear sent. Reporting
            // failure here would invite a duplicate send.
            bifrost_types::SubmissionRef::Correlation(bifrost_types::CorrelationToken(
                uuid::Uuid::new_v4().to_string(),
            ))
        } else {
            bifrost_types::SubmissionRef::Message(id)
        };
        Ok(SendReceipt::provider_managed(submission))
    })
}

fn shutdown_future<T: Send + 'static>(
    shutdown: CancellationToken,
    operation: AccountOperation,
    future: AccountFuture<Result<T, AccountError>>,
) -> AccountFuture<Result<T, AccountError>> {
    shutdown_future_with_policy(shutdown, operation, future, None)
}

fn shutdown_future_with_policy<T: Send + 'static>(
    shutdown: CancellationToken,
    operation: AccountOperation,
    mut future: AccountFuture<Result<T, AccountError>>,
    idempotency: Option<bool>,
) -> AccountFuture<Result<T, AccountError>> {
    Box::pin(async move {
        if shutdown.is_cancelled() {
            return Err(account_closed_error(operation));
        }
        tokio::select! {
            biased;
            () = shutdown.cancelled() => Err(shutdown_account_future_error(operation, idempotency)),
            result = &mut future => result,
        }
    })
}

fn shutdown_account_future_error(
    operation: AccountOperation,
    idempotency: Option<bool>,
) -> AccountError {
    use bifrost_types::{AccountErrorBuilder, AttemptCause, Cause, PrimaryCause};

    let builder = AccountErrorBuilder::new(PrimaryCause::Transport(bifrost_types::TransportCause::new(
            bifrost_types::TransportErrorKind::Network,
            Some(bifrost_types::DiagnosticText::support_only(
                "google account closed while an operation future was active; provider outcome may be unknown",
            )),
        )),
    )
    .context(error::GmailErrorContext::base(operation).identity())
    .operation(operation)
    .push_cause(Cause::Attempt(AttemptCause::new(
        bifrost_types::TransmissionState::InFlight,
    )));
    // The operation owns the replay policy: the adapter has no leg progress
    // or continuation identity from which to reconstruct it after cancellation.
    let builder = if let Some(idempotent) = idempotency {
        builder.idempotency_override(idempotent)
    } else {
        builder
    };
    builder
        .try_build()
        .expect("valid shutdown error classification")
}

fn account_closed_error(operation: AccountOperation) -> AccountError {
    AccountError::account_closed(operation, bifrost_types::Protocol::Gmail)
        .into_builder()
        .context(error::GmailErrorContext::base(operation).identity())
        .try_build()
        .expect("valid closed account error classification")
}

/// Runs the transport detach when the close future finishes OR is
/// dropped. Without it a cancelled `close()` would leave the account
/// marked closed while its rate-limiter registration stayed attached with
/// no way to reclaim it short of dropping the account. It also publishes
/// completion to every later `close()`, which waits for it: an enterprise
/// client that shuts down after awaiting any close expects the teardown to
/// be over, not still holding the transport.
struct DetachOnDrop {
    client: Arc<GmailClient>,
    done: Arc<tokio::sync::watch::Sender<bool>>,
}

impl Drop for DetachOnDrop {
    fn drop(&mut self) {
        self.client.detach_account();
        // `send_replace`, not `send`: with no receiver yet, `send` fails and
        // a later subscriber would still read `false`.
        self.done.send_replace(true);
    }
}

impl Drop for GoogleAccount {
    fn drop(&mut self) {
        self.bulk_gate.close();
        self.shutdown.cancel();
        if !self.closed.swap(true, Ordering::AcqRel) {
            self.client.detach_account();
        }
    }
}

impl Account for GoogleAccount {
    fn protocol(&self) -> bifrost_types::Protocol {
        bifrost_types::Protocol::Gmail
    }

    fn throttle_keys(
        &self,
        _account: &AccountId,
        work: bifrost_types::ThrottleWork<'_>,
    ) -> Vec<bifrost_types::ThrottleKey> {
        use bifrost_types::ThrottleWork;
        // Generic object hydration and mutation on Google route only to
        // Gmail. Calendar and People use their typed EventId/ContactId APIs.
        let gmail = match work {
            ThrottleWork::Scope(CursorScope::Account) => true,
            ThrottleWork::Objects(ids) => !ids.is_empty(),
            ThrottleWork::Membership(MembershipScope::Label(_)) => true,
            // `users.watch` goes through the Gmail funnel and is charged to
            // the project, but only a request naming `Account` sends one
            // (every other scope is refused locally).
            ThrottleWork::PushRegistration(scopes) => scopes.contains(&CursorScope::Account),
            _ => false,
        };
        self.client
            .quota_project()
            .filter(|_| gmail)
            .cloned()
            .map(bifrost_types::ThrottleKey::Budget)
            .into_iter()
            .collect()
    }

    fn capabilities(&self) -> &AccountCapabilities {
        &self.capabilities
    }

    fn set_priority(&self, priority: Priority) {
        self.client.account_net().set_priority(priority);
    }

    fn set_bandwidth_cap(&self, bps: Option<bifrost_types::BandwidthCap>) {
        self.client.account_net().set_bandwidth_cap(bps);
    }

    fn describe_cursor(&self, cursor: &ChangeCursor) -> CursorDescriptor {
        let valid =
            decode_gmail_state_for_profile(&cursor.server_state, &self.profile.email_address)
                .is_ok();
        CursorDescriptor {
            cost_class: if valid {
                CostClass::Cheap
            } else {
                CostClass::Expensive
            },
            strategy: if valid {
                SyncStrategy::ServerCursor
            } else {
                SyncStrategy::None
            },
            freshness: valid.then(Instant::now),
        }
    }

    fn discover_cursor_scopes(&self) -> AccountStream<SyncEvent<CursorScope>> {
        scopes::discover_cursor_scopes()
    }

    fn discover_topology(&self) -> AccountStream<SyncEvent<bifrost_types::TopologyDiscovery>> {
        scopes::discover_topology(&self.profile.email_address)
    }

    fn discover_memberships(&self) -> AccountStream<SyncEvent<MembershipScope>> {
        self.shutdown_stream(scopes::discover_memberships(
            Arc::clone(&self.client),
            Arc::clone(&self.scope_cache),
        ))
    }

    fn scope_lifecycle_stream(&self) -> AccountStream<ScopeLifecycleEvent> {
        scopes::scope_lifecycle_stream_with_baseline(
            Arc::clone(&self.client),
            self.shutdown.clone(),
            Arc::clone(&self.lifecycle_baseline),
            Arc::clone(&self.scope_cache),
        )
    }

    fn establish_initial_cursor(
        &self,
        scope: CursorScope,
    ) -> AccountFuture<Result<CursorEstablishment, AccountError>> {
        let seed = self.seed_state.clone();
        Box::pin(async move {
            if !matches!(scope, CursorScope::Account) {
                return Err(error::into_account_error(
                    crate::error::Error::unsupported(AccountOperation::EstablishCursor),
                    error::GmailErrorContext::establish_cursor(),
                ));
            }
            Ok(CursorEstablishment::Ready(cursor_from_state(seed)))
        })
    }

    fn inventory_stream(&self, scope: CursorScope) -> AccountStream<InventoryEvent> {
        // Emits real coverage: object-attributable permanent hydration
        // failures become obligations; stream-level recovery errors terminate
        // without claiming coverage for the unfinished page.
        inventory::inventory_stream_cancellable(
            Arc::clone(&self.client),
            Arc::clone(&self.scope_cache),
            scope,
            self.shutdown.clone(),
        )
    }

    fn rebaseline_domain(
        &self,
        cursor: &ChangeCursor,
    ) -> Result<bifrost_types::RebaselineDomain, AccountError> {
        self.rebaseline_state(cursor)?;
        Ok(bifrost_types::RebaselineDomain::AccountType {
            ty: bifrost_types::ObjectType::Email,
            authoritative_memberships: true,
        })
    }

    fn rebaseline_stream(&self, cursor: &ChangeCursor) -> AccountStream<InventoryEvent> {
        match self.rebaseline_state(cursor) {
            Ok(installed) => inventory::rebaseline_stream(
                Arc::clone(&self.client),
                Arc::clone(&self.scope_cache),
                self.shutdown.clone(),
                installed,
            ),
            Err(error) => Box::pin(futures::stream::iter([InventoryEvent::Terminated(error)])),
        }
    }

    fn repair_inventory(
        &self,
        requests: AccountStream<bifrost_types::InventoryRepairRequest>,
    ) -> AccountStream<bifrost_types::InventoryRepairEvent> {
        self.shutdown_stream(inventory::repair_inventory(
            Arc::clone(&self.client),
            Arc::clone(&self.scope_cache),
            requests,
        ))
    }

    fn flag_target(
        &self,
        _target: &ObjectId,
        observed: &bifrost_types::FlagSet,
        op: &bifrost_types::FlagOp,
    ) -> bifrost_types::FlagTargetState {
        // Clones the label vocabulary per observed id; accepted, see
        // reference/google/mail.md, "Flag observation and reassertion".
        flags::gmail_flag_target(&scopes::snapshot(&self.scope_cache), observed, op)
    }

    fn get_stream(
        &self,
        ids: AccountStream<ObjectId>,
        projection: Projection,
    ) -> AccountStream<SyncEvent<ItemOutcome<HydratedObject>>> {
        inventory::get_stream_cancellable(
            Arc::clone(&self.client),
            Arc::clone(&self.scope_cache),
            ids,
            projection,
            self.shutdown.clone(),
        )
    }

    fn changes_stream(&self, cursor: ChangeCursor) -> AccountStream<SyncEvent<Change>> {
        changes::changes_stream_cancellable(
            Arc::clone(&self.client),
            self.profile.clone(),
            cursor,
            self.shutdown.clone(),
        )
    }

    fn push_subscribe(
        &self,
        scopes: &[CursorScope],
    ) -> AccountFuture<Result<bifrost_types::PushSubscription, AccountError>> {
        push::push_subscribe(Arc::clone(&self.pubsub), scopes.to_vec())
    }

    fn push_unsubscribe(
        &self,
        handle: SubscriptionHandle,
    ) -> AccountFuture<Result<(), AccountError>> {
        push::push_unsubscribe(Arc::clone(&self.pubsub), handle)
    }

    fn push_lanes(&self) -> Vec<bifrost_types::PushLaneSpec> {
        self.pubsub.lanes()
    }
    fn push_stream(
        &self,
        lane: bifrost_types::PushLane,
        stop: bifrost_types::SessionStop,
        gate: bifrost_types::PushGate,
    ) -> AccountStream<bifrost_types::PushSessionEvent> {
        push::push_stream(Arc::clone(&self.pubsub), lane, stop, gate)
    }

    fn open_blob(&self, handle: BlobHandle) -> AccountStream<SyncEvent<Bytes>> {
        self.shutdown_stream(blobs::open_blob(Arc::clone(&self.client), handle))
    }

    fn open_blob_range(
        &self,
        handle: BlobHandle,
        range: ByteRange,
    ) -> AccountStream<SyncEvent<Bytes>> {
        self.shutdown_stream(blobs::open_blob_range(
            Arc::clone(&self.client),
            handle,
            range,
        ))
    }

    fn open_raw_rfc822(&self, message: ObjectId) -> AccountStream<SyncEvent<Bytes>> {
        self.shutdown_stream(blobs::open_raw_rfc822(Arc::clone(&self.client), message))
    }

    fn bulk_set_flags(
        &self,
        targets: AccountStream<ObjectId>,
        stop: bifrost_types::BulkStop,
        op: FlagOp,
    ) -> bifrost_types::BulkMutationStream {
        mutation::bulk_set_flags_with_stop(
            Arc::clone(&self.client),
            Arc::clone(&self.scope_cache),
            targets,
            op,
            stop,
            Arc::clone(&self.bulk_gate),
        )
    }

    fn bulk_move(
        &self,
        targets: AccountStream<ObjectId>,
        stop: bifrost_types::BulkStop,
        destination: MembershipScope,
    ) -> bifrost_types::BulkMutationStream {
        mutation::bulk_move_with_stop(
            Arc::clone(&self.client),
            Arc::clone(&self.scope_cache),
            targets,
            destination,
            None,
            stop,
            Arc::clone(&self.bulk_gate),
        )
    }

    // Account: Gmail is the reason `bulk_move_from` exists. `batchModify`
    // carries `addLabelIds` and `removeLabelIds` in one request, so the
    // source detach costs nothing extra here - whereas without it a
    // consumer has to issue one `remove_from_container` per message.
    fn bulk_move_from(
        &self,
        targets: AccountStream<ObjectId>,
        stop: bifrost_types::BulkStop,
        destination: MembershipScope,
        source: Option<MembershipScope>,
    ) -> bifrost_types::BulkMutationStream {
        mutation::bulk_move_with_stop(
            Arc::clone(&self.client),
            Arc::clone(&self.scope_cache),
            targets,
            destination,
            source,
            stop,
            Arc::clone(&self.bulk_gate),
        )
    }

    fn bulk_destroy(
        &self,
        targets: AccountStream<ObjectId>,
        stop: bifrost_types::BulkStop,
    ) -> bifrost_types::BulkMutationStream {
        mutation::bulk_destroy_with_stop(
            Arc::clone(&self.client),
            Arc::clone(&self.scope_cache),
            targets,
            stop,
            Arc::clone(&self.bulk_gate),
        )
    }

    fn add_to_container(
        &self,
        target: MutationTarget,
        container: ContainerId,
    ) -> AccountFuture<Result<(), AccountError>> {
        self.shutdown_future(
            AccountOperation::AddToContainer,
            pim::add_to_container(Arc::clone(&self.client), target, container),
        )
    }

    fn remove_from_container(
        &self,
        target: MutationTarget,
        container: ContainerId,
    ) -> AccountFuture<Result<(), AccountError>> {
        self.shutdown_future(
            AccountOperation::RemoveFromContainer,
            pim::remove_from_container(Arc::clone(&self.client), target, container),
        )
    }

    fn set_keyword(
        &self,
        _target: MutationTarget,
        _keyword: bifrost_types::Flag,
        _value: bool,
    ) -> AccountFuture<Result<(), AccountError>> {
        self.shutdown_future(
            AccountOperation::SetKeyword,
            Box::pin(async {
                Err(error::into_account_error(
                    crate::error::Error::unsupported(AccountOperation::SetKeyword),
                    error::GmailErrorContext::mutation(AccountOperation::SetKeyword),
                ))
            }),
        )
    }

    fn set_label_membership(
        &self,
        target: MutationTarget,
        label: ContainerId,
        value: bool,
    ) -> AccountFuture<Result<(), AccountError>> {
        self.shutdown_future(
            AccountOperation::SetLabelMembership,
            pim::set_label_membership(Arc::clone(&self.client), target, label, value),
        )
    }

    fn set_category(
        &self,
        _target: MutationTarget,
        _category: String,
        _value: bool,
    ) -> AccountFuture<Result<(), AccountError>> {
        self.shutdown_future(
            AccountOperation::SetCategory,
            Box::pin(async {
                Err(error::into_account_error(
                    crate::error::Error::unsupported(AccountOperation::SetCategory),
                    error::GmailErrorContext::mutation(AccountOperation::SetCategory),
                ))
            }),
        )
    }

    fn set_extended_property(
        &self,
        _target: MutationTarget,
        _property_id: String,
        _value: Option<String>,
    ) -> AccountFuture<Result<(), AccountError>> {
        self.shutdown_future(
            AccountOperation::SetExtendedProperty,
            Box::pin(async {
                Err(error::into_account_error(
                    crate::error::Error::unsupported(AccountOperation::SetExtendedProperty),
                    error::GmailErrorContext::mutation(AccountOperation::SetExtendedProperty),
                ))
            }),
        )
    }

    fn set_is_read(
        &self,
        target: MutationTarget,
        is_read: bool,
    ) -> AccountFuture<Result<(), AccountError>> {
        self.shutdown_future(
            AccountOperation::SetIsRead,
            pim::set_is_read(Arc::clone(&self.client), target, is_read),
        )
    }

    fn set_importance(
        &self,
        _target: MutationTarget,
        _level: Importance,
    ) -> AccountFuture<Result<(), AccountError>> {
        // Gmail has no message-importance field.
        self.shutdown_future(
            AccountOperation::SetImportance,
            Box::pin(async {
                Err(error::into_account_error(
                    crate::error::Error::unsupported(AccountOperation::SetImportance),
                    error::GmailErrorContext::mutation(AccountOperation::SetImportance),
                ))
            }),
        )
    }

    fn send_message(
        &self,
        request: SendRequest,
    ) -> AccountFuture<Result<SendReceipt, AccountError>> {
        self.shutdown_future(
            AccountOperation::Send,
            provider_managed(pim::send_message(
                Arc::clone(&self.client),
                self.profile.email_address.clone(),
                request,
            )),
        )
    }

    fn send_raw_message(
        &self,
        raw: Bytes,
        save_to_sent: Option<bool>,
    ) -> AccountFuture<Result<SendReceipt, AccountError>> {
        self.shutdown_future(
            AccountOperation::Send,
            provider_managed(pim::send_raw_message(
                Arc::clone(&self.client),
                raw,
                save_to_sent,
            )),
        )
    }

    fn attachment_upload(
        &self,
        bytes: AccountStream<Result<Bytes, AccountError>>,
        mime: String,
    ) -> AccountFuture<Result<AttachmentHandle, AccountError>> {
        self.shutdown_future(
            AccountOperation::AttachmentUpload,
            pim::attachment_upload(bytes, mime),
        )
    }

    fn host_attachment(
        &self,
        bytes: Bytes,
        meta: CloudUploadMeta,
    ) -> AccountFuture<Result<HostedAttachment, AccountError>> {
        // Drive owns cancellation so it can await resumable-session cleanup.
        cloud::host_attachment(
            Arc::clone(&self.client),
            self.profile.email_address.clone(),
            bytes,
            meta,
            self.shutdown.clone(),
        )
    }

    fn draft_create(
        &self,
        patch: DraftPatch,
    ) -> AccountFuture<Result<bifrost_types::Created<DraftHandle>, AccountError>> {
        self.shutdown_future(
            AccountOperation::DraftCreate,
            pim::draft_create(
                Arc::clone(&self.client),
                self.profile.email_address.clone(),
                patch,
            ),
        )
    }

    fn draft_update(
        &self,
        draft: DraftHandle,
        edit: bifrost_types::DraftEdit,
    ) -> AccountFuture<Result<bifrost_types::DraftUpdated, AccountError>> {
        // Part-level removal is JMAP's alone. Refused whole rather than
        // ignored: an Outlook user who deleted an image expects it gone,
        // never a "saved" draft that still sends it.
        if !edit.remove_parts.is_empty() {
            let error = AccountError::unsupported(
                AccountOperation::DraftUpdate,
                bifrost_types::Protocol::Gmail,
            )
            .into_builder()
            .unsupported_reason(bifrost_types::UnsupportedReason::RequestShape)
            .try_build()
            .expect("valid Gmail draft removal refusal");
            return Box::pin(async move { Err(error) });
        }
        let patch = edit.patch;
        self.shutdown_future(
            AccountOperation::DraftUpdate,
            pim::draft_update(
                Arc::clone(&self.client),
                self.profile.email_address.clone(),
                draft,
                patch,
            ),
        )
    }

    fn draft_discard(&self, draft: DraftHandle) -> AccountFuture<Result<(), AccountError>> {
        self.shutdown_future(
            AccountOperation::DraftDiscard,
            pim::draft_discard(Arc::clone(&self.client), draft),
        )
    }

    fn draft_send(
        &self,
        draft: DraftHandle,
        _save_to_sent: Option<bool>,
        scheduled: Option<std::time::SystemTime>,
        origination_date: Option<std::time::SystemTime>,
    ) -> AccountFuture<Result<SendReceipt, AccountError>> {
        if scheduled.is_some() {
            return self.shutdown_future(
                AccountOperation::DraftSend,
                pim::scheduled_draft_send_unsupported(),
            );
        }
        // Gmail files the Sent copy itself and has no toggle for it, as
        // `send_message` documents for `SendRequest::save_to_sent`.
        self.shutdown_future(
            AccountOperation::DraftSend,
            provider_managed(pim::draft_send(
                Arc::clone(&self.client),
                draft,
                origination_date,
            )),
        )
    }

    fn cancel_scheduled_send(
        &self,
        _handle: bifrost_types::ScheduledSendHandle,
    ) -> AccountFuture<Result<bifrost_types::CancelSendReceipt, AccountError>> {
        // Gmail's REST API exposes no scheduled-send model.
        self.shutdown_future(
            AccountOperation::CancelScheduledSend,
            pim::cancel_scheduled_send_unsupported(),
        )
    }

    fn reschedule_send(
        &self,
        _handle: bifrost_types::ScheduledSendHandle,
        _scheduled: std::time::SystemTime,
    ) -> AccountFuture<Result<bifrost_types::ScheduledSendHandle, AccountError>> {
        self.shutdown_future(
            AccountOperation::RescheduleSend,
            pim::reschedule_send_unsupported(),
        )
    }

    fn search(
        &self,
        request: SearchRequest,
    ) -> AccountFuture<Result<bifrost_types::ThreadSearchPage, AccountError>> {
        // Gmail searches threads directly (`threads.list`), so every hit
        // arrives with its thread id and none is unplaced.
        let page = pim::search(Arc::clone(&self.client), self.page_owner.clone(), request);
        self.shutdown_future(
            AccountOperation::Search,
            Box::pin(async move { page.await.map(bifrost_types::ThreadSearchPage::placed) }),
        )
    }

    fn search_messages(
        &self,
        request: SearchRequest,
    ) -> AccountFuture<Result<Page<ObjectId>, AccountError>> {
        self.shutdown_future(
            AccountOperation::SearchMessages,
            pim::search_messages(Arc::clone(&self.client), self.page_owner.clone(), request),
        )
    }

    fn containers_list(&self) -> AccountFuture<Result<ContainerList, AccountError>> {
        self.shutdown_future(
            AccountOperation::ContainersList,
            pim::containers_list(Arc::clone(&self.client), Arc::clone(&self.scope_cache)),
        )
    }

    fn container_create(
        &self,
        kind: ContainerKind,
        name: String,
        parent: Option<ContainerId>,
        style: Option<bifrost_types::ContainerStyle>,
    ) -> AccountFuture<Result<bifrost_types::Created<ContainerId>, AccountError>> {
        self.shutdown_future(
            AccountOperation::ContainerCreate,
            pim::container_create(
                Arc::clone(&self.client),
                Arc::clone(&self.scope_cache),
                kind,
                name,
                parent,
                style,
            ),
        )
    }

    fn container_rename(
        &self,
        container: ContainerId,
        name: String,
        style: Option<bifrost_types::ContainerStyle>,
    ) -> AccountFuture<Result<(), AccountError>> {
        self.shutdown_future(
            AccountOperation::ContainerRename,
            pim::container_rename(
                Arc::clone(&self.client),
                Arc::clone(&self.scope_cache),
                container,
                name,
                style,
            ),
        )
    }

    fn container_move(
        &self,
        container: ContainerId,
        new_parent: Option<ContainerId>,
    ) -> AccountFuture<Result<(), AccountError>> {
        self.shutdown_future(
            AccountOperation::ContainerMove,
            pim::container_move(container, new_parent),
        )
    }

    fn container_delete(&self, container: ContainerId) -> AccountFuture<Result<(), AccountError>> {
        self.shutdown_future(
            AccountOperation::ContainerDelete,
            pim::container_delete(
                Arc::clone(&self.client),
                Arc::clone(&self.scope_cache),
                container,
            ),
        )
    }

    fn identities_list(&self) -> AccountFuture<Result<Vec<Identity>, AccountError>> {
        self.shutdown_future(
            AccountOperation::IdentitiesList,
            pim::identities_list(Arc::clone(&self.client)),
        )
    }

    fn identity_update(
        &self,
        identity: IdentityId,
        patch: IdentityPatch,
    ) -> AccountFuture<Result<(), AccountError>> {
        self.shutdown_future(
            AccountOperation::IdentityUpdate,
            pim::identity_update(Arc::clone(&self.client), identity, patch),
        )
    }

    fn vacation_get(&self) -> AccountFuture<Result<Option<VacationConfig>, AccountError>> {
        self.shutdown_future(
            AccountOperation::VacationGet,
            pim::vacation_get(Arc::clone(&self.client)),
        )
    }

    fn vacation_set(&self, config: VacationConfig) -> AccountFuture<Result<(), AccountError>> {
        self.shutdown_future(
            AccountOperation::VacationSet,
            pim::vacation_set(Arc::clone(&self.client), config),
        )
    }

    fn quota_get(&self) -> AccountFuture<Result<Option<QuotaInfo>, AccountError>> {
        self.shutdown_future(AccountOperation::QuotaGet, pim::quota_get())
    }

    fn filters_list(&self) -> AccountFuture<Result<Vec<ServerFilter>, AccountError>> {
        self.shutdown_future(
            AccountOperation::FiltersList,
            filters::list(Arc::clone(&self.client)),
        )
    }

    fn filter_create(
        &self,
        filter: ServerFilterCreate,
    ) -> AccountFuture<Result<bifrost_types::Created<ServerFilterId>, AccountError>> {
        self.shutdown_future(
            AccountOperation::FilterCreate,
            filters::create(Arc::clone(&self.client), filter),
        )
    }

    fn filter_update(
        &self,
        _filter: ServerFilterId,
        _patch: ServerFilterPatch,
    ) -> AccountFuture<Result<bifrost_types::Updated, AccountError>> {
        self.shutdown_future(
            AccountOperation::FilterUpdate,
            Box::pin(async {
                Err(error::into_account_error(
                    crate::error::Error::unsupported(AccountOperation::FilterUpdate),
                    error::GmailErrorContext::base(AccountOperation::FilterUpdate),
                ))
            }),
        )
    }

    fn filter_delete(&self, filter: ServerFilterId) -> AccountFuture<Result<(), AccountError>> {
        self.shutdown_future(
            AccountOperation::FilterDelete,
            filters::delete(Arc::clone(&self.client), filter),
        )
    }

    fn filter_validate(
        &self,
        filter: ServerFilterCreate,
    ) -> AccountFuture<Result<FilterValidation, AccountError>> {
        self.shutdown_future(AccountOperation::FilterValidate, filters::validate(filter))
    }

    fn address_books_list(&self) -> AccountFuture<Result<Vec<AddressBook>, AccountError>> {
        self.shutdown_future(
            AccountOperation::AddressBooksList,
            contacts::address_books_list(Arc::clone(&self.client)),
        )
    }

    fn contacts_list(
        &self,
        address_book: Option<AddressBookId>,
        page_cursor: Option<bifrost_types::PageCursor>,
    ) -> AccountFuture<Result<Page<ContactCard>, AccountError>> {
        self.shutdown_future(
            AccountOperation::ContactsList,
            contacts::list(
                Arc::clone(&self.client),
                self.page_owner.clone(),
                address_book,
                page_cursor,
            ),
        )
    }

    fn contact_get(&self, contact: ContactId) -> AccountFuture<Result<ContactCard, AccountError>> {
        self.shutdown_future(
            AccountOperation::ContactGet,
            contacts::get(Arc::clone(&self.client), contact),
        )
    }

    fn contact_create(
        &self,
        contact: ContactCreate,
    ) -> AccountFuture<Result<bifrost_types::Created<ContactId>, AccountError>> {
        self.shutdown_future(
            AccountOperation::ContactCreate,
            contacts::create(Arc::clone(&self.client), contact),
        )
    }

    fn contact_create_preflight(
        &self,
        contact: ContactCreate,
    ) -> AccountFuture<Result<(), AccountError>> {
        let result = contacts::create_preflight(&contact);
        self.shutdown_future(
            AccountOperation::ContactCreate,
            Box::pin(async move { result }),
        )
    }

    fn contact_update(
        &self,
        contact: ContactId,
        patch: ContactPatch,
    ) -> AccountFuture<Result<bifrost_types::ContactUpdated, AccountError>> {
        shutdown_future_with_policy(
            self.shutdown.clone(),
            AccountOperation::ContactUpdate,
            contacts::update(Arc::clone(&self.client), contact, patch),
            Some(contacts::UPDATE_SHUTDOWN_IDEMPOTENT),
        )
    }

    fn contact_delete(&self, contact: ContactId) -> AccountFuture<Result<(), AccountError>> {
        self.shutdown_future(
            AccountOperation::ContactDelete,
            contacts::delete(Arc::clone(&self.client), contact),
        )
    }

    fn contact_search(
        &self,
        request: ContactSearchRequest,
    ) -> AccountFuture<Result<Page<ContactCard>, AccountError>> {
        self.shutdown_future(
            AccountOperation::ContactSearch,
            contacts::search(Arc::clone(&self.client), self.page_owner.clone(), request),
        )
    }

    fn directory_search(
        &self,
        query: String,
        limit: Option<u32>,
        page_cursor: Option<bifrost_types::PageCursor>,
    ) -> AccountFuture<Result<Page<DirectoryCard>, AccountError>> {
        self.shutdown_future(
            AccountOperation::DirectorySearch,
            contacts::directory_search(
                Arc::clone(&self.client),
                self.page_owner.clone(),
                query,
                limit,
                page_cursor,
            ),
        )
    }

    fn directory_groups_list(
        &self,
        _page_cursor: Option<bifrost_types::PageCursor>,
    ) -> AccountFuture<Result<Page<DirectoryGroup>, AccountError>> {
        self.shutdown_future(
            AccountOperation::DirectoryGroupsList,
            Box::pin(async {
                Err(error::into_account_error(
                    crate::error::Error::unsupported(AccountOperation::DirectoryGroupsList),
                    error::GmailErrorContext::base(AccountOperation::DirectoryGroupsList),
                ))
            }),
        )
    }

    fn directory_group_expand(
        &self,
        _group: DirectoryGroupId,
        _page_cursor: Option<bifrost_types::PageCursor>,
    ) -> AccountFuture<Result<Page<DirectoryGroupMember>, AccountError>> {
        self.shutdown_future(
            AccountOperation::DirectoryGroupExpand,
            Box::pin(async {
                Err(error::into_account_error(
                    crate::error::Error::unsupported(AccountOperation::DirectoryGroupExpand),
                    error::GmailErrorContext::base(AccountOperation::DirectoryGroupExpand),
                ))
            }),
        )
    }

    fn calendars_list(&self) -> AccountFuture<Result<Vec<Calendar>, AccountError>> {
        self.shutdown_future(
            AccountOperation::CalendarsList,
            calendar::calendars_list(Arc::clone(&self.client)),
        )
    }

    fn events_in_range(
        &self,
        range: EventRange,
    ) -> AccountFuture<Result<Page<CalendarEvent>, AccountError>> {
        self.shutdown_future(
            AccountOperation::EventsInRange,
            calendar::events_in_range(Arc::clone(&self.client), self.page_owner.clone(), range),
        )
    }

    fn event_get(&self, event: EventId) -> AccountFuture<Result<CalendarEvent, AccountError>> {
        self.shutdown_future(
            AccountOperation::EventGet,
            calendar::get(Arc::clone(&self.client), event),
        )
    }

    fn event_create(
        &self,
        event: EventCreate,
    ) -> AccountFuture<Result<bifrost_types::Created<EventId>, AccountError>> {
        self.shutdown_future(
            AccountOperation::EventCreate,
            calendar::create(Arc::clone(&self.client), event),
        )
    }

    fn event_update(
        &self,
        event: EventId,
        patch: EventPatch,
    ) -> AccountFuture<Result<bifrost_types::EventUpdated, AccountError>> {
        shutdown_future_with_policy(
            self.shutdown.clone(),
            AccountOperation::EventUpdate,
            calendar::update(Arc::clone(&self.client), event, patch),
            Some(calendar::UPDATE_SHUTDOWN_IDEMPOTENT),
        )
    }

    fn event_delete(&self, event: EventId) -> AccountFuture<Result<(), AccountError>> {
        self.shutdown_future(
            AccountOperation::EventDelete,
            calendar::delete(Arc::clone(&self.client), event),
        )
    }

    fn event_delete_if_version(
        &self,
        event: EventId,
        expected_version: Option<bifrost_types::ServerVersion>,
    ) -> AccountFuture<Result<(), AccountError>> {
        self.shutdown_future(
            AccountOperation::EventDelete,
            calendar::delete_if_version(Arc::clone(&self.client), event, expected_version),
        )
    }

    fn event_rsvp(
        &self,
        event: EventId,
        status: RsvpStatus,
    ) -> AccountFuture<Result<(), AccountError>> {
        self.shutdown_future(
            AccountOperation::EventRsvp,
            calendar::rsvp(
                Arc::clone(&self.client),
                self.profile.email_address.clone(),
                event,
                status,
            ),
        )
    }

    fn event_rsvp_if_version(
        &self,
        event: EventId,
        status: RsvpStatus,
        expected_version: Option<bifrost_types::ServerVersion>,
    ) -> AccountFuture<Result<(), AccountError>> {
        self.shutdown_future(
            AccountOperation::EventRsvp,
            calendar::rsvp_if_version(
                Arc::clone(&self.client),
                self.profile.email_address.clone(),
                event,
                status,
                expected_version,
            ),
        )
    }

    fn event_search(
        &self,
        request: EventSearchRequest,
    ) -> AccountFuture<Result<Page<CalendarEvent>, AccountError>> {
        self.shutdown_future(
            AccountOperation::EventSearch,
            calendar::search(Arc::clone(&self.client), self.page_owner.clone(), request),
        )
    }

    fn thread_hydrate(
        &self,
        thread: ThreadId,
    ) -> AccountFuture<Result<ThreadHydration, AccountError>> {
        self.shutdown_future(
            AccountOperation::HydrateThread,
            pim::thread_hydrate(
                Arc::clone(&self.client),
                Arc::clone(&self.scope_cache),
                thread,
            ),
        )
    }

    fn message_hydrate(
        &self,
        message: ObjectId,
        projection: HydrationProjection,
    ) -> AccountFuture<Result<Message, AccountError>> {
        self.shutdown_future(
            AccountOperation::HydrateMessage,
            pim::message_hydrate(
                Arc::clone(&self.client),
                Arc::clone(&self.scope_cache),
                message,
                projection,
            ),
        )
    }

    fn move_thread_provider(
        &self,
        thread: ThreadId,
        target: ContainerId,
        source: Option<ContainerId>,
    ) -> AccountFuture<Result<(), AccountError>> {
        self.shutdown_future(
            AccountOperation::MoveThread,
            pim::move_thread(Arc::clone(&self.client), thread, target, source),
        )
    }

    fn delete_thread_provider(
        &self,
        thread: ThreadId,
        current: Option<ContainerId>,
    ) -> AccountFuture<Result<(), AccountError>> {
        self.shutdown_future(
            AccountOperation::DeleteThread,
            pim::delete_thread(Arc::clone(&self.client), thread, current),
        )
    }

    fn close(&self) -> AccountFuture<Result<(), AccountError>> {
        self.bulk_gate.close();
        if self.closed.swap(true, Ordering::AcqRel) {
            // A later close waits on the first close's teardown: it returns
            // once that teardown completed, or its owner dropped the future
            // (the accepted residual below). A first close future held
            // forever without polling or dropping holds every later one too.
            let mut done = self.close_done.subscribe();
            return Box::pin(async move {
                let _ = done.wait_for(|done| *done).await;
                Ok(())
            });
        }
        // Linearization point. `closed` is now observable, so everything a
        // closed account promises must already hold before the caller can
        // touch - or drop - the returned future. Cancelling the shutdown
        // token here retires the watch renewer, push and scope lifecycle
        // streams, adapter-wrapped reads, and PIM, contacts, and Calendar
        // futures synchronously. An active future that is interrupted carries
        // InFlight evidence because the adapter cannot inspect its request
        // progress. `DetachOnDrop` runs the transport detach on every exit
        // path of the close future, completion and cancellation alike. Only
        // the best-effort `users.stop` round trip is
        // left inside the future, because it needs the transport that the
        // detach sheds; a caller that drops the future mid-call leaves a
        // Gmail-side watch that expires on its own within seven days, and
        // never an account that is marked closed while its renewer, streams,
        // or rate-limiter registration are still live. That surviving remote
        // half is an ACCEPTED residual, not an open defect: retrying the stop
        // would need the transport this close has already shed, and the only
        // closure would be a detached task outliving the account handle. The
        // watch expires on its own.
        self.shutdown.cancel();
        let client = Arc::clone(&self.client);
        let pubsub = Arc::clone(&self.pubsub);
        // Built here, not inside the async block: a future is inert until
        // its first poll, so a guard constructed inside the block would
        // never exist - and never detach - for a caller that drops the
        // returned future unpolled. Owned by the future either way, the
        // guard fires on completion, mid-poll cancellation, and the
        // never-polled drop alike.
        let detach = DetachOnDrop {
            client: Arc::clone(&client),
            done: Arc::clone(&self.close_done),
        };
        Box::pin(async move {
            let _detach = detach;
            push::close_watch(&pubsub).await;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use bifrost_net::test_support::{Canned, ScriptedDispatch, scripted_net};
    use bifrost_net::{AccountSpec, NetConfig, RateLimit, RetryPolicy, StaticTokenSource};

    use super::*;

    #[tokio::test]
    async fn gmail_send_receipts_use_correlation_for_empty_message_ids() {
        use bifrost_net::test_support::canned;
        use bifrost_types::SubmissionRef;

        let empty_id = br#"{"id":"","threadId":"thread"}"#;
        let script = ScriptedDispatch::new([
            canned(reqwest::StatusCode::OK, empty_id),
            canned(reqwest::StatusCode::OK, empty_id),
            canned(reqwest::StatusCode::OK, br#"{"id":"draft","message":{"id":"draft-message","threadId":"thread","payload":{"mimeType":"text/plain","headers":[{"name":"To","value":"recipient@example.test"}]}}}"#),
            canned(reqwest::StatusCode::OK, empty_id),
            canned(reqwest::StatusCode::OK, br#"{"id":"sent","threadId":"thread"}"#),
        ]);
        let (account, _net) = scripted_account(&script);
        let raw = Bytes::from_static(b"To: recipient@example.test\r\n\r\nbody");
        let mut request = SendRequest::default();
        request.to = vec![bifrost_types::Address::bare("recipient@example.test")];

        let receipts = [
            account.send_message(request).await.unwrap(),
            account.send_raw_message(raw.clone(), None).await.unwrap(),
            account
                .draft_send(DraftHandle("draft".into()), None, None, None)
                .await
                .unwrap(),
        ];
        let mut tokens = std::collections::HashSet::new();
        for receipt in receipts {
            assert!(matches!(
                receipt.sent_copy,
                bifrost_types::SentCopy::ProviderManaged
            ));
            let SubmissionRef::Correlation(token) = receipt.id else {
                panic!("expected a correlation token, got {:?}", receipt.id);
            };
            assert!(!token.0.is_empty());
            assert!(tokens.insert(token.0));
        }
        let receipt = account.send_raw_message(raw, None).await.unwrap();
        assert!(matches!(receipt.id, SubmissionRef::Message(id) if id.0 == "sent"));
        assert_eq!(script.requests().len(), 5);
    }

    #[test]
    fn project_hold_factory_rejects_empty_and_preserves_project_through_overrides() {
        assert!(
            GoogleAccountFactory::from_access_token("token")
                .with_quota_project("")
                .is_err()
        );
        assert!(
            GoogleAccountFactory::from_access_token("token")
                .with_quota_project(" ")
                .is_err()
        );
        let factory = GoogleAccountFactory::from_access_token("token")
            .with_quota_project("123")
            .unwrap()
            .with_people_api_base("https://people.test/v1")
            .with_calendar_api_base("https://calendar.test/v3");
        let client = factory.client.for_account(AccountId("factory".into()));
        assert_eq!(
            client.quota_project().unwrap().as_str(),
            "gmail-project|123"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn project_hold_engine_keys_match_stamped_budget_across_accounts() {
        use bifrost_net::test_support::canned;
        use bifrost_types::{LabelId, ObjectType, ThrottleBudget, ThrottleKey, ThrottleWork};
        let script = ScriptedDispatch::new([
            canned(
                reqwest::StatusCode::OK,
                br#"{"emailAddress":"a@test","historyId":"1"}"#,
            ),
            canned(
                reqwest::StatusCode::OK,
                br#"{"emailAddress":"b@test","historyId":"1"}"#,
            ),
            canned(
                reqwest::StatusCode::OK,
                br#"{"emailAddress":"c@test","historyId":"1"}"#,
            ),
            canned(
                reqwest::StatusCode::FORBIDDEN,
                br#"{"error":{"errors":[{"reason":"dailyLimitExceeded"}]}}"#,
            ),
        ]);
        let net = scripted_net(&script, NetConfig::default());
        let now = std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_000_000);
        let mut accounts = Vec::new();
        for (id, project) in [("a", "123"), ("b", "123"), ("c", "456")] {
            let mut spec = AccountSpec::new(Some(Arc::new(StaticTokenSource::new("token", None))));
            spec.default_retry = RetryPolicy::disabled();
            let client = GmailClient::with_account_net(
                "https://gmail.test",
                net.attach_account(AccountId(id.into()), spec),
            )
            .with_fixed_clock(now)
            .with_quota_project(project.into());
            accounts.push(GoogleAccount::open(Arc::new(client), None).await.unwrap());
        }
        let budget = ThrottleBudget::new("gmail-project|123");
        let expected = vec![ThrottleKey::Budget(budget.clone())];
        let account_id = AccountId("engine-id".into());
        for account in &accounts[..2] {
            assert_eq!(
                account.throttle_keys(&account_id, ThrottleWork::Scope(&CursorScope::Account)),
                expected
            );
            assert_eq!(
                account.throttle_keys(
                    &account_id,
                    ThrottleWork::Objects(&[ObjectId("message".into())])
                ),
                expected
            );
            // `users.watch` is sent only for an `Account` scope.
            assert_eq!(
                account.throttle_keys(
                    &account_id,
                    ThrottleWork::PushRegistration(&[CursorScope::Account])
                ),
                expected
            );
            assert!(
                account
                    .throttle_keys(
                        &account_id,
                        ThrottleWork::PushRegistration(&[CursorScope::Folder(
                            bifrost_types::FolderId("INBOX".into())
                        )])
                    )
                    .is_empty()
            );
            assert_eq!(
                account.throttle_keys(
                    &account_id,
                    ThrottleWork::Membership(&MembershipScope::Label(LabelId("INBOX".into())))
                ),
                expected
            );
            for ty in [
                ObjectType::CalendarEvent,
                ObjectType::Contact,
                ObjectType::ContactGroup,
            ] {
                assert!(
                    account
                        .throttle_keys(&account_id, ThrottleWork::Scope(&CursorScope::Type(ty)))
                        .is_empty()
                );
            }
            assert!(
                account
                    .throttle_keys(&account_id, ThrottleWork::Objects(&[]))
                    .is_empty()
            );
            assert!(
                account
                    .throttle_keys(
                        &account_id,
                        ThrottleWork::Membership(&MembershipScope::Folder(
                            bifrost_types::FolderId("folder".into())
                        ))
                    )
                    .is_empty()
            );
        }
        assert_ne!(
            accounts[2].throttle_keys(&account_id, ThrottleWork::Scope(&CursorScope::Account)),
            expected
        );
        let error = accounts[0]
            .client
            .get::<serde_json::Value>("/labels")
            .await
            .err()
            .unwrap();
        let error = error::into_account_error(error, error::GmailErrorContext::containers_list());
        assert_eq!(error.throttle_budgets(), &[budget]);
        let error = accounts[1]
            .client
            .get::<serde_json::Value>("/labels")
            .await
            .err()
            .unwrap();
        assert!(matches!(
            error,
            crate::Error::ObservedNet(ref observed) if matches!(observed.error, bifrost_net::Error::LocalHold { .. })
        ));
        assert_eq!(script.requests().len(), 4);
    }

    const TEST_HOST: &str = "gmail.test";

    static NEXT_MAILBOX: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

    /// An account wired to a scripted transport, with one live watch
    /// handle so `close()` actually issues `users.stop`.
    fn scripted_account(script: &Arc<ScriptedDispatch>) -> (Arc<GoogleAccount>, bifrost_net::Net) {
        let net = scripted_net(script, NetConfig::default());
        let mut spec = AccountSpec::new(Some(Arc::new(StaticTokenSource::new("token", None))));
        spec.hosts = vec![RateLimit::new(TEST_HOST, 100.0, 1, 100)];
        spec.default_retry = RetryPolicy::disabled();
        let account_net = net.attach_account(AccountId("close-test".to_owned()), spec);
        let client = Arc::new(
            GmailClient::with_account_net(format!("https://{TEST_HOST}"), account_net)
                .with_calendar_base(format!("https://{TEST_HOST}/calendar/v3")),
        );
        let shutdown = CancellationToken::new();
        let account = Arc::new(GoogleAccount {
            client: Arc::clone(&client),
            capabilities: gmail_capabilities(),
            profile: GmailProfile {
                email_address: "user@gmail.test".to_owned(),
                history_id: crate::types::HistoryId(1),
            },
            page_owner: page_cursor::PageOwner::new(&client, "user@gmail.test"),
            seed_state: encode_gmail_state(&GmailChangeState::new(1, "user@gmail.test".to_owned())),
            // A mailbox per call: the watch registry is process-wide and
            // libtest runs these tests in parallel.
            pubsub: Arc::new(PubSubControl::new(
                client,
                None,
                shutdown.clone(),
                &format!(
                    "close-test-{}@gmail.test",
                    NEXT_MAILBOX.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                ),
            )),
            scope_cache: Arc::new(ScopeCacheState::new(ScopeSnapshot::empty())),
            lifecycle_baseline: Default::default(),
            shutdown,
            bulk_gate: Arc::default(),
            closed: AtomicBool::new(false),
            close_done: Arc::new(tokio::sync::watch::channel(false).0),
        });
        (account, net)
    }

    #[tokio::test]
    async fn rebaseline_topology_certifies_one_namespace_without_wire_reads() {
        use bifrost_types::{NamespaceDisposition, TopologyDiscovery};

        let script = ScriptedDispatch::new([]);
        let (account, _) = scripted_account(&script);
        let events = account.discover_topology().collect::<Vec<_>>().await;
        let [SyncEvent::Batch(batch), SyncEvent::Done(None)] = events.as_slice() else {
            panic!("expected one topology batch and completion");
        };
        let [
            TopologyDiscovery::Namespace(entry),
            TopologyDiscovery::Families {
                authoritative,
                complete: true,
            },
        ] = batch.items.as_slice()
        else {
            panic!("expected complete Gmail family authority");
        };
        assert_eq!(entry.namespace.key, "user@gmail.test");
        assert_eq!(authoritative, std::slice::from_ref(&entry.namespace.family));
        assert_eq!(entry.discovered, [CursorScope::Account]);
        assert!(matches!(entry.disposition, NamespaceDisposition::Complete));
        assert!(script.requests().is_empty());
    }

    #[tokio::test]
    async fn rebaseline_empty_gmail_is_complete_over_the_installed_scope() {
        use bifrost_net::test_support::canned;
        use bifrost_types::{CoverageDomain, PageCheckpoint, PartitionEnd};
        use reqwest::StatusCode;

        let script = ScriptedDispatch::new([
            canned(
                StatusCode::OK,
                br#"{"emailAddress":"USER@gmail.test","historyId":"2"}"#,
            ),
            canned(StatusCode::OK, br#"{"labels":[]}"#),
            canned(StatusCode::OK, br#"{"messages":[]}"#),
            canned(
                StatusCode::OK,
                br#"{"emailAddress":"user@gmail.test","historyId":"3"}"#,
            ),
        ]);
        let (account, _) = scripted_account(&script);
        let cursor = cursor_from_state(account.seed_state.clone());
        assert_eq!(
            account.rebaseline_domain(&cursor).unwrap(),
            bifrost_types::RebaselineDomain::AccountType {
                ty: bifrost_types::ObjectType::Email,
                authoritative_memberships: true,
            },
        );

        let events = account.rebaseline_stream(&cursor).collect::<Vec<_>>().await;
        let [InventoryEvent::Batch(page), InventoryEvent::Done(done)] = events.as_slice() else {
            panic!("empty mailbox should produce a final page and completion: {events:?}");
        };
        assert!(page.items.is_empty());
        assert!(matches!(page.checkpoint, PageCheckpoint::None));
        assert_eq!(
            done.checkpoint,
            PageCheckpoint::Advance(bifrost_types::Checkpoint::Change(
                super::cursor::cursor_for_history(2, "USER@gmail.test"),
            )),
        );
        assert_eq!(done.end, PartitionEnd::Exhausted);
        assert!(done.coverage.is_complete());
        assert_eq!(
            done.coverage.domain,
            CoverageDomain::full(cursor.scope.clone())
        );
        assert_eq!(done.identity, account.cursor_identity(&cursor));
        assert_eq!(script.requests().len(), 4);
    }

    #[tokio::test]
    async fn rebaseline_gmail_replays_deletion_of_a_message_added_before_the_sweep() {
        use bifrost_net::test_support::canned;
        use bifrost_types::{Checkpoint, ObjectChange, ObjectChangeKind};
        use reqwest::StatusCode;

        // The installed history id is 1. The message arrives at 2, is
        // enumerated and hydrated, then is deleted before the live poll.
        let script = ScriptedDispatch::new([
            canned(
                StatusCode::OK,
                br#"{"emailAddress":"user@gmail.test","historyId":"2"}"#,
            ),
            canned(StatusCode::OK, br#"{"labels":[]}"#),
            canned(StatusCode::OK, br#"{"messages":[{"id":"new"}]}"#),
            canned(
                StatusCode::OK,
                br#"{"id":"new","threadId":"t","historyId":"2","labelIds":["INBOX"]}"#,
            ),
            canned(
                StatusCode::OK,
                br#"{"emailAddress":"user@gmail.test","historyId":"3"}"#,
            ),
            canned(
                StatusCode::OK,
                br#"{"emailAddress":"user@gmail.test","historyId":"4"}"#,
            ),
            canned(
                StatusCode::OK,
                br#"{"historyId":"4","history":[{"id":"4","messagesDeleted":[{"message":{"id":"new","threadId":"t"}}]}]}"#,
            ),
        ]);
        let (account, _) = scripted_account(&script);
        let installed = cursor_from_state(account.seed_state.clone());
        let events = account
            .rebaseline_stream(&installed)
            .collect::<Vec<_>>()
            .await;
        let [InventoryEvent::Batch(page), InventoryEvent::Done(done)] = events.as_slice() else {
            panic!("expected a final inventory page and completion: {events:?}");
        };
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].id, ObjectId("new".into()));
        assert!(page.checkpoint.offered().is_none());
        assert!(done.coverage.is_complete());
        let Some(Checkpoint::Change(rebased)) = done.checkpoint.accepted(false) else {
            panic!("complete rebaseline must offer a change cursor");
        };
        assert_eq!(
            rebased,
            &super::cursor::cursor_for_history(2, "user@gmail.test"),
        );

        let events = account
            .changes_stream(rebased.clone())
            .collect::<Vec<_>>()
            .await;
        let [SyncEvent::Batch(batch), SyncEvent::CaughtUp { .. }] = events.as_slice() else {
            panic!("expected a live batch and frontier: {events:?}");
        };
        assert!(matches!(
            batch.items.as_slice(),
            [Change::ObjectChange(ObjectChange { id, kind: ObjectChangeKind::Destroyed, .. })]
                if id.0 == "new"
        ));
        let requests = script.requests();
        assert_eq!(requests.len(), 7);
        assert_eq!(requests[6].url.path(), "/history");
        assert!(
            requests[6]
                .url
                .query_pairs()
                .any(|(key, value)| key == "startHistoryId" && value == "2")
        );
    }

    #[tokio::test]
    async fn rebaseline_refuses_a_rotated_google_mailbox_at_completion() {
        use bifrost_net::test_support::canned;
        use reqwest::StatusCode;

        let script = ScriptedDispatch::new([
            canned(
                StatusCode::OK,
                br#"{"emailAddress":"user@gmail.test","historyId":"2"}"#,
            ),
            canned(StatusCode::OK, br#"{"labels":[]}"#),
            canned(StatusCode::OK, br#"{"messages":[]}"#),
            canned(
                StatusCode::OK,
                br#"{"emailAddress":"other@gmail.test","historyId":"3"}"#,
            ),
        ]);
        let (account, _) = scripted_account(&script);
        let cursor = cursor_from_state(account.seed_state.clone());
        let events = account.rebaseline_stream(&cursor).collect::<Vec<_>>().await;
        assert!(matches!(events.as_slice(), [InventoryEvent::Terminated(_)]));
        assert_eq!(script.requests().len(), 4);
    }

    #[tokio::test]
    async fn public_factory_uses_injected_net_for_open() {
        let script = ScriptedDispatch::new([bifrost_net::test_support::canned(
            reqwest::StatusCode::OK,
            br#"{"emailAddress":"user@example.com","historyId":"1"}"#,
        )]);
        let net =
            bifrost_net::test_support::scripted_net(&script, bifrost_net::NetConfig::default());
        let factory = GoogleAccountFactory::from_token_source_with_net(
            Arc::new(bifrost_net::StaticTokenSource::new("token", None)),
            net,
        );
        let opened = factory.open(AccountId("injected-google".into())).await;
        assert!(opened.is_ok());
        assert_eq!(script.requests().len(), 1);
        assert!(script.requests()[0].url.as_str().ends_with("/profile"));
    }

    #[tokio::test]
    async fn close_cancels_membership_discovery_during_its_read() {
        let script = ScriptedDispatch::new([Canned::Pending]);
        let (account, _net) = scripted_account(&script);
        let mut stream = account.discover_memberships();
        let mut next = Box::pin(stream.next());

        for _ in 0..8 {
            assert!(futures::future::poll_immediate(&mut next).await.is_none());
            if !script.requests().is_empty() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(script.requests().len(), 1, "labels.list is in flight");

        drop(account.close());
        assert!(next.await.is_none(), "close ends this read stream silently");
        assert_eq!(script.requests().len(), 1, "close sends no follow-up read");
    }

    #[tokio::test]
    async fn close_cancels_calendar_future_with_inflight_evidence() {
        let script = ScriptedDispatch::new([Canned::Pending]);
        let (account, _net) = scripted_account(&script);
        let mut future = account.calendars_list();

        for _ in 0..8 {
            assert!(futures::future::poll_immediate(&mut future).await.is_none());
            if !script.requests().is_empty() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(script.requests().len(), 1, "calendarList is in flight");

        drop(account.close());
        let error = future
            .await
            .expect_err("shutdown cancels the active future");
        assert!(matches!(
            error.kind(),
            bifrost_types::AccountErrorKind::Transport(bifrost_types::TransportErrorKind::Network)
        ));
        assert!(error.chain().iter().any(|cause| matches!(
            cause,
            bifrost_types::Cause::Attempt(attempt)
                if attempt.transmission_state == bifrost_types::TransmissionState::InFlight
        )));
        assert_eq!(script.requests().len(), 1);
    }

    #[tokio::test]
    async fn close_after_event_move_requires_reconciliation() {
        let script = ScriptedDispatch::new([
            bifrost_net::test_support::canned(reqwest::StatusCode::OK, br#"{"id":"event-1"}"#),
            Canned::Pending,
        ]);
        let (account, _net) = scripted_account(&script);
        let mut future = account.event_update(
            EventId("source::event-1".into()),
            EventPatch {
                calendar_id: Some(bifrost_types::CalendarId("destination".into())),
                title: Some(Some("Updated".into())),
                ..EventPatch::default()
            },
        );
        for _ in 0..8 {
            assert!(futures::future::poll_immediate(&mut future).await.is_none());
            if script.requests().len() == 2 {
                break;
            }
            tokio::task::yield_now().await;
        }
        let requests = script.requests();
        assert_eq!(
            requests.len(),
            2,
            "move answered; destination PATCH is pending"
        );
        assert_eq!(requests[0].method, reqwest::Method::POST);
        assert_eq!(requests[1].method, reqwest::Method::PATCH);
        assert!(
            requests[1]
                .url
                .path()
                .contains("/calendars/destination/events/event-1")
        );

        drop(account.close());
        let error = future.await.expect_err("shutdown interrupts the PATCH");
        assert!(matches!(
            error.recovery(),
            bifrost_types::RecoveryClass::Reconcile(advice)
                if advice.reason == bifrost_types::ReconcileReason::TransportDropAfterSend
        ));
        assert_eq!(script.requests().len(), 2);
    }

    #[test]
    fn shutdown_of_composite_updates_never_advises_plain_retry() {
        for (operation, idempotent) in [
            (
                AccountOperation::EventUpdate,
                calendar::UPDATE_SHUTDOWN_IDEMPOTENT,
            ),
            (
                AccountOperation::ContactUpdate,
                contacts::UPDATE_SHUTDOWN_IDEMPOTENT,
            ),
        ] {
            let error = shutdown_account_future_error(operation, Some(idempotent));
            assert!(error.recovery().requires_reconciliation());
        }
    }

    #[tokio::test]
    async fn account_future_called_after_close_does_not_start_a_request() {
        let script = ScriptedDispatch::new([Canned::Pending]);
        let (account, _net) = scripted_account(&script);
        drop(account.close());

        let error = account
            .calendars_list()
            .await
            .expect_err("closed account refuses before polling the operation");
        assert!(matches!(
            error.kind(),
            bifrost_types::AccountErrorKind::AccountClosed
        ));
        assert!(script.requests().is_empty());
    }

    /// `close()` flips `closed` before it is awaited, so every later
    /// `close()` only waits for this one's teardown. A caller that drops the
    /// future while `users.stop` is in flight must therefore not be left
    /// holding an account that reports itself closed while its shutdown
    /// token, streams and rate-limiter registration are all still live -
    /// nothing could reclaim them without dropping the account.
    #[tokio::test]
    async fn close_cancelled_mid_stop_still_shuts_down_and_detaches() {
        let script = ScriptedDispatch::new([Canned::Pending]);
        let (account, net) = scripted_account(&script);
        account
            .pubsub
            .insert_handle(&SubscriptionHandle("watch-handle".to_owned()))
            .await;
        assert_eq!(net.governor().cost_default_for(TEST_HOST), Some(1));

        // Drive the future into the stalled `users.stop` and then drop it
        // there, which is exactly the cancellation the guard has to survive.
        let mut close = account.close();
        for _ in 0..8 {
            assert!(
                futures::future::poll_immediate(&mut close).await.is_none(),
                "the stalled users.stop must keep the close future pending",
            );
            tokio::task::yield_now().await;
        }
        drop(close);
        assert_eq!(
            script.requests().len(),
            1,
            "the stop request must be in flight"
        );

        assert!(
            account.shutdown.is_cancelled(),
            "a cancelled close must still retire the renewer and streams",
        );
        assert_eq!(
            net.governor().cost_default_for(TEST_HOST),
            None,
            "a cancelled close must still shed the transport registration",
        );
    }

    /// A future is inert until first polled, so the detach guard must
    /// exist before the caller can drop the future - a guard constructed
    /// inside the async block never runs for a close future that is
    /// dropped unpolled, and `closed` is already set, so nothing else
    /// would ever reclaim the registration.
    #[tokio::test]
    async fn close_dropped_before_first_poll_still_detaches() {
        let script = ScriptedDispatch::new([Canned::Pending]);
        let (account, net) = scripted_account(&script);
        assert_eq!(net.governor().cost_default_for(TEST_HOST), Some(1));

        drop(account.close());

        assert!(account.shutdown.is_cancelled());
        assert_eq!(
            net.governor().cost_default_for(TEST_HOST),
            None,
            "an unpolled dropped close must still shed the transport registration",
        );
    }

    /// The completing path keeps the same guarantees, and reaches the
    /// wire for `users.stop` on its way there.
    #[tokio::test]
    async fn close_completes_by_stopping_the_watch_and_detaching() {
        let script = ScriptedDispatch::new([Canned::Response {
            status: reqwest::StatusCode::NO_CONTENT,
            headers: reqwest::header::HeaderMap::new(),
            body: Bytes::new(),
        }]);
        let (account, net) = scripted_account(&script);
        account
            .pubsub
            .insert_handle(&SubscriptionHandle("watch-handle".to_owned()))
            .await;

        account.close().await.expect("close reports success");

        let requests = script.requests();
        assert_eq!(requests.len(), 1, "close must reach users.stop");
        assert_eq!(requests[0].url.path(), "/stop");
        assert!(account.shutdown.is_cancelled());
        assert_eq!(net.governor().cost_default_for(TEST_HOST), None);
        assert!(!account.pubsub.has_handles().await);
    }

    /// A second close does not answer while the first is still inside
    /// `users.stop`; it returns once the first's teardown ends, here by the
    /// first caller dropping it mid-stop.
    #[tokio::test]
    async fn a_later_close_waits_for_the_first_close_teardown() {
        let script = ScriptedDispatch::new([Canned::Pending]);
        let (account, net) = scripted_account(&script);
        account
            .pubsub
            .insert_handle(&SubscriptionHandle("watch-handle".to_owned()))
            .await;

        let mut first = account.close();
        for _ in 0..8 {
            assert!(futures::future::poll_immediate(&mut first).await.is_none());
            tokio::task::yield_now().await;
        }
        let mut second = account.close();
        for _ in 0..8 {
            assert!(
                futures::future::poll_immediate(&mut second).await.is_none(),
                "a later close must wait while the first is still in users.stop",
            );
            tokio::task::yield_now().await;
        }
        drop(first);
        second.await.expect("later close reports success");
        assert_eq!(net.governor().cost_default_for(TEST_HOST), None);
        // A close after teardown finished answers at once.
        account.close().await.expect("closed account closes again");
    }

    /// A profile whose `historyId` is present but not a number did not
    /// parse; it was not missing, and the response arrived whole.
    #[tokio::test]
    async fn open_refuses_an_unparseable_profile_history_id_as_a_parse_failure() {
        let script = ScriptedDispatch::new([Canned::Response {
            status: reqwest::StatusCode::OK,
            headers: reqwest::header::HeaderMap::new(),
            body: Bytes::from_static(
                br#"{"emailAddress":"user@gmail.test","historyId":"not-a-number"}"#,
            ),
        }]);
        let (account, _net) = scripted_account(&script);

        let Err(error) = GoogleAccount::open(Arc::clone(&account.client), None).await else {
            panic!("an unparseable history id must refuse the open");
        };

        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Protocol(
                bifrost_types::ProtocolErrorKind::ParseFailed
            )
        );
        let attempt = error.chain().iter().find_map(|cause| match cause {
            bifrost_types::Cause::Attempt(attempt) => Some(attempt.transmission_state),
            _ => None,
        });
        assert_eq!(
            attempt,
            Some(bifrost_types::TransmissionState::Acknowledged)
        );
    }
}

#[cfg(test)]
mod replay_policy_tests {
    use crate::client::GmailClient;
    use bifrost_net::StaticTokenSource;
    use bifrost_net::test_support::{Canned, ScriptedDispatch, canned};
    use bifrost_types::{AccountOperation, EventId, EventPatch};
    use std::sync::Arc;
    fn dropped() -> Canned {
        Canned::Error(bifrost_net::Error::Network {
            message: "lost".into(),
            transmission_state: bifrost_types::TransmissionState::InFlight,
            source: None,
        })
    }
    fn fixture(replies: Vec<Canned>) -> (Arc<GmailClient>, Arc<ScriptedDispatch>) {
        let script = ScriptedDispatch::new(replies);
        let mut policy = bifrost_net::RetryPolicy::default();
        policy.max_attempts = 2;
        policy.initial_backoff = std::time::Duration::ZERO;
        policy.max_backoff = std::time::Duration::ZERO;
        let net = bifrost_net::test_support::scripted_account(
            &script,
            bifrost_net::NetConfig::default(),
            vec![],
            Arc::new(StaticTokenSource::new("token", None)),
            policy,
        );
        (
            Arc::new(GmailClient::with_account_net("https://gmail.test", net)),
            script,
        )
    }
    #[tokio::test]
    async fn gmail_label_modify_replays_after_a_drop() {
        let (client, script) = fixture(vec![
            dropped(),
            canned(reqwest::StatusCode::OK, br#"{"id":"m1","threadId":"t1"}"#),
        ]);
        client
            .modify_message("m1", &["STARRED".into()], &[])
            .await
            .unwrap();
        assert_eq!(script.requests().len(), 2);
    }
    #[tokio::test]
    async fn people_update_reconciles_after_a_drop() {
        let (client, script) = fixture(vec![canned(reqwest::StatusCode::OK, br#"{"resourceName":"people/c1","metadata":{"sources":[{"type":"CONTACT","id":"c1","etag":"v1"}]}}"#), dropped(), canned(reqwest::StatusCode::OK, b"{}")]);
        let patch = bifrost_types::ContactPatch {
            display_name: Some(Some("New".into())),
            ..Default::default()
        };
        let error = crate::account::contacts::update(
            client,
            bifrost_types::ContactId("people/c1".into()),
            patch,
        )
        .await
        .unwrap_err();
        assert!(error.recovery().requires_reconciliation(), "{error:?}");
        assert_eq!(
            script
                .requests()
                .iter()
                .filter(|r| r.method == reqwest::Method::PATCH)
                .count(),
            1
        );
    }
    #[tokio::test]
    async fn calendar_delete_is_not_replayed_after_a_drop() {
        let (client, script) = fixture(vec![
            dropped(),
            canned(reqwest::StatusCode::NO_CONTENT, b""),
        ]);
        let error = crate::account::calendar::delete_if_version(
            client,
            EventId("primary::e1".into()),
            None,
        )
        .await
        .unwrap_err();
        assert!(error.recovery().requires_reconciliation());
        assert_eq!(script.requests().len(), 1);
    }
    #[tokio::test]
    async fn calendar_event_writes_are_not_replayed_after_a_drop() {
        for rsvp in [false, true] {
            let mut replies = Vec::new();
            if rsvp {
                replies.push(canned(reqwest::StatusCode::OK, br#"{"id":"e1","attendees":[{"email":"me@example.test","self":true,"responseStatus":"needsAction"}]}"#));
            }
            replies.extend([dropped(), canned(reqwest::StatusCode::OK, b"{}")]);
            let (client, script) = fixture(replies);
            let result = if rsvp {
                crate::account::calendar::rsvp(
                    client,
                    "me@example.test".into(),
                    EventId("primary::e1".into()),
                    bifrost_types::RsvpStatus::Accepted,
                )
                .await
            } else {
                crate::account::calendar::update(
                    client,
                    EventId("primary::e1".into()),
                    EventPatch {
                        title: Some(Some("new".into())),
                        ..Default::default()
                    },
                )
                .await
                .map(|_| ())
            };
            let error = result.unwrap_err();
            assert_eq!(
                error.operation(),
                Some(if rsvp {
                    AccountOperation::EventRsvp
                } else {
                    AccountOperation::EventUpdate
                })
            );
            assert!(error.recovery().requires_reconciliation());
            assert_eq!(
                script
                    .requests()
                    .iter()
                    .filter(|r| r.method == reqwest::Method::PATCH)
                    .count(),
                1
            );
        }
    }
}
