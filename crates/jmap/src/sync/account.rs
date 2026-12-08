use futures::{FutureExt as _, StreamExt as _};
use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bifrost_types::{
    Account, AccountCapabilities, AccountError, AccountFuture, AccountOperation, AccountStream,
    AddressBook, AddressBookId, AttachmentHandle, BlobHandle, ByteRange, Calendar, CalendarEvent,
    CalendarId, ChangeCursor, CloudUploadMeta, ContactCard, ContactCreate, ContactId, ContactPatch,
    ContactSearchRequest, ContainerId, ContainerKind, ContainerList, CostClass, CursorDescriptor,
    CursorEstablishment, CursorScope, DirectoryCard, DirectoryGroup, DirectoryGroupId,
    DirectoryGroupMember, DraftHandle, DraftPatch, ErrorScope, EventCreate, EventId, EventPatch,
    EventRange, EventSearchRequest, FilterValidation, HostedAttachment, HydratedObject,
    HydrationProjection, Identity, IdentityId, IdentityPatch, Importance, InventoryEvent,
    InventoryPartition, InventoryPartitioning, ItemOutcome, MembershipScope, Message,
    MutationTarget, ObjectId, ObjectType, Page, Priority, Projection, QuotaInfo, RsvpStatus,
    ScopeLifecycleEvent, SearchRequest, SendAs, SendReceipt, SendRequest, ServerFilter,
    ServerFilterCreate, ServerFilterId, ServerFilterPatch, SubscriptionHandle, SyncEvent,
    SyncStrategy, ThreadHydration, ThreadId, TopologyDiscovery, VacationConfig,
};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use crate::client::Client;

use super::{
    blob, calendar_ops, changes, contacts, discover, filters, hydrate, inventory, mutation, pim,
    push, state,
};

use super::pim_route::{Operand, PimFamily};

/// A door refused before any I/O.
fn refused<T: Send + 'static>(error: AccountError) -> AccountFuture<Result<T, AccountError>> {
    Box::pin(async move { Err(error) })
}

pub(crate) type CloseCompletion =
    futures::future::Shared<futures::future::BoxFuture<'static, Result<(), AccountError>>>;

/// Start account teardown once, in a task that outlives any caller waiting on
/// it. The initializer is invoked only when the returned future is first
/// polled, so a future dropped before polling cannot mark the account closed
/// without starting shutdown.
fn close_once<F>(
    completion: Arc<std::sync::OnceLock<CloseCompletion>>,
    start: impl FnOnce() -> F + Send + 'static,
) -> AccountFuture<Result<(), AccountError>>
where
    F: Future<Output = Result<(), AccountError>> + Send + 'static,
{
    Box::pin(async move {
        let completion = completion
            .get_or_init(|| {
                let task = tokio::spawn(start());
                async move { task.await.expect("JMAP account teardown task panicked") }
                    .boxed()
                    .shared()
            })
            .clone();
        completion.await
    })
}

/// The account rides the one JMAP transport, `ReqwestTransport` over
/// `bifrost-net`, and is driven hermetically the way a consumer builds it:
/// `JmapAccountFactory::with_net` over a scripted `bifrost_net::Net` opens a
/// whole account whose every HTTP door reaches a scripted server through the
/// production retry, replay, concurrency and metering pipeline. Only the
/// WebSocket push lane needs its own seam (`push::PushTransport`), because
/// its frames do not cross the HTTP dispatch a scripted net replaces.
type MailAccount = super::registry::Slot;
type SubmissionAccount = super::registry::Slot<crate::core::capability::Submission>;

pub(crate) struct JmapAccount {
    pub(crate) client: Client,
    pub(crate) registry: Arc<super::registry::Registry>,
    pub(crate) self_emails: Vec<String>,
    pub(crate) caps: AccountCapabilities,
    pub(crate) ws: push::WsState,
    pub(crate) subscriptions: Arc<push::PushSubscriptions>,
    pub(crate) shutdown: CancellationToken,
    pub(crate) closed: Arc<AtomicBool>,
    bulk_gate: Arc<bifrost_types::BulkAdmissionGate>,
    /// Shared teardown result. The first polled `close()` starts one
    /// background teardown; later callers join that same completion.
    pub(crate) close_completion: Arc<std::sync::OnceLock<CloseCompletion>>,
    // Mailbox observations are not mutation guards. Only the lifecycle walk
    // owns sidebar progress; a local write must never fast-forward it.
    pub(crate) lifecycle_topology: Arc<Mutex<discover::LifecycleTopology>>,
    held_sweep_positions: Arc<Mutex<HashMap<String, u64>>>,
    /// The states open probed for each seeded scope, each spendable once as
    /// that scope's fresh establishment (see [`OpenSeeds`]).
    open_seeds: Arc<OpenSeeds>,
}

/// How long after open began its probes a seeded state still answers
/// `establish_initial_cursor` without a round trip. Attach and reattach
/// establish right after the open they stage, so this only has to cover
/// them; anything later probes fresh.
const OPEN_SEED_FRESHNESS: std::time::Duration = std::time::Duration::from_secs(60);

/// Open-time states, each usable once as a scope's establishment cursor.
///
/// Open already probes the primary Email and Mailbox states and every
/// seeded share's Email state, concurrently and bounded by the server's
/// `maxConcurrentRequests`. Reprobing each one in `establish_initial_cursor`
/// made every attach and every reopen pay one serial round trip per scope
/// (under the reopen lock, for a reattach), so an account with many shared
/// mailboxes reconnected slowly: an enterprise user expects a reconnect to
/// be as quick as the server allows. The first establishment of a scope
/// within [`OPEN_SEED_FRESHNESS`] of the open's probes takes its seed
/// instead.
///
/// Taken, never reinserted, whatever the establishment's outcome: a fresh
/// probe exists because a `RestartScope` handed the same expired state again
/// would repeat `cannotCalculateChanges` forever, and a seed spent once
/// bounds that to one extra restart (the next establishment probes). The
/// first caller can be such a restart (a resumed or carried cursor failing
/// right after open); it then gets a seconds-old state, which is the
/// bounded cost of not telling bootstrap from repair here.
///
/// An older state is a valid delta origin: the fresh cursor still carries
/// the engine's `MissingCheckpoint` rebaseline demand. The seed never
/// touches the Email state cache, which mutations may have advanced past it.
/// A share revoked between open and establishment now fails on its first
/// live drive, which disables that scope, rather than failing the whole
/// attach or reopen in establishment.
pub(crate) struct OpenSeeds {
    probed_at: Option<tokio::time::Instant>,
    unused: std::sync::Mutex<HashMap<CursorScope, bifrost_types::OpaqueChangeState>>,
}

impl OpenSeeds {
    fn none() -> Self {
        Self {
            probed_at: None,
            unused: std::sync::Mutex::default(),
        }
    }

    fn from_registry(
        registry: &super::registry::Registry,
        probed_at: tokio::time::Instant,
    ) -> Self {
        let unused = registry
            .primary
            .scopes
            .iter()
            .chain(registry.shared().flat_map(|(_, slot)| slot.scopes.iter()))
            .cloned()
            .collect();
        Self {
            probed_at: Some(probed_at),
            unused: std::sync::Mutex::new(unused),
        }
    }

    /// Spend `scope`'s seed: `Some` only on its first take while fresh.
    fn take(&self, scope: &CursorScope, now: tokio::time::Instant) -> Option<ChangeCursor> {
        let state = self
            .unused
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(scope)?;
        let fresh = self
            .probed_at
            .is_some_and(|at| now.saturating_duration_since(at) <= OPEN_SEED_FRESHNESS);
        fresh.then(|| ChangeCursor {
            scope: scope.clone(),
            server_state: state,
            advanced_through: None,
            envelope_version: bifrost_types::TraitEnvelopeVersion::new(
                state::OUTER_CURSOR_ENVELOPE_VERSION,
            ),
        })
    }
}

impl JmapAccount {
    pub(crate) fn new(
        client: Client,
        registry: Arc<super::registry::Registry>,
        self_emails: Vec<String>,
        caps: AccountCapabilities,
        ws: push::WsState,
        shutdown: CancellationToken,
        lifecycle_topology: discover::LifecycleTopology,
    ) -> Self {
        Self {
            client,
            registry,
            self_emails,
            caps,
            ws,
            subscriptions: Arc::new(push::PushSubscriptions::new()),
            shutdown,
            closed: Arc::new(AtomicBool::new(false)),
            bulk_gate: Arc::default(),
            close_completion: Arc::new(std::sync::OnceLock::new()),
            lifecycle_topology: Arc::new(Mutex::new(lifecycle_topology)),
            held_sweep_positions: Arc::default(),
            open_seeds: Arc::new(OpenSeeds::none()),
        }
    }

    /// Arm the open-time seeds of this account's registry, probed starting
    /// at `probed_at` (see [`OpenSeeds`]).
    pub(crate) fn with_open_seeds(mut self, probed_at: tokio::time::Instant) -> Self {
        self.open_seeds = Arc::new(OpenSeeds::from_registry(&self.registry, probed_at));
        self
    }

    /// The authenticated user's own addresses in discovery order (configured
    /// login address, then the Principal's address and aliases), then the
    /// session username, commonly the login address and the only evidence
    /// when bearer credentials meet a server without Principals. They only
    /// corroborate which identity is the default for a personal send that
    /// names neither an identity nor a From: a hint counts only when it is
    /// the address of exactly one identity, and never supplies an author.
    fn personal_identity_hints(&self) -> Vec<String> {
        let username = self.client.session().username().trim().to_owned();
        self.self_emails
            .iter()
            .cloned()
            .chain((!username.is_empty()).then_some(username))
            .collect()
    }

    /// The user's own Submission account, read for an `OnBehalfOf` delegate
    /// when discovery found no own address. Only an account the session marks
    /// `isPersonal` qualifies, since a shared one would name a shared mailbox
    /// as the delegate: the default Submission account when it is personal,
    /// else the session's single personal account advertising Submission;
    /// several, or none, prove nothing.
    fn personal_submission(&self) -> Option<SubmissionAccount> {
        let session = self.client.session();
        let is_personal = |id: &str| {
            session
                .account(id)
                .is_some_and(crate::core::session::Account::is_personal)
        };
        // The registered default is used as registered: the factory admits a
        // `primaryAccounts` Submission account without its own capability
        // block, so only its personal flag is asked here.
        if let Some(slot) = self.registry.family(&self.registry.families.submission)
            && is_personal(slot.mail.id().as_str())
        {
            return Some(slot.clone());
        }
        let personal = session
            .accounts()
            .filter(|id| {
                is_personal(id.as_str())
                    && session
                        .account(id.as_str())
                        .is_some_and(|account| account.submission_capabilities().is_some())
            })
            .cloned()
            .collect::<Vec<_>>();
        let [id] = personal.as_slice() else {
            return None;
        };
        let account = self
            .client
            .account::<crate::core::capability::Submission>(id.clone())
            .ok()?;
        Some(crate::sync::registry::Slot::from_mail(
            account,
            session.object_limits(),
        ))
    }

    /// The contact family's routing table: the primary address-book account
    /// and every colleague account sharing address books with this user.
    fn contacts_family(&self) -> PimFamily<'_, crate::core::capability::Contacts> {
        PimFamily::new(
            self.registry.family(&self.registry.families.contacts),
            &self.registry.shared_contacts,
            "JMAP contacts capability is unavailable",
        )
    }

    /// The calendar family's routing table, as [`Self::contacts_family`].
    fn calendars_family(&self) -> PimFamily<'_, crate::core::capability::Calendars> {
        PimFamily::new(
            self.registry.family(&self.registry.families.calendars),
            &self.registry.shared_calendars,
            "JMAP Calendars capability is unavailable",
        )
    }

    pub(crate) fn slot_for_scope(&self, scope: &CursorScope) -> &super::registry::Slot {
        self.registry
            .scope(scope)
            .reachable()
            .expect("departed scopes are refused before slot selection")
    }

    /// Resolve a thread-keyed operation to its owning account.
    ///
    /// A thread id is owner-qualified in the object namespace (inventory and
    /// hydration mint it that way), and `Thread/get` is accountId-scoped with
    /// the thread id as its only operand. Sent to any other account, it
    /// either finds nothing or, on an id collision, resolves an UNRELATED
    /// thread whose messages the caller's mutation then rewrites. An id with
    /// no usable route in this session is refused locally (see
    /// `super::error::no_route`).
    fn mail_for_thread(
        &self,
        thread: &ThreadId,
        operation: AccountOperation,
    ) -> Result<MailAccount, AccountError> {
        self.registry.object(&thread.0).cloned().ok_or_else(|| {
            super::error::no_route(
                operation,
                bifrost_types::ResourceKind::Thread,
                &thread.0,
                ErrorScope::Thread { id: thread.clone() },
            )
        })
    }

    fn mail_for_mutation_target(
        &self,
        target: &MutationTarget,
        operation: AccountOperation,
    ) -> Result<MailAccount, AccountError> {
        match target {
            MutationTarget::Message(id) => self.registry.object(&id.0).cloned().ok_or_else(|| {
                super::error::no_route(
                    operation,
                    bifrost_types::ResourceKind::Message,
                    &id.0,
                    ErrorScope::Message { id: id.clone() },
                )
            }),
            MutationTarget::Thread(id) => self.mail_for_thread(id, operation),
            _ => Ok(self.registry.primary.clone()),
        }
    }

    /// The Mail account holding a draft: the one its handle names, whatever
    /// account drafts are created in now. Refused locally when unroutable.
    fn mail_for_draft(
        &self,
        draft: &DraftHandle,
        operation: AccountOperation,
    ) -> Result<MailAccount, AccountError> {
        self.registry.object(&draft.0).cloned().ok_or_else(|| {
            super::error::no_route(
                operation,
                bifrost_types::ResourceKind::Draft,
                &draft.0,
                ErrorScope::Message {
                    id: ObjectId(draft.0.clone()),
                },
            )
        })
    }

    /// The Submission account that minted a scheduled-send handle: the
    /// session's Submission primary, or any session account still serving
    /// Submission, with or without Mail (cancelling needs only the
    /// EmailSubmission). A handle naming no account, or an account that no
    /// longer serves Submission in this session, has no usable route and is
    /// refused locally: an EmailSubmission id is only unique in its account,
    /// and cancelling a same-id submission elsewhere would stop somebody
    /// else's send.
    fn submission_for_handle(
        &self,
        handle: &bifrost_types::ScheduledSendHandle,
        operation: AccountOperation,
    ) -> Result<SubmissionAccount, AccountError> {
        let not_found = || {
            super::error::no_route(
                operation,
                bifrost_types::ResourceKind::Message,
                &handle.0,
                ErrorScope::Submission {
                    id: ObjectId(handle.0.clone()),
                },
            )
        };
        let Some(owner) = super::foreign::JmapRef::parse(&handle.0).owner.account() else {
            return Err(not_found());
        };
        self.submission_owner(owner).ok_or_else(not_found)
    }

    /// The Submission account `owner` names, if this session can still
    /// reach it with Submission: the one rule every door over a queued send
    /// routes by, and the one the listing enumerates owners by.
    fn submission_owner(&self, owner: &str) -> Option<SubmissionAccount> {
        // The live session decides whether the owner still serves
        // Submission: a slot cached at open time can outlive a session
        // refresh that withdrew it, and must not carry the id to the wire.
        self.client
            .session()
            .account(owner)
            .and_then(|account| account.submission_capabilities())?;
        if let Some(family) = self
            .registry
            .family(&self.registry.families.submission)
            .filter(|slot| slot.id_str() == owner)
        {
            return Some(family.clone());
        }
        // A Mail slot of the owner keeps its observation cell; an owner
        // serving Submission without Mail gets a handle of its own.
        if let Some(slot) = self.registry.route_account(owner).reachable() {
            return slot.view::<crate::core::capability::Submission>().ok();
        }
        self.client
            .account::<crate::core::capability::Submission>(crate::core::id::AccountId::new(owner))
            .map(|account| super::registry::Slot::from_mail(account, self.registry.primary.limits))
            .ok()
    }

    /// Every account this session can reach with Submission, each once, in
    /// a stable order: the owners a pending send can live in.
    fn submission_owners(&self) -> Vec<SubmissionAccount> {
        let session = self.client.session();
        let mut owners: Vec<&str> = session
            .accounts()
            .map(crate::core::id::AccountId::as_str)
            .collect();
        owners.sort_unstable();
        owners.dedup();
        owners
            .into_iter()
            .filter_map(|owner| self.submission_owner(owner))
            .collect()
    }

    /// The `maxDelayedSend` window of one Submission account, read from the
    /// live session for every owner alike, so a window changed since open
    /// applies to the primary as it does to any other owner.
    fn max_delayed_send_of(&self, account: &str) -> usize {
        self.client
            .session()
            .account(account)
            .and_then(|account| account.submission_capabilities())
            .map_or(0, crate::email::SubmissionCapabilities::max_delayed_send)
    }

    /// The account owning a mailbox id, refused locally when unroutable.
    fn mail_for_container(
        &self,
        container: &ContainerId,
        operation: AccountOperation,
    ) -> Result<MailAccount, AccountError> {
        self.registry.object(&container.0).cloned().ok_or_else(|| {
            super::error::no_route(
                operation,
                bifrost_types::ResourceKind::Mailbox,
                &container.0,
                ErrorScope::Mailbox {
                    id: container.0.clone().into(),
                },
            )
        })
    }

    /// Draft handles contain only an Email id, so the whole draft lifecycle
    /// must use one account namespace. Submission is selected when present,
    /// matching draft_send; Mail remains the usable fallback on accounts
    /// without Submission, where sending a draft is unavailable.
    fn draft_account(&self, op: AccountOperation) -> Result<MailAccount, AccountError> {
        draft_mail_account(
            &self.registry.primary,
            self.registry.family(&self.registry.families.submission),
            op,
        )
    }

    /// The owning shared-account identity for a foreign `Folder` scope,
    /// or `None` for a primary scope. Drives the revocation-isolation
    /// decision (quarantine the foreign scope vs escalate account-wide).
    pub(crate) fn owner_of_scope(&self, scope: &CursorScope) -> Option<bifrost_types::PrincipalId> {
        match self.registry.scope(scope) {
            super::registry::Route::Shared(slot) => {
                Some(bifrost_types::PrincipalId(slot.mail.id_str().to_owned()))
            }
            super::registry::Route::Primary(_) | super::registry::Route::Departed => None,
        }
    }

    pub(crate) fn is_unregistered_foreign_scope(&self, scope: &CursorScope) -> bool {
        matches!(self.registry.scope(scope), super::registry::Route::Departed)
    }

    pub(crate) fn cursor_scopes(&self) -> Vec<CursorScope> {
        self.registry.cursor_scopes()
    }

    pub(crate) fn foreign_owner_memberships(&self) -> Vec<MembershipScope> {
        self.registry.memberships()
    }

    /// A push handle no other account instance can have minted:
    /// `jmap-ws-<32 hex digits>`, 128 random bits.
    ///
    /// The handle keys this instance's in-memory subscription map, and
    /// `bifrost-sync` retries an orphaned handle's `push_unsubscribe` against
    /// whichever instance of the account is current. A per-instance counter
    /// restarted at 1, so a replacement's own handle could equal the orphan
    /// and the stale retry narrowed the replacement's live push. A failing
    /// entropy source is a persistent host fault, reported as the client's
    /// own runtime failure rather than retried.
    pub(crate) fn new_subscription_handle() -> Result<SubscriptionHandle, AccountError> {
        let mut bytes = [0_u8; 16];
        getrandom::fill(&mut bytes).map_err(|error| {
            super::error::internal_runtime_failure(
                AccountOperation::PushSubscribe,
                format!("push handle entropy source failed: {error}"),
            )
        })?;
        let token: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
        Ok(SubscriptionHandle(format!("jmap-ws-{token}")))
    }
}

/// Every scope is one full walk. Email pages within that walk by anchor;
/// splitting it into positional partitions would discard that anchor at
/// every engine boundary and make deletion shifts lossy again.
fn partitioning_for_scope(
    _scope: &CursorScope,
    _max_objects_in_get: usize,
) -> InventoryPartitioning {
    InventoryPartitioning::Full
}

/// Probe the selected account immediately before returning a cursor, once
/// the scope's open-time seed is spent or stale (see [`OpenSeeds`]):
/// reusing that state for every later `RestartScope` could repeat
/// `cannotCalculateChanges` forever after the server expires it.
async fn fresh_cursor_establishment(
    mail: MailAccount,
    scope: CursorScope,
) -> Result<CursorEstablishment, AccountError> {
    let email_states = mail.email_states.clone();
    let data_type = state::JmapScopeRepr::from_cursor_scope(&scope)
        .ok()
        .and_then(|scope| scope.data_type());
    match &data_type {
        Some(crate::DataType::Email | crate::DataType::Mailbox) => {}
        _ => return Err(unseeded_scope_error(scope)),
    };
    // Capture the cache value before the network read. If a concurrent
    // mutation advances it while the probe is in flight, the CAS below keeps
    // that newer state instead of replacing it with this probe's older one.
    let cached_before_probe = email_states.guard().await;
    let state_string = match data_type {
        Some(crate::DataType::Email) => mail
            .call(crate::email::EmailGet::new().ids(Vec::<crate::email::EmailId>::new()))
            .await
            .map(|response| response.into_state().into_string()),
        Some(crate::DataType::Mailbox) => mail
            .call(crate::mailbox::MailboxGet::new().ids(Vec::<crate::mailbox::MailboxId>::new()))
            .await
            .map(|response| response.into_state().into_string()),
        _ => unreachable!("scope kind was checked above"),
    }
    .map_err(|error| {
        super::error::into_account_error(
            error,
            super::error::JmapErrorContext::cursor(
                AccountOperation::EstablishCursor,
                scope.clone(),
            ),
        )
    })?;
    if matches!(data_type, Some(crate::DataType::Email)) {
        email_states
            .observe_probe(cached_before_probe.as_ref(), state_string.clone().into())
            .await;
    }
    Ok(cursor_from_state(scope, mail.id_str(), state_string))
}

fn cursor_from_state(
    scope: CursorScope,
    account: &str,
    state_string: String,
) -> CursorEstablishment {
    let server_state = state::encode_for_scope(&scope, account, state_string)
        .expect("seeded JMAP cursor scopes have encodable payloads");
    CursorEstablishment::Ready(ChangeCursor {
        scope,
        server_state,
        advanced_through: None,
        envelope_version: bifrost_types::TraitEnvelopeVersion::new(
            state::OUTER_CURSOR_ENVELOPE_VERSION,
        ),
    })
}

/// An unseeded scope is unsupported rather than a cursor over an empty
/// state, which would present as a working cursor that returns nothing.
fn unseeded_scope_error(scope: CursorScope) -> AccountError {
    super::error::unsupported_error(
        AccountOperation::EstablishCursor,
        Some(ErrorScope::Cursor(scope)),
        bifrost_types::UnsupportedReason::CursorScope,
        "JMAP did not seed a cursor for this scope",
    )
}

/// A draft must live where it will be submitted. Refuse a Submission account
/// without Mail instead of silently creating the draft in another namespace.
fn draft_mail_account(
    mail: &MailAccount,
    submission: Option<&SubmissionAccount>,
    op: AccountOperation,
) -> Result<MailAccount, AccountError> {
    match submission {
        Some(slot) => slot
            .view::<crate::core::capability::Mail>()
            .map_err(|error| {
                super::error::into_account_error(error, super::error::JmapErrorContext::new(op))
            }),
        None => Ok(mail.clone()),
    }
}

/// Uploaded blob ids are account scoped, just like the drafts consuming them.
fn upload_draft_attachment(
    mail: &MailAccount,
    submission: Option<&SubmissionAccount>,
    bytes: AccountStream<Result<bytes::Bytes, AccountError>>,
    mime: String,
) -> AccountFuture<Result<AttachmentHandle, AccountError>> {
    match submission {
        Some(submission) => pim::attachment_upload(submission.clone(), bytes, mime),
        None => pim::attachment_upload(mail.clone(), bytes, mime),
    }
}

/// Pure descriptor logic behind `Account::describe_cursor`, split out
/// for direct testing.
///
/// Decoding alone is not support: legacy `Thread` and `Query` cursors
/// still decode (their scope tags survive the envelope bump so old
/// durable rows stay readable) but `changes::stream` terminates both
/// `Unsupported(SyncChanges)` - thread inventory derives from Email
/// inventory, and the v1 contract registers no query definitions to
/// turn a query id into a filter. Reporting `Cheap`/`ServerCursor` for
/// one would promise a strategy that dies on its first poll, so only
/// the scopes the change stream actually drives report one.
fn describe_cursor_support(cursor: &ChangeCursor) -> CursorDescriptor {
    let supported = state::decode_cursor(cursor)
        .ok()
        .and_then(|(scope, _, _)| scope.data_type())
        .is_some();
    CursorDescriptor {
        cost_class: if supported {
            CostClass::Cheap
        } else {
            CostClass::Expensive
        },
        strategy: if supported {
            SyncStrategy::ServerCursor
        } else {
            SyncStrategy::None
        },
        freshness: None,
    }
}

impl Account for JmapAccount {
    fn protocol(&self) -> bifrost_types::Protocol {
        bifrost_types::Protocol::Jmap
    }

    fn capabilities(&self) -> &AccountCapabilities {
        &self.caps
    }

    fn set_priority(&self, priority: Priority) {
        self.client.transport().set_priority(priority);
    }

    fn set_bandwidth_cap(&self, bps: Option<bifrost_types::BandwidthCap>) {
        self.client.transport().set_bandwidth_cap(bps);
    }

    fn describe_cursor(&self, cursor: &ChangeCursor) -> CursorDescriptor {
        let mut descriptor = describe_cursor_support(cursor);
        if self.is_unregistered_foreign_scope(&cursor.scope) {
            descriptor.cost_class = CostClass::Expensive;
            descriptor.strategy = SyncStrategy::None;
        }
        descriptor
    }

    fn discover_cursor_scopes(&self) -> AccountStream<SyncEvent<CursorScope>> {
        discover::cursor_scopes(self.cursor_scopes())
    }

    fn discover_topology(&self) -> AccountStream<SyncEvent<TopologyDiscovery>> {
        discover::topology(&self.registry)
    }

    fn discover_memberships(&self) -> AccountStream<SyncEvent<MembershipScope>> {
        discover::memberships(
            self.registry.primary.mail.clone(),
            self.foreign_owner_memberships(),
        )
    }

    fn scope_lifecycle_stream(&self) -> AccountStream<ScopeLifecycleEvent> {
        discover::scope_lifecycle(
            self.registry.primary.mail.clone(),
            self.registry.primary.limits,
            Arc::clone(&self.lifecycle_topology),
            self.shutdown.clone(),
            self.client.clone(),
        )
    }

    fn establish_initial_cursor(
        &self,
        scope: CursorScope,
    ) -> AccountFuture<Result<CursorEstablishment, AccountError>> {
        if !self.registry.seeded(&scope) {
            return Box::pin(async move { Err(unseeded_scope_error(scope)) });
        }
        if let Some(cursor) = self.open_seeds.take(&scope, tokio::time::Instant::now()) {
            return Box::pin(async move { Ok(CursorEstablishment::Ready(cursor)) });
        }
        let mail = self.slot_for_scope(&scope).clone();
        Box::pin(fresh_cursor_establishment(mail, scope))
    }

    fn inventory_stream(&self, scope: CursorScope) -> AccountStream<InventoryEvent> {
        if self.is_unregistered_foreign_scope(&scope) {
            let domain = bifrost_types::CoverageDomain::full(scope.clone());
            let err =
                super::error::unregistered_foreign_scope(scope, AccountOperation::SyncInventory);
            return Box::pin(
                async_stream::stream! { yield super::error::terminated(err); }
                    .map(bifrost_types::lift_complete_walk(domain)),
            );
        }
        let mail = self.slot_for_scope(&scope).clone();
        let owner = self.owner_of_scope(&scope);
        let domain = bifrost_types::CoverageDomain::full(scope.clone());
        Box::pin(
            inventory::stream(mail.mail, mail.limits, scope, owner)
                .map(bifrost_types::lift_complete_walk(domain)),
        )
    }

    fn cursor_selection_changed(&self, cursor: &ChangeCursor) -> bool {
        matches!(
            state::decode_cursor(cursor),
            Ok((state::JmapScopeRepr::Email | state::JmapScopeRepr::Mailbox, account, _))
                if account != self.registry.primary.mail.id_str()
        )
    }

    fn rebaseline_domain(
        &self,
        cursor: &ChangeCursor,
    ) -> Result<bifrost_types::RebaselineDomain, AccountError> {
        let unsupported =
            || AccountError::unsupported(AccountOperation::SyncInventory, self.protocol());
        let (scope, account, _) = state::decode_cursor(cursor)
            .map_err(|error| super::error::change_cursor_error(error, cursor.scope.clone()))?;
        if !self.registry.seeded(&cursor.scope)
            || account != self.slot_for_scope(&cursor.scope).mail.id_str()
        {
            return Err(unsupported());
        }
        let ty = match scope {
            state::JmapScopeRepr::Email => ObjectType::Email,
            state::JmapScopeRepr::Mailbox => ObjectType::Mailbox,
            state::JmapScopeRepr::Folder { mailbox_id, .. } if mailbox_id.is_empty() => {
                ObjectType::Email
            }
            _ => return Err(unsupported()),
        };
        Ok(bifrost_types::RebaselineDomain::JmapAccountType {
            account: bifrost_types::PrincipalId(account),
            ty,
            authoritative_memberships: true,
        })
    }

    fn rebaseline_stream(&self, cursor: &ChangeCursor) -> AccountStream<InventoryEvent> {
        match self.rebaseline_domain(cursor) {
            Ok(bifrost_types::RebaselineDomain::JmapAccountType { ty, .. }) => {
                super::rebaseline::stream(
                    self.slot_for_scope(&cursor.scope).clone(),
                    cursor.scope.clone(),
                    ty,
                    self.owner_of_scope(&cursor.scope).is_some(),
                )
            }
            Ok(_) => unreachable!("JMAP only returns its account/type domain"),
            Err(error) => Box::pin(futures::stream::once(async {
                InventoryEvent::Terminated(error)
            })),
        }
    }

    fn inventory_partitioning(&self, scope: &CursorScope) -> InventoryPartitioning {
        partitioning_for_scope(scope, self.registry.primary.limits.max_objects_in_get.get())
    }

    fn inventory_partition_stream(
        &self,
        scope: CursorScope,
        partition: InventoryPartition,
    ) -> AccountStream<InventoryEvent> {
        if self.is_unregistered_foreign_scope(&scope) {
            let domain = bifrost_types::CoverageDomain::full(scope.clone());
            let err =
                super::error::unregistered_foreign_scope(scope, AccountOperation::SyncInventory);
            return Box::pin(
                async_stream::stream! { yield super::error::terminated(err); }
                    .map(bifrost_types::lift_complete_walk(domain)),
            );
        }
        let mail = self.slot_for_scope(&scope).clone();
        let owner = self.owner_of_scope(&scope);
        // The domain is the PARTITION's extent, not the scope's. A partition
        // that finished cleanly proves nothing about its neighbours, and a
        // full-scope claim here would discharge their debt for free.
        //
        // `uid_validity` is unused: JMAP advertises `Time` / `PageCount`
        // partitioning, never `Uid`, so the UID arm is unreachable from this
        // account.
        let domain = bifrost_types::CoverageDomain::for_partition(scope.clone(), &partition);
        Box::pin(
            inventory::stream_partition(mail.mail, mail.limits, scope, partition, owner)
                .map(bifrost_types::lift_complete_walk(domain)),
        )
    }

    fn get_stream(
        &self,
        ids: AccountStream<ObjectId>,
        projection: Projection,
    ) -> AccountStream<SyncEvent<ItemOutcome<HydratedObject>>> {
        // Email/get is account scoped. The object route also covers a
        // separate Submission account without a discovered changes scope.
        hydrate::stream(Arc::clone(&self.registry), ids, projection)
    }

    fn changes_stream(
        &self,
        cursor: ChangeCursor,
    ) -> AccountStream<SyncEvent<bifrost_types::Change>> {
        // The envelope first: a cursor from an older encoding must reach its
        // schema refusal (which clears the account and reseeds it) even when
        // its scope no longer routes, or a retired share's cursor would only
        // ever be answered `ScopeRevoked` and its account never reseeded.
        if let Err(err) = state::decode_cursor(&cursor) {
            let err = super::error::change_cursor_error(err, cursor.scope);
            return Box::pin(async_stream::stream! { yield super::error::terminated(err); });
        }
        if self.is_unregistered_foreign_scope(&cursor.scope) {
            let err = super::error::unregistered_foreign_scope(
                cursor.scope,
                AccountOperation::SyncChanges,
            );
            return Box::pin(async_stream::stream! { yield super::error::terminated(err); });
        }
        let mail = self.slot_for_scope(&cursor.scope).clone();
        changes::stream(mail, cursor)
    }

    fn push_subscribe(
        &self,
        scopes: &[CursorScope],
    ) -> AccountFuture<Result<bifrost_types::PushSubscription, AccountError>> {
        if let Err(error) = push::check_subscribe_available(self.caps.push, &self.closed) {
            return refused(error);
        }
        if scopes.is_empty() {
            return refused(super::error::empty_push_scopes());
        }
        let scopes = scopes.to_vec();
        // A departed share cannot produce hints in this session. Keep its
        // original position so the user sees it refused alongside any
        // reachable scopes that are subscribed.
        let registered: Vec<bool> = scopes
            .iter()
            .map(|scope| !self.is_unregistered_foreign_scope(scope))
            .collect();
        let routed_scopes = scopes
            .iter()
            .zip(&registered)
            .filter(|(_, registered)| **registered)
            .map(|(scope, _)| scope.clone())
            .collect();
        let future = push::subscribe(
            self.client.clone(),
            self.caps.push,
            Self::new_subscription_handle,
            routed_scopes,
            push::SubscribeState {
                subscriptions: Arc::clone(&self.subscriptions),
                enabled: Arc::clone(&self.ws.enabled),
                push_state: Arc::clone(&self.ws.push_state),
                closed: Arc::clone(&self.closed),
            },
        );
        Box::pin(async move {
            let (handle, accepted) = future.await?;
            let mut accepted = accepted.into_iter();
            let accepted: Vec<bool> = registered
                .into_iter()
                .map(|registered| registered && accepted.next().unwrap_or(false))
                .collect();
            let expected = (0..scopes.len())
                .map(bifrost_types::SubmissionIndex)
                .collect::<Vec<_>>();
            let mut outcomes = bifrost_types::BatchOutcomeBuilder::new();
            for ((id, scope), accepted) in expected.iter().copied().zip(scopes).zip(accepted) {
                if accepted {
                    outcomes.push_succeeded(id, scope);
                } else {
                    outcomes.push_failed(
                        id,
                        super::error::unsupported_error(
                            AccountOperation::PushSubscribe,
                            Some(bifrost_types::ErrorScope::Cursor(scope)),
                            bifrost_types::UnsupportedReason::CursorScope,
                            "JMAP push requires a supported scope in a registered account",
                        ),
                    );
                }
            }
            bifrost_types::PushSubscription::new(
                handle,
                outcomes
                    .finalize(&expected)
                    .expect("every requested push scope is accounted for once"),
            )
            .map_err(|failure| {
                super::error::internal_invariant(
                    AccountOperation::PushSubscribe,
                    format!("JMAP push subscription invariant failed: {failure}"),
                )
            })
        })
    }

    fn push_unsubscribe(
        &self,
        handle: SubscriptionHandle,
    ) -> AccountFuture<Result<(), AccountError>> {
        push::unsubscribe(
            self.client.clone(),
            handle,
            Arc::clone(&self.subscriptions),
            Arc::clone(&self.ws.enabled),
            Arc::clone(&self.ws.push_state),
        )
    }

    fn push_withdraw_scope(&self, scope: &CursorScope) {
        self.subscriptions.set_withdrawn(scope, true);
    }

    fn push_restore_scope(&self, scope: &CursorScope) {
        self.subscriptions.set_withdrawn(scope, false);
    }

    fn push_lanes(&self) -> Vec<bifrost_types::PushLaneSpec> {
        if !self.ws.available {
            return Vec::new();
        }
        vec![bifrost_types::PushLaneSpec {
            lane: bifrost_types::PushLane(0),
            kind: bifrost_types::PushLaneKind::Connection,
            backoff: bifrost_types::BackoffPolicy::new(
                self.ws.policy.initial,
                self.ws.policy.max,
                false,
            ),
        }]
    }
    fn push_stream(
        &self,
        lane: bifrost_types::PushLane,
        stop: bifrost_types::SessionStop,
        _gate: bifrost_types::PushGate,
    ) -> AccountStream<bifrost_types::PushSessionEvent> {
        if lane != bifrost_types::PushLane(0) || !self.ws.available {
            return Box::pin(futures::stream::iter([
                bifrost_types::PushSessionEvent::Failed(bifrost_types::push_lane_contract_error(
                    bifrost_types::Protocol::Jmap,
                    lane,
                    "not a lane of this account",
                )),
            ]));
        }
        push::session(
            self.client.clone(),
            Arc::clone(&self.subscriptions),
            Arc::clone(&self.ws.enabled),
            Arc::clone(&self.ws.push_state),
            self.shutdown.clone(),
            self.ws.policy,
            Arc::clone(&self.ws.routing),
            self.ws.lease.clone(),
            stop,
        )
    }

    fn open_blob(&self, handle: BlobHandle) -> AccountStream<SyncEvent<bytes::Bytes>> {
        blob::open(Arc::clone(&self.registry), handle)
    }

    fn open_blob_range(
        &self,
        handle: BlobHandle,
        range: ByteRange,
    ) -> AccountStream<SyncEvent<bytes::Bytes>> {
        blob::open_range(handle, range)
    }

    fn open_raw_rfc822(&self, message: ObjectId) -> AccountStream<SyncEvent<bytes::Bytes>> {
        blob::open_raw_rfc822(Arc::clone(&self.registry), message)
    }

    fn bulk_set_flags(
        &self,
        targets: AccountStream<ObjectId>,
        stop: bifrost_types::BulkStop,
        op: bifrost_types::FlagOp,
    ) -> bifrost_types::BulkMutationStream {
        mutation::set_flags(
            Arc::clone(&self.registry),
            targets,
            super::mail_set::BulkDispatch::new(stop, Arc::clone(&self.bulk_gate)),
            op,
        )
    }

    fn bulk_set_flags_if_version(
        self: Arc<Self>,
        targets: AccountStream<bifrost_types::MailMutationTarget>,
        stop: bifrost_types::BulkStop,
        op: bifrost_types::FlagOp,
    ) -> bifrost_types::BulkMutationStream {
        mutation::versioned_stream(
            Arc::clone(&self.registry),
            targets,
            super::mail_set::BulkDispatch::new(stop, Arc::clone(&self.bulk_gate)),
            mutation::MutationKind::Flags(op),
        )
    }

    fn bulk_move_if_version(
        self: Arc<Self>,
        targets: AccountStream<bifrost_types::MailMutationTarget>,
        stop: bifrost_types::BulkStop,
        destination: MembershipScope,
    ) -> bifrost_types::BulkMutationStream {
        let MembershipScope::Mailbox(mailbox) = destination else {
            self.bulk_gate.register(&stop);
            return bifrost_types::mutation::versioned_mail_stream(targets, stop, |target, _| {
                bifrost_types::mutation::refused_mail_target(
                    target.id,
                    super::error::unsupported(bifrost_types::AccountOperation::BulkMove),
                )
            });
        };
        mutation::versioned_stream(
            Arc::clone(&self.registry),
            targets,
            super::mail_set::BulkDispatch::new(stop, Arc::clone(&self.bulk_gate)),
            mutation::MutationKind::Move(crate::mailbox::MailboxId::new(mailbox.0)),
        )
    }

    fn bulk_destroy_if_version(
        self: Arc<Self>,
        targets: AccountStream<bifrost_types::MailMutationTarget>,
        stop: bifrost_types::BulkStop,
    ) -> bifrost_types::BulkMutationStream {
        mutation::versioned_stream(
            Arc::clone(&self.registry),
            targets,
            super::mail_set::BulkDispatch::new(stop, Arc::clone(&self.bulk_gate)),
            mutation::MutationKind::Destroy,
        )
    }

    fn bulk_move_from_if_version(
        self: Arc<Self>,
        targets: AccountStream<bifrost_types::MailMutationTarget>,
        stop: bifrost_types::BulkStop,
        destination: MembershipScope,
        _source: Option<MembershipScope>,
    ) -> bifrost_types::BulkMutationStream {
        self.bulk_move_if_version(targets, stop, destination)
    }

    fn bulk_move(
        &self,
        targets: AccountStream<ObjectId>,
        stop: bifrost_types::BulkStop,
        destination: MembershipScope,
    ) -> bifrost_types::BulkMutationStream {
        mutation::move_to(
            Arc::clone(&self.registry),
            targets,
            super::mail_set::BulkDispatch::new(stop, Arc::clone(&self.bulk_gate)),
            destination,
        )
    }

    fn bulk_destroy(
        &self,
        targets: AccountStream<ObjectId>,
        stop: bifrost_types::BulkStop,
    ) -> bifrost_types::BulkMutationStream {
        mutation::destroy(
            Arc::clone(&self.registry),
            targets,
            super::mail_set::BulkDispatch::new(stop, Arc::clone(&self.bulk_gate)),
        )
    }

    fn add_to_container(
        &self,
        target: MutationTarget,
        container: ContainerId,
    ) -> AccountFuture<Result<(), AccountError>> {
        match self.mail_for_mutation_target(&target, AccountOperation::AddToContainer) {
            Ok(mail) => pim::add_to_container(mail, target, container),
            Err(error) => refused(error),
        }
    }

    fn remove_from_container(
        &self,
        target: MutationTarget,
        container: ContainerId,
    ) -> AccountFuture<Result<(), AccountError>> {
        match self.mail_for_mutation_target(&target, AccountOperation::RemoveFromContainer) {
            Ok(mail) => pim::remove_from_container(mail, target, container),
            Err(error) => refused(error),
        }
    }

    fn set_keyword(
        &self,
        target: MutationTarget,
        keyword: bifrost_types::Flag,
        value: bool,
    ) -> AccountFuture<Result<(), AccountError>> {
        match self.mail_for_mutation_target(&target, AccountOperation::SetKeyword) {
            Ok(mail) => pim::set_keyword(mail, target, keyword, value),
            Err(error) => refused(error),
        }
    }

    fn set_label_membership(
        &self,
        _target: MutationTarget,
        _label: ContainerId,
        _value: bool,
    ) -> AccountFuture<Result<(), AccountError>> {
        let err = super::error::unsupported_error(
            AccountOperation::SetLabelMembership,
            None,
            bifrost_types::UnsupportedReason::OperationUnavailable,
            "JMAP does not support label membership",
        );
        Box::pin(async move { Err(err) })
    }

    fn set_category(
        &self,
        _target: MutationTarget,
        _category: String,
        _value: bool,
    ) -> AccountFuture<Result<(), AccountError>> {
        let err = super::error::unsupported_error(
            AccountOperation::SetCategory,
            None,
            bifrost_types::UnsupportedReason::OperationUnavailable,
            "JMAP does not support categories",
        );
        Box::pin(async move { Err(err) })
    }

    fn set_extended_property(
        &self,
        _target: MutationTarget,
        _property_id: String,
        _value: Option<String>,
    ) -> AccountFuture<Result<(), AccountError>> {
        let err = super::error::unsupported_error(
            AccountOperation::SetExtendedProperty,
            None,
            bifrost_types::UnsupportedReason::OperationUnavailable,
            "JMAP does not support extended properties",
        );
        Box::pin(async move { Err(err) })
    }

    fn set_is_read(
        &self,
        target: MutationTarget,
        is_read: bool,
    ) -> AccountFuture<Result<(), AccountError>> {
        match self.mail_for_mutation_target(&target, AccountOperation::SetKeyword) {
            Ok(mail) => pim::set_is_read(mail, target, is_read),
            Err(error) => refused(error),
        }
    }

    fn set_importance(
        &self,
        target: MutationTarget,
        level: Importance,
    ) -> AccountFuture<Result<(), AccountError>> {
        match self.mail_for_mutation_target(&target, AccountOperation::SetKeyword) {
            Ok(mail) => pim::set_importance(mail, target, level),
            Err(error) => refused(error),
        }
    }

    fn send_message(
        &self,
        request: SendRequest,
    ) -> AccountFuture<Result<SendReceipt, AccountError>> {
        if let Some(send_as) = request.send_as.as_ref() {
            let id = send_as.mailbox().0.clone();
            if let Err(err) = route_send_as(
                send_as,
                !!self.registry.has_shared_submission(),
                request.scheduled.is_some(),
                self.registry.shared_slot(id.as_str()).is_some(),
                self.registry
                    .shared_slot(&id)
                    .is_some_and(|slot| slot.submission),
            ) {
                return Box::pin(async move { Err(err) });
            }
            let mail = self
                .registry
                .shared_slot(id.as_str())
                .cloned()
                .expect("route_send_as validated shared-slot membership");
            let mail = match mail.view::<crate::core::capability::Submission>() {
                Ok(account) => account,
                Err(error) => {
                    let error = super::error::into_account_error(
                        error,
                        super::error::JmapErrorContext::new(AccountOperation::Send),
                    );
                    return Box::pin(async move { Err(error) });
                }
            };
            // The delegate named in Sender: the first discovered own address
            // (discovery keeps only addr-specs). The session username is a
            // credential name, not evidence of a mailbox, so with no
            // discovered address the send reads the personal account's
            // identities, the username only corroborating which.
            let self_address = self
                .self_emails
                .first()
                .cloned()
                .map(bifrost_types::Address::bare);
            let username = self.client.session().username().trim().to_owned();
            return pim::send_message(
                mail,
                0,
                Some(pim::ForeignSubmission {
                    mode: send_as.clone(),
                    self_address,
                    personal: self.personal_submission(),
                    hints: (!username.is_empty())
                        .then_some(username)
                        .into_iter()
                        .collect(),
                }),
                Vec::new(),
                request,
            );
        }
        let Some(submission) = self
            .registry
            .family(&self.registry.families.submission)
            .cloned()
        else {
            let err = super::error::unsupported_error(
                AccountOperation::Send,
                None,
                bifrost_types::UnsupportedReason::SubmissionUnavailable,
                "JMAP submission capability not available",
            );
            return Box::pin(async move { Err(err) });
        };
        // Route through the resolved `Submission`-capability account
        // handle, not `self.registry.primary.mail`. They are usually the same accountId,
        // but `primary_account::<Submission>()` can resolve a distinct
        // account; the draft `Email/set` and the `EmailSubmission/set`
        // must both target the submission account.
        pim::send_message(
            submission,
            self.registry.families.max_delayed_send,
            None,
            self.personal_identity_hints(),
            request,
        )
    }

    fn send_raw_message(
        &self,
        raw: bytes::Bytes,
        save_to_sent: Option<bool>,
    ) -> AccountFuture<Result<SendReceipt, AccountError>> {
        let Some(submission) = self
            .registry
            .family(&self.registry.families.submission)
            .cloned()
        else {
            let err = super::error::unsupported_error(
                AccountOperation::Send,
                None,
                bifrost_types::UnsupportedReason::SubmissionUnavailable,
                "JMAP submission capability not available",
            );
            return Box::pin(async move { Err(err) });
        };
        // Same submission-account routing as `send_message`: the import +
        // EmailSubmission must both target the submission-capable account.
        pim::send_raw_message(
            submission,
            raw,
            save_to_sent,
            self.personal_identity_hints(),
        )
    }

    fn attachment_upload(
        &self,
        bytes: AccountStream<Result<bytes::Bytes, AccountError>>,
        mime: String,
    ) -> AccountFuture<Result<AttachmentHandle, AccountError>> {
        upload_draft_attachment(
            &self.registry.primary,
            self.registry.family(&self.registry.families.submission),
            bytes,
            mime,
        )
    }

    fn host_attachment(
        &self,
        _bytes: bytes::Bytes,
        _meta: CloudUploadMeta,
    ) -> AccountFuture<Result<HostedAttachment, AccountError>> {
        let err = super::error::unsupported_error(
            AccountOperation::HostAttachment,
            None,
            bifrost_types::UnsupportedReason::OperationUnavailable,
            "JMAP has no cloud-drive attachment hosting",
        );
        Box::pin(async move { Err(err) })
    }

    fn draft_create(
        &self,
        patch: DraftPatch,
    ) -> AccountFuture<Result<bifrost_types::Created<DraftHandle>, AccountError>> {
        let draft_account = match self.draft_account(AccountOperation::DraftCreate) {
            Ok(account) => account,
            Err(error) => return Box::pin(async move { Err(error) }),
        };
        pim::draft_create(draft_account, patch)
    }

    fn draft_update(
        &self,
        draft: DraftHandle,
        patch: bifrost_types::DraftEdit,
    ) -> AccountFuture<Result<bifrost_types::DraftUpdated, AccountError>> {
        let draft_account = match self.mail_for_draft(&draft, AccountOperation::DraftUpdate) {
            Ok(account) => account,
            Err(error) => return refused(error),
        };
        // The pending-submission check reads the draft's own account: a
        // submission elsewhere naming the same native Email id says nothing
        // about this draft.
        let submission = draft_account
            .view::<crate::core::capability::Submission>()
            .ok();
        pim::draft_update(draft_account, submission, draft, patch)
    }

    fn draft_discard(&self, draft: DraftHandle) -> AccountFuture<Result<(), AccountError>> {
        match self.mail_for_draft(&draft, AccountOperation::DraftDiscard) {
            Ok(account) => {
                // The pending-submission check reads the draft's own
                // account, as `draft_update` does.
                let submission = account.view::<crate::core::capability::Submission>().ok();
                pim::draft_discard(account, submission, draft)
            }
            Err(error) => refused(error),
        }
    }

    fn draft_send(
        &self,
        draft: DraftHandle,
        save_to_sent: Option<bool>,
        scheduled: Option<std::time::SystemTime>,
        origination_date: Option<std::time::SystemTime>,
    ) -> AccountFuture<Result<SendReceipt, AccountError>> {
        // RFC 8621 makes an existing Email's Date immutable, so an
        // origination instant is applied by sending a restamped staging
        // Email in the draft's place (`pim::draft_send_at`). The advertised flags gate the door before any handle is read: a
        // session whose Submission family is off, or whose window is zero
        // for a scheduled send, refuses exactly as `pim_methods` says.
        if self.registry.families.submission.is_none() {
            return refused(super::error::unsupported_error(
                AccountOperation::DraftSend,
                None,
                bifrost_types::UnsupportedReason::SubmissionUnavailable,
                "JMAP submission capability not available",
            ));
        }
        if scheduled.is_some() && self.registry.families.max_delayed_send == 0 {
            return refused(super::error::unsupported_error(
                AccountOperation::DraftSend,
                None,
                bifrost_types::UnsupportedReason::ScheduledSendUnavailable,
                "JMAP relay advertises no scheduled-send window",
            ));
        }
        // The draft is submitted from the account that holds it, whichever
        // account is the Submission primary now: the `EmailSubmission/set`
        // and the Sent-folder move both target the draft's own account.
        let draft_account = match self.mail_for_draft(&draft, AccountOperation::DraftSend) {
            Ok(account) => account,
            Err(error) => return refused(error),
        };
        let Ok(submission) = draft_account.view::<crate::core::capability::Submission>() else {
            return refused(super::error::unsupported_error(
                AccountOperation::DraftSend,
                None,
                bifrost_types::UnsupportedReason::SubmissionUnavailable,
                "JMAP submission capability not available",
            ));
        };
        let max_delayed_send = self.max_delayed_send_of(submission.id_str());
        pim::draft_send_at(
            submission,
            draft,
            save_to_sent,
            scheduled,
            origination_date,
            max_delayed_send,
        )
    }

    fn cancel_scheduled_send(
        &self,
        handle: bifrost_types::ScheduledSendHandle,
    ) -> AccountFuture<Result<bifrost_types::CancelSendReceipt, AccountError>> {
        // Not gated by `scheduled_send`: that flag describes scheduling a new
        // send through this session's Submission primary, while a handle
        // names a send already queued in its owner. An Outlook user whose
        // scheduling window was turned off after queueing still expects to
        // cancel the pending send, and cancelling needs no window, only the
        // owner's Submission, which the routing below checks.
        match self.submission_for_handle(&handle, AccountOperation::CancelScheduledSend) {
            Ok(submission) => pim::cancel_scheduled_send(submission, handle),
            Err(error) => refused(error),
        }
    }

    fn abandon_scheduled_send_claim(
        &self,
        message: ObjectId,
    ) -> AccountFuture<Result<bool, AccountError>> {
        let operation = AccountOperation::RescheduleSend;
        let mail = match self
            .mail_for_mutation_target(&MutationTarget::Message(message.clone()), operation)
        {
            Ok(mail) => mail,
            Err(error) => return refused(error),
        };
        Box::pin(async move {
            let native = mail.family_wire(&message.0, operation)?;
            pim::filed_send::abandon(&mail, &crate::email::EmailId::new(native))
                .await
                .map_err(|error| {
                    super::error::into_account_error(
                        error,
                        super::error::JmapErrorContext::new(operation),
                    )
                })
        })
    }

    fn reschedule_send(
        &self,
        handle: bifrost_types::ScheduledSendHandle,
        scheduled: std::time::SystemTime,
    ) -> AccountFuture<Result<bifrost_types::ScheduledSendHandle, AccountError>> {
        // The cancel + recreate both target the handle's owner, and the
        // replacement is bounded by that owner's own delay window, which is
        // the only window that matters: the session-wide `scheduled_send`
        // flag reads the Submission primary, which need not be the owner.
        let submission = match self.submission_for_handle(&handle, AccountOperation::RescheduleSend)
        {
            Ok(submission) => submission,
            Err(error) => return refused(error),
        };
        let max_delayed_send = self.max_delayed_send_of(submission.id_str());
        if max_delayed_send == 0 {
            return refused(super::error::unsupported_error(
                AccountOperation::RescheduleSend,
                None,
                bifrost_types::UnsupportedReason::ScheduledSendUnavailable,
                "JMAP scheduled send not available",
            ));
        }
        pim::reschedule_send(submission, max_delayed_send, handle, scheduled)
    }

    fn scheduled_sends_list(
        &self,
    ) -> AccountFuture<Result<bifrost_types::Page<bifrost_types::ScheduledSend>, AccountError>>
    {
        // Every owner a handle could route to, by the same rule: a send
        // queued from a shared account's draft, or under a primary that has
        // since changed, is listed with the handle that reaches it.
        pim::scheduled_sends_list(
            self.submission_owners(),
            Arc::clone(&self.held_sweep_positions),
        )
    }

    fn search(
        &self,
        request: SearchRequest,
    ) -> AccountFuture<Result<bifrost_types::ThreadSearchPage, AccountError>> {
        pim::search(Arc::clone(&self.registry), request)
    }

    fn search_messages(
        &self,
        request: SearchRequest,
    ) -> AccountFuture<Result<Page<ObjectId>, AccountError>> {
        pim::search_messages(Arc::clone(&self.registry), request)
    }

    fn containers_list(&self) -> AccountFuture<Result<ContainerList, AccountError>> {
        pim::containers_list(Arc::clone(&self.registry))
    }

    fn container_create(
        &self,
        kind: ContainerKind,
        name: String,
        parent: Option<ContainerId>,
        style: Option<bifrost_types::ContainerStyle>,
    ) -> AccountFuture<Result<bifrost_types::Created<ContainerId>, AccountError>> {
        let mail = match &parent {
            None => Ok(self.registry.primary.clone()),
            Some(id) => self.mail_for_container(id, AccountOperation::ContainerCreate),
        };
        match mail {
            Ok(mail) => pim::container_create(mail, kind, name, parent, style),
            Err(error) => refused(error),
        }
    }

    fn container_rename(
        &self,
        container: ContainerId,
        name: String,
        style: Option<bifrost_types::ContainerStyle>,
    ) -> AccountFuture<Result<(), AccountError>> {
        match self.mail_for_container(&container, AccountOperation::ContainerRename) {
            Ok(mail) => pim::container_rename(mail, container, name, style),
            Err(error) => refused(error),
        }
    }

    fn container_move(
        &self,
        container: ContainerId,
        new_parent: Option<ContainerId>,
    ) -> AccountFuture<Result<(), AccountError>> {
        match self.mail_for_container(&container, AccountOperation::ContainerMove) {
            Ok(mail) => pim::container_move(mail, container, new_parent),
            Err(error) => refused(error),
        }
    }

    fn container_delete(&self, container: ContainerId) -> AccountFuture<Result<(), AccountError>> {
        match self.mail_for_container(&container, AccountOperation::ContainerDelete) {
            Ok(mail) => pim::container_delete(mail, container),
            Err(error) => refused(error),
        }
    }

    fn identities_list(&self) -> AccountFuture<Result<Vec<Identity>, AccountError>> {
        pim::identities_list(
            self.registry
                .family(&self.registry.families.submission)
                .cloned(),
        )
    }

    fn identity_update(
        &self,
        identity: IdentityId,
        patch: IdentityPatch,
    ) -> AccountFuture<Result<(), AccountError>> {
        pim::identity_update(
            self.registry
                .family(&self.registry.families.submission)
                .cloned(),
            identity,
            patch,
        )
    }

    fn vacation_get(&self) -> AccountFuture<Result<Option<VacationConfig>, AccountError>> {
        pim::vacation_get(
            self.registry
                .family(&self.registry.families.vacation)
                .cloned(),
        )
    }

    fn vacation_set(&self, config: VacationConfig) -> AccountFuture<Result<(), AccountError>> {
        pim::vacation_set(
            self.registry
                .family(&self.registry.families.vacation)
                .cloned(),
            config,
        )
    }

    fn quota_get(&self) -> AccountFuture<Result<Option<QuotaInfo>, AccountError>> {
        pim::quota_get(self.registry.family(&self.registry.families.quota).cloned())
    }

    fn filters_list(&self) -> AccountFuture<Result<Vec<ServerFilter>, AccountError>> {
        filters::list(
            self.registry
                .family(&self.registry.families.sieve)
                .map(|slot| slot.mail.clone()),
        )
    }

    fn filter_create(
        &self,
        filter: ServerFilterCreate,
    ) -> AccountFuture<Result<bifrost_types::Created<ServerFilterId>, AccountError>> {
        filters::create(
            self.registry
                .family(&self.registry.families.sieve)
                .map(|slot| slot.mail.clone()),
            filter,
        )
    }

    fn filter_update(
        &self,
        filter: ServerFilterId,
        patch: ServerFilterPatch,
    ) -> AccountFuture<Result<bifrost_types::Updated, AccountError>> {
        filters::update(
            self.registry
                .family(&self.registry.families.sieve)
                .map(|slot| slot.mail.clone()),
            filter,
            patch,
        )
    }

    fn filter_delete(&self, filter: ServerFilterId) -> AccountFuture<Result<(), AccountError>> {
        filters::delete(
            self.registry
                .family(&self.registry.families.sieve)
                .map(|slot| slot.mail.clone()),
            filter,
        )
    }

    fn filter_validate(
        &self,
        filter: ServerFilterCreate,
    ) -> AccountFuture<Result<FilterValidation, AccountError>> {
        filters::validate(
            self.registry
                .family(&self.registry.families.sieve)
                .map(|slot| slot.mail.clone()),
            filter,
        )
    }

    fn address_books_list(&self) -> AccountFuture<Result<Vec<AddressBook>, AccountError>> {
        let family = self.contacts_family();
        if family.is_empty() {
            return refused(family.unavailable(AccountOperation::AddressBooksList));
        }
        let (primary, shares) = family.all();
        contacts::address_books_list(primary, shares)
    }

    fn contacts_list(
        &self,
        address_book: Option<AddressBookId>,
        page_cursor: Option<bifrost_types::PageCursor>,
    ) -> AccountFuture<Result<Page<ContactCard>, AccountError>> {
        match self.contacts_family().route_container(
            address_book.as_ref().map(|book| book.0.as_str()),
            Operand::AddressBook,
            AccountOperation::ContactsList,
        ) {
            Ok((route, book)) => contacts::list(route, book.map(AddressBookId), page_cursor),
            Err(error) => refused(error),
        }
    }

    fn contact_get(&self, contact: ContactId) -> AccountFuture<Result<ContactCard, AccountError>> {
        match self.contacts_family().route(
            &contact.0,
            Operand::Contact,
            AccountOperation::ContactGet,
        ) {
            Ok((route, native)) => contacts::get(route, ContactId(native)),
            Err(error) => refused(error),
        }
    }

    fn contact_create(
        &self,
        mut contact: ContactCreate,
    ) -> AccountFuture<Result<bifrost_types::Created<ContactId>, AccountError>> {
        match self.contacts_family().route_container(
            contact.address_book_id.as_ref().map(|book| book.0.as_str()),
            Operand::AddressBook,
            AccountOperation::ContactCreate,
        ) {
            Ok((route, book)) => {
                contact.address_book_id = book.map(AddressBookId);
                contacts::create(route, contact)
            }
            Err(error) => refused(error),
        }
    }

    fn contact_create_preflight(
        &self,
        contact: ContactCreate,
    ) -> AccountFuture<Result<(), AccountError>> {
        // The same route the create takes, so a departed share or a missing
        // contacts family refuses the preview exactly as it would the write.
        let result = self
            .contacts_family()
            .route_container(
                contact.address_book_id.as_ref().map(|book| book.0.as_str()),
                Operand::AddressBook,
                AccountOperation::ContactCreate,
            )
            .and_then(|_| contacts::create_preflight(&contact));
        Box::pin(async move { result })
    }

    fn contact_update(
        &self,
        contact: ContactId,
        mut patch: ContactPatch,
    ) -> AccountFuture<Result<bifrost_types::ContactUpdated, AccountError>> {
        let operation = AccountOperation::ContactUpdate;
        let family = self.contacts_family();
        if family.is_empty() {
            // Unavailable outranks the cross-owner move check below.
            return refused(family.unavailable(operation));
        }
        let routed = (|| {
            if let Some(book) = &patch.address_book_id {
                let native = super::pim_route::same_owner_destination(
                    &contact.0,
                    Operand::Contact,
                    &book.0,
                    Operand::AddressBook,
                    operation,
                )?;
                patch.address_book_id = Some(AddressBookId(native));
            }
            family.route(&contact.0, Operand::Contact, operation)
        })();
        match routed {
            // A JMAP ContactCard keeps its id across a move (the move rewrites
            // `addressBookIds`), so the public id the caller passed, with its
            // shared-account qualification, is the id afterwards.
            Ok((route, native)) => {
                let update = contacts::update(route, ContactId(native), patch);
                Box::pin(async move {
                    update
                        .await
                        .map(|()| bifrost_types::ContactUpdated::identified(contact))
                })
            }
            Err(error) => refused(error),
        }
    }

    fn contact_delete(&self, contact: ContactId) -> AccountFuture<Result<(), AccountError>> {
        match self.contacts_family().route(
            &contact.0,
            Operand::Contact,
            AccountOperation::ContactDelete,
        ) {
            Ok((route, native)) => contacts::delete(route, ContactId(native)),
            Err(error) => refused(error),
        }
    }

    fn contact_delete_if_version(
        &self,
        contact: ContactId,
        expected_version: Option<bifrost_types::ServerVersion>,
    ) -> AccountFuture<Result<(), AccountError>> {
        match self.contacts_family().route(
            &contact.0,
            Operand::Contact,
            AccountOperation::ContactDelete,
        ) {
            Ok((route, native)) => {
                contacts::delete_if_version(route, ContactId(native), expected_version)
            }
            Err(error) => refused(error),
        }
    }

    fn contact_search(
        &self,
        mut request: ContactSearchRequest,
    ) -> AccountFuture<Result<Page<ContactCard>, AccountError>> {
        match self.contacts_family().route_container(
            request.address_book_id.as_ref().map(|book| book.0.as_str()),
            Operand::AddressBook,
            AccountOperation::ContactSearch,
        ) {
            Ok((route, book)) => {
                request.address_book_id = book.map(AddressBookId);
                contacts::search(route, request)
            }
            Err(error) => refused(error),
        }
    }

    fn directory_search(
        &self,
        _query: String,
        _limit: Option<u32>,
        _page_cursor: Option<bifrost_types::PageCursor>,
    ) -> AccountFuture<Result<Page<DirectoryCard>, AccountError>> {
        let err = super::error::unsupported_error(
            AccountOperation::DirectorySearch,
            None,
            bifrost_types::UnsupportedReason::OperationUnavailable,
            "JMAP has no organization-directory concept",
        );
        Box::pin(async move { Err(err) })
    }

    fn directory_groups_list(
        &self,
        _page_cursor: Option<bifrost_types::PageCursor>,
    ) -> AccountFuture<Result<Page<DirectoryGroup>, AccountError>> {
        let err = super::error::unsupported_error(
            AccountOperation::DirectoryGroupsList,
            None,
            bifrost_types::UnsupportedReason::OperationUnavailable,
            "JMAP has no organization-directory concept",
        );
        Box::pin(async move { Err(err) })
    }

    fn directory_group_expand(
        &self,
        _group: DirectoryGroupId,
        _page_cursor: Option<bifrost_types::PageCursor>,
    ) -> AccountFuture<Result<Page<DirectoryGroupMember>, AccountError>> {
        let err = super::error::unsupported_error(
            AccountOperation::DirectoryGroupExpand,
            None,
            bifrost_types::UnsupportedReason::OperationUnavailable,
            "JMAP has no organization-directory concept",
        );
        Box::pin(async move { Err(err) })
    }

    fn calendars_list(&self) -> AccountFuture<Result<Vec<Calendar>, AccountError>> {
        let family = self.calendars_family();
        if family.is_empty() {
            return refused(family.unavailable(AccountOperation::CalendarsList));
        }
        let (primary, shares) = family.all();
        calendar_ops::calendars_list(primary, shares)
    }

    fn events_in_range(
        &self,
        mut range: EventRange,
    ) -> AccountFuture<Result<Page<CalendarEvent>, AccountError>> {
        match self.calendars_family().route(
            &range.calendar_id.0,
            Operand::Calendar,
            AccountOperation::EventsInRange,
        ) {
            Ok((route, calendar)) => {
                range.calendar_id = CalendarId(calendar);
                calendar_ops::events_in_range(route, range)
            }
            Err(error) => refused(error),
        }
    }

    fn event_get(&self, event: EventId) -> AccountFuture<Result<CalendarEvent, AccountError>> {
        match self
            .calendars_family()
            .route(&event.0, Operand::Event, AccountOperation::EventGet)
        {
            Ok((route, native)) => calendar_ops::get(route, EventId(native)),
            Err(error) => refused(error),
        }
    }

    fn event_create(
        &self,
        mut event: EventCreate,
    ) -> AccountFuture<Result<bifrost_types::Created<EventId>, AccountError>> {
        match self.calendars_family().route(
            &event.calendar_id.0,
            Operand::Calendar,
            AccountOperation::EventCreate,
        ) {
            Ok((route, calendar)) => {
                event.calendar_id = CalendarId(calendar);
                calendar_ops::create(route, event)
            }
            Err(error) => refused(error),
        }
    }

    fn event_update(
        &self,
        event: EventId,
        mut patch: EventPatch,
    ) -> AccountFuture<Result<bifrost_types::EventUpdated, AccountError>> {
        let operation = AccountOperation::EventUpdate;
        let family = self.calendars_family();
        if family.is_empty() {
            // Unavailable outranks the cross-owner move check below.
            return refused(family.unavailable(operation));
        }
        let routed = (|| {
            if let Some(calendar) = &patch.calendar_id {
                let native = super::pim_route::same_owner_destination(
                    &event.0,
                    Operand::Event,
                    &calendar.0,
                    Operand::Calendar,
                    operation,
                )?;
                patch.calendar_id = Some(CalendarId(native));
            }
            family.route(&event.0, Operand::Event, operation)
        })();
        match routed {
            Ok((route, native)) => Box::pin(async move {
                let id = EventId(route.qualify(&native));
                calendar_ops::update(route, EventId(native), patch).await?;
                Ok(bifrost_types::EventUpdated::identified(id))
            }),
            Err(error) => refused(error),
        }
    }

    fn event_delete(&self, event: EventId) -> AccountFuture<Result<(), AccountError>> {
        match self
            .calendars_family()
            .route(&event.0, Operand::Event, AccountOperation::EventDelete)
        {
            Ok((route, native)) => calendar_ops::delete(route, EventId(native)),
            Err(error) => refused(error),
        }
    }

    fn event_delete_if_version(
        &self,
        event: EventId,
        expected_version: Option<bifrost_types::ServerVersion>,
    ) -> AccountFuture<Result<(), AccountError>> {
        match self
            .calendars_family()
            .route(&event.0, Operand::Event, AccountOperation::EventDelete)
        {
            Ok((route, native)) => {
                calendar_ops::delete_if_version(route, EventId(native), expected_version)
            }
            Err(error) => refused(error),
        }
    }

    fn event_rsvp(
        &self,
        event: EventId,
        status: RsvpStatus,
    ) -> AccountFuture<Result<(), AccountError>> {
        match self
            .calendars_family()
            .route(&event.0, Operand::Event, AccountOperation::EventRsvp)
        {
            Ok((route, native)) => calendar_ops::rsvp(route, EventId(native), status),
            Err(error) => refused(error),
        }
    }

    fn event_rsvp_if_version(
        &self,
        event: EventId,
        status: RsvpStatus,
        expected_version: Option<bifrost_types::ServerVersion>,
    ) -> AccountFuture<Result<(), AccountError>> {
        match self
            .calendars_family()
            .route(&event.0, Operand::Event, AccountOperation::EventRsvp)
        {
            Ok((route, native)) => {
                calendar_ops::rsvp_if_version(route, EventId(native), status, expected_version)
            }
            Err(error) => refused(error),
        }
    }

    fn event_search(
        &self,
        mut request: EventSearchRequest,
    ) -> AccountFuture<Result<Page<CalendarEvent>, AccountError>> {
        match self.calendars_family().route_container(
            request
                .calendar_id
                .as_ref()
                .map(|calendar| calendar.0.as_str()),
            Operand::Calendar,
            AccountOperation::EventSearch,
        ) {
            Ok((route, calendar)) => {
                request.calendar_id = calendar.map(CalendarId);
                calendar_ops::search(route, request)
            }
            Err(error) => refused(error),
        }
    }

    fn thread_hydrate(
        &self,
        thread: ThreadId,
    ) -> AccountFuture<Result<ThreadHydration, AccountError>> {
        pim::thread_hydrate(Arc::clone(&self.registry), thread)
    }

    fn message_hydrate(
        &self,
        message: ObjectId,
        projection: HydrationProjection,
    ) -> AccountFuture<Result<Message, AccountError>> {
        pim::message_hydrate(Arc::clone(&self.registry), message, projection)
    }

    fn move_thread_provider(
        &self,
        thread: ThreadId,
        target: ContainerId,
        source: Option<ContainerId>,
    ) -> AccountFuture<Result<(), AccountError>> {
        match self.mail_for_thread(&thread, AccountOperation::BulkMove) {
            Ok(mail) => pim::move_thread(mail, thread, target, source),
            Err(error) => refused(error),
        }
    }

    fn delete_thread_provider(
        &self,
        thread: ThreadId,
        current: Option<ContainerId>,
    ) -> AccountFuture<Result<(), AccountError>> {
        match self.mail_for_thread(&thread, AccountOperation::BulkDestroy) {
            Ok(mail) => pim::delete_thread(mail, thread, current),
            Err(error) => refused(error),
        }
    }

    fn close(&self) -> AccountFuture<Result<(), AccountError>> {
        self.bulk_gate.close();
        let closed = Arc::clone(&self.closed);
        let close_completion = Arc::clone(&self.close_completion);
        let client = self.client.clone();
        let shutdown = self.shutdown.clone();
        let subscriptions = Arc::clone(&self.subscriptions);
        let enabled = Arc::clone(&self.ws.enabled);
        let push_state = Arc::clone(&self.ws.push_state);
        // The same bound a push session applies to its own setup awaits.
        // The disable below is a WebSocket sink write, and a half-open
        // socket parks it indefinitely - which would block the engine's
        // teardown and reopen on a connection that is already gone.
        // Teardown must be bounded on exactly the paths that motivated
        // bounding the session's setup.
        let teardown_timeout = self.ws.teardown_timeout();

        close_once(close_completion, move || {
            // This transition must precede the push locks: a subscribe
            // already holding them may finish and then be disabled below,
            // while later subscribers observe the closed gate.
            closed.store(true, Ordering::Release);
            shutdown.cancel();
            async move {
                let result = match tokio::time::timeout(
                    teardown_timeout,
                    super::push::disable_for_close(client, subscriptions, enabled, push_state),
                )
                .await
                {
                    Ok(result) => result,
                    // The unsubscribe never made it out. The connection is
                    // being dropped anyway and the server drops the
                    // subscription with it, so this is not a close failure.
                    Err(_) => Ok(()),
                };
                // No reader task to join: push sessions are engine-driven and
                // observe `shutdown`, cancelled above, at every await.
                close_outcome(result)
            }
        })
    }
}

/// What `close()` reports for its best-effort push disable.
///
/// Three outcomes are not close failures, for one reason: RFC 8887 push is
/// enabled per connection, so a subscription cannot outlive its
/// connection. No connection ever made (`WebSocketNotConnected`) has no
/// subscription. A sink write that failed (`WebSocketSend`) found the
/// connection finished - every failed write leaves the stream closed for
/// good - so its subscription is already gone; this used to fail `close()`
/// as a `Protocol(PartialResponse)` after every WebSocket drop, for a
/// teardown that had nothing left to tear down. The timeout arm in
/// `close()` is the same argument for a wedged sink.
fn close_outcome(result: crate::Result<()>) -> Result<(), AccountError> {
    match result {
        Ok(()) | Err(crate::Error::WebSocketNotConnected | crate::Error::WebSocketSend(_)) => {
            Ok(())
        }
        Err(err) => Err(super::error::into_account_error(
            err,
            super::error::JmapErrorContext::new(bifrost_types::AccountOperation::Close),
        )),
    }
}

/// Pure send-as routing decision. Returns `Ok(())` when the request may be
/// dispatched to the foreign account named by `send_as`, or the boundary
/// rejection otherwise. Precedence: the feature being absent outright is
/// answered first; then scheduled foreign sends (cancel and reschedule select
/// the primary Submission account); then
/// an id absent from the seeded routing table, which is a malformed request
/// (the consumer got it from foreign membership ownership); then a
/// known-but-not-submission-capable id, which is unsupported.
///
/// `feature_available` is `pim_methods.send_as`, i.e. whether ANY seeded
/// foreign account advertises submission. It has to be consulted here because
/// `SendRequest::send_as` makes the capability flag decide between the two
/// rejection classes, and without it an account that advertises `send_as ==
/// false` still answered `Request(Malformed)` - telling a consumer to correct
/// an argument when no argument would have worked.
///
/// This cannot refuse a request that previously routed: anything that reached
/// `Ok(())` selected a shared slot with submission support, so that feature is available,
/// which is exactly the condition that makes `feature_available` true.
// Preserve the precedence below: an Outlook user must first learn whether
// send-as exists at all, then whether scheduling is supported, then whether
// their chosen mailbox is valid and can submit. These are distinct refusal
// reasons exposed through AccountError::unsupported_reason.
fn route_send_as(
    send_as: &SendAs,
    feature_available: bool,
    scheduled: bool,
    known: bool,
    submission_capable: bool,
) -> Result<(), AccountError> {
    if !feature_available {
        return Err(bifrost_types::compose::classify_send_as_rejection(
            feature_available,
            bifrost_types::Protocol::Jmap,
            bifrost_types::DiagnosticText::support_only(
                "no seeded foreign account advertises submission, \
                 so send-as is unavailable on this account",
            ),
        ));
    }
    if scheduled {
        return Err(super::error::unsupported_error(
            AccountOperation::Send,
            None,
            bifrost_types::UnsupportedReason::ForeignScheduledSend,
            "scheduled foreign send is not supported",
        ));
    }
    if !known {
        return Err(super::error::send_as_unknown_account(send_as.mailbox()));
    }
    if !submission_capable {
        return Err(super::error::unsupported_error(
            AccountOperation::Send,
            None,
            bifrost_types::UnsupportedReason::ForeignSubmissionUnavailable,
            "foreign account does not advertise submission",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use bifrost_types::{
        AccountError, AccountErrorKind, AccountOperation, CursorScope, ObjectType, PrincipalId,
        QueryId, SendAs,
    };
    use tokio_util::sync::CancellationToken;

    use super::super::{foreign, state};
    use super::{
        OPEN_SEED_FRESHNESS, OpenSeeds, SubmissionAccount, describe_cursor_support,
        draft_mail_account, fresh_cursor_establishment, partitioning_for_scope, route_send_as,
        unseeded_scope_error,
    };
    use bifrost_types::{ChangeCursor, CostClass, SyncStrategy};

    fn folder_scope(account_id: &str) -> CursorScope {
        CursorScope::Folder(foreign::encode_foreign_account(account_id))
    }

    /// Handles are drawn from no instance state, so two account instances
    /// cannot both mint the same one: an orphan retried against the
    /// replacement names nothing there. A per-instance counter made every
    /// instance's first handle `jmap-ws-1`.
    #[test]
    fn push_handles_are_random_and_never_repeat_across_instances() {
        let first = super::JmapAccount::new_subscription_handle().expect("entropy");
        let second = super::JmapAccount::new_subscription_handle().expect("entropy");
        assert_ne!(first, second);
        let token = first.0.strip_prefix("jmap-ws-").expect("jmap-ws- prefix");
        assert_eq!(token.len(), 32);
        assert!(u128::from_str_radix(token, 16).is_ok(), "{token}");
    }

    /// A close after a WebSocket drop finds the sink dead. The push
    /// subscription died with that connection, so the disable that could
    /// not be written is not a close failure. Anything else still is.
    #[test]
    fn a_dead_websocket_sink_is_not_a_close_failure() {
        super::close_outcome(Err(crate::Error::WebSocketSend(
            tokio_websockets::Error::AlreadyClosed,
        )))
        .expect("a refused frame on a closed connection");
        super::close_outcome(Err(crate::Error::WebSocketSend(
            tokio_websockets::Error::Io(std::io::Error::from(std::io::ErrorKind::BrokenPipe)),
        )))
        .expect("a write that failed mid-flush closes the connection too");
        super::close_outcome(Err(crate::Error::WebSocketNotConnected))
            .expect("no connection, no subscription");

        let error = super::close_outcome(Err(crate::Error::NotParsable("frame".to_string())))
            .expect_err("an unrelated failure is still reported");
        assert_eq!(error.operation(), Some(AccountOperation::Close));
    }

    /// Close starts only when a caller polls it. Once started, the spawned
    /// teardown outlives that caller and later close calls join its result.
    #[tokio::test]
    async fn close_starts_on_poll_and_survives_caller_cancellation() {
        let completion = Arc::new(std::sync::OnceLock::new());
        let starts = Arc::new(AtomicUsize::new(0));
        let closed = Arc::new(AtomicBool::new(false));
        let shutdown = CancellationToken::new();

        let unpolled_starts = Arc::clone(&starts);
        let unpolled_closed = Arc::clone(&closed);
        let unpolled_shutdown = shutdown.clone();
        drop(super::close_once(Arc::clone(&completion), move || {
            unpolled_starts.fetch_add(1, Ordering::Relaxed);
            unpolled_closed.store(true, Ordering::Release);
            unpolled_shutdown.cancel();
            std::future::ready(Ok::<(), AccountError>(()))
        }));
        assert_eq!(starts.load(Ordering::Relaxed), 0);
        assert!(!closed.load(Ordering::Acquire));
        assert!(!shutdown.is_cancelled());

        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let first_starts = Arc::clone(&starts);
        let first_closed = Arc::clone(&closed);
        let first_shutdown = shutdown.clone();
        let mut first = super::close_once(Arc::clone(&completion), move || {
            first_starts.fetch_add(1, Ordering::Relaxed);
            first_closed.store(true, Ordering::Release);
            first_shutdown.cancel();
            async move {
                let _ = started_tx.send(());
                release_rx.await.expect("teardown release");
                Ok::<(), AccountError>(())
            }
        });
        assert!(futures::poll!(first.as_mut()).is_pending());
        assert!(closed.load(Ordering::Acquire));
        assert!(shutdown.is_cancelled());
        started_rx.await.expect("teardown was spawned");
        drop(first);

        let unexpected_starts = Arc::new(AtomicUsize::new(0));
        let second_starts = Arc::clone(&unexpected_starts);
        let mut second = super::close_once(completion, move || {
            second_starts.fetch_add(1, Ordering::Relaxed);
            std::future::ready(Ok::<(), AccountError>(()))
        });
        assert!(futures::poll!(second.as_mut()).is_pending());
        release_tx.send(()).expect("teardown still waits");
        second.await.expect("shared teardown completes");

        assert_eq!(starts.load(Ordering::Relaxed), 1);
        assert_eq!(unexpected_starts.load(Ordering::Relaxed), 0);
    }

    /// A full inventory is one anchored walk. Splitting it into positional
    /// page partitions would lose the anchor at every partition boundary.
    #[test]
    fn inventory_is_not_split_across_unstable_positional_boundaries() {
        for scope in [
            CursorScope::Type(ObjectType::Email),
            CursorScope::Type(ObjectType::Mailbox),
            folder_scope("shared"),
            CursorScope::Account,
        ] {
            assert!(
                matches!(
                    partitioning_for_scope(&scope, 42),
                    bifrost_types::InventoryPartitioning::Full
                ),
                "{scope:?} enumerates in one pass"
            );
        }
    }

    /// Answers each state probe with a fresh state naming its account.
    fn cursor_probe_server() -> Arc<bifrost_net::test_support::ScriptedDispatch> {
        crate::test_wire::api_server(|request| {
            let call = &request["methodCalls"][0];
            let method = call[0].as_str().expect("method name").to_string();
            let account = call[1]["accountId"].as_str().expect("account id");
            let state = match method.as_str() {
                "Email/get" => format!("fresh-email-{account}"),
                "Mailbox/get" => format!("fresh-mailbox-{account}"),
                other => panic!("unexpected method {other}"),
            };
            crate::test_wire::ok_json(&serde_json::json!({
                "sessionState": "session-1",
                "methodResponses": [[method, {
                    "accountId": account,
                    "state": state,
                    "list": [],
                    "notFound": []
                }, call[2].clone()]]
            }))
        })
    }

    fn cursor_probe_session() -> crate::core::session::Session {
        serde_json::from_value(serde_json::json!({
            "capabilities": {
                "urn:ietf:params:jmap:core": {
                    "maxSizeUpload": 1000,
                    "maxConcurrentUpload": 2,
                    "maxSizeRequest": 100000,
                    "maxConcurrentRequests": 4,
                    "maxCallsInRequest": 8,
                    "maxObjectsInGet": 2,
                    "maxObjectsInSet": 2,
                    "collationAlgorithms": []
                },
                "urn:ietf:params:jmap:mail": {}
            },
            "accounts": {
                "primary": {"name": "Primary", "isPersonal": true, "isReadOnly": false,
                    "accountCapabilities": {"urn:ietf:params:jmap:mail": {}}},
                "shared": {"name": "Shared", "isPersonal": false, "isReadOnly": false,
                    "accountCapabilities": {"urn:ietf:params:jmap:mail": {}}}
            },
            "primaryAccounts": {"urn:ietf:params:jmap:mail": "primary"},
            "username": "user@example.test",
            "apiUrl": "https://example.test/jmap/api",
            "downloadUrl": "https://example.test/download/{accountId}/{blobId}/{name}/{type}",
            "uploadUrl": "https://example.test/upload/{accountId}",
            "eventSourceUrl": "https://example.test/eventsource",
            "state": "session-1"
        }))
        .expect("session parses")
    }

    #[tokio::test]
    async fn an_open_seed_is_used_once_and_only_while_fresh() {
        let scope = CursorScope::Type(ObjectType::Email);
        let seed =
            state::encode_for_scope(&scope, "primary", "open-state".to_owned()).expect("encodable");
        let probed_at = tokio::time::Instant::now();
        let seeds = |at| OpenSeeds {
            probed_at: Some(at),
            unused: std::sync::Mutex::new(HashMap::from([(scope.clone(), seed.clone())])),
        };

        let fresh = seeds(probed_at);
        let cursor = fresh
            .take(&scope, probed_at + OPEN_SEED_FRESHNESS)
            .expect("a fresh seed answers");
        assert_eq!(
            state::decode_cursor(&cursor).expect("decodes").2,
            "open-state"
        );
        assert!(
            fresh.take(&scope, probed_at).is_none(),
            "a used seed is never offered again"
        );

        let stale = seeds(probed_at);
        let late = probed_at + OPEN_SEED_FRESHNESS + std::time::Duration::from_secs(1);
        assert!(
            stale.take(&scope, late).is_none(),
            "a stale seed is not used"
        );
        assert!(
            stale.take(&scope, probed_at).is_none(),
            "and is spent by the refusal"
        );
        assert!(
            OpenSeeds::none().take(&scope, probed_at).is_none(),
            "an account built without open seeds always probes"
        );
    }

    #[tokio::test]
    async fn cursor_establishment_probes_fresh_state_for_each_seeded_scope() {
        let script = cursor_probe_server();
        let client = crate::test_wire::client(&script, cursor_probe_session());
        let email_states: super::super::state_cache::StateMap =
            crate::sync::state_cache::seeded(HashMap::from([
                ("primary".to_string(), Some("open-email".into())),
                ("shared".to_string(), Some("open-shared-email".into())),
            ]));
        let cases = [
            (
                crate::account::Account::new(client.clone(), "primary"),
                CursorScope::Type(ObjectType::Email),
                "fresh-email-primary",
                "primary",
            ),
            (
                crate::account::Account::new(client.clone(), "primary"),
                CursorScope::Type(ObjectType::Mailbox),
                "fresh-mailbox-primary",
                "primary",
            ),
            (
                crate::account::Account::new(client, "shared"),
                folder_scope("shared"),
                "fresh-email-shared",
                "shared",
            ),
        ];

        for (mail, scope, expected_state, account_id) in cases {
            let established = fresh_cursor_establishment(
                crate::sync::registry::Slot::from_test(mail, Arc::clone(&email_states)),
                scope.clone(),
            )
            .await
            .expect("a seeded cursor is re-probed");
            let bifrost_types::CursorEstablishment::Ready(cursor) = established else {
                panic!("seeded cursor is Ready");
            };
            assert_eq!(cursor.scope, scope);
            let (_, bound, state_string) = state::decode_cursor(&cursor).expect("cursor decodes");
            assert_eq!(state_string, expected_state);
            assert_eq!(
                bound, account_id,
                "the cursor is bound to the probed account"
            );
            assert_eq!(cursor.advanced_through, None);
            assert_eq!(
                cursor.envelope_version.get(),
                state::OUTER_CURSOR_ENVELOPE_VERSION
            );
            if !matches!(scope, CursorScope::Type(ObjectType::Mailbox)) {
                let cached = super::super::state_cache::guard(&email_states, account_id).await;
                assert_eq!(cached.as_deref(), Some(expected_state));
            }
        }

        let calls = crate::test_wire::api_bodies(&script)
            .into_iter()
            .map(|body| body["methodCalls"][0].clone())
            .collect::<Vec<_>>();
        assert_eq!(calls.len(), 3);
        assert_eq!(calls[0][0], "Email/get");
        assert_eq!(calls[0][1]["ids"], serde_json::json!([]));
        assert_eq!(calls[1][0], "Mailbox/get");
        assert_eq!(calls[1][1]["ids"], serde_json::json!([]));
        assert_eq!(calls[2][0], "Email/get");
        assert_eq!(calls[2][1]["accountId"], "shared");
    }

    /// An unseeded scope is `Unsupported`, NOT a cursor over an empty
    /// state - the latter would present as a working cursor that returns
    /// nothing forever. The error must carry the cursor scope so the
    /// engine can route it.
    #[test]
    fn an_unseeded_scope_is_unsupported_and_names_its_scope() {
        let scope = CursorScope::Type(ObjectType::Mailbox);

        let error = unseeded_scope_error(scope.clone());
        assert!(matches!(
            error.kind(),
            AccountErrorKind::Unsupported(AccountOperation::EstablishCursor)
        ));
        assert_eq!(
            error.scope(),
            Some(&bifrost_types::ErrorScope::Cursor(scope)),
            "the engine routes the failure by cursor scope"
        );
    }

    /// Accepts one attachment upload into `expected_account`.
    fn draft_upload_server(
        expected_account: &'static str,
    ) -> Arc<bifrost_net::test_support::ScriptedDispatch> {
        crate::test_wire::server(move |request| {
            assert_eq!(
                request.method,
                reqwest::Method::POST,
                "only the upload is expected"
            );
            assert!(
                !crate::test_wire::is_api(request),
                "attachment upload needs no API request"
            );
            assert_eq!(
                request.url.as_str(),
                format!("https://example.test/upload/{expected_account}")
            );
            let body = crate::test_wire::body_bytes(request);
            assert_eq!(&body[..], b"attachment bytes");
            assert_eq!(
                request
                    .headers
                    .get(reqwest::header::CONTENT_TYPE)
                    .map(reqwest::header::HeaderValue::as_bytes),
                Some(&b"text/plain"[..])
            );
            crate::test_wire::ok_json(&serde_json::json!({
                "accountId": expected_account,
                "blobId": "uploaded-blob",
                "type": "text/plain",
                "size": body.len()
            }))
        })
    }

    #[tokio::test]
    async fn draft_attachment_upload_uses_draft_namespace_with_mail_fallback() {
        for (has_submission, expected_account) in [(true, "submission"), (false, "mail")] {
            let session = serde_json::from_value(serde_json::json!({
                "capabilities": {
                    "urn:ietf:params:jmap:core": {
                        "maxSizeUpload": 50_000_000,
                        "maxConcurrentUpload": 4,
                        "maxSizeRequest": 10_000_000,
                        "maxConcurrentRequests": 4,
                        "maxCallsInRequest": 16,
                        "maxObjectsInGet": 500,
                        "maxObjectsInSet": 500,
                        "collationAlgorithms": []
                    }
                },
                "accounts": {"submission": {"name": "Submission", "isPersonal": true, "isReadOnly": false, "accountCapabilities": {"urn:ietf:params:jmap:mail": {}}}},
                "primaryAccounts": {},
                "username": "user@example.test",
                "apiUrl": "https://example.test/api",
                "uploadUrl": "https://example.test/upload/{accountId}",
                "downloadUrl": "https://example.test/download/{accountId}/{blobId}/{name}/{type}",
                "eventSourceUrl": "https://example.test/events",
                "state": "session-1"
            }))
            .expect("session parses");
            let client = crate::test_wire::client(&draft_upload_server(expected_account), session);
            let mail = crate::sync::registry::Slot::new(client.clone(), "mail");
            let submission = SubmissionAccount::new(client, "submission");
            let selected = has_submission.then_some(&submission);
            let stream = Box::pin(futures::stream::iter(vec![Ok(bytes::Bytes::from_static(
                b"attachment bytes",
            ))]));
            let handle =
                super::upload_draft_attachment(&mail, selected, stream, "text/plain".to_string())
                    .await
                    .expect("upload succeeds in draft account");
            assert!(!handle.0.is_empty());
            assert_eq!(
                draft_mail_account(&mail, selected, AccountOperation::DraftCreate)
                    .unwrap()
                    .id_str(),
                expected_account
            );
        }
    }

    /// The draft lifecycle follows the submission namespace, and a Submission
    /// account without Mail is refused rather than silently swapped for the
    /// Mail account: a draft created elsewhere could never be sent from it.
    #[test]
    fn draft_lifecycle_refuses_a_submission_account_without_mail() {
        let session = serde_json::from_value(serde_json::json!({
            "capabilities": {},
            "accounts": {
                "mail": {"name": "Mail", "isPersonal": true, "isReadOnly": false,
                    "accountCapabilities": {"urn:ietf:params:jmap:mail": {}}},
                "submission": {"name": "Submission", "isPersonal": true, "isReadOnly": false,
                    "accountCapabilities": {"urn:ietf:params:jmap:submission": {}}}
            },
            "primaryAccounts": {},
            "username": "user@example.test",
            "apiUrl": "https://example.test/api",
            "uploadUrl": "https://example.test/upload/{accountId}",
            "downloadUrl": "https://example.test/download/{accountId}/{blobId}/{name}/{type}",
            "eventSourceUrl": "https://example.test/events",
            "state": "session-1"
        }))
        .expect("session parses");
        let client = crate::test_wire::client(
            &crate::test_wire::server(crate::test_wire::unexpected),
            session,
        );
        let mail = crate::sync::registry::Slot::new(client.clone(), "mail");
        let submission = SubmissionAccount::new(client, "submission");
        for op in [
            AccountOperation::DraftCreate,
            AccountOperation::DraftUpdate,
            AccountOperation::DraftDiscard,
        ] {
            assert!(
                draft_mail_account(&mail, Some(&submission), op).is_err(),
                "{op:?} must not fall back to the Mail account"
            );
        }
    }

    #[test]
    fn send_as_refusal_reasons_follow_routing_precedence() {
        use bifrost_types::UnsupportedReason;
        for (available, scheduled, known, capable, reason) in [
            (
                false,
                true,
                false,
                false,
                UnsupportedReason::SendAsUnavailable,
            ),
            (
                true,
                true,
                false,
                false,
                UnsupportedReason::ForeignScheduledSend,
            ),
            (
                true,
                false,
                true,
                false,
                UnsupportedReason::ForeignSubmissionUnavailable,
            ),
        ] {
            let error = route_send_as(&as_shared(), available, scheduled, known, capable)
                .expect_err("refused");
            assert_eq!(error.unsupported_reason(), Some(reason));
            assert_eq!(
                error.kind(),
                &AccountErrorKind::Unsupported(AccountOperation::Send)
            );
        }
        let unknown =
            route_send_as(&as_shared(), true, false, false, false).expect_err("unknown mailbox");
        assert_eq!(unknown.unsupported_reason(), None);
        assert_eq!(
            unknown.kind(),
            &AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
        );
    }

    fn as_shared() -> SendAs {
        SendAs::As(PrincipalId("foreign-id".to_string()))
    }

    #[test]
    fn route_send_as_known_submission_capable_ok() {
        assert!(route_send_as(&as_shared(), true, false, true, true).is_ok());
    }

    #[test]
    fn route_send_as_scheduled_is_unsupported() {
        let err =
            route_send_as(&as_shared(), true, true, true, true).expect_err("scheduled rejected");
        assert!(matches!(
            err.kind(),
            AccountErrorKind::Unsupported(AccountOperation::Send)
        ));
    }

    #[test]
    fn route_send_as_unknown_account_is_malformed() {
        let err = route_send_as(&as_shared(), true, false, false, false)
            .expect_err("unknown id rejected");
        assert!(matches!(
            err.kind(),
            AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
        ));
    }

    #[test]
    fn route_send_as_known_not_submission_capable_is_unsupported() {
        let err = route_send_as(&as_shared(), true, false, true, false)
            .expect_err("no submission rejected");
        assert!(matches!(
            err.kind(),
            AccountErrorKind::Unsupported(AccountOperation::Send)
        ));
    }

    /// With the feature absent, an unknown id is `Unsupported`, NOT the
    /// `Malformed` the same inputs produce when it is present.
    ///
    /// This is the capability flag selecting the rejection class, which is the
    /// rule `SendRequest::send_as` states and which this function did not read
    /// until 2026-09-15: an account advertising `send_as == false` answered
    /// `Request(Malformed)`, telling a consumer to correct an argument when no
    /// argument could have worked. The contrast with
    /// `route_send_as_unknown_account_is_malformed` - identical but for this
    /// one bool - is the whole assertion.
    #[test]
    fn route_send_as_unknown_account_is_unsupported_when_the_feature_is_absent() {
        let err = route_send_as(&as_shared(), false, false, false, false)
            .expect_err("send-as is unavailable");
        assert!(
            matches!(
                err.kind(),
                AccountErrorKind::Unsupported(AccountOperation::Send)
            ),
            "got {:?}",
            err.kind()
        );
    }

    fn cursor(scope: CursorScope) -> ChangeCursor {
        state::cursor_for_scope(scope, "acct-9", "state-1").expect("scope encodes")
    }

    #[test]
    fn supported_scopes_describe_a_server_cursor() {
        for scope in [
            CursorScope::Type(ObjectType::Email),
            CursorScope::Type(ObjectType::Mailbox),
            CursorScope::Folder(foreign::encode_foreign("acct-9", "mbx-1")),
        ] {
            let descriptor = describe_cursor_support(&cursor(scope.clone()));
            assert_eq!(descriptor.cost_class, CostClass::Cheap, "{scope:?}");
            assert_eq!(descriptor.strategy, SyncStrategy::ServerCursor, "{scope:?}");
        }
    }

    #[test]
    fn legacy_thread_and_query_cursors_are_not_advertised_as_usable() {
        // Both decode (their scope tags are unchanged by the envelope
        // version bump, so old durable rows stay readable) but
        // `changes::stream` terminates them Unsupported(SyncChanges), so
        // the descriptor must not promise a strategy that dies on its
        // first poll. Strategy `None` routes the consumer back through
        // inventory instead.
        for scope in [
            CursorScope::Type(ObjectType::Thread),
            CursorScope::Query(QueryId("unread-in-inbox".to_string())),
        ] {
            let legacy = cursor(scope.clone());
            assert!(
                state::decode_cursor(&legacy).is_ok(),
                "premise: the legacy cursor still decodes ({scope:?})"
            );
            let descriptor = describe_cursor_support(&legacy);
            assert_eq!(descriptor.cost_class, CostClass::Expensive, "{scope:?}");
            assert_eq!(descriptor.strategy, SyncStrategy::None, "{scope:?}");
        }
    }

    #[test]
    fn an_undecodable_cursor_describes_no_strategy() {
        let mut broken = cursor(CursorScope::Type(ObjectType::Email));
        broken.server_state.bytes.pop();
        let descriptor = describe_cursor_support(&broken);
        assert_eq!(descriptor.cost_class, CostClass::Expensive);
        assert_eq!(descriptor.strategy, SyncStrategy::None);
    }
}
