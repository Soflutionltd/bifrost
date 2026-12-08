//! Account configuration and open: pool construction, DAV attach, ID probe,
//! QRESYNC negotiation, folder LIST and shared-folder discovery.
//!
//! Audit boundary: not line-audited by the 2026-09-04 bug hunt, whose depth
//! was spent on the driver, framing, pool, push, auth, change strategies,
//! mutations, inventory, hydration and cursor envelope. An absence of
//! findings in this module is an absence of reading. Noted so a later
//! auditor knows where coverage stops.

use std::sync::Arc;
use std::time::Duration;

use bifrost_types::{
    Account, AccountError, AccountFactory, AccountFuture, AccountId, OpenedAccount, SkippedScope,
};

#[cfg(feature = "dav")]
use bifrost_caldav::{CalDavAccountFactory, CalDavConfig};
#[cfg(feature = "dav")]
use bifrost_carddav::{CardDavAccountFactory, CardDavConfig};

use crate::connection::ImapConfig;
use crate::types::{
    AuthPolicy, Capability, Credentials, MailboxInfo, MailboxRights, ServerProfile,
};

use super::error::ImapErrorContext;
use super::sieve::ManageSieveConfig;
use super::submission::{SmtpSubmissionConfig, SubmissionTransport};
use super::{
    ImapAccount, ImapAccountParts, Pool, account_error_with, capabilities,
    folder_registry::{FolderRegistry, NamespaceKnowledge, Ownership},
};
use bifrost_types::AccountOperation;

/// Account-boundary translation for every leg of `open` (connect,
/// AUTH, ID, QRESYNC, LIST). All four are tagged `Discover` because
/// they belong to a single discovery phase. The AUTH leg is genuinely
/// idempotent at the protocol level (re-authenticating produces the
/// same outcome), so an `InFlight` transport drop here is safe to
/// retry; the central recovery mapping picks `Retry::SameRequest` for
/// idempotent ops regardless. Splitting these into per-phase variants
/// would not change recovery for IMAP; it would only inflate the
/// `AccountOperation` enum surface.
fn discover_err(err: crate::Error) -> AccountError {
    account_error_with(err, ImapErrorContext::operation(AccountOperation::Discover))
}

// Admission is serialized only through the permit handoff. Registration must
// remain possible while another open waits for capacity: an enterprise user
// expects slow discovery on one connection not to block another available slot.
#[derive(Default)]
pub(super) struct PoolIncarnations {
    admission: tokio::sync::Mutex<()>,
    pub(super) pools: std::sync::Mutex<Vec<std::sync::Weak<Pool>>>,
    pub(super) parked_available: tokio::sync::Notify,
    registered: tokio::sync::Notify,
    long_lived: std::sync::OnceLock<super::pool::SessionHeadroom>,
}

impl PoolIncarnations {
    pub(super) fn long_lived_slots(
        &self,
        sessions: &tokio::sync::Semaphore,
    ) -> super::pool::SessionHeadroom {
        // Initialize before any factory open acquires a physical permit. The
        // semaphore has the first open's cap even if later configs differ.
        self.long_lived
            .get_or_init(|| super::pool::SessionHeadroom::new(sessions.available_permits()))
            .clone()
    }
}

/// Configuration used by `ImapAccountFactory`.
#[non_exhaustive]
#[derive(Clone)]
pub struct ImapAccountConfig {
    pub imap: ImapConfig,
    pub credentials: Credentials,
    pub auth_policy: AuthPolicy,
    /// Maximum physical IMAP sessions this account holds at once, clamped to
    /// at least one: pooled data sessions, push (IDLE) sessions, replacement
    /// dials, and sessions still finishing their LOGOUT. Push capacity is
    /// carved out of it and never takes the last session, so `pool_cap = 1`
    /// disables push. SMTP submission, CardDAV/CalDAV and ManageSieve are
    /// separate protocols and are not counted.
    pub pool_cap: usize,
    /// Ceiling on push sessions on a server without NOTIFY, clamped to at
    /// least one, and further capped at `pool_cap - 1`. Drawn from
    /// `pool_cap`, not added to it. Defaults to two, which leaves a fully
    /// pushed default account two data sessions. A NOTIFY server uses one
    /// push session.
    pub idle_connection_budget: usize,
    pub idle_timeout: Duration,
    pub enable_qresync: bool,
    /// Reserved polling hint. The account runs no background sync scheduler;
    /// explicit changes calls always observe current flags, never a timed cache.
    pub flag_sync_interval: Duration,
    /// Reserved polling hint. Suppressing deletion scans in explicit changes
    /// calls would leave deleted mail visible; the engine owns polling cadence.
    pub deletion_check_interval: Duration,
    /// Maximum input targets per mutation window, clamped to at least one.
    pub mutation_batch_size: usize,
    pub bandwidth_meter: Option<Arc<bifrost_net_core::BandwidthMeter>>,
    pub meter_sink: Option<Arc<dyn bifrost_net_core::MeterSink>>,
    pub sieve: Option<ManageSieveConfig>,
    #[cfg(feature = "dav")]
    pub carddav: Option<CardDavConfig>,
    #[cfg(feature = "dav")]
    pub caldav: Option<CalDavConfig>,
    pub submission: Option<SmtpSubmissionConfig>,
}

impl ImapAccountConfig {
    pub fn new(imap: ImapConfig, credentials: Credentials, auth_policy: AuthPolicy) -> Self {
        Self {
            imap,
            credentials,
            auth_policy,
            pool_cap: 4,
            idle_connection_budget: 2,
            idle_timeout: Duration::from_secs(29 * 60),
            enable_qresync: false,
            flag_sync_interval: Duration::from_secs(300),
            deletion_check_interval: Duration::from_secs(600),
            mutation_batch_size: 1024,
            bandwidth_meter: None,
            meter_sink: None,
            sieve: None,
            #[cfg(feature = "dav")]
            carddav: None,
            #[cfg(feature = "dav")]
            caldav: None,
            submission: None,
        }
    }

    /// The physical session cap the pool enforces: `pool_cap`, at least one.
    pub(crate) fn session_cap(&self) -> usize {
        self.pool_cap.max(1)
    }

    /// Push sessions carved out of `session_cap()`, never its last session:
    /// at most one with NOTIFY, at most `idle_connection_budget` (at least
    /// one) without, and zero at a single-session cap. Fixed at open from
    /// the factory profile's NOTIFY support.
    pub(crate) fn push_session_capacity(&self, supports_notify: bool) -> usize {
        let headroom = self.session_cap() - 1;
        if supports_notify {
            headroom.min(1)
        } else {
            headroom.min(self.idle_connection_budget.max(1))
        }
    }

    pub fn with_bandwidth_meter(mut self, meter: Arc<bifrost_net_core::BandwidthMeter>) -> Self {
        self.bandwidth_meter = Some(meter);
        self
    }

    pub fn with_meter_sink(mut self, sink: Arc<dyn bifrost_net_core::MeterSink>) -> Self {
        self.meter_sink = Some(sink);
        self
    }

    pub fn with_manage_sieve(mut self, config: ManageSieveConfig) -> Self {
        self.sieve = Some(config);
        self
    }

    #[cfg(feature = "dav")]
    pub fn with_carddav(mut self, config: CardDavConfig) -> Self {
        self.carddav = Some(config);
        self
    }

    #[cfg(feature = "dav")]
    pub fn with_caldav(mut self, config: CalDavConfig) -> Self {
        self.caldav = Some(config);
        self
    }

    pub fn with_submission(mut self, config: SmtpSubmissionConfig) -> Self {
        self.submission = Some(config);
        self
    }
}

/// IMAP account factory sharing account budgets and, for composed DAV, HTTP
/// pools and host governors.
///
/// Every leg of an account (IMAP sessions, SMTP submission, ManageSieve and
/// composed DAV) admits against ONE budget from ONE `BandwidthRegistry`,
/// resolved at open:
///
/// - `with_bandwidth_registry(r)`: `r`. With DAV configured and no `with_net`,
///   the DAV legs ride a default-configured transport this factory builds once
///   on `r` and reuses across opens.
/// - `with_net(net)` alone (`dav` feature): the Net's registry, for every leg.
/// - both: they must be the same registry when DAV is configured, and an open
///   refuses a mismatch before any session is admitted, rather than silently
///   splitting the account's budget; a mail-only open uses the registry.
/// - neither: `BandwidthRegistry::shared()`, the registry
///   `bifrost_net::Net::shared_default()` is built on, which is also the DAV
///   transport.
pub struct ImapAccountFactory {
    cfg: Arc<ImapAccountConfig>,
    registry: Option<Arc<bifrost_net_core::BandwidthRegistry>>,
    #[cfg(feature = "dav")]
    net: Option<bifrost_net::Net>,
    /// The DAV transport built on an injected registry, kept so reopens
    /// through this factory share its HTTP pool and host governor.
    #[cfg(feature = "dav")]
    registry_net: std::sync::Mutex<Option<bifrost_net::Net>>,
}

impl ImapAccountFactory {
    pub fn new(config: ImapAccountConfig) -> Self {
        Self {
            cfg: Arc::new(config),
            registry: None,
            #[cfg(feature = "dav")]
            net: None,
            #[cfg(feature = "dav")]
            registry_net: std::sync::Mutex::new(None),
        }
    }

    /// Admit every leg against this registry. Wire the same `Arc` into the
    /// sync engine and every other factory of the account: matching account
    /// ids in different registries do not coordinate.
    #[must_use]
    pub fn with_bandwidth_registry(
        mut self,
        registry: Arc<bifrost_net_core::BandwidthRegistry>,
    ) -> Self {
        self.registry = Some(registry);
        self
    }

    /// Reuse this transport for composed DAV and its registry for every leg.
    /// Clones across opens retain the HTTP pool and per-host rate governor.
    #[cfg(feature = "dav")]
    #[must_use]
    pub fn with_net(mut self, net: bifrost_net::Net) -> Self {
        self.net = Some(net);
        self
    }

    /// The registry every leg of an open admits against.
    fn registry(&self) -> Arc<bifrost_net_core::BandwidthRegistry> {
        if let Some(registry) = &self.registry {
            return Arc::clone(registry);
        }
        #[cfg(feature = "dav")]
        if let Some(net) = &self.net {
            return Arc::clone(net.bandwidth_registry());
        }
        bifrost_net_core::BandwidthRegistry::shared()
    }

    /// The transport composed DAV rides, bound to `registry`; `None` when no
    /// DAV leg is configured.
    #[cfg(feature = "dav")]
    fn dav_net(
        &self,
        registry: &Arc<bifrost_net_core::BandwidthRegistry>,
    ) -> Result<Option<Arc<bifrost_net::Net>>, AccountError> {
        if self.cfg.carddav.is_none() && self.cfg.caldav.is_none() {
            return Ok(None);
        }
        let invariant = |detail: String| {
            discover_err(crate::Error::Internal {
                kind: crate::error::InternalFailure::Invariant(detail),
                mid_exchange: None,
            })
        };
        if let Some(net) = &self.net {
            if !Arc::ptr_eq(net.bandwidth_registry(), registry) {
                return Err(invariant(
                    "the transport given with_net uses a different bandwidth registry \
                     than with_bandwidth_registry; composed DAV and IMAP would not share \
                     the account budget"
                        .to_owned(),
                ));
            }
            return Ok(Some(Arc::new(net.clone())));
        }
        if self.registry.is_none() {
            return Ok(Some(Arc::new(bifrost_net::Net::shared_default())));
        }
        let mut slot = self
            .registry_net
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(net) = slot.as_ref() {
            return Ok(Some(Arc::new(net.clone())));
        }
        let net = bifrost_net::Net::with_bandwidth_registry(
            bifrost_net::NetConfig::default(),
            Arc::clone(registry),
        )
        .map_err(|error| invariant(format!("DAV transport did not build: {error}")))?;
        *slot = Some(net.clone());
        Ok(Some(Arc::new(net)))
    }

    // Both seams replace external I/O in tests; selection and account open
    // still run through the production path, including DAV discovery.
    fn open_using(
        &self,
        account_id: AccountId,
        connect: impl FnOnce(
            Arc<ImapAccountConfig>,
            Option<bifrost_net_core::MeterSinkHandle>,
            bifrost_net_core::BandwidthBudget,
            crate::connection::LeaseHandoff,
        ) -> AccountFuture<Result<crate::ImapConnection, crate::Error>>
        + Send
        + 'static,
    ) -> AccountFuture<Result<OpenedAccount, AccountError>> {
        let opening = self.open_concrete_using(account_id, connect);
        Box::pin(async move {
            let (account, skipped_scopes) = opening.await?;
            Ok(OpenedAccount {
                account: bifrost_types::ClosingAccount::wrap(Arc::new(account) as Arc<dyn Account>),
                skipped_scopes,
            })
        })
    }

    /// Open the account and hand back a polling handle bound to the same
    /// instance. Both views share one connection pool and folder registry:
    /// closing the `Account` closes the poller, and a later open builds a new
    /// instance that an earlier poller never follows. See
    /// [`ImapPoller`](super::ImapPoller).
    pub fn open_with_poller(
        &self,
        account_id: AccountId,
    ) -> AccountFuture<Result<(OpenedAccount, super::ImapPoller), AccountError>> {
        let opening = self.open_concrete_using(account_id, production_connect);
        Box::pin(async move {
            let (account, skipped_scopes) = opening.await?;
            let poller = super::ImapPoller::new(account.clone());
            Ok((
                OpenedAccount {
                    account: bifrost_types::ClosingAccount::wrap(
                        Arc::new(account) as Arc<dyn Account>
                    ),
                    skipped_scopes,
                },
                poller,
            ))
        })
    }

    fn open_concrete_using(
        &self,
        account_id: AccountId,
        connect: impl FnOnce(
            Arc<ImapAccountConfig>,
            Option<bifrost_net_core::MeterSinkHandle>,
            bifrost_net_core::BandwidthBudget,
            crate::connection::LeaseHandoff,
        ) -> AccountFuture<Result<crate::ImapConnection, crate::Error>>
        + Send
        + 'static,
    ) -> AccountFuture<Result<(ImapAccount, Vec<SkippedScope>), AccountError>> {
        let cfg = Arc::clone(&self.cfg);
        let registry = self.registry();
        #[cfg(feature = "dav")]
        let dav_net = match self.dav_net(&registry) {
            Ok(net) => net,
            Err(error) => return Box::pin(std::future::ready(Err(error))),
        };
        let bandwidth_budget = registry.budget(account_id.clone());
        let meter = meter_handle(&cfg, account_id.clone());
        let sessions = registry.session_budget(account_id.clone(), cfg.session_cap());
        let incarnation = registry.session_state::<PoolIncarnations>(account_id.clone(), &sessions);
        // A session is shared by discovery, pooled commands and background IDLE.
        // Give it a lifetime independent of the caller who opens the account.
        let mut cfg = cfg;
        Arc::make_mut(&mut cfg).imap.connection_parent = Some(tracing::debug_span!(
            parent: None,
            "bifrost.imap.pool",
            account_id = %account_id.0,
        ));
        let cfg_for_connect = Arc::clone(&cfg);
        let meter_for_connect = meter.clone();
        let budget_for_connect = bandwidth_budget.clone();
        Box::pin(async move {
            let incarnation = incarnation.map_err(|error| {
                discover_err(crate::Error::Internal {
                    kind: crate::error::InternalFailure::Invariant(error.to_string()),
                    mid_exchange: None,
                })
            })?;
            let long_lived = incarnation.long_lived_slots(&sessions);
            let admission_timeout = cfg_for_connect.imap.command_timeout;
            let admission_error = || {
                discover_err(crate::Error::Transport {
                    kind: crate::error::TransportFailure::Timeout,
                    attempt: Some(bifrost_types::TransmissionState::Unsent),
                })
            };
            let mut admission = Some(
                tokio::time::timeout(admission_timeout, incarnation.admission.lock())
                    .await
                    .map_err(|_| admission_error())?,
            );
            // Keep every live pool in registration order. Enterprise users expect
            // reconnect to reclaim idle capacity without interrupting work or push
            // on another account incarnation sharing this provider budget.
            incarnation
                .pools
                .lock()
                .expect("pool registry lock poisoned")
                .retain(|pool| pool.strong_count() != 0);
            let permit = tokio::time::timeout(admission_timeout, async {
                let acquire = Arc::clone(&sessions).acquire_owned();
                tokio::pin!(acquire);
                if let std::task::Poll::Ready(permit) = futures::poll!(&mut acquire) {
                    return permit.expect("shared session budget is never closed");
                }
                'registry: loop {
                    // Register the notification before reading the registry so
                    // completion of an unlocked discovery cannot be missed.
                    let registered = incarnation.registered.notified();
                    tokio::pin!(registered);
                    registered.as_mut().enable();
                    let mut candidates: Vec<_> = {
                        let mut previous = incarnation.pools.lock().expect("pool registry lock poisoned");
                        previous.retain(|pool| pool.strong_count() != 0);
                        previous.iter()
                            .filter_map(std::sync::Weak::upgrade)
                            .filter(|pool| pool.shares_sessions(&sessions))
                            .map(|pool| Box::pin(pool.reclaim_member()))
                            .collect()
                    };
                    while !candidates.is_empty() {
                        // Poll in registration order. Claim a member
                        // before retiring it, so a pending LOGOUT cannot cause a
                        // second pool's parked member to be retired as well.
                        let (member, index) = tokio::select! {
                            biased;
                            permit = &mut acquire => return permit.expect("shared session budget is never closed"),
                            () = &mut registered => continue 'registry,
                            result = futures::future::poll_fn(|cx| {
                                for (index, candidate) in candidates.iter_mut().enumerate() {
                                    if let std::task::Poll::Ready(member) =
                                        std::future::Future::poll(candidate.as_mut(), cx)
                                    {
                                        return std::task::Poll::Ready((member, index));
                                    }
                                }
                                std::task::Poll::Pending
                            }) => result,
                        };
                        drop(candidates.remove(index));
                        if let Ok(member) = member {
                            // Losing waiters return any concurrent handoffs on Drop.
                            drop(candidates);
                            // The queued acquisition reserves our position in
                            // the handoff. Release coordination before LOGOUT;
                            // this claimed member cannot be retired twice.
                            drop(admission.take());
                            member.retire_for_admission().await;
                            return acquire.await.expect("shared session budget is never closed");
                        }
                    }
                    // Rebuild reclaim waiters if an open registered while this
                    // admission was pending. Losing waiters return handoffs.
                    drop(candidates);
                    tokio::select! {
                        biased;
                        permit = &mut acquire => return permit.expect("shared session budget is never closed"),
                        () = &mut registered => {},
                    }
                }
            }).await.map_err(|_| admission_error())?;
            drop(admission);
            let leases = crate::connection::LeaseHandoff::new(vec![Box::new(permit)]);
            let conn = connect(
                cfg_for_connect,
                meter_for_connect,
                budget_for_connect,
                leases.clone(),
            )
            .await
            .map_err(discover_err)?;
            // Production hands the lease to the driver before any later await.
            // Test connectors can leave it here for adoption after returning.
            for lease in leases.take() {
                conn.driver_task().retain_until_exit(lease);
            }

            // Before discovery, so folders are listed in the view every later
            // member of the pool must share.
            super::pool::enable_utf8_accept(&conn, cfg.imap.command_timeout)
                .await
                .map_err(discover_err)?;
            let mut profile = conn.server_profile();
            let server_id = read_server_id(&conn, &cfg, &profile)
                .await
                .map_err(discover_err)?;
            let qresync = negotiate_qresync(&conn, &cfg, &profile, &server_id)
                .await
                .map_err(discover_err)?;
            profile = conn.server_profile();
            conn.pin_message_view();

            let folders = list_folders(&conn, &cfg, &profile)
                .await
                .map_err(discover_err)?;
            // Surface shared/other-user folders via NAMESPACE + ACL gating
            // (A5c). A NAMESPACE-less or personal-only server yields an
            // empty list; a single revoked prefix is skipped, not fatal.
            let shared = discover_shared_folders(&conn, &cfg, &profile).await;
            let foreign_namespaces_advertised = shared.foreign_namespaces_advertised;
            let shared_entries = shared.entries;
            let namespaces = shared.namespaces;
            // Keep mail online during a DAV outage. Enterprise users need one
            // classified missing-scope report, preserved on the open result.
            let mut skipped_scopes = shared.skipped_scopes;
            // Joined, not sequential: each DAV open is its own multi-round-trip
            // discovery against its own endpoint with its own client, so
            // awaiting them in turn made an IMAP open pay both latencies for no
            // reason. `into_attached` is applied afterwards in a fixed order so
            // the skipped-scope lane stays deterministic - the
            // futures may finish in either order, the reporting may not.
            #[cfg(feature = "dav")]
            let (contacts, calendars) = {
                let (contacts, calendars) = match dav_net {
                    Some(net) => {
                        futures::future::join(
                            open_carddav(&cfg, account_id.clone(), Arc::clone(&net)),
                            open_caldav(&cfg, account_id.clone(), net),
                        )
                        .await
                    }
                    None => (DavAttach::None, DavAttach::None),
                };
                (
                    contacts.into_attached(&mut skipped_scopes),
                    calendars.into_attached(&mut skipped_scopes),
                )
            };
            // Without the `dav` feature there is no way to configure a DAV
            // leg, so the composed sub-accounts are always absent.
            #[cfg(not(feature = "dav"))]
            let (contacts, calendars) = (None::<Arc<dyn Account>>, None::<Arc<dyn Account>>);
            let contact_cursor_folders = dav_cursor_folders(contacts.as_ref()).await;
            let calendar_cursor_folders = dav_cursor_folders(calendars.as_ref()).await;
            let submission = open_submission(&cfg, meter.clone(), bandwidth_budget.clone())?;
            let registry = Arc::new(FolderRegistry::from_discovery(
                folders,
                shared_entries,
                namespaces,
            ));
            let mut caps = capabilities::build_capabilities_for_registry(
                &profile,
                &registry,
                cfg.sieve.is_some(),
                contacts.as_ref().map(|c| c.capabilities()),
                calendars.as_ref().map(|c| c.capabilities()),
                submission.is_some(),
                foreign_namespaces_advertised,
                cfg.push_session_capacity(profile.supports_notify())
                    .min(long_lived.capacity),
            );
            caps.batching_policy.max_items = cfg.mutation_batch_size.max(1);
            // Built AFTER the registry so the index can be made disjoint from
            // the real mailbox set: a DAV collection whose href happens to be
            // an IMAP mailbox name must not capture that mailbox's scope.
            let imap_mailboxes: std::collections::HashSet<String> = registry
                .entries()
                .into_iter()
                .map(|entry| entry.name.account_id())
                .collect();
            let (dav_scopes, dav_scope_skips) = super::DavScopeIndex::build(
                contact_cursor_folders,
                calendar_cursor_folders,
                &imap_mailboxes,
            );
            skipped_scopes.extend(dav_scope_skips);
            let pool = Arc::new(Pool::new_shared(
                Arc::clone(&cfg),
                conn,
                super::pool::production_connector(),
                meter,
                bandwidth_budget.clone(),
                sessions,
                Arc::clone(&incarnation),
            ));
            incarnation
                .pools
                .lock()
                .expect("pool registry lock poisoned")
                .push(Arc::downgrade(&pool));
            incarnation.registered.notify_waiters();
            incarnation.parked_available.notify_waiters();
            let account = ImapAccount::new(ImapAccountParts {
                config: cfg,
                capabilities: caps,
                pool,
                folders: registry,
                qresync,
                supports_notify: profile.supports_notify(),
                bandwidth_budget,
                contacts,
                calendars,
                dav_scopes,
                submission,
                discovery_skips: skipped_scopes.clone(),
                topology_probe_skips: shared.probe_skips,
            });
            Ok((account, skipped_scopes))
        })
    }
}

fn production_connect(
    cfg: Arc<ImapAccountConfig>,
    meter: Option<bifrost_net_core::MeterSinkHandle>,
    budget: bifrost_net_core::BandwidthBudget,
    leases: crate::connection::LeaseHandoff,
) -> AccountFuture<Result<crate::ImapConnection, crate::Error>> {
    Box::pin(async move {
        cfg.imap
            .connect_authenticated_metered(
                &cfg.credentials,
                &cfg.auth_policy,
                meter,
                Some(budget),
                &leases,
            )
            .await
            .map(|(conn, _auth)| conn)
    })
}

impl AccountFactory for ImapAccountFactory {
    fn open(&self, account_id: AccountId) -> AccountFuture<Result<OpenedAccount, AccountError>> {
        self.open_using(account_id, production_connect)
    }
}

/// The `CursorScope::Folder` ids a composed sub-account discovers.
///
/// Kept as a `Vec` in discovery order so the ownership index's collision
/// warnings come out in a deterministic order.
async fn dav_cursor_folders(account: Option<&Arc<dyn Account>>) -> Vec<bifrost_types::FolderId> {
    use futures::StreamExt as _;

    let Some(account) = account else {
        return Vec::new();
    };
    let mut folders = Vec::new();
    let mut stream = account.discover_cursor_scopes();
    while let Some(event) = stream.next().await {
        if let bifrost_types::SyncEvent::Batch(batch) = event {
            folders.extend(batch.items.into_iter().filter_map(|scope| match scope {
                bifrost_types::CursorScope::Folder(folder) => Some(folder),
                _ => None,
            }));
        }
    }
    folders
}

#[cfg(feature = "dav")]
/// Outcome of attempting to attach a composed DAV sub-account. Never an
/// `Err`: a configured-but-failed open degrades to IMAP-only for this
/// open cycle rather than failing the whole IMAP account (brick 5).
enum DavAttach {
    /// Opened and attached.
    Attached {
        account: Arc<dyn Account>,
        /// Partial discovery reported by the attached factory.
        skipped: Vec<SkippedScope>,
    },
    /// Not configured.
    None,
    /// Configured but open failed; attach IMAP-only this cycle.
    Degraded { skip: SkippedScope },
}

#[cfg(feature = "dav")]
impl DavAttach {
    /// Preserve all classified skips on the composed open result.
    fn into_attached(self, skipped: &mut Vec<SkippedScope>) -> Option<Arc<dyn Account>> {
        match self {
            DavAttach::Attached {
                account,
                skipped: sub_skipped,
            } => {
                skipped.extend(sub_skipped);
                Some(account)
            }
            DavAttach::None => None,
            DavAttach::Degraded { skip } => {
                skipped.push(skip);
                None
            }
        }
    }
}

#[cfg(feature = "dav")]
/// Classify a DAV `open` outcome into an attach decision. A success
/// attaches; a failure retains its classified error and recovery without
/// a second warning lane.
fn classify_dav_open(
    result: Result<OpenedAccount, AccountError>,
    _label: &str,
    scope: bifrost_types::ErrorScope,
) -> DavAttach {
    match result {
        // Every discovered DAV collection syncs; forward any partial failures.
        Ok(opened) => DavAttach::Attached {
            account: opened.account,
            skipped: opened.skipped_scopes,
        },
        Err(error) => DavAttach::Degraded {
            skip: SkippedScope { scope, error },
        },
    }
}

#[cfg(feature = "dav")]
async fn open_carddav(
    cfg: &ImapAccountConfig,
    account_id: AccountId,
    net: Arc<bifrost_net::Net>,
) -> DavAttach {
    let Some(config) = cfg.carddav.clone() else {
        return DavAttach::None;
    };
    classify_dav_open(
        CardDavAccountFactory::new(config)
            .with_net(net)
            .open(account_id)
            .await,
        "CardDAV",
        bifrost_types::ErrorScope::ContactCollection,
    )
}

fn open_submission(
    cfg: &ImapAccountConfig,
    meter: Option<bifrost_net_core::MeterSinkHandle>,
    bandwidth_budget: bifrost_net_core::BandwidthBudget,
) -> Result<Option<Arc<SubmissionTransport>>, AccountError> {
    let Some(config) = &cfg.submission else {
        return Ok(None);
    };
    // SMTP pools and every other account leg share this live budget.
    let transport = SubmissionTransport::build(config, &cfg.credentials, meter, bandwidth_budget)
        .map_err(discover_err)?;
    Ok(Some(Arc::new(transport)))
}

#[cfg(feature = "dav")]
async fn open_caldav(
    cfg: &ImapAccountConfig,
    account_id: AccountId,
    net: Arc<bifrost_net::Net>,
) -> DavAttach {
    let Some(config) = cfg.caldav.clone() else {
        return DavAttach::None;
    };
    classify_dav_open(
        CalDavAccountFactory::new(config)
            .with_net(net)
            .open(account_id)
            .await,
        "CalDAV",
        bifrost_types::ErrorScope::CalendarCollection,
    )
}

fn meter_handle(
    cfg: &ImapAccountConfig,
    account_id: AccountId,
) -> Option<bifrost_net_core::MeterSinkHandle> {
    if let Some(meter) = &cfg.bandwidth_meter {
        return Some(bifrost_net_core::MeterSinkHandle::from_meter(
            Arc::clone(meter),
            account_id,
        ));
    }
    cfg.meter_sink
        .as_ref()
        .map(|sink| bifrost_net_core::MeterSinkHandle::new(Arc::clone(sink), account_id))
}

async fn negotiate_qresync(
    conn: &crate::ImapConnection,
    cfg: &ImapAccountConfig,
    profile: &ServerProfile,
    server_id: &[(String, Option<String>)],
) -> Result<super::QresyncNegotiation, crate::Error> {
    if !cfg.enable_qresync || !profile.supports_qresync() {
        return Ok(super::QresyncNegotiation::NotRequested);
    }
    if server_id_disables_qresync(server_id) {
        return Ok(super::QresyncNegotiation::Refused(
            super::QresyncRefusal::KnownBrokenServer,
        ));
    }
    // The same initialization every pool dial runs, so the primed member and
    // the dialed ones follow one rule. The account policy is seeded from this
    // member's COMMITTED profile, not from ENABLE's return value: every member
    // talks to the same server, and one that will not confirm QRESYNC on the
    // first connection is reported once below and left on CONDSTORE.
    super::pool::enable_qresync(conn, cfg.imap.command_timeout).await?;
    let confirmed = conn.server_profile().enabled("QRESYNC");
    Ok(if confirmed {
        super::QresyncNegotiation::Enabled
    } else {
        super::QresyncNegotiation::Refused(super::QresyncRefusal::EnableNotConfirmed)
    })
}

async fn read_server_id(
    conn: &crate::ImapConnection,
    cfg: &ImapAccountConfig,
    profile: &ServerProfile,
) -> Result<Vec<(String, Option<String>)>, crate::Error> {
    if !profile.supports(Capability::Id) {
        return Ok(Vec::new());
    }
    match conn
        .id(&[("name", Some("bifrost-imap"))], cfg.imap.command_timeout)
        .await
    {
        Ok(id) => Ok(id),
        Err(_) => Ok(Vec::new()),
    }
}

fn server_id_disables_qresync(server_id: &[(String, Option<String>)]) -> bool {
    server_id.iter().any(|(key, value)| {
        let Some(value) = value.as_deref() else {
            return false;
        };
        let name = value.trim();
        key.eq_ignore_ascii_case("name")
            && (name.eq_ignore_ascii_case("icloud") || name.eq_ignore_ascii_case("icloud imap"))
    })
}

/// Owner identity for the *shared* namespace: the namespace root minus its
/// trailing delimiter. All folders under a shared root collapse to this one
/// owner (there is no per-principal segment in a shared namespace). Pure and
/// tested.
pub(crate) fn mailbox_owner_for(
    prefix: &str,
    delimiter: Option<char>,
) -> bifrost_types::PrincipalId {
    // The owner is the whole namespace root minus its trailing delimiter,
    // NOT just the root's final segment. Collapsing to the final segment
    // merges distinct multi-segment shared trees: `#shared/dept/` and
    // `#other/dept/` would both yield `dept`, conflating two unrelated
    // shared mailboxes' membership scopes. The full (trailing-stripped)
    // prefix keeps them distinct.
    let owner = match delimiter {
        Some(d) => prefix.strip_suffix(d).unwrap_or(prefix),
        None => prefix,
    };
    bifrost_types::PrincipalId(owner.to_owned())
}

/// Owner identity for the *other-user* namespace: the per-principal segment
/// that follows the namespace root in a folder's own path. RFC 2342 returns
/// a single `other` descriptor for the whole root (`#user/`), not one per
/// user, so the owning principal can only be read off each folder path -
/// `#user/alice/INBOX` under root `#user/` (delimiter `/`) -> `alice`;
/// `#user/bob` -> `bob`. Distinct users therefore get distinct owners.
/// Falls back to the root-derived owner when the folder path does not sit
/// under the prefix or has no segment after it (defensive; a well-formed
/// LIST under the prefix always does). Pure and tested.
///
/// Membership is textual: an RFC 2342 prefix need not end on a hierarchy
/// boundary (example 5.4 advertises `~` with delimiter `/`, so
/// `~alice/INBOX` belongs to `alice`). Whether a path lies in this
/// namespace at all is `NamespaceKnowledge::classify`'s decision, made
/// before this runs.
pub(crate) fn mailbox_owner_from_other_user_path(
    folder_path: &str,
    prefix: &str,
    delimiter: Option<char>,
) -> bifrost_types::PrincipalId {
    let Some(relative) = folder_path.strip_prefix(prefix) else {
        return mailbox_owner_for(prefix, delimiter);
    };
    let segment = match delimiter {
        Some(d) => relative.split(d).find(|s| !s.is_empty()),
        None => (!relative.is_empty()).then_some(relative),
    };
    match segment {
        Some(owner) => bifrost_types::PrincipalId(owner.to_owned()),
        None => mailbox_owner_for(prefix, delimiter),
    }
}

/// Result of the open-time shared-folder discovery: the shared folders
/// themselves plus whether the server advertised any foreign (other-user
/// or shared) namespace root at all. The flag is deliberately independent
/// of `entries` being empty: a grantless viewer on a sharing-capable
/// server has zero entries today but a post-open ACL grant CAN surface
/// folders later, which is exactly what a consumer-side rediscovery
/// reattach exists to observe. On a personal-only server the flag is
/// `false` and such a reattach can never surface anything. A failed
/// NAMESPACE probe retains true because the foreign surface is unknown.
pub(crate) struct SharedDiscovery {
    pub(crate) entries: Vec<super::folder_registry::SharedFolderEntry>,
    pub(crate) skipped_scopes: Vec<SkippedScope>,
    pub(crate) probe_skips: Vec<SkippedScope>,
    pub(crate) foreign_namespaces_advertised: bool,
    /// The NAMESPACE answer, retained by the registry so later
    /// registrations classify ownership by the rule discovery used.
    pub(crate) namespaces: NamespaceKnowledge,
}

fn unreadable_share_skip(
    name: &crate::types::MailboxName,
    owner: &bifrost_types::PrincipalId,
) -> SkippedScope {
    use bifrost_types::{AccessCause, AccountErrorBuilder, PrimaryCause};
    let scope = super::folder_scope(name);
    let error = AccountErrorBuilder::new(PrimaryCause::Access(AccessCause::PermissionDenied {
        resource: Some(bifrost_types::ResourceKind::Mailbox),
    }))
    .operation(AccountOperation::Discover)
    .scope(bifrost_types::ErrorScope::Cursor(scope.clone()))
    .try_build()
    .expect("ACL denial is a valid discovery error")
    .revoke_foreign_scope(scope.clone(), Some(owner));
    SkippedScope {
        scope: bifrost_types::ErrorScope::Cursor(scope),
        error,
    }
}

/// Pure decision: does a NAMESPACE response advertise any non-empty
/// foreign (other-user or shared) namespace root? Split out of
/// `discover_shared_folders` so the flag's semantics are pinned by unit
/// tests rather than living inline in wire-driven code.
pub(crate) fn namespaces_advertise_foreign(namespaces: &crate::types::NamespaceResponse) -> bool {
    namespaces
        .other
        .iter()
        .chain(namespaces.shared.iter())
        .any(|descriptor| !descriptor.prefix.is_empty())
}

/// Issue NAMESPACE (when advertised / rev2) and LIST each non-empty
/// `other` and `shared` namespace prefix. Returns the discovered shared
/// folders tagged with their owning mailbox. NAMESPACE absent or empty
/// other/shared lists -> empty entry Vec (a plain personal-only server). A LIST
/// under one prefix failing is non-fatal: log + skip that prefix, keep the
/// others (a revoked prefix must not fail the whole open). When the server
/// advertises ACL, each candidate folder is probed with MYRIGHTS and the
/// parsed set rides out on the entry. When ACL is not advertised, LIST
/// visibility is taken to imply at least lookup, and a later SELECT
/// surfaces any `NO`.
///
/// Every candidate under a non-personal prefix is RETURNED, including one
/// whose rights do not grant read. Dropping the unreadable ones here was a
/// silent demotion: RFC 2342 lets the personal `LIST "" "*"` echo the
/// non-personal namespaces (and servers do), so a dropped candidate stayed
/// in the registry as the bare personal entry that listing produced - no
/// owner, no `Shared` namespace, no rights - and a consumer reading
/// `containers_list` then treated a read-only share as a writable personal
/// folder. The read decision is still honored, one layer down:
/// `FolderEntry` marks such an entry UNSELECTABLE
/// (`shared_folder_is_selectable`), so it surfaces as a correctly-typed,
/// correctly-righted container without ever becoming a cursor scope.
///
/// The parsed rights set is RETAINED on the returned entry (not just used
/// as a gate) so `containers_list` can project it onto
/// `Container::rights`: without it a read-only shared folder is
/// indistinguishable from a writable one downstream.
pub(crate) async fn discover_shared_folders(
    conn: &crate::ImapConnection,
    cfg: &ImapAccountConfig,
    profile: &ServerProfile,
) -> SharedDiscovery {
    if !profile.supports(Capability::Namespace) {
        return SharedDiscovery {
            entries: Vec::new(),
            skipped_scopes: Vec::new(),
            probe_skips: Vec::new(),
            foreign_namespaces_advertised: false,
            namespaces: NamespaceKnowledge::Unknown,
        };
    }
    let namespaces = match conn.namespace(cfg.imap.command_timeout).await {
        Ok(ns) => ns,
        Err(err) => {
            tracing::debug!(error = %err, "NAMESPACE failed; reporting incomplete discovery");
            // `ErrorScope::Account` here names the account's SHARED surface
            // (other-user and shared namespaces), never the account as a
            // whole: the personal namespace was listed separately and mail
            // stays online. bifrost-types has no namespace scope; no
            // in-workspace reader of the skip lane treats an Account-scoped
            // entry as "the whole account skipped" (bifrost-sync only logs
            // and exposes it). An enterprise user expects incomplete shared
            // folders to be reported, not mistaken for an offline account.
            return SharedDiscovery {
                entries: Vec::new(),
                skipped_scopes: vec![SkippedScope {
                    scope: bifrost_types::ErrorScope::Account,
                    error: discover_err(err),
                }],
                probe_skips: Vec::new(),
                // An unknown namespace is not evidence that no shares exist.
                foreign_namespaces_advertised: true,
                namespaces: NamespaceKnowledge::Unknown,
            };
        }
    };
    let foreign_namespaces_advertised = namespaces_advertise_foreign(&namespaces);
    let knowledge = NamespaceKnowledge::from_response(&namespaces);
    let acl = profile.supports(Capability::Acl);
    let mut out: Vec<super::folder_registry::SharedFolderEntry> = Vec::new();
    let mut seen: std::collections::HashMap<crate::types::MailboxName, usize> =
        std::collections::HashMap::new();
    let mut skipped_scopes = Vec::new();
    let mut probe_skips = Vec::new();
    // Other-user and shared namespaces are both non-personal; their owner
    // derivation (per-folder principal vs one owner per root) lives in
    // `ForeignNamespace::owner_of`, reached through `classify`.
    let descriptors = namespaces.other.iter().chain(namespaces.shared.iter());
    for descriptor in descriptors {
        if descriptor.prefix.is_empty() {
            continue;
        }
        // LIST everything under this prefix. The pattern - NOT the
        // reference - carries the namespace root: `LIST "" "<prefix>*"`.
        // RFC 3501 6.3.8 leaves reference/pattern concatenation
        // implementation-defined, and servers that ignore the reference
        // answer `LIST "<prefix>" "*"` with the PERSONAL namespace. That
        // silently re-registers personal folders as shared candidates and
        // yields zero real shared folders, so the interoperable form is
        // the one that names the prefix inside the pattern.
        let pattern = format!("{}*", descriptor.prefix);
        let listed = match conn.list("", &pattern, cfg.imap.command_timeout).await {
            Ok(folders) => folders,
            Err(err) => {
                tracing::debug!(
                    prefix = %descriptor.prefix,
                    error = %err,
                    "LIST under shared namespace prefix failed; skipping prefix"
                );
                // Enterprise users expect the failed share prefix to remain visible
                // while personal mail and other shared prefixes keep syncing.
                skipped_scopes.push(namespace_skip(&descriptor.prefix, err));
                continue;
            }
        };
        if listed
            .iter()
            .any(|info| !info.name.as_str().starts_with(&descriptor.prefix))
        {
            // A tagged OK with rows outside the requested root does not
            // prove the server enumerated that root. Preserve the usable
            // rows without treating omitted folders as deleted.
            probe_skips.push(namespace_skip(
                &descriptor.prefix,
                crate::Error::Provider(crate::error::ProviderFailure::Missing(
                    "shared namespace LIST returned rows outside its prefix".into(),
                )),
            ));
        }
        let selectable = |info: &MailboxInfo| {
            !info.attributes.iter().any(|attr| {
                matches!(
                    attr,
                    crate::types::MailboxAttribute::NoSelect
                        | crate::types::MailboxAttribute::NonExistent
                )
            })
        };
        // Pre-flight ACL probe, one pipelined MYRIGHTS batch per prefix so a
        // large shared tree costs one exchange rather than one per folder.
        // Advisory: it records what the server said, it does not decide
        // membership of the shared set - a folder we cannot read is still a
        // folder in this namespace, owned by this principal, and must reach
        // the consumer with that identity rather than falling back to the
        // personal listing's bare entry. Targets are the LIST spelling, which
        // the server's MYRIGHTS answer echoes. A per-folder failure (tagged
        // NO, an answer the batch could not correlate) leaves that folder's
        // rights unknown; a batch failure (one shared deadline, a disconnect)
        // leaves the whole prefix's rights unknown. Both keep every folder:
        // an enterprise user expects the share listed, with SELECT staying
        // authoritative, rather than missing because a probe timed out.
        let mut probed: Vec<Option<Result<String, crate::Error>>> =
            listed.iter().map(|_| None).collect();
        if acl {
            let targets: Vec<usize> = (0..listed.len())
                .filter(|&i| selectable(&listed[i]))
                .collect();
            if !targets.is_empty() {
                let names = targets.iter().map(|&i| listed[i].name.clone()).collect();
                match conn.my_rights_batch(names, cfg.imap.command_timeout).await {
                    Ok(results) => {
                        for (i, result) in targets.into_iter().zip(results) {
                            probed[i] = Some(result);
                        }
                    }
                    Err(err) => {
                        tracing::debug!(
                            prefix = %descriptor.prefix,
                            error = %err,
                            "MYRIGHTS batch failed; registering the prefix's folders and deferring to SELECT"
                        );
                        use crate::connection::pipeline::PipelineError;
                        let err = match err {
                            PipelineError::Disconnected(err)
                            | PipelineError::Timeout(err)
                            | PipelineError::Driver(err) => err,
                            PipelineError::TypeMismatch { .. } => crate::Error::Internal {
                                kind: crate::error::InternalFailure::Invariant(err.to_string()),
                                mid_exchange: None,
                            },
                        };
                        probe_skips.push(namespace_skip(&descriptor.prefix, err));
                    }
                }
            }
        }
        for (info, probe) in listed.into_iter().zip(probed) {
            // Ownership is the registry's global rule, not this LIST's:
            // overlapping roots (`Shared/` and `Shared/users/`) can both
            // return one mailbox, and the most specific root owns it. A
            // result no foreign root claims is a reference-ignoring server
            // echoing personal folders, and is dropped.
            let Ownership::Foreign { owner, prefix } = knowledge.classify(info.name.as_str())
            else {
                continue;
            };
            let mut rights = None;
            if let Some(probe) = probe {
                match probe {
                    Ok(wire) => rights = Some(MailboxRights::parse(&wire)),
                    Err(err) => {
                        tracing::debug!(
                            mailbox = %info.name.as_str(),
                            error = %err,
                            "MYRIGHTS failed for shared folder; registering and deferring to SELECT"
                        );
                        let scope =
                            bifrost_types::ErrorScope::Cursor(super::folder_scope(&info.name));
                        probe_skips.push(SkippedScope {
                            error: super::account_error_with(
                                err,
                                super::error::ImapErrorContext::operation(
                                    AccountOperation::Discover,
                                )
                                .with_scope(scope.clone()),
                            ),
                            scope,
                        });
                    }
                }
            }
            // One mailbox listed under two roots: keep the first listing,
            // but never let an unreported probe hide a reported rights set,
            // which would leave an unreadable share selectable.
            if let Some(&index) = seen.get(&info.name) {
                let existing = &mut out[index];
                if existing.rights.is_none() {
                    existing.rights = rights;
                }
                continue;
            }
            seen.insert(info.name.clone(), out.len());
            out.push(super::folder_registry::SharedFolderEntry {
                info,
                owner,
                rights,
                namespace_prefix: prefix,
            });
        }
    }
    for entry in &out {
        if entry
            .rights
            .as_ref()
            .is_some_and(|rights| !rights.can_read())
        {
            // An enterprise user needs an explicit coverage gap for a listed
            // share excluded by ACL, not silent absence.
            skipped_scopes.push(unreadable_share_skip(&entry.info.name, &entry.owner));
        }
    }
    SharedDiscovery {
        entries: out,
        skipped_scopes,
        probe_skips,
        foreign_namespaces_advertised,
        namespaces: knowledge,
    }
}

fn namespace_skip(prefix: &str, err: crate::Error) -> SkippedScope {
    let scope = bifrost_types::ErrorScope::Namespace {
        prefix: prefix.to_owned(),
    };
    SkippedScope {
        error: super::account_error_with(
            err,
            super::error::ImapErrorContext::operation(AccountOperation::Discover)
                .with_scope(scope.clone()),
        ),
        scope,
    }
}

pub(crate) async fn list_folders(
    conn: &crate::ImapConnection,
    cfg: &ImapAccountConfig,
    profile: &ServerProfile,
) -> Result<Vec<MailboxInfo>, crate::Error> {
    if profile.supports(Capability::ListExtended) {
        match conn
            .list_extended("", &["*"], &[], &["SPECIAL-USE"], cfg.imap.command_timeout)
            .await
        {
            Ok(folders) => return Ok(folders),
            Err(crate::Error::LocalRefusal(crate::error::LocalRefusal::MissingCapability(_))) => {}
            Err(err) => return Err(err),
        }
    }
    conn.list("", "*", cfg.imap.command_timeout).await
}

#[cfg(test)]
mod tests {
    use super::*;

    // Install the same shared-budget pool that a successful factory open
    // records, with a hermetic connector for the old account's next checkout.
    async fn reopen_fixture() -> (
        ImapAccountFactory,
        AccountId,
        Arc<Pool>,
        tokio::io::DuplexStream,
        super::super::test_support::ScriptedDials,
    ) {
        reopen_fixture_with_cap(1).await
    }

    async fn reopen_fixture_with_cap(
        cap: usize,
    ) -> (
        ImapAccountFactory,
        AccountId,
        Arc<Pool>,
        tokio::io::DuplexStream,
        super::super::test_support::ScriptedDials,
    ) {
        use crate::connection::test_support::{driver_pair_leased, preauth_greeting};
        let mut cfg = ImapAccountConfig::new(
            ImapConfig::plaintext("imap.invalid"),
            Credentials::password("user", "pass"),
            AuthPolicy::default().allow_cleartext_without_tls(),
        );
        cfg.pool_cap = cap;
        cfg.imap.keepalive = None;
        cfg.imap.command_timeout = std::time::Duration::from_secs(10);
        let factory = ImapAccountFactory::new(cfg)
            .with_bandwidth_registry(Arc::new(bifrost_net_core::BandwidthRegistry::new()));
        let id = AccountId("reopen".to_owned());
        let registry = factory.registry();
        let sessions = registry.session_budget(id.clone(), cap);
        let incarnation = registry
            .session_state::<PoolIncarnations>(id.clone(), &sessions)
            .unwrap();
        incarnation.long_lived_slots(&sessions);
        let leases = crate::connection::LeaseHandoff::new(vec![Box::new(
            Arc::clone(&sessions).try_acquire_owned().unwrap(),
        )]);
        let greeting = preauth_greeting("IMAP4rev1");
        let (conn, peer) = driver_pair_leased(&greeting, &leases).await;
        let (connector, dials) = super::super::test_support::scripted_connector(vec![
            b"* OK [CAPABILITY IMAP4rev1 AUTH=PLAIN SASL-IR] ready\r\n".to_vec(),
        ]);
        let pool = Arc::new(Pool::new_shared(
            Arc::clone(&factory.cfg),
            conn,
            connector,
            None,
            registry.budget(id.clone()),
            Arc::clone(&sessions),
            Arc::clone(&incarnation),
        ));
        *incarnation.pools.lock().unwrap() = vec![Arc::downgrade(&pool)];
        (factory, id, pool, peer, dials)
    }

    #[tokio::test]
    async fn shared_push_and_retention_reserve_one_ordinary_session_across_opens() {
        use crate::connection::test_support::{driver_pair_leased, preauth_greeting};

        let (factory, id, first, _first_peer, _dials) = reopen_fixture_with_cap(3).await;
        let registry = factory.registry();
        let sessions = registry.session_budget(id.clone(), 9);
        let state = registry
            .session_state::<PoolIncarnations>(id.clone(), &sessions)
            .unwrap();
        let leases = crate::connection::LeaseHandoff::new(vec![Box::new(
            Arc::clone(&sessions).try_acquire_owned().unwrap(),
        )]);
        let greeting = preauth_greeting("IMAP4rev1");
        let (conn, _second_peer) = driver_pair_leased(&greeting, &leases).await;
        let (connector, _dials) = super::super::test_support::scripted_connector(vec![greeting]);
        let second = Pool::new_shared(
            Arc::clone(&factory.cfg),
            conn,
            connector,
            None,
            registry.budget(id),
            Arc::clone(&sessions),
            Arc::clone(&state),
        );
        assert_eq!(
            second.long_lived_capacity(),
            2,
            "a reopen uses the original cap"
        );
        let local = || {
            Arc::new(tokio::sync::Semaphore::new(1))
                .try_acquire_owned()
                .unwrap()
        };

        let push = first.reserve_push(local()).await.unwrap();
        let retained = Arc::clone(second.long_lived_slots())
            .try_acquire_owned()
            .unwrap();
        assert!(
            Arc::clone(first.long_lived_slots())
                .try_acquire_owned()
                .is_err()
        );
        let waiting_push = second.reserve_push(local());
        tokio::pin!(waiting_push);
        assert!(futures::poll!(&mut waiting_push).is_pending());
        let ordinary = second.checkout_any().await.unwrap();
        drop(push);
        assert!(waiting_push.await.unwrap().waited());
        drop((ordinary, retained));
    }

    async fn answer_reopen_logout(peer: &mut tokio::io::DuplexStream) {
        use crate::connection::test_support::{read_line, respond, tag_of};
        let command = read_line(peer).await;
        assert!(command.contains(" LOGOUT"));
        respond(
            peer,
            &format!("* BYE closing\r\n{} OK logout\r\n", tag_of(&command)),
        )
        .await;
    }

    // A primed connection with discovery and replacement handled in memory.
    async fn replaceable_connection(
        budget: bifrost_net_core::BandwidthBudget,
    ) -> Result<crate::ImapConnection, crate::Error> {
        use crate::connection::test_support::{
            driver_pair_metered, preauth_greeting, read_line, respond, tag_of,
        };
        let (conn, mut peer) = driver_pair_metered(&preauth_greeting("IMAP4rev1"), budget).await;
        tokio::spawn(async move {
            let command = read_line(&mut peer).await;
            assert!(command.contains(" LIST "));
            respond(&mut peer, &format!("{} OK listed\r\n", tag_of(&command))).await;
            answer_reopen_logout(&mut peer).await;
        });
        Ok(conn)
    }

    #[tokio::test(start_paused = true)]
    async fn slow_open_does_not_block_spare_capacity_when_old_pool_drops() {
        let (factory, id, pool, peer, _dials) = reopen_fixture_with_cap(3).await;
        let registry = factory.registry();
        let sessions = registry.session_budget(id.clone(), 3);
        let state = registry
            .session_state::<PoolIncarnations>(id.clone(), &sessions)
            .unwrap();
        let weak = Arc::downgrade(&pool);
        let timeout = factory.cfg.imap.command_timeout;
        let mut first = factory.open_concrete_using(id.clone(), move |_, _, budget, _leases| {
            Box::pin(async move {
                tokio::time::sleep(timeout * 3).await;
                replaceable_connection(budget).await
            })
        });
        assert!(futures::poll!(first.as_mut()).is_pending());
        // The first open already owns a permit but has not registered a pool.
        assert_eq!(sessions.available_permits(), 1);
        drop(pool);
        drop(peer);
        assert!(weak.upgrade().is_none());
        let mut second = factory.open_concrete_using(id, move |_, _, budget, _leases| {
            Box::pin(async move {
                // Stay pending beyond the lock timeout, while the first open
                // remains in connect. Available capacity must remain usable.
                tokio::time::sleep(timeout * 2).await;
                replaceable_connection(budget).await
            })
        });
        assert!(futures::poll!(second.as_mut()).is_pending());
        tokio::time::advance(timeout * 2).await;
        let (second, _) = second
            .await
            .expect("slow concurrent connect must not time out on coordination");
        let (first, _) = first.await.unwrap();
        let registrations = state.pools.lock().unwrap();
        assert_eq!(registrations.len(), 2, "dead old pool must be pruned");
        assert!(registrations[0].ptr_eq(&Arc::downgrade(&second.inner.pool)));
        assert!(registrations[1].ptr_eq(&Arc::downgrade(&first.inner.pool)));
    }

    #[tokio::test(start_paused = true)]
    async fn racing_opens_reclaim_pool_registered_during_capacity_wait() {
        let (factory, id, pool, mut peer, _dials) = reopen_fixture().await;
        let registry = factory.registry();
        let sessions = registry.session_budget(id.clone(), 1);
        let (release, ready) = tokio::sync::oneshot::channel::<()>();
        let first = factory.open_concrete_using(id.clone(), move |_, _, budget, _leases| {
            Box::pin(async move {
                ready.await.unwrap();
                replaceable_connection(budget).await
            })
        });
        let first = tokio::spawn(first);
        answer_reopen_logout(&mut peer).await;
        // Finish the retirement and enter the deliberately blocked connect.
        tokio::task::yield_now().await;
        assert_eq!(sessions.available_permits(), 0);
        let mut second = factory.open_concrete_using(id, |_, _, budget, _leases| {
            Box::pin(replaceable_connection(budget))
        });
        assert!(futures::poll!(second.as_mut()).is_pending());
        release.send(()).unwrap();
        let (first, _) = first.await.unwrap().unwrap();
        let (second, _) = second
            .await
            .expect("registration must wake the capacity waiter");
        assert_eq!(sessions.available_permits(), 0);
        assert!(pool.parked_selection().is_empty());
        assert!(first.inner.pool.parked_selection().is_empty());
        assert_eq!(second.inner.pool.parked_selection().len(), 1);
        assert!(!pool.is_closed());
        assert!(!first.inner.pool.is_closed());
    }

    #[tokio::test(start_paused = true)]
    async fn reopen_connect_failure_at_cap_keeps_old_pool_usable() {
        let (factory, id, pool, mut peer, mut dials) = reopen_fixture().await;
        assert_eq!(pool.available_sessions(), 0);
        let opening = factory.open_concrete_using(id, |_, _, _, _leases| {
            Box::pin(async {
                Err(crate::Error::Transport {
                    kind: crate::error::TransportFailure::Io(crate::error::IoFailure(Arc::new(
                        std::io::Error::new(
                            std::io::ErrorKind::ConnectionRefused,
                            "replacement connect refused",
                        ),
                    ))),
                    attempt: Some(bifrost_types::TransmissionState::Unsent),
                })
            })
        });
        let (result, ()) = tokio::join!(opening, answer_reopen_logout(&mut peer));
        assert!(result.is_err());
        assert!(!pool.is_closed());
        assert!(pool.parked_selection().is_empty());
        // The only parked session was retired. Success must come from a
        // fresh dial, proving failed replacement released its reservation.
        let script = async {
            use crate::connection::test_support::{read_line, respond, tag_of};
            let mut peer = dials.servers.recv().await.unwrap();
            let auth = read_line(&mut peer).await;
            assert!(auth.contains("AUTHENTICATE PLAIN"));
            respond(
                &mut peer,
                &format!(
                    "{} OK [CAPABILITY IMAP4rev1] authenticated\r\n",
                    tag_of(&auth),
                ),
            )
            .await;
            peer
        };
        let (checked_out, _redial_peer) = tokio::join!(pool.checkout_any(), script);
        let checked_out = checked_out.unwrap();
        assert_eq!(dials.calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(checked_out.connection().is_alive());
    }

    #[tokio::test(start_paused = true)]
    async fn older_checkout_reclaims_ordinary_capacity_from_overlapping_open() {
        use crate::connection::test_support::{read_line, respond, tag_of};
        use crate::types::Capability;

        for sibling_checked_out in [false, true] {
            let (factory, id, older, _retained_peer, mut dials) = reopen_fixture_with_cap(2).await;
            let retained_slot = Arc::clone(older.long_lived_slots())
                .try_acquire_owned()
                .unwrap();
            let retained = older.checkout_any().await.unwrap().detach();
            let (newer, _) = factory
                .open_concrete_using(id, |_, _, budget, _| {
                    Box::pin(replaceable_connection(budget))
                })
                .await
                .unwrap();
            let newer_pool = &newer.inner.pool;
            let newer_member = newer_pool.checkout_any().await.unwrap();
            let newer_held = if sibling_checked_out {
                Some(newer_member)
            } else {
                drop(newer_member);
                None
            };
            assert_eq!(older.available_sessions(), 0);
            let checkout = older.checkout_any();
            tokio::pin!(checkout);
            assert!(futures::poll!(&mut checkout).is_pending());
            if newer_held.is_some() {
                assert_eq!(dials.calls.load(std::sync::atomic::Ordering::SeqCst), 0);
            }
            drop(newer_held);

            let script = async {
                let mut peer = dials.servers.recv().await.unwrap();
                let auth = read_line(&mut peer).await;
                assert!(auth.contains("AUTHENTICATE PLAIN"));
                respond(
                    &mut peer,
                    &format!(
                        "{} OK [CAPABILITY IMAP4rev1 BINARY] authenticated\r\n",
                        tag_of(&auth)
                    ),
                )
                .await;
                peer
            };
            let start = tokio::time::Instant::now();
            let (checked_out, _redial_peer) =
                tokio::time::timeout(factory.cfg.imap.command_timeout, async {
                    tokio::join!(checkout, script)
                })
                .await
                .expect("older checkout must reclaim sibling capacity");
            assert_eq!(start.elapsed(), Duration::ZERO);
            let checked_out = checked_out.unwrap();
            assert!(
                checked_out
                    .connection()
                    .server_profile()
                    .supports(Capability::Binary)
            );
            assert!(retained.is_alive());
            assert_eq!(older.available_sessions(), 0);
            assert!(newer_pool.parked_selection().is_empty());
            assert!(!newer_pool.is_closed());
            drop(retained_slot);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn older_push_reservation_reclaims_parked_sibling_capacity() {
        let (factory, id, oldest, mut peer, _dials) = reopen_fixture_with_cap(2).await;
        let open = || {
            factory.open_concrete_using(id.clone(), |_, _, budget, _| {
                Box::pin(replaceable_connection(budget))
            })
        };
        let (middle, _) = open().await.unwrap();
        let (newest, ()) = tokio::join!(open(), answer_reopen_logout(&mut peer));
        let (newest, _) = newest.unwrap();
        let middle = &middle.inner.pool;
        let newest = &newest.inner.pool;
        assert!(oldest.parked_selection().is_empty());
        assert_eq!(oldest.available_sessions(), 0);
        assert_eq!(middle.parked_selection().len(), 1);
        assert_eq!(newest.parked_selection().len(), 1);

        let local_slot = Arc::new(tokio::sync::Semaphore::new(1))
            .try_acquire_owned()
            .unwrap();
        let start = tokio::time::Instant::now();
        let reservation = tokio::time::timeout(
            factory.cfg.imap.command_timeout,
            oldest.reserve_push(local_slot),
        )
        .await
        .expect("push must reclaim sibling capacity")
        .unwrap();
        assert_eq!(start.elapsed(), Duration::ZERO);
        assert_eq!(oldest.available_sessions(), 0);
        assert!(middle.parked_selection().is_empty());
        assert!(!middle.is_closed());
        assert_eq!(newest.parked_selection().len(), 1);
        drop(reservation);
        assert_eq!(oldest.available_sessions(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn fresh_factory_reclaims_parked_session_from_shared_net() {
        let (original, id, pool, mut peer, _dials) = reopen_fixture().await;
        let factory = ImapAccountFactory::new((*original.cfg).clone())
            .with_bandwidth_registry(original.registry());
        drop(original);
        let opening = factory.open_concrete_using(id, |_, _, budget, _leases| {
            Box::pin(bandwidth_connection(budget))
        });
        let result = tokio::time::timeout(factory.cfg.imap.command_timeout, async {
            tokio::join!(opening, answer_reopen_logout(&mut peer)).0
        })
        .await
        .expect("fresh factory must find the parked pool");
        assert!(result.is_ok());
        assert!(!pool.is_closed());
    }

    #[tokio::test(start_paused = true)]
    async fn reopen_reclaims_oldest_pool_even_when_latest_is_busy() {
        use crate::connection::test_support::{driver_pair_leased, preauth_greeting};
        for latest_busy in [true, false] {
            let (factory, id, oldest, mut peer, _dials) = reopen_fixture_with_cap(2).await;
            let registry = factory.registry();
            let sessions = registry.session_budget(id.clone(), 2);
            let leases = crate::connection::LeaseHandoff::new(vec![Box::new(
                Arc::clone(&sessions).try_acquire_owned().unwrap(),
            )]);
            let greeting = preauth_greeting("IMAP4rev1");
            let (conn, _latest_peer) = driver_pair_leased(&greeting, &leases).await;
            let (connector, _latest_dials) =
                super::super::test_support::scripted_connector(vec![greeting]);
            let state = registry
                .session_state::<PoolIncarnations>(id.clone(), &sessions)
                .unwrap();
            let latest = Arc::new(Pool::new_shared(
                Arc::clone(&factory.cfg),
                conn,
                connector,
                None,
                registry.budget(id.clone()),
                Arc::clone(&sessions),
                Arc::clone(&state),
            ));
            state.pools.lock().unwrap().push(Arc::downgrade(&latest));
            let held = if latest_busy {
                Some(latest.checkout_any().await.unwrap())
            } else {
                None
            };
            let start = tokio::time::Instant::now();
            let opening = factory
                .open_concrete_using(id, |_, _, budget, _| Box::pin(bandwidth_connection(budget)));
            let result = tokio::time::timeout(factory.cfg.imap.command_timeout, async {
                tokio::join!(opening, answer_reopen_logout(&mut peer)).0
            })
            .await
            .expect("older parked capacity must be reclaimed before timeout");
            assert!(result.is_ok());
            assert_eq!(start.elapsed(), Duration::ZERO);
            assert!(oldest.parked_selection().is_empty());
            assert!(!oldest.is_closed());
            assert!(!latest.is_closed());
            if let Some(held) = held {
                assert!(held.connection().is_alive());
            } else {
                assert_eq!(latest.parked_selection().len(), 1);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_admission_returns_member_handed_off_before_repoll() {
        let (factory, id, pool, _peer, _dials) = reopen_fixture().await;
        let held = pool.checkout_any().await.unwrap();
        let connection = std::ptr::from_ref(held.connection());
        let mut opening =
            factory.open_concrete_using(id, |_, _, _, _| unreachable!("cancelled before dial"));
        assert!(futures::poll!(opening.as_mut()).is_pending());
        drop(held);
        // The return has delivered into the reclaimer's channel, but the
        // future has not polled it. Cancellation must put that member back.
        drop(opening);
        let checked_out = pool.checkout_any().await.unwrap();
        assert!(std::ptr::eq(checked_out.connection(), connection));
        assert!(checked_out.connection().is_alive());
        assert!(!pool.is_closed());
    }

    #[tokio::test(start_paused = true)]
    async fn admission_wait_does_not_pin_dropped_pool_and_reopen_prunes_it() {
        let (factory, id, pool, mut peer, _dials) = reopen_fixture().await;
        let held = pool.checkout_any().await.unwrap();
        let weak = Arc::downgrade(&pool);
        let mut opening = factory.open_concrete_using(id.clone(), |_, _, budget, _| {
            Box::pin(bandwidth_connection(budget))
        });
        assert!(futures::poll!(opening.as_mut()).is_pending());
        drop(pool);
        assert!(
            weak.upgrade().is_none(),
            "admission must not pin the pool registration"
        );
        // Returning a checkout while its pool owner disappears must still
        // satisfy the in-flight reclaimer through the inner pool lifetime.
        drop(held);
        let (result, ()) = tokio::join!(opening, answer_reopen_logout(&mut peer));
        let (replacement, _) = result.unwrap();
        let registry = factory.registry();
        let sessions = registry.session_budget(id.clone(), 1);
        let state = registry
            .session_state::<PoolIncarnations>(id.clone(), &sessions)
            .unwrap();
        let mut next =
            factory.open_concrete_using(id, |_, _, _, _| unreachable!("cancelled before dial"));
        assert!(futures::poll!(next.as_mut()).is_pending());
        drop(next);
        let registrations = state.pools.lock().unwrap();
        assert_eq!(registrations.len(), 1);
        assert!(registrations[0].ptr_eq(&Arc::downgrade(&replacement.inner.pool)));
    }

    #[tokio::test(start_paused = true)]
    async fn reopen_without_a_live_pool_bounds_session_admission() {
        let (factory, id, pool, _peer, _dials) = reopen_fixture().await;
        let registry = factory.registry();
        let sessions = registry.session_budget(id.clone(), 1);
        let state = registry
            .session_state::<PoolIncarnations>(id.clone(), &sessions)
            .unwrap();
        // Model an unregistered transport tail holding the last permit.
        state.pools.lock().unwrap().clear();
        let opening =
            factory.open_concrete_using(id, |_, _, _, _| unreachable!("no capacity to dial"));
        let start = tokio::time::Instant::now();
        let result = tokio::time::timeout(factory.cfg.imap.command_timeout * 2, opening)
            .await
            .expect("admission must return its own timeout");
        let error = result.err().expect("no capacity");
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Transport(bifrost_types::TransportErrorKind::Timeout,)
        );
        assert_eq!(start.elapsed(), factory.cfg.imap.command_timeout);
        assert!(!pool.is_closed());
    }

    #[tokio::test(start_paused = true)]
    async fn reopen_parked_session_at_cap_succeeds_before_old_pool_closes() {
        let (factory, id, pool, mut peer, _dials) = reopen_fixture().await;
        let factory = ImapAccountFactory::new((*factory.cfg).clone())
            .with_bandwidth_registry(factory.registry());
        assert_eq!(pool.parked_selection().len(), 1);
        assert_eq!(pool.available_sessions(), 0);
        let old = Arc::clone(&pool);
        let opening = factory.open_concrete_using(id, move |_, _, budget, _leases| {
            assert!(
                !old.is_closed(),
                "replacement must dial before old pool closes"
            );
            Box::pin(bandwidth_connection(budget))
        });
        let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(20), async {
            tokio::join!(opening, answer_reopen_logout(&mut peer))
        })
        .await
        .expect("a fresh factory must reclaim the parked session");
        let (replacement, skips) = result.unwrap();
        assert!(skips.is_empty());
        assert!(!pool.is_closed());
        assert!(pool.parked_selection().is_empty());
        let checked_out = replacement.inner.pool.checkout_any().await.unwrap();
        assert!(checked_out.connection().is_alive());
    }

    #[tokio::test(start_paused = true)]
    async fn reopen_held_session_times_out_without_closing_old_pool() {
        let (factory, id, pool, _peer, _dials) = reopen_fixture().await;
        let held = pool.checkout_any().await.unwrap();
        let start = tokio::time::Instant::now();
        let result = factory
            .open_concrete_using(id, |_, _, _, _| unreachable!("no capacity to dial"))
            .await;
        assert!(result.is_err());
        assert_eq!(start.elapsed(), factory.cfg.imap.command_timeout);
        assert!(!pool.is_closed());
        assert!(held.connection().is_alive());
    }

    #[test]
    fn push_capacity_is_carved_out_of_pool_cap() {
        let mut cfg = ImapAccountConfig::new(
            ImapConfig::plaintext("imap.invalid"),
            Credentials::password("user", "pass"),
            AuthPolicy::default(),
        );
        assert_eq!((cfg.pool_cap, cfg.idle_connection_budget), (4, 2));
        for (cap, budget, plain, notify) in [
            (4, 2, 2, 1),
            (4, 4, 3, 1),
            (8, 4, 4, 1),
            (2, 0, 1, 1),
            (1, 4, 0, 0),
            (0, 4, 0, 0),
        ] {
            cfg.pool_cap = cap;
            cfg.idle_connection_budget = budget;
            assert_eq!(cfg.session_cap(), cap.max(1));
            assert_eq!(cfg.push_session_capacity(false), plain);
            assert_eq!(cfg.push_session_capacity(true), notify);
        }
    }

    fn bandwidth_config(calendar: bool) -> ImapAccountConfig {
        #[cfg_attr(not(feature = "dav"), allow(unused_mut))]
        let mut cfg = ImapAccountConfig::new(
            ImapConfig::plaintext("imap.invalid"),
            Credentials::password("user", "pass"),
            AuthPolicy::default(),
        );
        #[cfg(not(feature = "dav"))]
        let _ = calendar;
        #[cfg(feature = "dav")]
        if calendar {
            cfg.caldav = Some(CalDavConfig::new(
                "https://dav.invalid",
                bifrost_caldav::CalDavCredentials::basic("user", "pass"),
            ));
        } else {
            cfg.carddav = Some(CardDavConfig::new(
                "https://dav.invalid",
                bifrost_carddav::CardDavCredentials::basic("user", "pass"),
            ));
        }
        cfg
    }

    #[test]
    fn bandwidth_factory_default_is_the_process_shared_registry() {
        let factory = ImapAccountFactory::new(ImapAccountConfig::new(
            ImapConfig::plaintext("imap.invalid"),
            Credentials::password("user", "pass"),
            AuthPolicy::default(),
        ));
        let shared = bifrost_net_core::BandwidthRegistry::shared();
        assert!(Arc::ptr_eq(&factory.registry(), &shared));
        assert!(Arc::ptr_eq(&factory.registry(), &shared));
    }

    #[test]
    fn an_injected_registry_is_used_without_dav() {
        let registry = Arc::new(bifrost_net_core::BandwidthRegistry::new());
        let factory = ImapAccountFactory::new(ImapAccountConfig::new(
            ImapConfig::plaintext("imap.invalid"),
            Credentials::password("user", "pass"),
            AuthPolicy::default(),
        ))
        .with_bandwidth_registry(Arc::clone(&registry));
        assert!(Arc::ptr_eq(&factory.registry(), &registry));
    }

    #[cfg(feature = "dav")]
    #[test]
    fn default_dav_rides_the_shared_net_on_the_shared_registry() {
        let factory = ImapAccountFactory::new(bandwidth_config(false));
        let registry = factory.registry();
        let net = factory.dav_net(&registry).unwrap().expect("DAV configured");
        let shared = bifrost_net::Net::shared_default();
        assert!(std::ptr::eq(net.governor(), shared.governor()));
        assert!(Arc::ptr_eq(net.bandwidth_registry(), &registry));
        assert!(Arc::ptr_eq(shared.bandwidth_registry(), &registry));
    }

    #[cfg(feature = "dav")]
    #[test]
    fn an_injected_registry_binds_one_reused_dav_transport() {
        let registry = Arc::new(bifrost_net_core::BandwidthRegistry::new());
        let factory = ImapAccountFactory::new(bandwidth_config(true))
            .with_bandwidth_registry(Arc::clone(&registry));
        assert!(Arc::ptr_eq(&factory.registry(), &registry));
        let first = factory.dav_net(&registry).unwrap().expect("DAV configured");
        let next = factory.dav_net(&registry).unwrap().expect("DAV configured");
        assert!(Arc::ptr_eq(first.bandwidth_registry(), &registry));
        assert!(
            std::ptr::eq(first.governor(), next.governor()),
            "reopens must reuse the transport, not reset its HTTP coordination"
        );
    }

    #[cfg(feature = "dav")]
    #[test]
    fn a_net_and_a_different_registry_refuse_a_dav_open_only() {
        use bifrost_net::test_support::{ScriptedDispatch, scripted_net};
        let script = ScriptedDispatch::new([]);
        let net = scripted_net(&script, bifrost_net::NetConfig::default());
        let registry = Arc::new(bifrost_net_core::BandwidthRegistry::new());
        let factory = ImapAccountFactory::new(bandwidth_config(false))
            .with_net(net.clone())
            .with_bandwidth_registry(Arc::clone(&registry));
        assert!(factory.dav_net(&factory.registry()).is_err());

        let matching = ImapAccountFactory::new(bandwidth_config(false))
            .with_net(net.clone())
            .with_bandwidth_registry(Arc::clone(net.bandwidth_registry()));
        let dav = matching.dav_net(&matching.registry()).unwrap().unwrap();
        assert!(std::ptr::eq(dav.governor(), net.governor()));

        let mail_only = ImapAccountFactory::new(ImapAccountConfig::new(
            ImapConfig::plaintext("imap.invalid"),
            Credentials::password("user", "pass"),
            AuthPolicy::default(),
        ))
        .with_net(net)
        .with_bandwidth_registry(Arc::clone(&registry));
        assert!(Arc::ptr_eq(&mail_only.registry(), &registry));
        assert!(mail_only.dav_net(&registry).unwrap().is_none());
    }

    #[cfg(feature = "dav")]
    #[test]
    fn a_net_alone_supplies_the_registry_for_every_leg() {
        use bifrost_net::test_support::{ScriptedDispatch, scripted_net};
        let script = ScriptedDispatch::new([]);
        let net = scripted_net(&script, bifrost_net::NetConfig::default());
        let factory = ImapAccountFactory::new(bandwidth_config(false)).with_net(net.clone());
        assert!(Arc::ptr_eq(&factory.registry(), net.bandwidth_registry()));
    }

    async fn bandwidth_connection(
        budget: bifrost_net_core::BandwidthBudget,
    ) -> Result<crate::ImapConnection, crate::Error> {
        use crate::connection::test_support::{
            driver_pair_metered, preauth_greeting, read_line, respond, tag_of,
        };
        let (conn, mut peer) = driver_pair_metered(&preauth_greeting("IMAP4rev1"), budget).await;
        tokio::spawn(async move {
            let command = read_line(&mut peer).await;
            assert!(command.contains(" LIST "));
            respond(
                &mut peer,
                &format!(
                    "* LIST () \"/\" \"INBOX\"\r\n{} OK listed\r\n",
                    tag_of(&command)
                ),
            )
            .await;
            let command = read_line(&mut peer).await;
            assert!(command.contains("EXAMINE") || command.contains("SELECT"));
            respond(&mut peer, &format!("* FLAGS (\\Seen)\r\n* 1 EXISTS\r\n* 0 RECENT\r\n* OK [UIDVALIDITY 1] valid\r\n{} OK selected\r\n", tag_of(&command))).await;
            let command = read_line(&mut peer).await;
            assert!(command.contains("UID FETCH"));
            respond(
                &mut peer,
                &format!(
                    "* 1 FETCH (UID 1 BODY[]<0> {{4}}\r\ndata)\r\n{} OK fetched\r\n",
                    tag_of(&command)
                ),
            )
            .await;
        });
        Ok(conn)
    }

    #[cfg(feature = "dav")]
    #[tokio::test(start_paused = true)]
    async fn bandwidth_factory_opens_reuse_net_and_share_dav_with_fetch() {
        use bifrost_net::NetConfig;
        use bifrost_net::test_support::{ScriptedDispatch, canned, scripted_net};
        use bifrost_net_core::BandwidthDirection;
        use futures::StreamExt;
        use tokio::time::{Duration, Instant};
        {
            for calendar in [false, true] {
                let script = ScriptedDispatch::new(
                    (0..2).map(|_| canned(401_u16.try_into().unwrap(), &[b'x'; 4096])),
                );
                let net = scripted_net(&script, NetConfig::default());
                let factory =
                    ImapAccountFactory::new(bandwidth_config(calendar)).with_net(net.clone());
                let id = AccountId(format!("composed-{calendar}"));
                let budget = net.bandwidth_registry().budget(id.clone());
                budget.set_cap(Some(4096));
                let mut accounts = Vec::new();
                for incarnation in 0..2 {
                    let selected = factory.dav_net(&factory.registry()).unwrap().unwrap();
                    assert!(std::ptr::eq(selected.governor(), net.governor()));
                    let opened = factory
                        .open_using(id.clone(), |_, _, budget, _leases| {
                            Box::pin(bandwidth_connection(budget))
                        })
                        .await
                        .unwrap();
                    assert_eq!(script.requests().len(), incarnation + 1);
                    assert_eq!(opened.skipped_scopes.len(), 1);
                    opened
                        .account
                        .set_bandwidth_cap(bifrost_types::BandwidthCap::new(4096));
                    assert_eq!(budget.cap(), Some(4096));
                    let start = Instant::now();
                    let folder = crate::types::MailboxName::new("INBOX").unwrap();
                    let mut fetch = opened
                        .account
                        .open_raw_rfc822(super::super::encode_object_id(
                            &folder,
                            crate::types::UidValidity::new(1).expect("nonzero epoch"),
                            crate::types::Uid::new(1).expect("valid protocol test value"),
                        ));
                    let mut body = Vec::new();
                    let mut done = false;
                    while let Some(event) = fetch.next().await {
                        match event {
                            bifrost_types::SyncEvent::Batch(batch) => {
                                for bytes in batch.items {
                                    body.extend_from_slice(&bytes);
                                }
                            }
                            bifrost_types::SyncEvent::Done(_) => done = true,
                            other => panic!("unexpected fetch event: {other:?}"),
                        }
                    }
                    assert!(done);
                    assert_eq!(body, b"data");
                    assert!(
                        start.elapsed() >= Duration::from_secs(1),
                        "DAV's full spent slot must delay IMAP fetch by a second"
                    );
                    let next = budget.reserve(BandwidthDirection::Inbound, 4096);
                    assert!(
                        next.ready_at() > Instant::now(),
                        "FETCH must charge the same budget"
                    );
                    drop(next);
                    accounts.push(opened);
                }
                assert_eq!(script.remaining(), 0);
            }
        }
    }

    #[test]
    fn mailbox_owner_for_strips_delimiter() {
        // Shared-root helper: trailing-delimiter-stripped final segment.
        // Single-segment shared prefix: no interior delimiter, whole
        // (trailing-stripped) prefix is the owner.
        assert_eq!(
            mailbox_owner_for("#shared.", Some('.')),
            bifrost_types::PrincipalId("#shared".to_owned())
        );
        // No delimiter: prefix is the owner verbatim.
        assert_eq!(
            mailbox_owner_for("Shared", None),
            bifrost_types::PrincipalId("Shared".to_owned())
        );
        // Multi-segment shared root keeps its whole (trailing-stripped)
        // path as the owner so distinct trees do not collapse. A prior
        // version used only the final segment, which merged
        // `#shared/dept/` and `#other/dept/` into one `dept` owner.
        assert_eq!(
            mailbox_owner_for("#shared/dept/", Some('/')),
            bifrost_types::PrincipalId("#shared/dept".to_owned())
        );
        assert_ne!(
            mailbox_owner_for("#shared/dept/", Some('/')),
            mailbox_owner_for("#other/dept/", Some('/')),
        );
    }

    #[test]
    fn mailbox_owner_from_other_user_path_reads_principal_per_folder() {
        // RFC 2342 returns one `other` descriptor (`#user/`) for every
        // user. The owning principal must be read off each folder path so
        // distinct users get distinct owners - not collapsed to the root.
        assert_eq!(
            mailbox_owner_from_other_user_path("#user/alice/INBOX", "#user/", Some('/')),
            bifrost_types::PrincipalId("alice".to_owned())
        );
        assert_eq!(
            mailbox_owner_from_other_user_path("#user/bob/Sent", "#user/", Some('/')),
            bifrost_types::PrincipalId("bob".to_owned())
        );
        // The user-root folder itself (no segment after the principal).
        assert_eq!(
            mailbox_owner_from_other_user_path("#user/alice", "#user/", Some('/')),
            bifrost_types::PrincipalId("alice".to_owned())
        );
        // Non-default delimiter.
        assert_eq!(
            mailbox_owner_from_other_user_path(
                "Other Users.carol.INBOX",
                "Other Users.",
                Some('.')
            ),
            bifrost_types::PrincipalId("carol".to_owned())
        );
        // Defensive fallback: a path not under the prefix degrades to the
        // root-derived owner rather than panicking.
        assert_eq!(
            mailbox_owner_from_other_user_path("#user/", "#user/", Some('/')),
            bifrost_types::PrincipalId("#user".to_owned())
        );
        // RFC 2342 example 5.4: an other-user prefix that does not end on
        // a hierarchy boundary (`~`, delimiter `/`) is followed directly by
        // the user name.
        assert_eq!(
            mailbox_owner_from_other_user_path("~alice/INBOX", "~", Some('/')),
            bifrost_types::PrincipalId("alice".to_owned())
        );
        // A prefix without a trailing delimiter that DOES terminate on a
        // boundary (next char is the delimiter) still reads the principal.
        assert_eq!(
            mailbox_owner_from_other_user_path("Other/dave/INBOX", "Other", Some('/')),
            bifrost_types::PrincipalId("dave".to_owned())
        );
    }

    #[test]
    fn foreign_namespace_advertisement_requires_a_non_empty_foreign_prefix() {
        use crate::types::NamespaceResponse;
        use crate::types::response::NamespaceDescriptor;

        let personal_only = NamespaceResponse {
            personal: vec![NamespaceDescriptor {
                prefix: String::new(),
                delimiter: Some('/'),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(!namespaces_advertise_foreign(&personal_only));

        // An empty-prefix foreign descriptor is a degenerate advertisement
        // (nothing distinct to LIST under) and must not count.
        let empty_prefix_other = NamespaceResponse {
            other: vec![NamespaceDescriptor::default()],
            ..Default::default()
        };
        assert!(!namespaces_advertise_foreign(&empty_prefix_other));

        let other_user = NamespaceResponse {
            other: vec![NamespaceDescriptor {
                prefix: "#user/".to_string(),
                delimiter: Some('/'),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(namespaces_advertise_foreign(&other_user));

        let shared_root = NamespaceResponse {
            shared: vec![NamespaceDescriptor {
                prefix: "#shared.".to_string(),
                delimiter: Some('.'),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(namespaces_advertise_foreign(&shared_root));
    }

    #[test]
    fn qresync_runtime_gate_defaults_off() {
        let cfg = ImapAccountConfig::new(
            ImapConfig::tls("imap.example.test"),
            Credentials::password("user", "pass"),
            AuthPolicy::default(),
        );
        assert!(!cfg.enable_qresync);
    }

    #[test]
    fn server_id_preconfigures_known_broken_qresync() {
        let id = vec![("name".to_string(), Some("iCloud IMAP".to_string()))];
        assert!(server_id_disables_qresync(&id));

        let id = vec![("name".to_string(), Some("Dovecot".to_string()))];
        assert!(!server_id_disables_qresync(&id));

        let id = vec![("name".to_string(), Some("MyIcloudProxy".to_string()))];
        assert!(!server_id_disables_qresync(&id));
    }

    #[cfg(feature = "dav")]
    fn transport_error() -> AccountError {
        crate::account::error::test_support::factory_transport()
    }

    #[cfg(feature = "dav")]
    fn auth_lost_error() -> AccountError {
        crate::account::error::test_support::factory_auth_lost()
    }

    #[cfg(feature = "dav")]
    #[test]
    fn dav_open_classify_maps_transient_and_terminal_and_success() {
        let contact_scope = || bifrost_types::ErrorScope::ContactCollection;
        // Transport failure -> degraded, transient, skip recorded with
        // the collection scope + retryable classification.
        match classify_dav_open(Err(transport_error()), "CardDAV", contact_scope()) {
            DavAttach::Degraded { skip } => {
                assert!(matches!(
                    skip.scope,
                    bifrost_types::ErrorScope::ContactCollection
                ));
                assert!(skip.error.recovery().is_retryable());
            }
            other => panic!("expected Degraded, got {}", attach_label(&other)),
        }

        // Auth-lost -> degraded, terminal (not transient).
        match classify_dav_open(Err(auth_lost_error()), "CardDAV", contact_scope()) {
            DavAttach::Degraded { skip } => {
                assert!(skip.error.recovery().is_terminal());
            }
            other => panic!("expected Degraded, got {}", attach_label(&other)),
        }

        // Success -> attached.
        let stub = crate::account::test_support::stub_arc(
            crate::account::test_support::StubAccount::new(Vec::new()),
        );
        match classify_dav_open(
            Ok(OpenedAccount::complete(stub)),
            "CardDAV",
            contact_scope(),
        ) {
            DavAttach::Attached { skipped, .. } => assert!(skipped.is_empty()),
            other => panic!("expected Attached, got {}", attach_label(&other)),
        }
    }

    /// A DAV open that SUCCEEDS while reporting skips must forward them onto
    /// the composed account's lane, preserving future partial-open failures.
    #[cfg(feature = "dav")]
    #[test]
    fn a_successful_dav_open_forwards_its_own_skipped_scopes() {
        let stub = crate::account::test_support::stub_arc(
            crate::account::test_support::StubAccount::new(Vec::new()),
        );
        let contact_scope = bifrost_types::ErrorScope::ContactCollection;
        let sub_skip = SkippedScope {
            scope: contact_scope.clone(),
            error: discover_err(crate::Error::Internal {
                kind: crate::error::InternalFailure::Invariant(
                    "second address book is not synced".to_string(),
                ),
                mid_exchange: None,
            }),
        };
        let opened = OpenedAccount {
            account: stub,
            skipped_scopes: vec![sub_skip],
        };

        let attach = classify_dav_open(Ok(opened), "CardDAV", contact_scope);
        let mut skipped = Vec::new();
        let account = attach.into_attached(&mut skipped);

        assert!(account.is_some(), "a successful open still attaches");
        assert_eq!(
            skipped.len(),
            1,
            "the sub-account's own skip must reach the composed lane"
        );
    }

    #[tokio::test]
    async fn acl_excluded_share_retains_a_classified_discovery_skip() {
        use crate::connection::test_support::{
            driver_pair, preauth_greeting, read_line, respond, tag_of,
        };
        let (conn, mut peer) = driver_pair(&preauth_greeting("IMAP4rev1 NAMESPACE ACL")).await;
        let server = tokio::spawn(async move {
            for response in [
                "* NAMESPACE NIL NIL ((\"Shared/\" \"/\"))\r\n",
                "* LIST () \"/\" \"Shared/Inbox\"\r\n",
                "* MYRIGHTS Shared/Inbox l\r\n",
            ] {
                let command = read_line(&mut peer).await;
                respond(
                    &mut peer,
                    &format!("{response}{} OK done\r\n", tag_of(&command)),
                )
                .await;
            }
        });
        let discovery =
            discover_shared_folders(&conn, &bandwidth_config(false), &conn.server_profile()).await;
        server.await.unwrap();
        assert_eq!(discovery.entries.len(), 1);
        assert_eq!(discovery.skipped_scopes.len(), 1);
        assert_eq!(
            discovery.skipped_scopes[0].scope,
            bifrost_types::ErrorScope::Cursor(super::super::folder_scope(
                &crate::types::MailboxName::new("Shared/Inbox").unwrap()
            ))
        );
        assert_eq!(
            discovery.skipped_scopes[0].error.operation(),
            Some(AccountOperation::Discover)
        );
    }

    /// Every MYRIGHTS probe of a prefix is on the wire before any answer (the
    /// server reads all three before replying, so a probe per round trip
    /// would stall), and answers interleaved out of order still reach their
    /// own folders; a tagged NO leaves only its folder's rights unknown.
    #[tokio::test]
    async fn shared_rights_probes_are_one_pipelined_exchange() {
        use crate::connection::test_support::{
            driver_pair, preauth_greeting, read_line, respond, tag_of,
        };
        let (conn, mut peer) = driver_pair(&preauth_greeting("IMAP4rev1 NAMESPACE ACL")).await;
        let server = tokio::spawn(async move {
            let command = read_line(&mut peer).await;
            respond(
                &mut peer,
                &format!(
                    "* NAMESPACE NIL NIL ((\"Shared/\" \"/\"))\r\n{} OK done\r\n",
                    tag_of(&command)
                ),
            )
            .await;
            let command = read_line(&mut peer).await;
            respond(
                &mut peer,
                &format!(
                    "* LIST () \"/\" \"Shared/A\"\r\n* LIST () \"/\" \"Shared/B\"\r\n\
                     * LIST () \"/\" \"Shared/C\"\r\n{} OK done\r\n",
                    tag_of(&command)
                ),
            )
            .await;
            let mut tags = Vec::new();
            for _ in 0..3 {
                let command = read_line(&mut peer).await;
                assert!(command.contains("MYRIGHTS"), "{command}");
                tags.push(tag_of(&command).to_owned());
            }
            respond(
                &mut peer,
                &format!(
                    "* MYRIGHTS Shared/C lr\r\n* MYRIGHTS Shared/A l\r\n\
                     {} NO no rights for you\r\n{} OK done\r\n{} OK done\r\n",
                    tags[1], tags[2], tags[0]
                ),
            )
            .await;
        });
        let discovery =
            discover_shared_folders(&conn, &bandwidth_config(false), &conn.server_profile()).await;
        server.await.unwrap();
        let rights: Vec<(&str, Option<bool>)> = discovery
            .entries
            .iter()
            .map(|e| {
                (
                    e.info.name.as_str(),
                    e.rights.as_ref().map(MailboxRights::can_read),
                )
            })
            .collect();
        assert_eq!(
            rights,
            vec![
                ("Shared/A", Some(false)),
                ("Shared/B", None),
                ("Shared/C", Some(true)),
            ]
        );
    }

    /// Overlapping roots list one mailbox twice. The most specific root owns
    /// it, an unreported probe cannot hide the reported one (an unreadable
    /// share must stay unselectable), and a result no foreign root claims
    /// is dropped rather than registered shared.
    #[tokio::test]
    async fn overlapping_roots_register_one_share_with_its_reported_rights() {
        use crate::connection::test_support::{
            driver_pair, preauth_greeting, read_line, respond, tag_of,
        };
        let (conn, mut peer) = driver_pair(&preauth_greeting("IMAP4rev1 NAMESPACE ACL")).await;
        let server = tokio::spawn(async move {
            let command = read_line(&mut peer).await;
            respond(
                &mut peer,
                &format!(
                    "* NAMESPACE ((\"\" \"/\")) ((\"Shared/users/\" \"/\")) ((\"Shared/\" \"/\"))\r\n\
                     {} OK done\r\n",
                    tag_of(&command)
                ),
            )
            .await;
            let command = read_line(&mut peer).await;
            assert!(command.contains("Shared/users/*"), "{command}");
            respond(
                &mut peer,
                &format!(
                    "* LIST () \"/\" \"Shared/users/alice/Sent\"\r\n{} OK done\r\n",
                    tag_of(&command)
                ),
            )
            .await;
            let command = read_line(&mut peer).await;
            respond(&mut peer, &format!("{} NO busy\r\n", tag_of(&command))).await;
            let command = read_line(&mut peer).await;
            assert!(command.contains("\"Shared/*\""), "{command}");
            respond(
                &mut peer,
                &format!(
                    "* LIST () \"/\" \"Shared/users/alice/Sent\"\r\n\
                     * LIST () \"/\" \"Notes\"\r\n{} OK done\r\n",
                    tag_of(&command)
                ),
            )
            .await;
            let first = read_line(&mut peer).await;
            let second = read_line(&mut peer).await;
            respond(
                &mut peer,
                &format!(
                    "* MYRIGHTS Shared/users/alice/Sent l\r\n{} OK done\r\n\
                     * MYRIGHTS Notes lr\r\n{} OK done\r\n",
                    tag_of(&first),
                    tag_of(&second)
                ),
            )
            .await;
        });
        let discovery =
            discover_shared_folders(&conn, &bandwidth_config(false), &conn.server_profile()).await;
        server.await.unwrap();
        assert_eq!(discovery.entries.len(), 1);
        let entry = &discovery.entries[0];
        assert_eq!(entry.info.name.as_str(), "Shared/users/alice/Sent");
        assert_eq!(entry.owner, bifrost_types::PrincipalId("alice".to_owned()));
        assert_eq!(entry.namespace_prefix, "Shared/users/");
        assert_eq!(
            entry.rights.as_ref().map(MailboxRights::can_read),
            Some(false)
        );
        assert_eq!(discovery.skipped_scopes.len(), 1);
    }

    #[tokio::test]
    async fn failed_namespace_discovery_retains_a_classified_skip() {
        use crate::connection::test_support::{
            driver_pair, preauth_greeting, read_line, respond, tag_of,
        };
        let (conn, mut peer) = driver_pair(&preauth_greeting("IMAP4rev1 NAMESPACE")).await;
        let server = tokio::spawn(async move {
            let command = read_line(&mut peer).await;
            assert!(command.contains("NAMESPACE"));
            respond(
                &mut peer,
                &format!("{} NO discovery unavailable\r\n", tag_of(&command)),
            )
            .await;
        });
        let cfg = bandwidth_config(false);
        let discovery = discover_shared_folders(&conn, &cfg, &conn.server_profile()).await;
        assert!(discovery.entries.is_empty());
        assert!(discovery.foreign_namespaces_advertised);
        assert_eq!(discovery.skipped_scopes.len(), 1);
        assert_eq!(
            discovery.skipped_scopes[0].error.operation(),
            Some(AccountOperation::Discover)
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn failed_shared_prefix_list_retains_a_classified_skip() {
        use crate::connection::test_support::{
            driver_pair, preauth_greeting, read_line, respond, tag_of,
        };
        let (conn, mut peer) = driver_pair(&preauth_greeting("IMAP4rev1 NAMESPACE")).await;
        let server = tokio::spawn(async move {
            let command = read_line(&mut peer).await;
            respond(
                &mut peer,
                &format!(
                    "* NAMESPACE NIL NIL ((\"Shared/\" \"/\"))\r\n{} OK namespaces\r\n",
                    tag_of(&command)
                ),
            )
            .await;
            let command = read_line(&mut peer).await;
            assert!(command.contains("LIST"));
            assert!(command.contains("Shared/*"));
            respond(
                &mut peer,
                &format!("{} NO unavailable\r\n", tag_of(&command)),
            )
            .await;
        });
        let cfg = bandwidth_config(false);
        let discovery = discover_shared_folders(&conn, &cfg, &conn.server_profile()).await;
        assert!(discovery.entries.is_empty());
        assert_eq!(discovery.skipped_scopes.len(), 1);
        assert_eq!(
            discovery.skipped_scopes[0].error.operation(),
            Some(AccountOperation::Discover)
        );
        let skip = &discovery.skipped_scopes[0];
        assert_eq!(
            skip.scope,
            bifrost_types::ErrorScope::Namespace {
                prefix: "Shared/".into()
            }
        );
        assert_eq!(skip.error.scope(), Some(&skip.scope));
        server.await.unwrap();
    }

    #[cfg(feature = "dav")]
    fn attach_label(attach: &DavAttach) -> &'static str {
        match attach {
            DavAttach::Attached { .. } => "Attached",
            DavAttach::None => "None",
            DavAttach::Degraded { .. } => "Degraded",
        }
    }
}
