use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use bifrost_net::credentials::Secret;
use bifrost_net::{StaticTokenSource, TokenSource};
use bifrost_types::{
    Account, AccountError, AccountFactory, AccountFuture, AccountId, CursorScope, ObjectType,
    OpenedAccount, SkippedScope,
};
use futures::stream::StreamExt;

use tokio_util::sync::CancellationToken;

type FactoryRefusals = Arc<std::sync::Mutex<HashMap<AccountId, crate::client::MethodRefusals>>>;

type JmapMailAccount = crate::account::Account<capability::Mail>;
use crate::client::{Client, Credentials};
use crate::core::capability;
use crate::core::capability::Capability;
use crate::core::id::AccountId as JmapAccountId;
use crate::email::{EmailGet, EmailId};
use crate::mailbox::{MailboxGet, Property as MailboxProperty};
use crate::principal::PrincipalGet;

use super::account::JmapAccount;
use super::capabilities;
use super::foreign;
use super::push::{PushRouting, ReconnectPolicy, WsState};
use super::registry::{PimShares, Registry, Slot};
use super::state;

// pub: re-exported through crate::sync for engine AccountFactory registration.
#[derive(Debug, Clone)]
pub struct JmapAccountFactory {
    config: JmapAccountFactoryBuilder,
}

// pub: returned by JmapAccountFactory::builder for open-time configuration.
#[derive(Clone)]
pub struct JmapAccountFactoryBuilder {
    url: String,
    credentials: JmapCredentials,
    net: Option<bifrost_net::Net>,
    timeout: Option<Duration>,
    accept_invalid_certs: bool,
    reconnect_policy: ReconnectPolicy,
    method_refusals: FactoryRefusals,
    #[cfg(test)]
    default_retry: Option<bifrost_net::RetryPolicy>,
}

impl std::fmt::Debug for JmapAccountFactoryBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Net has no Debug implementation; only expose whether one was supplied.
        f.debug_struct("JmapAccountFactoryBuilder")
            .field("url", &self.url)
            .field("credentials", &self.credentials)
            .field("net", &self.net.as_ref().map(|_| "<injected>"))
            .field("timeout", &self.timeout)
            .field("accept_invalid_certs", &self.accept_invalid_certs)
            .field("reconnect_policy", &self.reconnect_policy)
            .finish()
    }
}

// pub: caller-supplied auth material for constructing a JMAP AccountFactory.
#[derive(Clone)]
#[non_exhaustive]
pub enum JmapCredentials {
    Basic { username: String, password: Secret },
    // The bearer source is shared: ratatoskr hands in one
    // `Arc<dyn TokenSource>` (typically an `OAuthRefresher` over its own
    // refresh-token store) and a token it refreshes and persists is read
    // live at every wire authentication without reopening the account.
    Bearer { token_source: Arc<dyn TokenSource> },
}

// `Arc<dyn TokenSource>` is not `Debug`; redact the bearer source so the
// derived `Debug` on the surrounding factory structs keeps working
// without leaking token material.
impl std::fmt::Debug for JmapCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Basic { username, .. } => f
                .debug_struct("Basic")
                .field("username", username)
                .field("password", &"<redacted>")
                .finish(),
            Self::Bearer { .. } => f
                .debug_struct("Bearer")
                .field("token_source", &"<token-source>")
                .finish(),
        }
    }
}

impl JmapAccountFactory {
    pub fn new(url: impl Into<String>, credentials: JmapCredentials) -> Self {
        Self {
            config: JmapAccountFactoryBuilder::new(url, credentials),
        }
    }

    pub fn builder(
        url: impl Into<String>,
        credentials: JmapCredentials,
    ) -> JmapAccountFactoryBuilder {
        JmapAccountFactoryBuilder::new(url, credentials)
    }

    /// Use an application-owned transport for JMAP HTTP requests.
    ///
    /// Its HTTP TLS settings come from this Net. WebSocket TLS is configured
    /// separately by `accept_invalid_certs` when WebSocket support is enabled.
    #[must_use]
    pub fn with_net(mut self, net: bifrost_net::Net) -> Self {
        self.config = self.config.with_net(net);
        self
    }
}

impl JmapAccountFactoryBuilder {
    fn refusals_for(&self, account_id: AccountId) -> crate::client::MethodRefusals {
        Arc::clone(
            self.method_refusals
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .entry(account_id)
                .or_default(),
        )
    }

    pub fn new(url: impl Into<String>, credentials: JmapCredentials) -> Self {
        Self {
            url: url.into(),
            // Preserve one cache across repeated opens as well as across
            // HTTP and WebSocket paths within each opened account.
            // Admission goes through the shared net policy, so an
            // already-coordinating source is kept rather than double-wrapped.
            credentials: match credentials {
                JmapCredentials::Bearer { token_source } => JmapCredentials::Bearer {
                    token_source: Arc::clone(bifrost_net::coordinate(token_source).as_source()),
                },
                credentials => credentials,
            },
            net: None,
            timeout: None,
            accept_invalid_certs: false,
            reconnect_policy: ReconnectPolicy::default(),
            method_refusals: Default::default(),
            #[cfg(test)]
            default_retry: None,
        }
    }

    /// Override the opened account's default retry policy. Test-only: a
    /// whole account over a scripted net scripts transient failures that
    /// must surface once rather than be retried with backoff.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn default_retry(mut self, policy: bifrost_net::RetryPolicy) -> Self {
        self.default_retry = Some(policy);
        self
    }

    /// Use an application-owned transport for JMAP HTTP requests.
    ///
    /// If omitted, the factory selects the process-shared transport for
    /// `accept_invalid_certs`. The supplied Net controls HTTP TLS; WebSocket
    /// TLS is configured separately by `accept_invalid_certs` when WebSocket
    /// support is enabled.
    #[must_use]
    pub fn with_net(mut self, net: bifrost_net::Net) -> Self {
        self.net = Some(net);
        self
    }

    #[must_use]
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    #[must_use]
    pub fn accept_invalid_certs(mut self, accept_invalid_certs: bool) -> Self {
        self.accept_invalid_certs = accept_invalid_certs;
        self
    }

    #[must_use]
    pub fn reconnect_policy(mut self, reconnect_policy: ReconnectPolicy) -> Self {
        self.reconnect_policy = reconnect_policy;
        self
    }

    #[must_use]
    pub fn build(self) -> JmapAccountFactory {
        JmapAccountFactory { config: self }
    }
}

impl AccountFactory for JmapAccountFactory {
    /// Forget refusal history when permanently removing an engine account,
    /// across every clone of this factory and every client already handed
    /// the history. Never called on restart or reattach: unchanged
    /// rediscovery must still converge on what the server refused.
    fn forget_account(&self, account_id: &AccountId) {
        if let Some(history) = self
            .config
            .method_refusals
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(account_id)
        {
            history
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clear();
        }
    }

    fn open(&self, account_id: AccountId) -> AccountFuture<Result<OpenedAccount, AccountError>> {
        let config = self.config.clone();
        Box::pin(async move {
            let client = connect(config.clone(), account_id).await.map_err(|err| {
                super::error::into_account_error(
                    err,
                    super::error::JmapErrorContext::new(bifrost_types::AccountOperation::Discover)
                        .with_scope(bifrost_types::ErrorScope::Account),
                )
            })?;
            let mail = client
                .primary_account::<capability::Mail>()
                .map_err(|err| {
                    super::error::into_account_error(
                        err,
                        super::error::JmapErrorContext::new(
                            bifrost_types::AccountOperation::Discover,
                        )
                        .with_scope(bifrost_types::ErrorScope::Account),
                    )
                })?;
            // Each optional family's handle is gated on the lane its own
            // capability block is in, so the handle and the derived
            // `PimSupport` flag cannot disagree.
            let OptionalFamilies {
                submission,
                vacation,
                quota,
                sieve,
                contacts,
                calendars,
                max_delayed_send,
            } = resolve_optional_families(&client);
            let session = client.session();
            // Before the probes: a seed's age counts from the earliest of them.
            let probed_at = tokio::time::Instant::now();
            let SeededOpenState {
                mut registry,
                lifecycle_mailbox_state,
                mailbox_names,
                skipped_scopes,
            } = validate_and_seed(&client, &mail).await?;
            let self_emails = fetch_self_emails(&client, &config.credentials).await;
            let shared_contacts = shared_contacts_accounts(
                &client,
                contacts.as_ref().map(crate::account::Account::id_str),
            );
            let shared_calendars = shared_calendars_accounts(
                &client,
                calendars.as_ref().map(crate::account::Account::id_str),
            );

            // This gate is derived from the successfully seeded routing set,
            // never merely from the session. A foreign account skipped during
            // probing must not make us advertise an unreachable send-as path.
            let support = capabilities::PimSupport {
                // Outlook should offer attachments only when this session can
                // upload them. A broken upload URL must not disable reading mail.
                attachment_upload: client.session_state().upload_url().is_ok(),
                submission: submission.is_some(),
                max_delayed_send,
                foreign_submission: registry.has_shared_submission(),
                vacation: vacation.is_some(),
                quota: quota.is_some(),
                sieve: sieve.is_some(),
                contacts: contacts.is_some(),
                calendar: calendars.is_some(),
                shared_contacts: shared_contacts.has_shares(),
                shared_calendar: shared_calendars.has_shares(),
            };
            let (caps, _) = capabilities::build(&session, support)?;

            // Install each typed family before the next so optional families
            // sharing an account reuse one observation cell even without Mail.
            if let Some(handle) = submission {
                registry.install_submission(handle);
            }
            registry.families.vacation = vacation.map(|handle| registry.install_family(handle));
            registry.families.quota = quota.map(|handle| registry.install_family(handle));
            registry.families.sieve = sieve.map(|handle| registry.install_family(handle));
            registry.families.contacts = contacts.map(|handle| registry.install_family(handle));
            registry.families.calendars = calendars.map(|handle| registry.install_family(handle));
            registry.families.max_delayed_send = max_delayed_send;
            registry.shared_contacts = shared_contacts;
            registry.shared_calendars = shared_calendars;
            let registry = Arc::new(registry);
            let shutdown = CancellationToken::new();
            let push_routing = Arc::new(PushRouting::from_registry(Arc::clone(&registry)));
            let ws = WsState::new(
                caps.push_in_process(),
                config.reconnect_policy,
                push_routing,
            );

            let account = JmapAccount::new(
                client,
                registry,
                self_emails,
                caps,
                ws,
                shutdown,
                super::discover::LifecycleTopology {
                    position: Some(lifecycle_mailbox_state),
                    names: mailbox_names,
                },
            )
            .with_open_seeds(probed_at);

            Ok(OpenedAccount {
                account: bifrost_types::ClosingAccount::wrap(Arc::new(account) as Arc<dyn Account>),
                skipped_scopes,
            })
        })
    }
}

/// Everything the open sequence reads off the wire before it can build an
/// account: the primary account's two states, and one probe per foreign
/// (shared/delegate) mail account.
struct SeededOpenState {
    lifecycle_mailbox_state: crate::core::id::ObjectState<crate::mailbox::Mailbox>,
    mailbox_names: HashMap<String, String>,
    registry: Registry,
    skipped_scopes: Vec<SkippedScope>,
}

/// Validate the session, THEN seed.
///
/// The order is the point, and it is why this stage is a function rather
/// than inline in `open`. `capabilities::build` used to be the only caller
/// of the session validation, and it runs after this whole stage - so an
/// open destined to be refused as a contract violation first issued the two
/// primary probes plus one per share, against a server already known to be
/// non-conformant, and threw every answer away. The session-only half of
/// that validation (core lane and limits, the required mail block's lane)
/// needs nothing from the wire, so it is decided first and the probes never
/// go out. The half that DOES need probe results - the `PimSupport` gates,
/// which depend on which shares actually seeded - stays in `build`.
async fn validate_and_seed(
    client: &Client,
    mail: &JmapMailAccount,
) -> Result<SeededOpenState, AccountError> {
    let session = client.session();
    let limits = capabilities::validate_session(&session)?;

    let (email_state, mailbox_state, mailbox_names) =
        seed_account_state(mail).await.map_err(|err| {
            super::error::into_account_error(
                err,
                super::error::JmapErrorContext::new(bifrost_types::AccountOperation::Discover)
                    .with_scope(bifrost_types::ErrorScope::Account),
            )
        })?;

    let primary_id = mail.id_str().to_string();
    let mut primary = Slot::from_mail(mail.clone(), limits);
    primary.email_states = super::state_cache::StateCache::seeded(Some(email_state.clone()));
    primary.scopes = vec![
        (
            CursorScope::Type(ObjectType::Email),
            state::encode_for_scope(
                &CursorScope::Type(ObjectType::Email),
                &primary_id,
                email_state.into_string(),
            )
            .expect("static email scope"),
        ),
        (
            CursorScope::Type(ObjectType::Mailbox),
            state::encode_for_scope(
                &CursorScope::Type(ObjectType::Mailbox),
                &primary_id,
                mailbox_state.clone().into_string(),
            )
            .expect("static mailbox scope"),
        ),
    ];
    let mut registry = Registry::new(primary);
    registry.topology_accounts = session.accounts().cloned().collect();
    registry
        .topology_accounts
        .sort_by(|a, b| a.as_str().cmp(b.as_str()));
    let lifecycle_mailbox_state = mailbox_state.clone();

    // Foreign (shared/delegate) accounts: the session lists every
    // non-personal mail account. For each, probe its two states
    // and seed ONE account-level `Folder` cursor scope. JMAP
    // `Email/changes` state is per (accountId, type) and cannot
    // be filtered by mailbox, so a per-mailbox topology would
    // stream the same account-wide change set once per mailbox
    // (the original B9 defect); the account-level scope streams
    // it exactly once, and per-mailbox membership is derived at
    // hydration from the qualified `mailboxIds` - the same model
    // the primary `Type(Email)` scope uses. A probe failure -
    // revoked grant and exhausted transient retry alike - skips
    // that foreign account and records the omission on
    // `OpenedAccount::skipped_scopes` with its classified error.
    // Open itself must not fail here: initial attach does not
    // retry `factory.open`, so failing would block the user's
    // own primary mail on someone else's shared mailbox being
    // down. And skipping silently would erase the share for the
    // session with no signal anywhere.
    let foreign_ids = foreign_mail_account_ids(&session, &primary_id);
    let mut skipped_scopes: Vec<SkippedScope> = Vec::new();
    // Probing the shares concurrently bounds open latency by the
    // slowest share instead of their sum, but the concurrency has
    // to be the server's number, not the share count: RFC 8620 s2
    // advertises `maxConcurrentRequests`, and a client that
    // exceeds it earns a request-level `limit` error - which here
    // would arrive as a spurious skip of a perfectly healthy
    // share. This is the only place in the crate that issues
    // overlapping API requests, so the bound lives here.
    let probe_concurrency = api_request_concurrency(&session);
    let foreign_results = futures::stream::iter(foreign_ids.into_iter().map(|foreign_id| {
        let foreign_account = client
            .account::<capability::Mail>(JmapAccountId::new(&foreign_id))
            .expect("foreign ids were selected from accounts advertising Mail");
        async move {
            let result = seed_foreign_account_or_skip(&foreign_id, &foreign_account).await;
            (foreign_id, foreign_account, result)
        }
    }))
    .buffer_unordered(probe_concurrency)
    .collect::<Vec<_>>()
    .await;
    // Completion order is arrival order; installation order must
    // not be. Sorting by accountId keeps registry installation and
    // skipped-scope reporting identical across runs.
    let mut foreign_results = foreign_results;
    foreign_results.sort_by(|a, b| a.0.cmp(&b.0));
    for (foreign_id, foreign_account, result) in foreign_results {
        match result {
            Ok(seed) => {
                let slot = foreign_seed_slot(
                    foreign_account,
                    limits,
                    seed,
                    account_advertises_submission(&session, &foreign_id),
                );
                registry.insert_shared(slot);
            }
            Err(skip) => {
                // Leave the share out of this session's sync surface
                // and report the omission. Reopen re-reads the
                // session, so a restored grant or a recovered
                // server brings the share back.
                registry.topology_skips.insert(foreign_id, skip.clone());
                skipped_scopes.push(skip);
            }
        }
    }
    // Object routing is wider than sync discovery: every other session
    // account serving Mail stays addressable, so an id minted in it - a
    // share whose probe just failed, a personal account that was primary at
    // an earlier open - reaches its own account and the server answers for
    // it, instead of being refused as if the account were gone.
    for id in reachable_account_ids(&session, &primary_id, <capability::Mail as Capability>::URI) {
        if let Ok(account) = client.account::<capability::Mail>(JmapAccountId::new(&id)) {
            registry.insert_reachable(Slot::from_mail(account, limits));
        }
    }

    Ok(SeededOpenState {
        lifecycle_mailbox_state,
        mailbox_names,
        registry,
        skipped_scopes,
    })
}

/// How wide one fan-out of API requests may go.
///
/// `Session::api_request_concurrency` is the ceiling - the same reading the
/// transport's client-wide gate uses, so an omitted or zero
/// `maxConcurrentRequests` is one here too. The upper clamp keeps a server
/// advertising an absurd number from having a fan-out go that wide.
///
/// Every concurrent lane in the crate shares this one reading - the
/// open-time foreign-account probes and the `filters_list` script-blob
/// downloads - so there is one answer to "how wide may we go", not one
/// per call site that could drift from the session.
pub(super) fn api_request_concurrency(session: &crate::core::session::Session) -> usize {
    const MAX_PROBE_CONCURRENCY: usize = 8;
    session.api_request_concurrency().min(MAX_PROBE_CONCURRENCY)
}

/// The optional PIM family handles a session yields, each already read
/// through the Absent / Malformed / Present lane rule.
///
/// A family's enable flag used to be "`primaryAccounts` names an account
/// for this URI" and nothing else, so a server that advertised, say,
/// `urn:ietf:params:jmap:sieve` with an object this crate refuses to parse
/// kept the whole filters family switched on and got one log line for it.
/// The block and the handle are one fact, so they are decided in one
/// place: on `Malformed` the handle is dropped here, which takes the
/// `PimSupport` flag derived from `is_some()` and the account door that
/// reads the same `Option` off with it. A live handle behind a `false`
/// capability - or a `true` capability in front of a handle whose
/// capability object is gibberish - is a guaranteed `Unsupported` (or
/// worse, a request built from limits nobody could read) one layer up.
struct OptionalFamilies {
    submission: Option<crate::account::Account<capability::Submission>>,
    vacation: Option<crate::account::Account<capability::VacationResponseCap>>,
    quota: Option<crate::account::Account<capability::Quota>>,
    sieve: Option<crate::account::Account<capability::Sieve>>,
    contacts: Option<crate::account::Account<capability::Contacts>>,
    calendars: Option<crate::account::Account<capability::Calendars>>,
    /// RFC 8621 `maxDelayedSend`, in seconds. Non-zero only when the
    /// selected account's Submission block is parseable and advertises a window.
    max_delayed_send: usize,
}

/// Whether an optional family may advertise, given the lane its own
/// capability block is in.
///
/// `Malformed` is the only refusal, and it is named: the server offered
/// the capability and then described it wrongly, and a family that
/// silently vanishes from a session which does advertise its URI leaves
/// nobody anything to debug. `Absent` is deliberately NOT refused here.
/// A missing block is kept distinct from a malformed one. Submission
/// without an account block has no delayed-send window to advertise.
fn family_block_is_usable<T>(
    state: crate::core::session::CapabilityState<'_, T>,
    uri: &str,
    family: &str,
) -> bool {
    match state {
        crate::core::session::CapabilityState::Present(_)
        | crate::core::session::CapabilityState::Absent => true,
        crate::core::session::CapabilityState::Malformed => {
            tracing::warn!(
                capability = uri,
                family,
                "JMAP account advertises this capability with an unparseable object; \
                 the family is not advertised and its methods refuse as unsupported"
            );
            false
        }
    }
}

fn resolve_optional_families(client: &Client) -> OptionalFamilies {
    let session = client.session();

    let submission_usable = family_block_is_usable(
        session.submission_capability_state(),
        <capability::Submission as Capability>::URI,
        "submission",
    );
    let submission = client
        .primary_account::<capability::Submission>()
        .ok()
        .filter(|_| submission_usable);
    // `maxDelayedSend` is a mandatory member of the Submission object, so
    // a malformed block has no window to read. This used to fall to 0,
    // which silently disabled `scheduled_send` while `send_message`,
    // `draft_send` and the identity doors stayed live off the same
    // unparseable block - a malformed optional block degrading as a
    // different VALUE rather than as a named "off", which is exactly what
    // the lane rule forbids. It now degrades with the family.
    let max_delayed_send = session
        .submission_capabilities()
        .map_or(0, crate::email::SubmissionCapabilities::max_delayed_send);

    // `urn:ietf:params:jmap:vacationresponse` carries no members this
    // crate models, so it has no typed block and therefore no malformed
    // lane to read: presence in `primaryAccounts` is the whole signal.
    let vacation = client
        .primary_account::<capability::VacationResponseCap>()
        .ok();

    let quota = client
        .primary_account::<capability::Quota>()
        .ok()
        .filter(|_| {
            family_block_is_usable(
                session.quota_capability_state(),
                <capability::Quota as Capability>::URI,
                "quota",
            )
        });
    let sieve = client
        .primary_account::<capability::Sieve>()
        .ok()
        .filter(|_| {
            family_block_is_usable(
                session.sieve_capability_state(),
                <capability::Sieve as Capability>::URI,
                "sieve",
            )
        });

    // A family whose feature is off gets no route, so its doors refuse as
    // unavailable instead of reaching code that was not built.
    #[cfg(feature = "contacts")]
    let contacts = client
        .primary_account::<capability::Contacts>()
        .ok()
        .filter(|_| {
            family_block_is_usable(
                session.contacts_capability_state(),
                <capability::Contacts as Capability>::URI,
                "contacts",
            )
        });
    #[cfg(not(feature = "contacts"))]
    let contacts: Option<crate::account::Account<capability::Contacts>> = None;

    #[cfg(feature = "calendars")]
    let calendars = client
        .primary_account::<capability::Calendars>()
        .ok()
        .filter(|_| {
            family_block_is_usable(
                session.calendars_capability_state(),
                <capability::Calendars as Capability>::URI,
                "calendars",
            )
        });
    #[cfg(not(feature = "calendars"))]
    let calendars: Option<crate::account::Account<capability::Calendars>> = None;

    OptionalFamilies {
        submission,
        vacation,
        quota,
        sieve,
        contacts,
        calendars,
        max_delayed_send,
    }
}

fn account_advertises_submission(session: &crate::core::session::Session, id: &str) -> bool {
    session.account(id).is_some_and(|account| {
        // Foreign accounts describe their own submission limits too. A key
        // alone must not resurrect a family whose account object is invalid.
        family_block_is_usable(
            account.submission_capability_state(),
            <capability::Submission as Capability>::URI,
            "foreign submission",
        ) && account.submission_capabilities().is_some()
    })
}

async fn fetch_self_emails(client: &Client, credentials: &JmapCredentials) -> Vec<String> {
    let mut emails = Vec::new();
    if let Some(email) = credentials.configured_email() {
        push_email_alias(&mut emails, email);
    }

    let Some((principals, principal_id)) = self_principal_lookup(client) else {
        return emails;
    };

    let Ok(response) = principals
        .call(PrincipalGet::new().ids([principal_id]))
        .await
    else {
        return emails;
    };
    for principal in response.into_list() {
        if let Some(email) = principal.email() {
            push_email_alias(&mut emails, email);
        }
        if let Some(aliases) = principal.aliases() {
            for alias in aliases {
                push_email_alias(&mut emails, alias);
            }
        }
    }
    emails
}

// The owner extension belongs to the account whose mail we opened; it
// need not (and normally does not) have a primaryAccounts entry of its own.
fn primary_mail_owner(
    session: &crate::core::session::Session,
) -> Option<&crate::core::session::PrincipalsOwnerCapabilities> {
    let id = session
        .primary_accounts()
        .find(|(uri, _)| uri.as_str() == <capability::Mail as Capability>::URI)?
        .1;
    session.account(id)?.principals_owner_capabilities()
}

fn self_principal_lookup(
    client: &Client,
) -> Option<(
    crate::account::Account<capability::Principals>,
    crate::principal::PrincipalId,
)> {
    let session = client.session();
    if let Some(id) = session
        .principals_capabilities()
        .and_then(|capabilities| capabilities.current_user_principal_id().cloned())
    {
        // The id and its containing account are one lookup identity. An
        // owner extension on the mail account may name a different account.
        return Some((client.primary_account::<capability::Principals>().ok()?, id));
    }
    let owner = primary_mail_owner(&session)?;
    let id = owner.principal_id()?.clone();
    let account = owner
        .account_id_for_principal()
        .and_then(|account_id| {
            client
                .account::<capability::Principals>(account_id.clone())
                .ok()
        })
        .or_else(|| client.primary_account::<capability::Principals>().ok())?;
    Some((account, id))
}

/// Keep each own address in the spelling discovery found it, once: it can go
/// on the wire as an on-behalf-of Sender, and local-part case can tell
/// mailboxes apart (RFC 5321 section 2.4), so `Sales@` and `sales@` are both
/// kept; the identity resolver tries exact matches before folded ones. A
/// value that is not one addr-spec is no address of the user's.
fn push_email_alias(emails: &mut Vec<String>, email: &str) {
    let email = email.trim();
    if bifrost_mime::parse_addr_spec(email).is_none() {
        return;
    }
    if !emails.iter().any(|existing| existing == email) {
        emails.push(email.to_owned());
    }
}

/// The session's non-personal mail accounts (foreign / shared /
/// delegate), excluding the primary mail account. JMAP servers list
/// shared/delegated accounts with `isPersonal: false` and their own
/// `accountCapabilities`; A5a auto-discovers them from the session (no
/// config needed, unlike Graph). Reading the session document alone -
/// and every `open` fetches a fresh one - is what backs the advertised
/// `discovers_foreign_namespaces_on_rediscovery` capability: a share granted
/// after the last open appears here on the next open.
fn foreign_mail_account_ids(
    session: &crate::core::session::Session,
    primary_id: &str,
) -> Vec<String> {
    let mut ids: Vec<String> = session
        .accounts()
        .filter(|id| id.as_str() != primary_id)
        .filter(|id| {
            session.account(id).is_some_and(|account| {
                !account.is_personal()
                    && account
                        .capabilities()
                        .any(|uri| uri.as_str() == <capability::Mail as Capability>::URI)
            })
        })
        .map(ToString::to_string)
        .collect();
    ids.sort();
    ids.dedup();
    ids
}

/// Every session account advertising `uri` other than `primary`, personal or
/// not, in lexical order: the accounts an owner-qualified id may still name.
fn reachable_account_ids(
    session: &crate::core::session::Session,
    primary: &str,
    uri: &str,
) -> Vec<String> {
    let mut ids: Vec<String> = session
        .accounts()
        .filter(|id| id.as_str() != primary)
        .filter(|id| {
            session
                .account(id)
                .is_some_and(|account| account.capabilities().any(|cap| cap.as_str() == uri))
        })
        .map(ToString::to_string)
        .collect();
    ids.sort();
    ids.dedup();
    ids
}

/// Colleague accounts that share one PIM family (address books or
/// calendars) with this user: non-personal session accounts advertising the
/// family with a usable account block, other than the family primary.
/// Independent of Mail, because a colleague can share a calendar without
/// sharing a mailbox. Read from the session alone, with no probe: a grant
/// made after this open surfaces on the next one, and a share revoked since
/// is answered at its first request (`pim_route`).
///
/// Returned as the family's route table: the colleagues, plus the session's
/// remaining personal accounts serving the family (`PimShares::insert_other`),
/// which are routable for the ids minted in them but are no colleague's.
#[cfg(any(feature = "contacts", feature = "calendars"))]
fn shared_family_accounts<C: Capability>(
    client: &Client,
    primary: Option<&str>,
    usable: impl Fn(&crate::core::session::Account) -> bool,
) -> PimShares<C> {
    let session = client.session();
    let mut ids: Vec<(String, bool)> = session
        .accounts()
        .filter(|id| Some(id.as_str()) != primary)
        .filter_map(|id| {
            let account = session.account(id)?;
            (account.capabilities().any(|uri| uri.as_str() == C::URI) && usable(account))
                .then(|| (id.to_string(), account.is_personal()))
        })
        .collect();
    ids.sort();
    ids.dedup();
    let mut shares = PimShares::default();
    for (id, personal) in ids {
        if let Ok(account) = client.account::<C>(id) {
            if personal {
                shares.insert_other(account);
            } else {
                shares.insert(account);
            }
        }
    }
    shares
}

#[cfg(feature = "contacts")]
fn shared_contacts_accounts(
    client: &Client,
    primary: Option<&str>,
) -> PimShares<capability::Contacts> {
    shared_family_accounts::<capability::Contacts>(client, primary, |account| {
        family_block_is_usable(
            account.contacts_capability_state(),
            <capability::Contacts as Capability>::URI,
            "shared contacts",
        )
    })
}

/// No shares for a family whose feature is off (see the primary above).
#[cfg(not(feature = "contacts"))]
fn shared_contacts_accounts(
    _client: &Client,
    _primary: Option<&str>,
) -> PimShares<capability::Contacts> {
    PimShares::default()
}

#[cfg(feature = "calendars")]
fn shared_calendars_accounts(
    client: &Client,
    primary: Option<&str>,
) -> PimShares<capability::Calendars> {
    shared_family_accounts::<capability::Calendars>(client, primary, |account| {
        family_block_is_usable(
            account.calendars_capability_state(),
            <capability::Calendars as Capability>::URI,
            "shared calendars",
        )
    })
}

/// No shares for a family whose feature is off (see the primary above).
#[cfg(not(feature = "calendars"))]
fn shared_calendars_accounts(
    _client: &Client,
    _primary: Option<&str>,
) -> PimShares<capability::Calendars> {
    PimShares::default()
}

struct ForeignSeed {
    /// The foreign account's `Email/changes` state: the seed for its one
    /// account-level `Folder` cursor scope.
    email_state: crate::core::id::ObjectState<crate::email::Email>,
}

/// Probe one foreign account's `Email` / `Mailbox` states. Mirrors the
/// primary probes (the `Mailbox/get` also proves the grant reaches the
/// account's mailboxes, not just its Email state).
async fn seed_foreign_account(mail: &JmapMailAccount) -> crate::Result<ForeignSeed> {
    let (email_state, _mailbox_state, _mailbox_names) = seed_account_state(mail).await?;
    Ok(ForeignSeed { email_state })
}

/// Register one successfully probed foreign account: its per-accountId
/// Email state-cache entry plus exactly ONE seeded cursor scope - the
/// account-level `Folder` scope, seeded from the account's Email state.
///
/// One scope per account, never one per mailbox: `Email/changes` is
/// account-wide, so per-mailbox cursors would each replay the identical
/// change set and a foreign push would fan out to every one of them.
/// The installer is generic over transport so tests probe and inspect the real slot.
fn foreign_seed_slot(
    mail: JmapMailAccount,
    limits: capabilities::ObjectLimits,
    seed: ForeignSeed,
    submission: bool,
) -> Slot {
    let scope = CursorScope::Folder(foreign::encode_foreign_account(mail.id_str()));
    let encoded = state::encode_for_scope(
        &scope,
        mail.id_str(),
        seed.email_state.clone().into_string(),
    )
    .expect("foreign account scope is supported");
    let mut slot = Slot::from_mail(mail, limits);
    slot.email_states = super::state_cache::StateCache::seeded(Some(seed.email_state));
    slot.scopes.push((scope, encoded));
    slot.submission = submission;
    slot
}

/// Seed one foreign account, or turn its probe failure into the
/// open-time skip entry the factory records on
/// `OpenedAccount::skipped_scopes`.
///
/// Every failure lane lands here: a revoked grant classifies terminal
/// (`NoPermission`) and an exhausted transient retry classifies
/// retryable. Neither is allowed to take either unacceptable shape: a
/// probe failure must not fail the whole open (initial attach does not
/// retry `factory.open`, so that blocks the user's own primary mail on
/// a delegate outage), and it must not skip silently (that erases the
/// share for the session, the original G8 defect). The skip's scope
/// names the foreign accountId so the consumer knows WHICH share is
/// degraded and the recovery class says whether a reopen can heal it.
async fn seed_foreign_account_or_skip(
    foreign_id: &str,
    mail: &JmapMailAccount,
) -> Result<ForeignSeed, SkippedScope> {
    match seed_foreign_account(mail).await {
        Ok(seed) => Ok(seed),
        Err(err) => {
            let error = super::error::into_account_error(
                err,
                super::error::JmapErrorContext::new(bifrost_types::AccountOperation::Discover)
                    .with_scope(bifrost_types::ErrorScope::Owner {
                        id: (foreign_id.to_string()).into(),
                    }),
            );
            Err(SkippedScope {
                scope: bifrost_types::ErrorScope::Owner {
                    id: (foreign_id.to_string()).into(),
                },
                error,
            })
        }
    }
}

/// The open-time probe set: `Email/get`, `Mailbox/get`.
const OPEN_PROBE_CALLS: usize = 2;

type OpenProbeResponses = (
    crate::core::get::GetResponse<crate::email::Email>,
    crate::core::get::GetResponse<crate::mailbox::Mailbox>,
);

/// Fresh copies of the two open-time probes, in wire order.
fn open_probe_methods() -> (EmailGet, MailboxGet) {
    (
        EmailGet::new().ids(Vec::<EmailId>::new()),
        MailboxGet::new().properties([MailboxProperty::Id, MailboxProperty::Name]),
    )
}

/// Issue the two open-time probes, batched into one request when the
/// session says one request can hold them and serially when it does not.
///
/// `maxCallsInRequest` and `maxSizeRequest` are both hard limits
/// (RFC 8620 §2): exceeding either makes the server reject the *entire*
/// request with a request-level `limit` error, not just the surplus
/// calls. The commonly quoted 16 is the minimum a server is recommended
/// to support, never a floor a client may assume, so batching without
/// checking would fail a primary account's open outright and silently
/// drop every foreign account against a conservative server.
async fn open_probes(mail: &JmapMailAccount) -> crate::Result<OpenProbeResponses> {
    if let Some(responses) = batched_open_probes(mail).await? {
        return Ok(responses);
    }
    let (email, mailboxes) = open_probe_methods();
    Ok((mail.call(email).await?, mail.call(mailboxes).await?))
}

/// The batched leg. Returns `Ok(None)` without sending anything when
/// the advertised limits cannot hold both calls in one request.
async fn batched_open_probes(mail: &JmapMailAccount) -> crate::Result<Option<OpenProbeResponses>> {
    let session = mail.client().session();
    // Opening validates before probes. Bare protocol tests can still reach
    // this helper with an incomplete session, so batch only known bounds.
    let limits = session.core_limits();
    let (Some(max_calls), Some(max_size)) =
        (limits.max_calls_in_request(), limits.max_size_request())
    else {
        return Ok(None);
    };
    if max_calls < OPEN_PROBE_CALLS {
        return Ok(None);
    }
    // The size limit is checked against the actual encoding inside
    // `send_methods_within`, because it can fall between the individual
    // probes and their batch.
    mail.build()
        .send_methods_within(open_probe_methods(), max_size)
        .await
}

/// Read the two states needed at open. Mailbox names ride the
/// Mailbox/get already needed for its state, so both the primary and
/// shared-account paths use exactly the same request shape.
async fn seed_account_state(
    mail: &JmapMailAccount,
) -> crate::Result<(
    crate::core::id::ObjectState<crate::email::Email>,
    crate::core::id::ObjectState<crate::mailbox::Mailbox>,
    HashMap<String, String>,
)> {
    let (email, mailboxes) = open_probes(mail).await?;

    let email_state = email.into_state();
    let mailbox_state = mailboxes.state().clone();
    let mut mailbox_names = HashMap::new();
    for mut mailbox in mailboxes.into_list() {
        let id = mailbox.take_id();
        if !id.as_str().is_empty() {
            mailbox_names.insert(id.into_string(), mailbox.name().unwrap_or("").to_string());
        }
    }

    Ok((email_state, mailbox_state, mailbox_names))
}

async fn connect(
    config: JmapAccountFactoryBuilder,
    account_id: AccountId,
) -> crate::Result<Client> {
    let refusals = config.refusals_for(account_id.clone());
    let mut builder = Client::new()
        .credentials(config.credentials.into_client_credentials())
        .net_account_id(account_id.clone())
        .accept_invalid_certs(config.accept_invalid_certs);
    if let Some(net) = config.net {
        builder = builder.net(net);
    }
    if let Some(timeout) = config.timeout {
        builder = builder.timeout(timeout);
    }
    #[cfg(test)]
    if let Some(policy) = config.default_retry {
        builder = builder.default_retry(policy);
    }
    let mut client = builder.connect(&config.url).await?;
    client.method_refusals = refusals;
    client.observe_refusal_capabilities();
    Ok(client)
}

impl JmapCredentials {
    #[must_use]
    pub fn bearer(token: impl Into<String>) -> Self {
        Self::Bearer {
            token_source: Arc::new(StaticTokenSource::new(token, None)),
        }
    }

    /// Construct bearer credentials from a shared token source.
    /// ratatoskr supplies one `Arc<dyn TokenSource>` it also drives
    /// rotation on, so a rotated token is visible to JMAP through this
    /// single object with no reopen.
    #[must_use]
    pub fn bearer_source(source: Arc<dyn TokenSource>) -> Self {
        Self::Bearer {
            token_source: source,
        }
    }

    fn configured_email(&self) -> Option<&str> {
        match self {
            Self::Basic { username, .. } if username.contains('@') => Some(username),
            _ => None,
        }
    }

    fn into_client_credentials(self) -> Credentials {
        match self {
            Self::Basic { username, password } => Credentials::basic(&username, &password),
            Self::Bearer { token_source } => Credentials::bearer_source(token_source),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, VecDeque};
    use std::sync::{Arc, Mutex};

    use super::*;
    use bifrost_types::{ContainerId, FlagOp, MembershipScope, MutationTarget, ObjectId};
    use bytes::Bytes;
    use futures::StreamExt;
    use serde_json::{Value, json};

    use crate::core::session::Session;

    #[test]
    fn factory_accepts_an_application_net() {
        let net =
            bifrost_net::Net::new(bifrost_net::NetConfig::default()).expect("custom Net builds");
        let witness = net.attach_account(
            bifrost_net::AccountId("factory-net-witness".to_owned()),
            bifrost_net::AccountSpec::new(None),
        );
        let credentials = JmapCredentials::Basic {
            username: "user".to_owned(),
            password: "secret".into(),
        };
        let factories = [
            JmapAccountFactory::new("https://jmap.test", credentials.clone()).with_net(net.clone()),
            JmapAccountFactory::builder("https://jmap.test", credentials)
                .with_net(net.clone())
                .build(),
        ];

        for (index, factory) in factories.into_iter().enumerate() {
            let attached = factory
                .config
                .net
                .as_ref()
                .expect("factory retained injected Net")
                .attach_account(
                    bifrost_net::AccountId(format!("factory-net-{index}")),
                    bifrost_net::AccountSpec::new(None),
                );
            assert!(attached.shares_transport_with(&witness));
        }
    }

    /// A scripted JMAP server: each API request takes the next scripted
    /// reply, in order.
    ///
    /// A reply is a WIRE outcome - a status, headers and a body, or a
    /// connection failure - and the production transport classifies it,
    /// so a test cannot pin behaviour against a response shape the
    /// production stack is incapable of producing. Once armed, the script
    /// is closed: an unplanned request panics with its ordinal.
    struct ScriptedReply {
        canned: bifrost_net::test_support::Canned,
        /// Opt-in routing guard. The server answers positionally and
        /// never checks WHOM a request addresses, so a test that does
        /// not explicitly assert the recorded request can pass while
        /// the code under test talked to the wrong account. When set,
        /// every `methodCall` in the request this reply answers must
        /// carry exactly this `accountId`; a mismatch panics at the
        /// offending request instead of handing back a plausible
        /// answer.
        expect_account: Option<String>,
    }

    impl ScriptedReply {
        fn ok(body: impl Into<Bytes>) -> Self {
            Self::status(reqwest::StatusCode::OK, body)
        }

        fn status(status: reqwest::StatusCode, body: impl Into<Bytes>) -> Self {
            Self {
                canned: bifrost_net::test_support::canned_owned(status, body),
                expect_account: None,
            }
        }

        /// A connection failure with no HTTP response behind it.
        fn error(error: bifrost_net::Error) -> Self {
            Self {
                canned: bifrost_net::test_support::Canned::Error(error),
                expect_account: None,
            }
        }

        fn header(mut self, name: &'static str, value: &str) -> Self {
            if let bifrost_net::test_support::Canned::Response { headers, .. } = &mut self.canned {
                headers.insert(
                    name,
                    reqwest::header::HeaderValue::from_str(value).expect("test header value"),
                );
            }
            self
        }

        /// Arm the routing guard: the request this reply answers must
        /// address `account_id` in every method call.
        fn for_account(mut self, account_id: &str) -> Self {
            self.expect_account = Some(account_id.to_string());
            self
        }
    }

    fn scripted_server(
        replies: impl IntoIterator<Item = ScriptedReply>,
    ) -> Arc<bifrost_net::test_support::ScriptedDispatch> {
        let replies = Mutex::new(replies.into_iter().collect::<VecDeque<_>>());
        let served = std::sync::atomic::AtomicUsize::new(0);
        crate::test_wire::api_server(move |request| {
            let request_number = served.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
            let reply = replies
                .lock()
                .expect("script replies lock")
                .pop_front()
                .unwrap_or_else(|| {
                    panic!("scripted JMAP server exhausted at API request #{request_number}")
                });
            if let Some(expected) = &reply.expect_account {
                let calls = request["methodCalls"]
                    .as_array()
                    .unwrap_or_else(|| panic!("request #{request_number} has no methodCalls"));
                for call in calls {
                    // Panic rather than answer: a routing mismatch answered
                    // with an error could be swallowed by an error-tolerant
                    // code path, and the whole point of the guard is a loud
                    // failure.
                    assert_eq!(
                        call[1]["accountId"].as_str(),
                        Some(expected.as_str()),
                        "scripted reply #{request_number} is armed for account \
                         {expected:?} but the request addressed: {call}"
                    );
                }
            }
            reply.canned
        })
    }

    /// Every API request body the client's scripted server received.
    fn requests(client: &Client) -> Vec<Value> {
        crate::test_wire::api_bodies(crate::test_wire::script_of(client))
    }

    /// The engine-facing account is driven the way a consumer builds it:
    /// `with_net` over a scripted net, so session discovery, the open
    /// probes and a later `Account` door all cross the production transport
    /// to a scripted server. No transport generic is needed for this.
    #[tokio::test]
    async fn a_whole_account_opens_and_answers_over_a_scripted_net() {
        let mut session_doc = serde_json::to_value(session()).expect("session serializes");
        session_doc["apiUrl"] = json!("https://jmap.test/jmap/api");
        let script = crate::test_wire::server(move |request| {
            if request.method == reqwest::Method::GET && request.url.path() == "/.well-known/jmap" {
                return crate::test_wire::ok_json(&session_doc);
            }
            if !crate::test_wire::is_api(request) {
                return crate::test_wire::unexpected(request);
            }
            let body = crate::test_wire::body_json(request);
            let responses = body["methodCalls"]
                .as_array()
                .expect("method calls")
                .iter()
                .map(|call| {
                    let name = call[0].as_str().expect("method name");
                    assert!(
                        matches!(name, "Email/get" | "Mailbox/get"),
                        "unexpected method {name}"
                    );
                    json!([name, {
                        "accountId": call[1]["accountId"],
                        "state": format!("{name}-state"),
                        "list": [],
                        "notFound": []
                    }, call[2]])
                })
                .collect::<Vec<_>>();
            crate::test_wire::ok_json(&json!({
                "sessionState": "session-1",
                "methodResponses": responses
            }))
        });
        let factory = JmapAccountFactory::builder(
            "https://jmap.test",
            JmapCredentials::Basic {
                username: "user".to_owned(),
                password: "secret".into(),
            },
        )
        .with_net(bifrost_net::test_support::scripted_net(
            &script,
            bifrost_net::NetConfig::default(),
        ))
        .default_retry(bifrost_net::RetryPolicy::disabled())
        .build();

        let opened = factory
            .open(AccountId("whole-account".to_owned()))
            .await
            .expect("the account opens over the scripted net");
        let before = script.requests().len();
        assert!(
            before >= 2,
            "discovery and the open probes reached the wire"
        );

        let email = bifrost_types::CursorScope::Type(bifrost_types::ObjectType::Email);
        let seeded_state = |established| match established {
            bifrost_types::CursorEstablishment::Ready(cursor) => {
                crate::sync::state::decode_cursor(&cursor)
                    .expect("the cursor decodes")
                    .2
            }
            other => panic!("expected a Ready cursor, got {other:?}"),
        };
        // The first establishment right after open spends the open probe's
        // state: an attach or reopen pays no round trip per scope.
        let first = opened
            .account
            .establish_initial_cursor(email.clone())
            .await
            .expect("an Email cursor establishes");
        assert_eq!(seeded_state(first), "Email/get-state");
        assert_eq!(
            script.requests().len(),
            before,
            "the first establishment is answered from the open-time seed"
        );
        // The seed is spent: a later establishment (a RestartScope) probes.
        let second = opened
            .account
            .establish_initial_cursor(email)
            .await
            .expect("an Email cursor establishes again");
        assert!(matches!(
            second,
            bifrost_types::CursorEstablishment::Ready(_)
        ));
        assert!(
            script.requests().len() > before,
            "the Account door reached the scripted server"
        );
    }

    fn session() -> Session {
        session_with_limits(8, 100_000)
    }

    fn session_with_limits(max_calls_in_request: usize, max_size_request: usize) -> Session {
        session_doc(
            max_calls_in_request,
            max_size_request,
            json!({
                "primary": {"name": "Primary", "isPersonal": true, "isReadOnly": false, "accountCapabilities": {"urn:ietf:params:jmap:mail": {}}},
                "shared": {"name": "Shared", "isPersonal": false, "isReadOnly": false, "accountCapabilities": {"urn:ietf:params:jmap:mail": {}}}
            }),
        )
    }

    fn session_doc(
        max_calls_in_request: usize,
        max_size_request: usize,
        accounts: Value,
    ) -> Session {
        serde_json::from_value(json!({
            "capabilities": {
                "urn:ietf:params:jmap:core": {
                    "maxSizeUpload": 1000,
                    "maxConcurrentUpload": 2,
                    "maxSizeRequest": max_size_request,
                    "maxConcurrentRequests": 4,
                    "maxCallsInRequest": max_calls_in_request,
                    "maxObjectsInGet": 256,
                    "maxObjectsInSet": 256,
                    "collationAlgorithms": []
                },
                "urn:ietf:params:jmap:mail": {}
            },
            "accounts": accounts,
            "primaryAccounts": {"urn:ietf:params:jmap:mail": "primary"},
            "username": "user@example.test",
            "apiUrl": "https://example.test/jmap/api",
            "downloadUrl": "https://example.test/download/{accountId}/{blobId}/{name}/{type}",
            "uploadUrl": "https://example.test/upload/{accountId}",
            "eventSourceUrl": "https://example.test/eventsource",
            "state": "session-1"
        }))
        .expect("test session parses")
    }

    fn email_result(account_id: &str, suffix: &str, call_id: &str) -> Value {
        json!(["Email/get", {"accountId": account_id, "state": format!("email-{suffix}"), "list": [], "notFound": []}, call_id])
    }

    fn mailbox_result(account_id: &str, suffix: &str, call_id: &str) -> Value {
        json!(["Mailbox/get", {"accountId": account_id, "state": format!("mailbox-{suffix}"), "list": [{"id": format!("inbox-{suffix}"), "name": "Inbox"}], "notFound": []}, call_id])
    }

    fn method_reply(results: Vec<Value>) -> ScriptedReply {
        ScriptedReply::ok(
            json!({"sessionState": "session-1", "methodResponses": results}).to_string(),
        )
    }

    fn method_error(account_id: &str, error_type: &str) -> ScriptedReply {
        method_reply(vec![json!([
            "error",
            {"type": error_type, "accountId": account_id},
            "s0"
        ])])
    }

    fn eligibility_reply(account_id: &str, state: &str, id: &str) -> ScriptedReply {
        method_reply(vec![json!([
            "Email/get",
            {"accountId": account_id, "state": state, "list": [{"id": id, "keywords": {}}]},
            "s0"
        ])])
    }

    fn email_set_reply(
        account_id: &str,
        old_state: &str,
        new_state: &str,
        id: &str,
    ) -> ScriptedReply {
        email_set_reply_ids(account_id, old_state, new_state, &[id])
    }

    /// An `Email/set` answer acknowledging every submitted id.
    fn email_set_reply_ids(
        account_id: &str,
        old_state: &str,
        new_state: &str,
        ids: &[&str],
    ) -> ScriptedReply {
        let updated: serde_json::Map<String, Value> = ids
            .iter()
            .map(|id| ((*id).to_string(), Value::Null))
            .collect();
        method_reply(vec![json!([
            "Email/set",
            {
                "accountId": account_id,
                "oldState": old_state,
                "newState": new_state,
                "updated": updated,
                "notUpdated": {}
            },
            "s0"
        ])])
    }

    fn state_map(entries: &[(&str, &str)]) -> crate::sync::state_cache::StateMap {
        crate::sync::state_cache::seeded(
            entries
                .iter()
                .map(|(account, state)| ((*account).to_string(), Some((*state).into())))
                .collect(),
        )
    }

    /// One reply answering both batched open probes.
    fn open_reply(account_id: &str, suffix: &str) -> ScriptedReply {
        method_reply(vec![
            email_result(account_id, suffix, "s0"),
            mailbox_result(account_id, suffix, "s1"),
        ])
    }

    /// Two replies, one per probe, for the serial fallback. Each
    /// single-call request numbers its one call `s0`.
    fn serial_open_replies(account_id: &str, suffix: &str) -> [ScriptedReply; 2] {
        [
            method_reply(vec![email_result(account_id, suffix, "s0")]),
            method_reply(vec![mailbox_result(account_id, suffix, "s0")]),
        ]
    }

    fn scripted_client(replies: impl IntoIterator<Item = ScriptedReply>) -> Client {
        scripted_client_with_session(session(), replies)
    }

    #[tokio::test]
    async fn successful_method_clears_only_its_native_account_refusal() {
        let client = scripted_client([
            method_reply(vec![json!(["error", {"type": "unknownMethod"}, "s0"])]),
            method_reply(vec![email_result("primary", "ok", "s0")]),
            method_reply(vec![json!(["error", {"type": "unknownMethod"}, "s0"])]),
        ]);
        let mail = client.primary_account::<capability::Mail>().unwrap();
        let other = ("other".to_string(), "Email/get");
        client.method_refusals.lock().unwrap().insert(other.clone());
        for attempt in 0..3 {
            let mut request = mail.build();
            let handle = request.call(EmailGet::new()).unwrap();
            let mut response = request.send().await.unwrap();
            if attempt == 1 {
                response.get(&handle).unwrap();
                assert!(
                    !client
                        .method_refusals
                        .lock()
                        .unwrap()
                        .contains(&(mail.id().to_string(), "Email/get"))
                );
            } else {
                let crate::Error::Method(error) = response.get(&handle).unwrap_err() else {
                    panic!("expected method refusal");
                };
                assert!(!error.repeated_unknown_method);
            }
        }
        assert!(client.method_refusals.lock().unwrap().contains(&other));
    }

    #[tokio::test]
    async fn changed_capabilities_clear_refusals_but_unchanged_rediscovery_does_not() {
        let config =
            JmapAccountFactoryBuilder::new("https://example.test", JmapCredentials::bearer("test"));
        let account_id = AccountId("upgrade".to_string());
        for attempt in 0..4 {
            let mut advertised = serde_json::to_value(session()).unwrap();
            if attempt >= 2 {
                advertised["accounts"]["primary"]["accountCapabilities"]["urn:example:upgrade"] =
                    json!({});
            }
            let mut client = scripted_client_with_session(
                serde_json::from_value(advertised).unwrap(),
                [method_reply(vec![
                    json!(["error", {"type": "unknownMethod"}, "s0"]),
                ])],
            );
            client.method_refusals = config.refusals_for(account_id.clone());
            client.observe_refusal_capabilities();
            let mail = client.primary_account::<capability::Mail>().unwrap();
            let mut request = mail.build();
            let handle = request.call(EmailGet::new()).unwrap();
            let mut response = request.send().await.unwrap();
            let crate::Error::Method(error) = response.get(&handle).unwrap_err() else {
                panic!("expected method refusal");
            };
            assert_eq!(error.repeated_unknown_method, attempt % 2 == 1);
        }
    }

    #[test]
    fn permanent_account_removal_and_factory_drop_prune_refusals() {
        let factory =
            JmapAccountFactory::new("https://example.test", JmapCredentials::bearer("test"));
        let removed = AccountId("removed".to_string());
        let retained = AccountId("retained".to_string());
        let history = factory.config.refusals_for(removed.clone());
        history
            .lock()
            .unwrap()
            .insert(("primary".to_string(), "Email/get"));
        let retained_history = factory.config.refusals_for(retained.clone());
        retained_history
            .lock()
            .unwrap()
            .insert(("primary".to_string(), "Email/get"));
        factory.clone().forget_account(&removed);
        assert!(history.lock().unwrap().is_empty());
        let entries = factory.config.method_refusals.lock().unwrap();
        assert!(!entries.contains_key(&removed));
        assert!(entries.contains_key(&retained));
        drop(entries);
        let weak = Arc::downgrade(&retained_history);
        drop(retained_history);
        drop(factory);
        assert!(weak.upgrade().is_none());
    }

    #[tokio::test]
    async fn repeated_unknown_method_converges_across_fresh_clients() {
        let config =
            JmapAccountFactoryBuilder::new("https://example.test", JmapCredentials::bearer("test"));
        let account_id = AccountId("test".to_string());
        for attempt in 0..3 {
            // Each open rediscovers the same capability advertisement, but
            // creates a fresh protocol client, just as the production factory.
            let mut client = scripted_client([method_reply(vec![json!([
                "error", {"type": "unknownMethod"}, "s0"
            ])])]);
            client.method_refusals = config.clone().refusals_for(account_id.clone());
            client.observe_refusal_capabilities();
            let mail = client.primary_account::<capability::Mail>().unwrap();
            let mut request = mail.build();
            let handle = request.call(EmailGet::new()).unwrap();
            let mut response = request.send().await.unwrap();
            let native = response.get(&handle).unwrap_err();
            let error = super::super::error::into_account_error(
                native,
                super::super::error::JmapErrorContext::new(
                    bifrost_types::AccountOperation::SyncChanges,
                ),
            );
            if attempt == 0 {
                assert_eq!(
                    error.recovery(),
                    &bifrost_types::RecoveryClass::Engine(
                        bifrost_types::EngineDirective::RestartAccount,
                    )
                );
            } else {
                assert_eq!(
                    error.kind(),
                    &bifrost_types::AccountErrorKind::Unsupported(
                        bifrost_types::AccountOperation::SyncChanges,
                    )
                );
                assert!(error.recovery().is_terminal());
            }
            assert!(
                error
                    .support_internal()
                    .chain
                    .iter()
                    .any(|cause| cause.native_code == Some("unknownMethod"))
            );
            assert!(error.chain().iter().any(|cause| matches!(cause,
                bifrost_types::Cause::Attempt(attempt)
                    if attempt.transmission_state == bifrost_types::TransmissionState::Acknowledged
            )));
        }
    }

    /// Rediscovery keeps advertising the method, so only factory history
    /// can stop the implicit response from requesting another account restart.
    #[tokio::test]
    async fn implicit_unknown_method_converges_and_shares_explicit_history() {
        use crate::email::EmailSet;
        use crate::email_submission::EmailSubmissionSet;

        let config =
            JmapAccountFactoryBuilder::new("https://example.test", JmapCredentials::bearer("test"));
        let account_id = AccountId("test".to_string());
        for attempt in 0..4 {
            // Fresh clients model reopening after rediscovery. The final
            // attempt uses an explicit Email/set to pin the shared history.
            let replies = if attempt < 3 {
                vec![
                    json!(["EmailSubmission/set", {
                        "accountId": "primary", "oldState": "s1", "newState": "s2"
                    }, "s0"]),
                    json!(["error", {"type": "unknownMethod"}, "s0"]),
                ]
            } else {
                vec![json!(["error", {"type": "unknownMethod"}, "s0"])]
            };
            let mut advertised = serde_json::to_value(session()).unwrap();
            advertised["capabilities"]["urn:ietf:params:jmap:submission"] = json!({});
            advertised["accounts"]["primary"]["accountCapabilities"]["urn:ietf:params:jmap:submission"] =
                json!({});
            advertised["primaryAccounts"]["urn:ietf:params:jmap:submission"] = json!("primary");
            let mut client = scripted_client_with_session(
                serde_json::from_value(advertised).unwrap(),
                [method_reply(replies)],
            );
            client.method_refusals = config.clone().refusals_for(account_id.clone());
            client.observe_refusal_capabilities();
            let mail = client.primary_account::<capability::Mail>().unwrap();
            let mut request = mail.build();
            let native = if attempt < 3 {
                let submission = client.primary_account::<capability::Submission>().unwrap();
                let mut request = submission.build();
                // The implicit answer is read only where the call asked for one.
                let handle = request
                    .call(EmailSubmissionSet::new().on_success_destroy_email("c0"))
                    .unwrap();
                let mut response = request.send().await.unwrap();
                response.get(&handle).unwrap();
                response.get_method::<EmailSet>(&handle).unwrap_err()
            } else {
                let handle = request.call(EmailSet::new()).unwrap();
                let mut response = request.send().await.unwrap();
                response.get(&handle).unwrap_err()
            };
            let error = super::super::error::into_account_error(
                native,
                super::super::error::JmapErrorContext::new(bifrost_types::AccountOperation::Send),
            );
            if attempt == 0 {
                assert_eq!(
                    error.kind(),
                    &bifrost_types::AccountErrorKind::SyncState(
                        bifrost_types::SyncStateErrorKind::CapabilityChanged,
                    )
                );
                assert_eq!(
                    error.recovery(),
                    &bifrost_types::RecoveryClass::Engine(
                        bifrost_types::EngineDirective::RestartAccount,
                    )
                );
            } else {
                assert_eq!(
                    error.kind(),
                    &bifrost_types::AccountErrorKind::Unsupported(
                        bifrost_types::AccountOperation::Send,
                    )
                );
                assert!(error.recovery().is_terminal());
            }
            assert!(
                error
                    .support_internal()
                    .chain
                    .iter()
                    .any(|cause| cause.native_code == Some("unknownMethod"))
            );
            assert!(error.chain().iter().any(|cause| matches!(cause,
                bifrost_types::Cause::Attempt(attempt)
                    if attempt.transmission_state == bifrost_types::TransmissionState::Acknowledged
            )));
            if attempt == 3 {
                let history = client.method_refusals.lock().unwrap();
                assert_eq!(
                    history.len(),
                    1,
                    "implicit and explicit methods share one entry"
                );
                assert!(history.contains(&(mail.id().to_string(), "Email/set")));
            }
        }
    }

    #[tokio::test]
    async fn capability_family_slots_share_observations_without_manufacturing_mail() {
        let session = serde_json::from_value(serde_json::json!({
            "capabilities": {}, "accounts": {},
            "primaryAccounts": {"urn:ietf:params:jmap:mail": "mail",
                "urn:ietf:params:jmap:contacts": "pim", "urn:ietf:params:jmap:calendars": "pim"},
            "username": "test", "apiUrl": "https://example.test/api",
            "uploadUrl": "https://example.test/{accountId}",
            "downloadUrl": "https://example.test/{accountId}/{blobId}",
            "eventSourceUrl": "https://example.test/events", "state": "s1"
        }))
        .unwrap();
        let client = crate::test_wire::client(
            &crate::test_wire::server(crate::test_wire::unexpected),
            session,
        );
        let mail = client.primary_account::<capability::Mail>().unwrap();
        let limits = mail.client().session().object_limits();
        let mut registry = Registry::new(Slot::from_mail(mail, limits));
        registry.families.contacts = Some(
            registry.install_family(client.primary_account::<capability::Contacts>().unwrap()),
        );
        registry.families.calendars = Some(
            registry.install_family(client.primary_account::<capability::Calendars>().unwrap()),
        );
        let contacts = registry.family(&registry.families.contacts).unwrap();
        let calendars = registry.family(&registry.families.calendars).unwrap();
        contacts
            .email_states
            .observe_probe(None, "pim-state".into())
            .await;
        assert_eq!(
            calendars.email_states.guard().await.as_deref(),
            Some("pim-state")
        );
        assert!(registry.primary.email_states.guard().await.is_none());
        assert_eq!(contacts.id_str(), "pim");
        assert!(contacts.view::<capability::Mail>().is_err());
        assert_eq!(registry.shared().count(), 0);
    }

    /// A session whose `primaryAccounts` names an account for every
    /// optional family, so the ONLY thing that can switch a family off is
    /// the shape of its capability block. `blocks` supplies those blocks.
    fn session_with_family_blocks(blocks: Value) -> Session {
        let mut capabilities = json!({
            "urn:ietf:params:jmap:core": {
                "maxSizeUpload": 1000,
                "maxConcurrentUpload": 2,
                "maxSizeRequest": 100_000,
                "maxConcurrentRequests": 4,
                "maxCallsInRequest": 8,
                "maxObjectsInGet": 256,
                "maxObjectsInSet": 256,
                "collationAlgorithms": []
            },
            "urn:ietf:params:jmap:mail": {}
        });
        let map = capabilities.as_object_mut().expect("object");
        for (key, value) in blocks.as_object().expect("blocks is an object") {
            map.insert(
                key.clone(),
                if key == "urn:ietf:params:jmap:quota" {
                    value.clone()
                } else {
                    json!({})
                },
            );
        }
        let mut account_capabilities = blocks;
        account_capabilities["urn:ietf:params:jmap:mail"] = json!({});
        serde_json::from_value(json!({
            "capabilities": capabilities,
            "accounts": {
                "primary": {"name": "Primary", "isPersonal": true, "isReadOnly": false, "accountCapabilities": account_capabilities}
            },
            "primaryAccounts": {
                "urn:ietf:params:jmap:mail": "primary",
                "urn:ietf:params:jmap:submission": "primary",
                "urn:ietf:params:jmap:vacationresponse": "primary",
                "urn:ietf:params:jmap:quota": "primary",
                "urn:ietf:params:jmap:sieve": "primary",
                "urn:ietf:params:jmap:contacts": "primary",
                "urn:ietf:params:jmap:calendars": "primary"
            },
            "username": "user@example.test",
            "apiUrl": "https://example.test/jmap/api",
            "downloadUrl": "https://example.test/download/{accountId}/{blobId}/{name}/{type}",
            "uploadUrl": "https://example.test/upload/{accountId}",
            "eventSourceUrl": "https://example.test/eventsource",
            "state": "session-1"
        }))
        .expect("test session parses")
    }

    #[tokio::test]
    async fn principal_aliases_come_from_account_capabilities() {
        for use_owner in [false, true] {
            let mut doc =
                serde_json::to_value(session_with_family_blocks(well_formed_family_blocks()))
                    .unwrap();
            let uri = "urn:ietf:params:jmap:principals";
            doc["capabilities"][uri] = json!({});
            doc["primaryAccounts"][uri] = json!("primary");
            doc["accounts"]["primary"]["accountCapabilities"][uri] = if use_owner {
                json!({})
            } else {
                json!({"currentUserPrincipalId": "self"})
            };
            doc["accounts"]["primary"]["accountCapabilities"]["urn:ietf:params:jmap:principals:owner"] =
                json!({"principalId": "owner", "accountIdForPrincipal": "owner-target"});
            doc["accounts"]["owner-target"] = json!({
                "name": "Principals", "isPersonal": true, "isReadOnly": false,
                "accountCapabilities": {uri: {}}
            });
            let account_id = if use_owner { "owner-target" } else { "primary" };
            let principal_id = if use_owner { "owner" } else { "self" };
            let response = method_reply(vec![json!(["Principal/get", {
                "accountId": account_id, "state": "p1",
                "list": [{"id": principal_id, "email": "Self@Example.Test", "aliases": ["alias@example.test"]}],
                "notFound": []
            }, "s0"])]).for_account(account_id);
            let client =
                scripted_client_with_session(serde_json::from_value(doc).unwrap(), [response]);
            let emails = fetch_self_emails(&client, &JmapCredentials::bearer("token")).await;
            // Spelled as the Principal lists it: it may become a Sender.
            assert_eq!(emails, ["Self@Example.Test", "alias@example.test"]);
            let requests = requests(&client);
            assert_eq!(
                requests[0]["methodCalls"][0][1]["ids"],
                json!([principal_id])
            );
        }
    }

    #[tokio::test]
    async fn malformed_account_mail_limits_refuse_before_probes() {
        let mut doc = serde_json::to_value(session()).unwrap();
        doc["accounts"]["primary"]["accountCapabilities"]["urn:ietf:params:jmap:mail"] =
            json!("invalid");
        let client = scripted_client_with_session(serde_json::from_value(doc).unwrap(), []);
        let mail = JmapMailAccount::new(client.clone(), JmapAccountId::new("primary"));
        let error = validate_and_seed(&client, &mail)
            .await
            .err()
            .expect("invalid account block");
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Protocol(
                bifrost_types::ProtocolErrorKind::ContractViolation,
            )
        );
        assert!(requests(&client).is_empty());
    }

    #[test]
    fn submission_window_is_selected_by_account_not_session() {
        let mut doc =
            serde_json::to_value(session_with_family_blocks(well_formed_family_blocks())).unwrap();
        let uri = "urn:ietf:params:jmap:submission";
        doc["capabilities"][uri] = json!({"maxDelayedSend": 9999});
        doc["accounts"]["other"] = json!({"name": "Other", "isPersonal": false, "isReadOnly": false, "accountCapabilities": {uri: {"maxDelayedSend": 17}}});
        doc["primaryAccounts"][uri] = json!("other");
        let client = scripted_client_with_session(serde_json::from_value(doc).unwrap(), []);
        let families = resolve_optional_families(&client);
        assert!(families.submission.is_some());
        assert_eq!(families.max_delayed_send, 17);
        assert_eq!(
            client
                .session()
                .account("primary")
                .unwrap()
                .submission_capabilities()
                .unwrap()
                .max_delayed_send(),
            3600
        );
    }

    /// Every optional family block in its well-formed shape.
    fn well_formed_family_blocks() -> Value {
        json!({
            "urn:ietf:params:jmap:submission": {"maxDelayedSend": 3600},
            "urn:ietf:params:jmap:quota": {},
            "urn:ietf:params:jmap:sieve": {},
            "urn:ietf:params:jmap:contacts": {},
            "urn:ietf:params:jmap:calendars": {}
        })
    }

    /// The control: a session that describes every optional family
    /// correctly hands back every handle, and the delayed-send window is
    /// the one the Submission block advertises.
    #[test]
    fn well_formed_optional_family_blocks_keep_every_handle() {
        let client = scripted_client_with_session(
            session_with_family_blocks(well_formed_family_blocks()),
            [],
        );
        let families = resolve_optional_families(&client);
        assert!(families.submission.is_some());
        assert!(families.vacation.is_some());
        assert!(families.quota.is_some());
        assert!(families.sieve.is_some());
        // A PIM family whose feature is off never gets a handle.
        assert_eq!(families.contacts.is_some(), cfg!(feature = "contacts"));
        assert_eq!(families.calendars.is_some(), cfg!(feature = "calendars"));
        assert_eq!(families.max_delayed_send, 3600);
    }

    /// The defect: the family enable flags came from `primaryAccounts`
    /// alone, so a present-but-unparseable block left the family fully
    /// advertised with only a log line to show for it. Each family is
    /// varied on its own, so a gate that fires for the wrong URI is
    /// visible.
    #[test]
    fn a_malformed_optional_family_block_drops_its_own_handle_only() {
        for uri in [
            "urn:ietf:params:jmap:submission",
            "urn:ietf:params:jmap:quota",
            "urn:ietf:params:jmap:sieve",
            "urn:ietf:params:jmap:contacts",
            "urn:ietf:params:jmap:calendars",
        ] {
            let mut blocks = well_formed_family_blocks();
            blocks[uri] = json!("not an object");
            let client = scripted_client_with_session(session_with_family_blocks(blocks), []);
            let families = resolve_optional_families(&client);
            let present = [
                (
                    "urn:ietf:params:jmap:submission",
                    families.submission.is_some(),
                ),
                ("urn:ietf:params:jmap:quota", families.quota.is_some()),
                ("urn:ietf:params:jmap:sieve", families.sieve.is_some()),
                ("urn:ietf:params:jmap:contacts", families.contacts.is_some()),
                (
                    "urn:ietf:params:jmap:calendars",
                    families.calendars.is_some(),
                ),
            ];
            for (family_uri, is_present) in present {
                let built = (family_uri != "urn:ietf:params:jmap:contacts"
                    || cfg!(feature = "contacts"))
                    && (family_uri != "urn:ietf:params:jmap:calendars"
                        || cfg!(feature = "calendars"));
                assert_eq!(
                    is_present,
                    built && family_uri != uri,
                    "malformed {uri}: {family_uri} availability"
                );
            }
            if uri == "urn:ietf:params:jmap:submission" {
                assert_eq!(
                    families.max_delayed_send, 0,
                    "a malformed Submission block advertises no window"
                );
            } else {
                assert_eq!(families.max_delayed_send, 3600, "malformed {uri}");
            }
        }
    }

    /// A Submission block that omits its mandatory `maxDelayedSend` is
    /// malformed, not "a server with a zero-second window". The old
    /// reader collapsed the two, so the whole submission family stayed
    /// live off a block nobody could parse and only `scheduled_send` went
    /// dark - a malformed optional block degrading as a silently
    /// different VALUE, which the lane rule forbids.
    #[test]
    fn an_account_submission_block_without_max_delayed_send_disables_the_family() {
        let mut blocks = well_formed_family_blocks();
        blocks["urn:ietf:params:jmap:submission"] = json!({});
        let client = scripted_client_with_session(session_with_family_blocks(blocks), []);
        let families = resolve_optional_families(&client);
        assert!(
            families.submission.is_none(),
            "an unparseable Submission block takes the whole family, not just the window"
        );
        assert_eq!(families.max_delayed_send, 0);
    }

    /// A well-formed Submission block advertising a zero window is a
    /// different server from a malformed one: the family stays live (send,
    /// drafts, identities all work) and only `scheduled_send` is off.
    #[test]
    fn a_zero_delayed_send_window_keeps_the_submission_family() {
        let mut blocks = well_formed_family_blocks();
        blocks["urn:ietf:params:jmap:submission"] = json!({"maxDelayedSend": 0});
        let client = scripted_client_with_session(session_with_family_blocks(blocks), []);
        let families = resolve_optional_families(&client);
        assert!(families.submission.is_some());
        assert_eq!(families.max_delayed_send, 0);

        let support = crate::sync::capabilities::PimSupport {
            attachment_upload: true,
            submission: families.submission.is_some(),
            max_delayed_send: families.max_delayed_send,
            foreign_submission: false,
            vacation: families.vacation.is_some(),
            quota: families.quota.is_some(),
            sieve: families.sieve.is_some(),
            contacts: families.contacts.is_some(),
            calendar: families.calendars.is_some(),
            shared_contacts: false,
            shared_calendar: false,
        };
        let (caps, _) =
            crate::sync::capabilities::build(&client.session(), support).expect("session is legal");
        assert!(caps.pim_methods.send_message);
        assert!(!caps.pim_methods.scheduled_send);
    }

    /// The end-to-end shape of hole 2: the derived `PimMethodSupport`
    /// flags for a family whose block is malformed are all false, not just
    /// logged about.
    #[test]
    fn a_malformed_family_block_is_not_advertised_in_the_capability_snapshot() {
        let mut blocks = well_formed_family_blocks();
        blocks["urn:ietf:params:jmap:sieve"] = json!("not an object");
        blocks["urn:ietf:params:jmap:contacts"] = json!(7);
        blocks["urn:ietf:params:jmap:calendars"] = json!(false);
        let client = scripted_client_with_session(session_with_family_blocks(blocks), []);
        let families = resolve_optional_families(&client);
        let support = crate::sync::capabilities::PimSupport {
            attachment_upload: true,
            submission: families.submission.is_some(),
            max_delayed_send: families.max_delayed_send,
            foreign_submission: false,
            vacation: families.vacation.is_some(),
            quota: families.quota.is_some(),
            sieve: families.sieve.is_some(),
            contacts: families.contacts.is_some(),
            calendar: families.calendars.is_some(),
            shared_contacts: false,
            shared_calendar: false,
        };
        let (caps, _) = crate::sync::capabilities::build(&client.session(), support)
            .expect("optional families degrade");
        let pim = &caps.pim_methods;
        assert!(!pim.filters_list);
        assert!(!pim.filter_validate);
        assert_eq!(caps.filter_rule_shape, bifrost_types::FilterRuleShape::None);
        assert!(!pim.contacts_list);
        assert!(!pim.contact_autocomplete);
        assert!(!pim.calendars_list);
        assert!(!pim.event_rsvp);
        // Quota and submission were described correctly, so they stay on.
        assert!(pim.quota_get);
        assert!(pim.send_message);
    }

    /// A session whose REQUIRED mail block is malformed is refused as a
    /// contract violation. That refusal is decided by the session alone, so
    /// it must land before the seeding stage puts anything on the wire:
    /// otherwise open pays two primary probes plus one per share - here
    /// three requests, all against a server already known non-conformant -
    /// and discards every answer with the error. The scripted transport is
    /// armed with NO replies, so any probe that does go out panics rather
    /// than merely being counted.
    #[tokio::test]
    async fn a_malformed_required_block_refuses_the_open_before_any_probe() {
        let session: Session = serde_json::from_value(json!({
            "capabilities": {
                "urn:ietf:params:jmap:core": {
                    "maxSizeUpload": 1000,
                    "maxConcurrentUpload": 2,
                    "maxSizeRequest": 100_000,
                    "maxConcurrentRequests": 4,
                    "maxCallsInRequest": 8,
                    "maxObjectsInGet": 256,
                    "maxObjectsInSet": 256,
                    "collationAlgorithms": []
                },
                // Present and unparseable: the malformed lane, not absent.
                "urn:ietf:params:jmap:mail": "not an object"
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
        .expect("test session parses");
        let client = scripted_client_with_session(session, []);
        let primary = JmapMailAccount::new(client.clone(), JmapAccountId::new("primary"));

        let error = validate_and_seed(&client, &primary)
            .await
            .err()
            .expect("a malformed required capability block refuses the open");

        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Protocol(
                bifrost_types::ProtocolErrorKind::ContractViolation
            )
        );
        assert!(
            requests(&client).is_empty(),
            "a session the contract already condemns must cost zero requests, \
             not two primary probes and one per share"
        );
    }

    fn scripted_client_with_session(
        session: Session,
        replies: impl IntoIterator<Item = ScriptedReply>,
    ) -> Client {
        crate::test_wire::client(&scripted_server(replies), session)
    }

    fn assert_open_batch(request: &Value, account_id: &str) {
        assert_eq!(request["methodCalls"].as_array().map(Vec::len), Some(2));
        assert_eq!(request["methodCalls"][0][0], "Email/get");
        assert_eq!(request["methodCalls"][1][0], "Mailbox/get");
        for call in request["methodCalls"]
            .as_array()
            .expect("method calls array")
        {
            assert_eq!(call[1]["accountId"], account_id);
        }
    }

    /// Object routing reaches every other session account serving Mail,
    /// personal or not: a primary demoted since an id was minted still
    /// answers for it, where sync discovery would leave it out.
    #[test]
    fn every_other_mail_account_of_the_session_is_reachable() {
        let account = |personal: bool, mail: bool| {
            let capabilities = if mail {
                json!({"urn:ietf:params:jmap:mail": {}})
            } else {
                json!({"urn:ietf:params:jmap:contacts": {}})
            };
            json!({"name": "A", "isPersonal": personal, "isReadOnly": false,
                "accountCapabilities": capabilities})
        };
        let session = session_doc(
            8,
            100_000,
            json!({
                "primary": account(true, true),
                "former": account(true, true),
                "share": account(false, true),
                "cards": account(false, false)
            }),
        );
        assert_eq!(
            reachable_account_ids(&session, "primary", <capability::Mail as Capability>::URI),
            ["former", "share"]
        );
        assert_eq!(foreign_mail_account_ids(&session, "primary"), ["share"]);
    }

    /// The `discovers_foreign_namespaces_on_rediscovery` capability promises
    /// that a share granted after the last open surfaces at the next
    /// one. The mechanism is that foreign discovery reads only the
    /// session document and every `open` fetches a fresh one (the
    /// factory carries no session cache), so the predicate must track a
    /// before/after pair of session documents - and must select only
    /// non-personal accounts that actually advertise mail.
    #[test]
    fn foreign_discovery_is_session_driven_so_a_new_grant_surfaces_at_reopen() {
        let personal_mail = json!({
            "name": "Primary",
            "isPersonal": true,
            "isReadOnly": false,
            "accountCapabilities": {"urn:ietf:params:jmap:mail": {}}
        });

        let before = session_doc(8, 100_000, json!({"primary": personal_mail.clone()}));
        assert_eq!(
            foreign_mail_account_ids(&before, "primary"),
            Vec::<String>::new(),
            "no grant yet: nothing foreign to discover"
        );

        let after = session_doc(
            8,
            100_000,
            json!({
                "primary": personal_mail,
                // The grant that arrived between opens.
                "delegate": {"name": "Delegate", "isPersonal": false, "isReadOnly": false, "accountCapabilities": {"urn:ietf:params:jmap:mail": {}}},
                // Personal sibling account: never foreign.
                "archive": {"name": "Archive", "isPersonal": true, "isReadOnly": false, "accountCapabilities": {"urn:ietf:params:jmap:mail": {}}},
                // Non-personal but no mail capability: not a mail share.
                "files": {"name": "Files", "isPersonal": false, "isReadOnly": true, "accountCapabilities": {"urn:ietf:params:jmap:blob": {}}}
            }),
        );
        assert_eq!(
            foreign_mail_account_ids(&after, "primary"),
            vec!["delegate".to_string()],
            "the new grant, and only the new grant, is discovered"
        );
    }

    /// A colleague's calendar is shared without a mailbox: PIM share
    /// discovery is per family and independent of Mail. Personal siblings,
    /// the family primary and accounts without the family are never shares,
    /// and a share whose own family block is malformed is dropped alone.
    #[test]
    #[cfg(feature = "calendars")]
    fn pim_shares_are_discovered_per_family_without_mail() {
        let calendars = json!({"urn:ietf:params:jmap:calendars": {}});
        let session = session_doc(
            8,
            100_000,
            json!({
                "primary": {"name": "Me", "isPersonal": true, "isReadOnly": false,
                    "accountCapabilities": {"urn:ietf:params:jmap:mail": {}, "urn:ietf:params:jmap:calendars": {}}},
                "boss": {"name": "Boss", "isPersonal": false, "isReadOnly": false,
                    "accountCapabilities": calendars.clone()},
                "room": {"name": "Room", "isPersonal": false, "isReadOnly": true,
                    "accountCapabilities": calendars},
                "archive": {"name": "Archive", "isPersonal": true, "isReadOnly": false,
                    "accountCapabilities": {"urn:ietf:params:jmap:calendars": {}}},
                "broken": {"name": "Broken", "isPersonal": false, "isReadOnly": false,
                    "accountCapabilities": {"urn:ietf:params:jmap:calendars": 7}},
                "mailonly": {"name": "Mail", "isPersonal": false, "isReadOnly": false,
                    "accountCapabilities": {"urn:ietf:params:jmap:mail": {}}}
            }),
        );
        let client = scripted_client_with_session(session, []);
        let ids = |shares: &PimShares<capability::Calendars>| {
            shares
                .iter()
                .map(|share| share.id_str().to_owned())
                .collect::<Vec<_>>()
        };
        let table = shared_calendars_accounts(&client, Some("primary"));
        assert_eq!(ids(&table), ["boss", "room"]);
        // A personal account serving the family is no colleague's share, but
        // ids minted in it (a primary demoted since) still route to it.
        assert!(table.get("archive").is_none());
        assert!(table.other("archive").is_some());
        assert_eq!(
            ids(&shared_calendars_accounts(&client, Some("boss"))),
            ["room"],
            "the family primary is never its own share"
        );
        assert!(shared_contacts_accounts(&client, None).is_empty());
    }

    /// Build a session whose only interesting property is the advertised
    /// concurrency limit.
    fn session_with_concurrency(max_concurrent_requests: Value) -> Session {
        serde_json::from_value(json!({
            "capabilities": {
                "urn:ietf:params:jmap:core": {
                    "maxSizeUpload": 1000,
                    "maxConcurrentUpload": 2,
                    "maxSizeRequest": 100_000,
                    "maxConcurrentRequests": max_concurrent_requests,
                    "maxCallsInRequest": 8,
                    "maxObjectsInGet": 256,
                    "maxObjectsInSet": 256,
                    "collationAlgorithms": []
                },
                "urn:ietf:params:jmap:mail": {}
            },
            "accounts": {"primary": {"name": "Primary", "isPersonal": true, "isReadOnly": false, "accountCapabilities": {"urn:ietf:params:jmap:mail": {}}}},
            "primaryAccounts": {"urn:ietf:params:jmap:mail": "primary"},
            "username": "user@example.test",
            "apiUrl": "https://example.test/jmap/api",
            "downloadUrl": "https://example.test/download/{accountId}/{blobId}/{name}/{type}",
            "uploadUrl": "https://example.test/upload/{accountId}",
            "eventSourceUrl": "https://example.test/eventsource",
            "state": "session-1"
        }))
        .expect("test session parses")
    }

    /// Foreign probing is the one place the crate puts overlapping API
    /// requests on the wire, so it is the one place that has to honour
    /// `maxConcurrentRequests` (RFC 8620 s2). Exceeding it does not
    /// merely waste sockets: the server answers a request-level `limit`
    /// error, which `seed_foreign_account_or_skip` would classify as a
    /// probe failure and turn a healthy share into a skipped scope.
    #[test]
    fn api_request_concurrency_never_exceeds_the_advertised_limit() {
        assert_eq!(
            api_request_concurrency(&session_with_concurrency(json!(4))),
            4,
            "the server's own number is the ceiling"
        );
        assert_eq!(
            api_request_concurrency(&session_with_concurrency(json!(1))),
            1,
            "a strictly serial server must be probed serially"
        );
        assert_eq!(
            api_request_concurrency(&session_with_concurrency(json!(0))),
            1,
            "zero is not a usable buffer bound; serial is the safe reading"
        );
        assert_eq!(
            api_request_concurrency(&session_with_concurrency(json!(10_000))),
            8,
            "an absurd advertisement must not make open fan out that far"
        );
    }

    /// The routing guard's own bite: a reply armed for one account must
    /// panic when the request addresses another, because a positional
    /// answer to a misrouted request is exactly how a routing
    /// regression passes quietly.
    #[tokio::test]
    #[should_panic(expected = "armed for account \"shared\"")]
    async fn an_armed_reply_panics_when_the_request_addresses_another_account() {
        let client = scripted_client([open_reply("primary", "p").for_account("shared")]);
        let primary = client
            .primary_account::<capability::Mail>()
            .expect("primary mail account");
        let _ = seed_account_state(&primary).await;
    }

    #[tokio::test]
    async fn open_state_probes_are_one_recorded_request_per_account() {
        let client = scripted_client([open_reply("primary", "p"), open_reply("shared", "s")]);
        let primary = client
            .primary_account::<capability::Mail>()
            .expect("primary mail account");
        let shared = JmapMailAccount::new(client.clone(), JmapAccountId::new("shared"));

        let primary_seed = seed_account_state(&primary).await.expect("primary seed");
        let shared_seed = seed_foreign_account(&shared).await.expect("shared seed");

        assert_eq!(primary_seed.0, "email-p");
        assert_eq!(shared_seed.email_state, "email-s");
        let requests = requests(&client);
        assert_eq!(requests.len(), 2);
        assert_open_batch(&requests[0], "primary");
        assert_open_batch(&requests[1], "shared");
    }

    /// B9's regression guard: `Email/changes` is account-wide, so a share
    /// with M mailboxes must seed exactly ONE cursor scope - the
    /// account-level `Folder` scope, carrying the account's Email state -
    /// never one scope per mailbox each replaying the identical change
    /// set. This drives the real probe + seed application; only the
    /// `open()` shell around them is out of hermetic reach.
    #[tokio::test]
    async fn a_multi_mailbox_share_seeds_exactly_one_account_level_cursor_scope() {
        let client = scripted_client([method_reply(vec![
            email_result("shared", "s", "s0"),
            json!(["Mailbox/get", {"accountId": "shared", "state": "mailbox-s", "list": [
                {"id": "inbox", "name": "Inbox"},
                {"id": "archive", "name": "Archive"},
                {"id": "spam", "name": "Spam"}
            ], "notFound": []}, "s1"]),
        ])]);
        let shared = JmapMailAccount::new(client.clone(), JmapAccountId::new("shared"));
        let seed = seed_foreign_account(&shared).await.expect("shared seed");

        let slot = foreign_seed_slot(
            shared,
            capabilities::validate_session(&client.session()).unwrap(),
            seed,
            false,
        );
        let seed_states: HashMap<_, _> = slot.scopes.iter().cloned().collect();

        assert_eq!(
            seed_states.len(),
            1,
            "three mailboxes must not become three account-wide change streams"
        );
        let scope = CursorScope::Folder(foreign::encode_foreign_account("shared"));
        let encoded = seed_states
            .get(&scope)
            .expect("the one scope is the account-level Folder scope")
            .clone();
        let cursor = bifrost_types::ChangeCursor {
            scope: scope.clone(),
            server_state: encoded,
            advanced_through: None,
            envelope_version: bifrost_types::TraitEnvelopeVersion::new(
                state::OUTER_CURSOR_ENVELOPE_VERSION,
            ),
        };
        let (_, _, seeded_state) = state::decode_cursor(&cursor).expect("seed decodes");
        assert_eq!(
            seeded_state, "email-s",
            "the account scope is seeded from the account's Email state"
        );
        assert_eq!(slot.email_states.guard().await.as_deref(), Some("email-s"));
    }

    /// The account-level foreign scope inventories the WHOLE account: one
    /// unfiltered `Email/query` walk against the foreign handle (the
    /// per-mailbox topology issued one `inMailbox`-filtered walk per
    /// mailbox), with every entry qualified into the owner's namespace so
    /// hydration, blob reads, and folder attribution stay self-routing.
    #[tokio::test]
    async fn foreign_account_inventory_walks_the_whole_account_without_a_mailbox_filter() {
        let client = scripted_client([
            method_reply(vec![json!([
                "Email/query",
                {"accountId": "shared", "queryState": "q1", "position": 0, "ids": ["M1"]},
                "s0"
            ])]),
            method_reply(vec![json!([
                "Email/get",
                {"accountId": "shared", "state": "email-s", "list": [
                    {"id": "M1", "blobId": "B1", "threadId": "T1", "size": 10,
                     "mailboxIds": {"inbox": true}, "keywords": {}}
                ], "notFound": []},
                "s0"
            ])]),
            // The empty follow-up page ends the walk.
            method_reply(vec![json!([
                "Email/query",
                {"accountId": "shared", "queryState": "q1", "position": 1, "ids": []},
                "s0"
            ])]),
        ]);
        let shared = JmapMailAccount::new(client.clone(), JmapAccountId::new("shared"));
        let scope = CursorScope::Folder(foreign::encode_foreign_account("shared"));
        let owner = Some(bifrost_types::PrincipalId("shared".to_string()));
        let mut stream = crate::sync::inventory::stream(
            shared,
            super::capabilities::ObjectLimits {
                max_objects_in_get: std::num::NonZeroUsize::new(4).unwrap(),
                max_objects_in_set: std::num::NonZeroUsize::new(4).unwrap(),
            },
            scope,
            owner,
        );

        match stream.next().await {
            Some(bifrost_types::SyncEvent::Batch(batch)) => match &batch.items[..] {
                [entry] => {
                    assert_eq!(entry.id.0, foreign::encode_object("shared", "M1"));
                    assert_eq!(
                        entry.blob_id.as_ref().map(|blob| blob.0.as_str()),
                        Some(foreign::encode_object("shared", "B1").as_str())
                    );
                    assert!(entry.memberships.contains(&MembershipScope::Folder(
                        foreign::encode_foreign("shared", "inbox")
                    )));
                    assert!(entry.memberships.contains(&MembershipScope::Owner(
                        bifrost_types::PrincipalId("shared".to_string())
                    )));
                }
                other => panic!("expected one qualified inventory entry, got {other:?}"),
            },
            other => panic!("expected the inventory batch, got {other:?}"),
        }
        assert!(matches!(
            stream.next().await,
            Some(bifrost_types::SyncEvent::Done(None))
        ));

        let requests = requests(&client);
        assert_eq!(requests.len(), 3);
        for request in [&requests[0], &requests[2]] {
            let query = &request["methodCalls"][0];
            assert_eq!(query[0], "Email/query");
            assert_eq!(query[1]["accountId"], "shared");
            assert!(
                query[1].get("filter").is_none(),
                "the account-level scope walks the whole account, unfiltered: {query}"
            );
        }
    }

    /// A full primary walk must not confuse a server-capped short query
    /// page with end-of-inventory. It continues from the consumed query
    /// position, and primary ids name the primary account like any other.
    #[tokio::test]
    async fn primary_inventory_continues_after_a_short_page_with_qualified_ids() {
        let client = scripted_client([
            method_reply(vec![json!([
                "Email/query",
                {"accountId": "primary", "queryState": "q1", "position": 0, "ids": ["M1"]},
                "s0"
            ])]),
            method_reply(vec![json!([
                "Email/get",
                {"accountId": "primary", "state": "email-s", "list": [
                    {"id": "M1", "blobId": "B1", "threadId": "T1", "size": 10,
                     "mailboxIds": {"inbox": true}, "keywords": {}}
                ], "notFound": []},
                "s0"
            ])]),
            method_reply(vec![json!([
                "Email/query",
                {"accountId": "primary", "queryState": "q1", "position": 1, "ids": ["M2"]},
                "s0"
            ])]),
            method_reply(vec![json!([
                "Email/get",
                {"accountId": "primary", "state": "email-s", "list": [
                    {"id": "M2", "blobId": "B2", "threadId": "T2", "size": 11,
                     "mailboxIds": {"archive": true}, "keywords": {}}
                ], "notFound": []},
                "s0"
            ])]),
            method_reply(vec![json!([
                "Email/query",
                {"accountId": "primary", "queryState": "q1", "position": 2, "ids": []},
                "s0"
            ])]),
        ]);
        let primary = client
            .primary_account::<capability::Mail>()
            .expect("primary mail account");
        let mut stream = crate::sync::inventory::stream(
            primary,
            super::capabilities::ObjectLimits {
                max_objects_in_get: std::num::NonZeroUsize::new(4).unwrap(),
                max_objects_in_set: std::num::NonZeroUsize::new(4).unwrap(),
            },
            CursorScope::Type(ObjectType::Email),
            None,
        );

        for expected in ["M1", "M2"] {
            match stream.next().await {
                Some(bifrost_types::SyncEvent::Batch(batch)) => {
                    assert_eq!(batch.items.len(), 1);
                    assert_eq!(
                        batch.items[0].id.0,
                        foreign::encode_object("primary", expected)
                    );
                }
                other => panic!("expected primary inventory batch, got {other:?}"),
            }
        }
        assert!(matches!(
            stream.next().await,
            Some(bifrost_types::SyncEvent::Done(None))
        ));
        let requests = requests(&client);
        assert_eq!(requests.len(), 5);
        assert_eq!(requests[0]["methodCalls"][0][1]["position"], 0);
        assert_eq!(requests[2]["methodCalls"][0][1]["anchor"], "M1");
        assert_eq!(requests[2]["methodCalls"][0][1]["anchorOffset"], 1);
        assert!(requests[2]["methodCalls"][0][1].get("position").is_none());
        assert_eq!(requests[4]["methodCalls"][0][1]["anchor"], "M2");
    }

    /// Email inventory anchors each page on the last queried id. Its immutable
    /// sort key and the change cursor seeded before inventory make ordinary
    /// queryState movement safe to continue through.
    #[tokio::test]
    async fn email_inventory_continues_from_its_anchor_when_query_state_moves() {
        let client = scripted_client([
            method_reply(vec![json!([
                "Email/query",
                {"accountId": "primary", "queryState": "q1", "position": 0, "ids": ["M1"]},
                "s0"
            ])]),
            method_reply(vec![json!([
                "Email/get",
                {"accountId": "primary", "state": "email-s", "list": [
                    {"id": "M1", "blobId": "B1", "threadId": "T1", "size": 10,
                     "mailboxIds": {"inbox": true}, "keywords": {}}
                ], "notFound": []},
                "s0"
            ])]),
            method_reply(vec![json!([
                "Email/query",
                {"accountId": "primary", "queryState": "q2", "position": 1, "ids": ["M2"]},
                "s0"
            ])]),
            method_reply(vec![json!([
                "Email/get",
                {"accountId": "primary", "state": "email-s", "list": [
                    {"id": "M2", "blobId": "B2", "threadId": "T2", "size": 12,
                     "mailboxIds": {"inbox": true}, "keywords": {}}
                ], "notFound": []},
                "s0"
            ])]),
            method_reply(vec![json!([
                "Email/query",
                {"accountId": "primary", "queryState": "q3", "position": 2, "ids": []},
                "s0"
            ])]),
        ]);
        let primary = client
            .primary_account::<capability::Mail>()
            .expect("primary mail account");
        let mut stream = crate::sync::inventory::stream(
            primary,
            super::capabilities::ObjectLimits {
                max_objects_in_get: std::num::NonZeroUsize::new(4).unwrap(),
                max_objects_in_set: std::num::NonZeroUsize::new(4).unwrap(),
            },
            CursorScope::Type(ObjectType::Email),
            None,
        );

        for expected in ["M1", "M2"] {
            match stream.next().await {
                Some(bifrost_types::SyncEvent::Batch(batch)) => {
                    assert_eq!(batch.items.len(), 1);
                    assert_eq!(
                        batch.items[0].id.0,
                        foreign::encode_object("primary", expected)
                    );
                }
                other => panic!("expected an anchored inventory batch, got {other:?}"),
            }
        }
        assert!(matches!(
            stream.next().await,
            Some(bifrost_types::SyncEvent::Done(None))
        ));
        let requests = requests(&client);
        assert_eq!(requests.len(), 5);
        assert_eq!(requests[0]["methodCalls"][0][1]["position"], 0);
        assert_eq!(requests[2]["methodCalls"][0][1]["anchor"], "M1");
        assert_eq!(requests[2]["methodCalls"][0][1]["anchorOffset"], 1);
    }

    /// A positional partition cannot inherit the preceding partition's
    /// anchor, so accepting it would reopen the silent-skip window.
    #[tokio::test]
    async fn positional_page_inventory_is_refused_without_sending() {
        let client = scripted_client([
            method_reply(vec![json!([
                "Email/query",
                {"accountId": "primary", "queryState": "q1", "position": 2, "ids": ["M3"]},
                "s0"
            ])]),
            method_reply(vec![json!([
                "Email/get",
                {"accountId": "primary", "state": "email-s", "list": [
                    {"id": "M3", "size": 10, "mailboxIds": {}, "keywords": {}}
                ], "notFound": []},
                "s0"
            ])]),
            method_reply(vec![json!([
                "Email/query",
                {"accountId": "primary", "queryState": "q1", "position": 3, "ids": ["M4", "M5"]},
                "s0"
            ])]),
            method_reply(vec![json!([
                "Email/get",
                {"accountId": "primary", "state": "email-s", "list": [
                    {"id": "M4", "size": 10, "mailboxIds": {}, "keywords": {}},
                    {"id": "M5", "size": 10, "mailboxIds": {}, "keywords": {}}
                ], "notFound": []},
                "s0"
            ])]),
        ]);
        let primary = client
            .primary_account::<capability::Mail>()
            .expect("primary mail account");
        let mut stream = crate::sync::inventory::stream_partition(
            primary,
            super::capabilities::ObjectLimits {
                max_objects_in_get: std::num::NonZeroUsize::new(99).unwrap(),
                max_objects_in_set: std::num::NonZeroUsize::new(4).unwrap(),
            },
            CursorScope::Type(ObjectType::Email),
            bifrost_types::InventoryPartition::Page(
                bifrost_types::PageWindow::new(2, 5).expect("ordered window"),
            ),
            None,
        );

        let mut ids = Vec::new();
        while let Some(event) = stream.next().await {
            match event {
                bifrost_types::SyncEvent::Batch(batch) => {
                    ids.extend(batch.items.into_iter().map(|entry| entry.id.0));
                }
                bifrost_types::SyncEvent::Terminated(err) => {
                    assert!(matches!(
                        err.kind(),
                        bifrost_types::AccountErrorKind::Unsupported(
                            bifrost_types::AccountOperation::SyncInventory
                        )
                    ));
                    break;
                }
                other => panic!("unexpected page inventory event: {other:?}"),
            }
        }
        assert!(ids.is_empty());
        assert!(requests(&client).is_empty());
    }

    /// Refusal is independent of the scripted response shape: no positional
    /// partition may reach the wire and then claim complete coverage.
    #[tokio::test]
    async fn a_vanished_positional_window_is_refused_without_sending() {
        let client = scripted_client([
            method_reply(vec![json!([
                "Email/query",
                {"accountId": "primary", "queryState": "q1", "position": 0, "ids": ["M1", "M2"]},
                "s0"
            ])]),
            // Both ids were deleted between the query and the get.
            method_reply(vec![json!([
                "Email/get",
                {"accountId": "primary", "state": "email-s", "list": [],
                 "notFound": ["M1", "M2"]},
                "s0"
            ])]),
            method_reply(vec![json!([
                "Email/query",
                {"accountId": "primary", "queryState": "q1", "position": 2, "ids": ["M3"]},
                "s0"
            ])]),
            method_reply(vec![json!([
                "Email/get",
                {"accountId": "primary", "state": "email-s", "list": [
                    {"id": "M3", "size": 10, "mailboxIds": {}, "keywords": {}}
                ], "notFound": []},
                "s0"
            ])]),
        ]);
        let primary = client
            .primary_account::<capability::Mail>()
            .expect("primary mail account");
        let mut stream = crate::sync::inventory::stream_partition(
            primary,
            super::capabilities::ObjectLimits {
                max_objects_in_get: std::num::NonZeroUsize::new(99).unwrap(),
                max_objects_in_set: std::num::NonZeroUsize::new(4).unwrap(),
            },
            CursorScope::Type(ObjectType::Email),
            bifrost_types::InventoryPartition::Page(
                bifrost_types::PageWindow::new(0, 2).expect("ordered window"),
            ),
            None,
        );

        let mut ids = Vec::new();
        while let Some(event) = stream.next().await {
            match event {
                bifrost_types::SyncEvent::Batch(batch) => {
                    ids.extend(batch.items.into_iter().map(|entry| entry.id.0));
                }
                bifrost_types::SyncEvent::Terminated(err) => {
                    assert!(matches!(
                        err.kind(),
                        bifrost_types::AccountErrorKind::Unsupported(
                            bifrost_types::AccountOperation::SyncInventory
                        )
                    ));
                    break;
                }
                other => panic!("unexpected page inventory event: {other:?}"),
            }
        }
        assert!(ids.is_empty());
        assert!(requests(&client).is_empty());
    }

    /// The consolidated inventory loop must still qualify foreign ids,
    /// blob ids, thread ids, and memberships with the owning account, and
    /// must still route errors through the shared-scope mapping. This is
    /// the positive half of the primary walk's bare-id assertion.
    #[tokio::test]
    async fn foreign_inventory_qualifies_every_id_through_the_shared_loop() {
        let client = scripted_client([
            method_reply(vec![json!([
                "Email/query",
                {"accountId": "shared", "queryState": "q1", "position": 0, "ids": ["F1"]},
                "s0"
            ])]),
            method_reply(vec![json!([
                "Email/get",
                {"accountId": "shared", "state": "email-s", "list": [
                    {"id": "F1", "blobId": "FB1", "threadId": "FT1", "size": 12,
                     "mailboxIds": {"inbox": true}, "keywords": {}}
                ], "notFound": []},
                "s0"
            ])]),
            method_reply(vec![json!([
                "Email/query",
                {"accountId": "shared", "queryState": "q1", "position": 1, "ids": []},
                "s0"
            ])]),
        ]);
        let owner = bifrost_types::PrincipalId("shared".to_string());
        let mut stream = crate::sync::inventory::stream(
            crate::account::Account::new(client.clone(), JmapAccountId::new("shared")),
            super::capabilities::ObjectLimits {
                max_objects_in_get: std::num::NonZeroUsize::new(4).unwrap(),
                max_objects_in_set: std::num::NonZeroUsize::new(4).unwrap(),
            },
            CursorScope::Folder(foreign::encode_foreign_account("shared")),
            Some(owner.clone()),
        );

        let entry = match stream.next().await {
            Some(bifrost_types::SyncEvent::Batch(mut batch)) => {
                assert_eq!(batch.items.len(), 1);
                batch.items.remove(0)
            }
            other => panic!("expected a foreign inventory batch, got {other:?}"),
        };
        assert_eq!(entry.id.0, foreign::encode_object("shared", "F1"));
        assert_eq!(
            entry.blob_id.as_ref().map(|blob| blob.0.clone()),
            Some(foreign::encode_object("shared", "FB1"))
        );
        assert_eq!(
            entry.thread_id.as_ref().map(|thread| thread.0.clone()),
            Some(foreign::encode_object("shared", "FT1"))
        );
        assert!(
            entry
                .memberships
                .contains(&bifrost_types::MembershipScope::Folder(
                    foreign::encode_foreign("shared", "inbox")
                )),
            "native memberships are re-encoded into the foreign namespace: {:?}",
            entry.memberships
        );
        assert!(
            entry
                .memberships
                .contains(&bifrost_types::MembershipScope::Owner(owner)),
            "the owner tag is appended: {:?}",
            entry.memberships
        );
        assert!(matches!(
            stream.next().await,
            Some(bifrost_types::SyncEvent::Done(None))
        ));
    }

    /// Empty additive flag operations are caller errors. The shared guard must
    /// reject them before routing targets or touching the wire.
    #[tokio::test]
    async fn an_empty_flag_op_is_rejected_before_wire_or_target_routing() {
        for op in [
            FlagOp::Add(bifrost_types::FlagSet::new()),
            FlagOp::Remove(bifrost_types::FlagSet::new()),
            FlagOp::Patch {
                add: bifrost_types::FlagSet::new(),
                remove: bifrost_types::FlagSet::new(),
            },
        ] {
            let client = scripted_client([]);
            let primary = client
                .primary_account::<capability::Mail>()
                .expect("primary mail account");
            let shared = JmapMailAccount::new(client.clone(), JmapAccountId::new("shared"));
            // Deliberately mixed routing: a bare primary id and a
            // foreign-qualified one, which `mutation_stream` sends to
            // two different owner routes.
            let ids = [
                ObjectId("M1".to_string()),
                ObjectId(foreign::encode_object("shared", "M9")),
                ObjectId("M2".to_string()),
            ];
            let targets = Box::pin(futures::stream::iter(ids.clone()));
            let stream = crate::sync::mutation::set_flags(
                std::sync::Arc::new(crate::sync::registry::Registry::from_test_states(
                    primary,
                    Arc::new(HashMap::from([("shared".into(), shared)])), // A batch bound of one forces the per-owner flush path
                    // rather than a single end-of-input drain.
                    super::capabilities::ObjectLimits {
                        max_objects_in_get: std::num::NonZeroUsize::new(1).unwrap(),
                        max_objects_in_set: std::num::NonZeroUsize::new(1).unwrap(),
                    }, // Deliberately empty: a skip must not consult, probe, or
                    // populate the Email-state cache.
                    crate::sync::state_cache::seeded(std::collections::HashMap::new()),
                )),
                targets,
                crate::sync::mail_set::BulkDispatch::new(
                    bifrost_types::BulkStop::default(),
                    Arc::default(),
                ),
                op.clone(),
            );
            let events: Vec<_> = stream.collect().await;

            assert!(
                requests(&client).is_empty(),
                "{op:?}: an empty flag op must never touch the wire"
            );
            assert_eq!(events.len(), 1, "{op:?}");
            assert!(matches!(
                &events[0],
                bifrost_types::SyncEvent::Terminated(error)
                    if matches!(
                        error.kind(),
                        bifrost_types::AccountErrorKind::Request(
                            bifrost_types::RequestErrorKind::Malformed
                        )
                    )
            ));
        }
    }

    /// Exercises the sync request helper directly, below the factory. The
    /// scripted server records the full Email/set request, and its answer
    /// reaches the JMAP decoder through the production transport.
    #[tokio::test]
    async fn foreign_bulk_flags_use_the_foreign_account_native_id_and_state() {
        let client = scripted_client([email_set_reply(
            "shared",
            "shared-state",
            "shared-next",
            "M9",
        )]);
        let primary = client
            .primary_account::<capability::Mail>()
            .expect("primary mail account");
        let shared = JmapMailAccount::new(client.clone(), JmapAccountId::new("shared"));
        let foreign_id = ObjectId(foreign::encode_object("shared", "M9"));
        let states = crate::sync::state_cache::seeded(HashMap::from([(
            "shared".to_string(),
            Some("shared-state".into()),
        )]));
        let targets = Box::pin(futures::stream::iter([foreign_id.clone()]));
        let mut stream = crate::sync::mutation::set_flags(
            std::sync::Arc::new(crate::sync::registry::Registry::from_test_states(
                primary,
                Arc::new(HashMap::from([("shared".into(), shared)])),
                super::capabilities::ObjectLimits {
                    max_objects_in_get: std::num::NonZeroUsize::new(1).unwrap(),
                    max_objects_in_set: std::num::NonZeroUsize::new(1).unwrap(),
                },
                states,
            )),
            targets,
            crate::sync::mail_set::BulkDispatch::new(
                bifrost_types::BulkStop::default(),
                Arc::default(),
            ),
            FlagOp::Add(bifrost_types::FlagSet::from(["$seen".to_string()])),
        );

        match stream.next().await {
            Some(bifrost_types::SyncEvent::Batch(batch)) => match &batch.items[..] {
                [
                    bifrost_types::BulkMutationOutcome::Outcome(
                        bifrost_types::ItemOutcome::Succeeded(success),
                    ),
                ] => {
                    assert_eq!(success.item.0, foreign_id.0);
                }
                other => panic!("expected a successful foreign mutation, got {other:?}"),
            },
            other => panic!("expected the foreign mutation batch, got {other:?}"),
        }
        assert!(matches!(
            stream.next().await,
            Some(bifrost_types::SyncEvent::Done(None))
        ));

        let requests = requests(&client);
        assert_eq!(requests.len(), 1);
        let call = &requests[0]["methodCalls"][0];
        assert_eq!(call[0], "Email/set");
        assert_eq!(call[1]["accountId"], "shared");
        assert!(call[1].get("ifInState").is_none());
        assert_eq!(call[1]["update"]["M9"]["keywords/$seen"], true);
        assert!(call[1]["update"].get(&foreign_id.0).is_none());
    }

    /// A thread target is expanded by a `Thread/get` before the mutation
    /// runs. When that lookup comes back empty the failure still belongs
    /// to the operation the caller asked for - the expansion is an
    /// implementation detail, and reporting `HydrateThread` hands the sync
    /// engine an operation it never issued (and the recovery derived for
    /// it).
    #[tokio::test]
    async fn a_missing_thread_fails_under_the_mutation_operation_not_hydration() {
        let client = scripted_client([method_reply(vec![json!([
            "Thread/get",
            {"accountId": "primary", "state": "t-1", "list": [], "notFound": ["T9"]},
            "s0"
        ])])]);
        let primary = JmapMailAccount::new(client.clone(), JmapAccountId::new("primary"));

        let error = crate::sync::pim::set_keyword(
            crate::sync::registry::Slot::from_test(
                primary.clone(),
                state_map(&[("primary", "primary-state")]),
            ),
            MutationTarget::Thread(bifrost_types::ThreadId("T9".to_string())),
            "$seen".into(),
            true,
        )
        .await
        .expect_err("a thread the server does not know cannot be expanded");

        assert_eq!(
            error.operation(),
            Some(bifrost_types::AccountOperation::SetKeyword)
        );
    }

    #[tokio::test]
    async fn foreign_single_message_keyword_uses_native_id_on_its_selected_account() {
        let client = scripted_client([email_set_reply(
            "shared",
            "shared-state",
            "shared-next",
            "M9",
        )]);
        let shared = JmapMailAccount::new(client.clone(), JmapAccountId::new("shared"));
        let foreign_id = ObjectId(foreign::encode_object("shared", "M9"));
        let states = crate::sync::state_cache::seeded(HashMap::from([(
            "shared".to_string(),
            Some("shared-state".into()),
        )]));

        crate::sync::pim::set_keyword(
            crate::sync::registry::Slot::from_test(shared.clone(), Arc::clone(&states)),
            MutationTarget::Message(foreign_id.clone()),
            "$seen".into(),
            true,
        )
        .await
        .expect("foreign keyword mutation succeeds");

        let requests = requests(&client);
        assert_eq!(requests.len(), 1);
        let call = &requests[0]["methodCalls"][0];
        assert_eq!(call[0], "Email/set");
        assert_eq!(call[1]["accountId"], "shared");
        assert!(call[1].get("ifInState").is_none());
        assert_eq!(call[1]["update"]["M9"]["keywords/$seen"], true);
        assert!(call[1]["update"].get(&foreign_id.0).is_none());
    }

    /// The outcome this pins is the one that SUCCEEDS.
    ///
    /// JMAP ids are account-scoped, so a bare primary mailbox id addressed to
    /// a shared account does not 404 - it resolves to whatever mailbox that
    /// account happens to hold under the same id. The second armed reply is
    /// exactly that server: a shared account with its own "inbox",
    /// acknowledging the update of M9. So if the foreign target's move is
    /// allowed on the wire, the caller is told the move APPLIED while the
    /// message was filed into a container it never named. The primary
    /// sibling is here to pin the other half: one inexpressible target must
    /// not take an expressible one down with it.
    #[tokio::test]
    async fn a_foreign_move_into_a_primary_mailbox_id_never_reaches_the_shared_account() {
        let client = scripted_client([
            eligibility_reply("primary", "primary-state", "m1"),
            email_set_reply("primary", "primary-state", "primary-next", "m1"),
            // Only reachable if the defect is present, and then it is the
            // wrong-container success the fix exists to prevent.
            email_set_reply("shared", "shared-state", "shared-next", "M9"),
        ]);
        let primary = client
            .primary_account::<capability::Mail>()
            .expect("primary mail account");
        let shared = JmapMailAccount::new(client.clone(), JmapAccountId::new("shared"));
        let foreign_id = ObjectId(foreign::encode_object("shared", "M9"));
        let states = state_map(&[("primary", "primary-state"), ("shared", "shared-state")]);
        let targets = Box::pin(futures::stream::iter([
            ObjectId(foreign::encode_object("primary", "m1")),
            foreign_id.clone(),
        ]));

        let mut stream = crate::sync::mutation::move_to(
            std::sync::Arc::new(crate::sync::registry::Registry::from_test_states(
                primary,
                Arc::new(HashMap::from([("shared".into(), shared)])),
                super::capabilities::ObjectLimits {
                    max_objects_in_get: std::num::NonZeroUsize::new(1).unwrap(),
                    max_objects_in_set: std::num::NonZeroUsize::new(1).unwrap(),
                },
                states,
            )),
            targets,
            crate::sync::mail_set::BulkDispatch::new(
                bifrost_types::BulkStop::default(),
                Arc::default(),
            ),
            MembershipScope::Mailbox(bifrost_types::MailboxId(
                foreign::encode_foreign("primary", "inbox").0,
            )),
        );

        match stream.next().await {
            Some(bifrost_types::SyncEvent::Batch(batch)) => match &batch.items[..] {
                [
                    bifrost_types::BulkMutationOutcome::Outcome(
                        bifrost_types::ItemOutcome::Succeeded(success),
                    ),
                ] => {
                    assert_eq!(success.item.0, foreign::encode_object("primary", "m1"));
                }
                other => panic!("expected the primary move to apply, got {other:?}"),
            },
            other => panic!("expected the primary move batch, got {other:?}"),
        }
        // The cross-account target fails locally, on the item lane, so its
        // expressible sibling is not taken down with it.
        match stream.next().await {
            Some(bifrost_types::SyncEvent::Batch(batch)) => match &batch.items[..] {
                [
                    bifrost_types::BulkMutationOutcome::Outcome(
                        bifrost_types::ItemOutcome::Failed(failure),
                    ),
                ] => {
                    assert_eq!(failure.item.0, foreign_id.0);
                    assert_eq!(
                        failure.error.kind(),
                        &bifrost_types::AccountErrorKind::Request(
                            bifrost_types::RequestErrorKind::Malformed
                        )
                    );
                }
                other => panic!("expected the cross-account move to fail, got {other:?}"),
            },
            other => panic!("expected the rejection batch, got {other:?}"),
        }
        assert!(matches!(
            stream.next().await,
            Some(bifrost_types::SyncEvent::Done(None))
        ));

        let requests = requests(&client);
        assert_eq!(
            requests.len(),
            2,
            "only the primary target is expressible; nothing may be sent for the foreign one"
        );
        let call = &requests[1]["methodCalls"][0];
        assert_eq!(call[1]["accountId"], "primary");
        assert_eq!(
            call[1]["update"]["m1"]["mailboxIds"],
            json!({"inbox": true})
        );
        for request in &requests {
            assert_ne!(
                request["methodCalls"][0][1]["accountId"], "shared",
                "a primary mailbox id must never be resolved in a shared account's namespace"
            );
        }
    }

    /// The same-owner move is still expressible and still strips both
    /// qualifications, so the rejection above is a routing check and not a
    /// blanket refusal of foreign moves.
    #[tokio::test]
    async fn a_foreign_move_into_that_accounts_own_mailbox_uses_native_ids() {
        let client = scripted_client([
            eligibility_reply("shared", "shared-state", "M9"),
            email_set_reply("shared", "shared-state", "shared-next", "M9"),
        ]);
        let primary = client
            .primary_account::<capability::Mail>()
            .expect("primary mail account");
        let shared = JmapMailAccount::new(client.clone(), JmapAccountId::new("shared"));
        let foreign_id = ObjectId(foreign::encode_object("shared", "M9"));
        let destination = foreign::encode_foreign("shared", "mbx-2");
        let states = state_map(&[("shared", "shared-state")]);
        let targets = Box::pin(futures::stream::iter([foreign_id.clone()]));

        let mut stream = crate::sync::mutation::move_to(
            std::sync::Arc::new(crate::sync::registry::Registry::from_test_states(
                primary,
                Arc::new(HashMap::from([("shared".into(), shared)])),
                super::capabilities::ObjectLimits {
                    max_objects_in_get: std::num::NonZeroUsize::new(1).unwrap(),
                    max_objects_in_set: std::num::NonZeroUsize::new(1).unwrap(),
                },
                states,
            )),
            targets,
            crate::sync::mail_set::BulkDispatch::new(
                bifrost_types::BulkStop::default(),
                Arc::default(),
            ),
            MembershipScope::Mailbox(bifrost_types::MailboxId(destination.0)),
        );

        match stream.next().await {
            Some(bifrost_types::SyncEvent::Batch(batch)) => match &batch.items[..] {
                [
                    bifrost_types::BulkMutationOutcome::Outcome(
                        bifrost_types::ItemOutcome::Succeeded(success),
                    ),
                ] => {
                    assert_eq!(success.item.0, foreign_id.0);
                }
                other => panic!("expected the foreign move to apply, got {other:?}"),
            },
            other => panic!("expected the foreign move batch, got {other:?}"),
        }

        let requests = requests(&client);
        assert_eq!(requests.len(), 2);
        let call = &requests[1]["methodCalls"][0];
        assert_eq!(call[1]["accountId"], "shared");
        assert_eq!(call[1]["ifInState"], "shared-state");
        assert_eq!(
            call[1]["update"]["M9"]["mailboxIds"],
            json!({"mbx-2": true})
        );
    }

    /// Single-item container membership has the same silent-wrong-container
    /// exposure as the bulk lane: the target selects the account, the
    /// container id is taken as given, and both resolve inside that one
    /// account. The armed reply is what a shared server holding its own
    /// "inbox" would answer, so under the defect this call returns `Ok`.
    #[tokio::test]
    async fn a_foreign_message_cannot_be_filed_into_a_primary_container_id() {
        let client = scripted_client([email_set_reply(
            "shared",
            "shared-state",
            "shared-next",
            "M9",
        )]);
        let shared = JmapMailAccount::new(client.clone(), JmapAccountId::new("shared"));
        let foreign_id = ObjectId(foreign::encode_object("shared", "M9"));
        let states = state_map(&[("shared", "shared-state")]);

        let error = crate::sync::pim::add_to_container(
            crate::sync::registry::Slot::from_test(shared.clone(), Arc::clone(&states)),
            MutationTarget::Message(foreign_id),
            ContainerId(foreign::encode_foreign("primary", "inbox").0),
        )
        .await
        .expect_err("a primary container id is not addressable in a shared account");

        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
        );
        assert!(
            requests(&client).is_empty(),
            "the rejection has to happen before the Email/set is sent"
        );
    }

    /// A short batch for a quiet owner must not wait for the whole input to
    /// end. `shared` contributes one target and then goes silent; the fix
    /// flushes it once a full batch worth of other input has gone by, so its
    /// request precedes the busy owner's rather than trailing everything.
    #[tokio::test]
    async fn a_partial_batch_for_one_owner_flushes_before_the_input_ends() {
        let client = scripted_client([
            email_set_reply("shared", "shared-state", "shared-next", "M9"),
            email_set_reply_ids("primary", "primary-state", "primary-b", &["m1", "m2"]),
            email_set_reply_ids("primary", "primary-b", "primary-c", &["m3"]),
        ]);
        let primary = client
            .primary_account::<capability::Mail>()
            .expect("primary mail account");
        let shared = JmapMailAccount::new(client.clone(), JmapAccountId::new("shared"));
        let states = state_map(&[("primary", "primary-state"), ("shared", "shared-state")]);
        let targets = Box::pin(futures::stream::iter([
            ObjectId(foreign::encode_object("shared", "M9")),
            ObjectId(foreign::encode_object("primary", "m1")),
            ObjectId(foreign::encode_object("primary", "m2")),
            ObjectId(foreign::encode_object("primary", "m3")),
        ]));

        let mut stream = crate::sync::mutation::set_flags(
            std::sync::Arc::new(crate::sync::registry::Registry::from_test_states(
                primary,
                Arc::new(HashMap::from([("shared".into(), shared)])),
                super::capabilities::ObjectLimits {
                    max_objects_in_get: std::num::NonZeroUsize::new(1).unwrap(),
                    max_objects_in_set: std::num::NonZeroUsize::new(2).unwrap(),
                },
                states,
            )),
            targets,
            crate::sync::mail_set::BulkDispatch::new(
                bifrost_types::BulkStop::default(),
                Arc::default(),
            ),
            FlagOp::Add(bifrost_types::FlagSet::from(["$seen".to_string()])),
        );
        while let Some(event) = stream.next().await {
            assert!(
                !matches!(event, bifrost_types::SyncEvent::Terminated(_)),
                "the mutation stream must not terminate: {event:?}"
            );
        }

        let requests = requests(&client);
        let accounts: Vec<Value> = requests
            .iter()
            .map(|request| request["methodCalls"][0][1]["accountId"].clone())
            .collect();
        assert_eq!(
            accounts,
            vec![json!("shared"), json!("primary"), json!("primary")],
            "the quiet owner's short batch must not be held until end of input"
        );
    }

    /// An armed script is closed: the first unplanned request panics with its
    /// ordinal rather than being answered, so no error-tolerant code path can
    /// swallow it.
    #[tokio::test]
    #[should_panic(expected = "scripted JMAP server exhausted at API request #2")]
    async fn armed_open_script_fails_at_the_unexpected_request() {
        let client = scripted_client([open_reply("primary", "p")]);
        let primary = client
            .primary_account::<capability::Mail>()
            .expect("primary mail account");

        seed_account_state(&primary)
            .await
            .expect("first scripted request");
        let _ = seed_account_state(&primary).await;
    }

    /// `maxCallsInRequest` is a hard limit. RFC 8620 §2 recommends
    /// servers allow at least 16, but a client that treats the
    /// recommendation as a floor hands a conservative server a batch it
    /// rejects wholesale - which fails a primary open and silently drops
    /// every foreign account.
    #[tokio::test]
    async fn a_session_that_forbids_two_calls_gets_one_request_per_probe() {
        let client = scripted_client_with_session(
            session_with_limits(1, 100_000),
            serial_open_replies("primary", "p"),
        );
        let primary = client
            .primary_account::<capability::Mail>()
            .expect("primary mail account");

        let seed = seed_account_state(&primary).await.expect("serial seed");

        assert_eq!(seed.0, "email-p");
        assert_eq!(seed.1, "mailbox-p");
        let requests = requests(&client);
        assert_eq!(requests.len(), 2, "one request per probe");
        for request in &requests {
            assert_eq!(request["methodCalls"].as_array().map(Vec::len), Some(1));
        }
        assert_eq!(requests[0]["methodCalls"][0][0], "Email/get");
        assert_eq!(requests[1]["methodCalls"][0][0], "Mailbox/get");
    }

    /// A session document with no `urn:ietf:params:jmap:core` capability
    /// block at all.
    fn session_without_core_capability() -> Session {
        serde_json::from_value(json!({
            "capabilities": {"urn:ietf:params:jmap:mail": {}},
            "accounts": {
                "primary": {"name": "Primary", "isPersonal": true, "isReadOnly": false, "accountCapabilities": {"urn:ietf:params:jmap:mail": {}}}
            },
            "primaryAccounts": {"urn:ietf:params:jmap:mail": "primary"},
            "username": "user@example.test",
            "apiUrl": "https://example.test/jmap/api",
            "downloadUrl": "https://example.test/download/{accountId}/{blobId}/{name}/{type}",
            "uploadUrl": "https://example.test/upload/{accountId}",
            "eventSourceUrl": "https://example.test/eventsource",
            "state": "session-1"
        }))
        .expect("test session parses")
    }

    /// An absent core capability advertises no call limit, so the probes
    /// must still go out - serially, since nothing licenses batching.
    /// The request builder must NOT read "no advertised limit" as "the
    /// limit is zero": a zero enforced here would fail every probe as a
    /// client bug, so any caller probing such a session would see
    /// `Request(Malformed)` / `ClientBug` instead of the
    /// `SyncState(CapabilityChanged)` / `RestartAccount` that tells the
    /// engine to reopen. (`open` itself no longer probes at all here -
    /// `validate_and_seed` refuses this session first - but the builder's
    /// reading of an absent limit is a separate contract, and the other
    /// probing callers still depend on it.)
    #[tokio::test]
    async fn an_absent_core_capability_still_probes_and_classifies_as_a_capability_change() {
        let client = scripted_client_with_session(
            session_without_core_capability(),
            serial_open_replies("primary", "p"),
        );
        let primary = client
            .primary_account::<capability::Mail>()
            .expect("primary mail account");

        let seed = seed_account_state(&primary)
            .await
            .expect("probes must not be refused for want of an advertised limit");

        assert_eq!(seed.0, "email-p");
        assert_eq!(requests(&client).len(), 2, "one per probe");

        let error = crate::sync::capabilities::build(
            &client.session(),
            crate::sync::capabilities::PimSupport {
                attachment_upload: true,
                submission: false,
                max_delayed_send: 0,
                foreign_submission: false,
                vacation: false,
                quota: false,
                sieve: false,
                contacts: false,
                calendar: false,
                shared_contacts: false,
                shared_calendar: false,
            },
        )
        .expect_err("a session with no core capability is refused");
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::SyncState(
                bifrost_types::SyncStateErrorKind::CapabilityChanged
            )
        );
    }

    /// `maxCallsInRequest: 0` is an advertised limit that is not usable.
    /// It is a `Protocol(ContractViolation)` decided by the session
    /// validation, and enforcing it in the request builder would preempt
    /// that ruling with `Request(Malformed)` / `ClientBug` raised from the
    /// probe. (`open` refuses this session before probing; the builder's
    /// behaviour is pinned here for every other probing caller.)
    #[tokio::test]
    async fn a_zero_call_limit_still_probes_and_classifies_as_a_contract_violation() {
        let client = scripted_client_with_session(
            session_with_limits(0, 100_000),
            serial_open_replies("primary", "p"),
        );
        let primary = client
            .primary_account::<capability::Mail>()
            .expect("primary mail account");

        let seed = seed_account_state(&primary)
            .await
            .expect("a zero limit must not brick the probe");

        assert_eq!(seed.1, "mailbox-p");
        assert_eq!(requests(&client).len(), 2, "one per probe");

        let error = crate::sync::capabilities::build(
            &client.session(),
            crate::sync::capabilities::PimSupport {
                attachment_upload: true,
                submission: false,
                max_delayed_send: 0,
                foreign_submission: false,
                vacation: false,
                quota: false,
                sieve: false,
                contacts: false,
                calendar: false,
                shared_contacts: false,
                shared_calendar: false,
            },
        )
        .expect_err("a zero-valued core limit is refused");
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Protocol(
                bifrost_types::ProtocolErrorKind::ContractViolation
            )
        );
    }

    /// `maxSizeRequest` is the other hard limit, and it can fall between
    /// the individual probes and their batch - so the call-count check
    /// alone is not enough.
    #[tokio::test]
    async fn a_size_limit_between_one_probe_and_the_batch_gets_one_request_per_probe() {
        // Big enough for either single probe, too small for both.
        let one_probe = {
            let client = scripted_client([open_reply("primary", "p")]);
            let primary = client
                .primary_account::<capability::Mail>()
                .expect("primary mail account");
            // The advertised size limit is now enforced at send, so the limit
            // must hold the LARGER of the two single probes.
            let (email, mailboxes) = open_probe_methods();
            let mut email_request = primary.build();
            email_request.call(email).expect("probe encodes");
            let mut mailbox_request = primary.build();
            mailbox_request.call(mailboxes).expect("probe encodes");
            email_request
                .encoded_len()
                .expect("probe encodes")
                .max(mailbox_request.encoded_len().expect("probe encodes"))
        };
        let client = scripted_client_with_session(
            session_with_limits(16, one_probe),
            serial_open_replies("primary", "p"),
        );
        let primary = client
            .primary_account::<capability::Mail>()
            .expect("primary mail account");

        let seed = seed_account_state(&primary).await.expect("serial seed");

        assert_eq!(seed.0, "email-p");
        let requests = requests(&client);
        assert_eq!(requests.len(), 2, "one request per probe");
    }

    /// A 429 never reaches a caller as `bifrost_net::Error::Status`:
    /// bifrost-net retries it and surfaces `RateLimited` with the final
    /// response preserved. The JMAP boundary has to lift the problem
    /// document back out of that evidence, or the provider's own
    /// explanation of the throttle is lost.
    #[tokio::test]
    async fn a_429_arrives_as_rate_limited_with_its_problem_document() {
        let client = scripted_client([ScriptedReply::status(
            reqwest::StatusCode::TOO_MANY_REQUESTS,
            Bytes::from_static(
                br#"{"type":"urn:ietf:params:jmap:error:limit","limit":"concurrentRequests"}"#,
            ),
        )
        .header("retry-after", "120")]);
        let primary = client
            .primary_account::<capability::Mail>()
            .expect("primary mail account");

        let error = seed_account_state(&primary)
            .await
            .expect_err("429 is a typed error, never a JMAP response");

        let crate::Error::Problem {
            transport: Some(transport),
            ..
        } = error
        else {
            panic!("a 429 carrying a problem document is a Problem error");
        };
        assert!(
            matches!(
                transport.net(),
                Some(bifrost_net::Error::RateLimited { final_response }) if final_response.retry_after.is_some()
            ),
            "production never produces Error::Status for a 429"
        );
    }

    /// A retryable 5xx is `RetryBudgetExhausted`, not `Status`, for the
    /// same reason.
    #[tokio::test]
    async fn a_5xx_arrives_as_retry_budget_exhausted() {
        let client = scripted_client([ScriptedReply::status(
            reqwest::StatusCode::SERVICE_UNAVAILABLE,
            Bytes::from_static(br#"{"type":"about:blank","status":503}"#),
        )]);
        let primary = client
            .primary_account::<capability::Mail>()
            .expect("primary mail account");

        let error = seed_account_state(&primary)
            .await
            .expect_err("503 is a typed error, never a JMAP response");

        let crate::Error::Problem {
            transport: Some(transport),
            ..
        } = error
        else {
            panic!("a 503 carrying a problem document is a Problem error");
        };
        assert!(
            matches!(
                transport.net(),
                Some(bifrost_net::Error::RetryBudgetExhausted { .. })
            ),
            "production never produces Error::Status for a 5xx"
        );
    }

    /// A status the retry policy does not cover is the one shape that
    /// really is `Error::Status`.
    #[tokio::test]
    async fn a_non_retryable_4xx_arrives_as_a_status_error() {
        let client = scripted_client([ScriptedReply::status(
            reqwest::StatusCode::BAD_REQUEST,
            Bytes::from_static(br#"{"type":"urn:ietf:params:jmap:error:notRequest"}"#),
        )]);
        let primary = client
            .primary_account::<capability::Mail>()
            .expect("primary mail account");

        let error = seed_account_state(&primary)
            .await
            .expect_err("400 is a typed error, never a JMAP response");

        let crate::Error::Problem {
            transport: Some(transport),
            ..
        } = error
        else {
            panic!("a 400 carrying a problem document is a Problem error");
        };
        assert!(matches!(
            transport.net(),
            Some(bifrost_net::Error::Status {
                code: reqwest::StatusCode::BAD_REQUEST,
                ..
            })
        ));
    }

    #[tokio::test]
    async fn scripted_typed_error_reaches_the_sync_request_unchanged() {
        let client = scripted_client([ScriptedReply::error(bifrost_net::Error::Network {
            message: "scripted connection reset".into(),
            transmission_state: bifrost_types::TransmissionState::InFlight,
            source: None,
        })]);
        let primary = client
            .primary_account::<capability::Mail>()
            .expect("primary mail account");

        let error = seed_account_state(&primary)
            .await
            .expect_err("scripted transport error");
        assert!(matches!(error, crate::Error::Transport(_)));
    }

    #[tokio::test]
    async fn a_revoked_foreign_share_becomes_a_terminal_named_skip() {
        let client = scripted_client([method_error("shared", "forbidden")]);
        let shared = JmapMailAccount::new(client, JmapAccountId::new("shared"));

        let Err(skip) = seed_foreign_account_or_skip("shared", &shared).await else {
            panic!("a forbidden foreign probe must become a skip, not a seed");
        };

        assert!(
            matches!(&skip.scope, bifrost_types::ErrorScope::Owner { id } if id.0 == "shared"),
            "the skip names the degraded foreign account: {:?}",
            skip.scope
        );
        assert!(
            matches!(
                skip.error.recovery(),
                bifrost_types::RecoveryClass::NoPermission { .. }
            ),
            "a revoked grant classifies terminal NoPermission: {:?}",
            skip.error.recovery()
        );
    }

    #[tokio::test]
    async fn a_retry_exhausted_foreign_probe_becomes_a_retryable_skip() {
        let client = scripted_client([ScriptedReply::status(
            reqwest::StatusCode::SERVICE_UNAVAILABLE,
            Bytes::from_static(br#"{"type":"about:blank","status":503}"#),
        )]);
        let shared = JmapMailAccount::new(client, JmapAccountId::new("shared"));

        let Err(skip) = seed_foreign_account_or_skip("shared", &shared).await else {
            panic!("a transient foreign probe must not erase the share silently");
        };

        assert!(
            matches!(&skip.scope, bifrost_types::ErrorScope::Owner { id } if id.0 == "shared"),
            "the skip names the degraded foreign account: {:?}",
            skip.scope
        );
        assert!(
            skip.error.recovery().is_retryable(),
            "retry exhaustion from bifrost-net stays retryable on the skip \
             lane, so a consumer knows a reopen can heal it"
        );
    }

    #[test]
    fn configured_email_uses_basic_email_username_only() {
        let basic = JmapCredentials::Basic {
            username: "Ada@Example.Test".to_string(),
            password: "secret".into(),
        };
        assert_eq!(basic.configured_email(), Some("Ada@Example.Test"));

        let non_email = JmapCredentials::Basic {
            username: "ada".to_string(),
            password: "secret".into(),
        };
        assert_eq!(non_email.configured_email(), None);

        let bearer = JmapCredentials::bearer("token");
        assert_eq!(bearer.configured_email(), None);
    }

    #[tokio::test]
    async fn bearer_source_threads_token_source() {
        use crate::client::Authorization;
        use bifrost_net::AccessToken;

        let source = StaticTokenSource::new("old-token", None);
        let creds = JmapCredentials::bearer_source(Arc::new(source.clone()));
        // The shared source threads through to the client credential and
        // the account-net token source unchanged.
        let client_creds = creds.into_client_credentials();
        let authorization = Authorization::from_credentials_for_test(client_creds);
        let threaded = authorization.account_token_source();
        assert_eq!(
            threaded
                .current()
                .await
                .expect("static source infallible")
                .as_str(),
            "old-token"
        );
        // A token rotated on the original source is visible through the
        // threaded source with no reopen.
        source.set(AccessToken::new("new-token", None));
        assert_eq!(
            threaded
                .current()
                .await
                .expect("static source infallible")
                .as_str(),
            "new-token"
        );
    }

    #[test]
    fn push_email_alias_normalizes_and_deduplicates() {
        let mut emails = Vec::new();

        push_email_alias(&mut emails, "Ada@Example.Test");
        push_email_alias(&mut emails, "ada@example.test");
        push_email_alias(&mut emails, "Ada@Example.Test");
        push_email_alias(&mut emails, "not-an-email");
        push_email_alias(&mut emails, "user@");
        push_email_alias(&mut emails, " bob@example.test ");

        // Each spelling is kept as found: it may become an on-behalf-of
        // Sender, and local-part case is the receiving host's to judge.
        assert_eq!(
            emails,
            vec!["Ada@Example.Test", "ada@example.test", "bob@example.test"]
        );
    }

    // ---------------------------------------------------------------
    // Foreign thread-id qualification (nc-7).
    //
    // A foreign thread id is owner-qualified in the object namespace, the
    // same way its account's `Email` ids and `blobId`s already were. Every
    // thread-keyed door decodes that qualification and runs its
    // accountId-scoped `Thread/get` - plus the mutation that follows -
    // against the OWNING account. The doubles below arrange the loud
    // failure deliberately: the primary handle is always supplied
    // alongside the share, and every assertion names the accountId that
    // actually went on the wire, so a fallback to the primary shows up as
    // a failed assertion rather than a quietly passing test.
    // ---------------------------------------------------------------

    fn thread_get_reply(account_id: &str, thread_id: &str, email_ids: &[&str]) -> ScriptedReply {
        method_reply(vec![json!([
            "Thread/get",
            {"accountId": account_id, "state": "t-1", "list": [
                {"id": thread_id, "emailIds": email_ids}
            ], "notFound": []},
            "s0"
        ])])
    }

    /// One hydrated message inside a thread: enough properties for
    /// `email_to_message` to fill the id, thread id, and containers.
    fn thread_email_get_reply(account_id: &str, id: &str, thread_id: &str) -> ScriptedReply {
        method_reply(vec![json!([
            "Email/get",
            {"accountId": account_id, "state": "email-1", "list": [
                {"id": id, "threadId": thread_id, "blobId": "B1", "size": 10,
                 "mailboxIds": {"inbox": true}, "keywords": {}}
            ], "notFound": []},
            "s0"
        ])])
    }

    fn foreign_thread(account_id: &str, native: &str) -> bifrost_types::ThreadId {
        bifrost_types::ThreadId(foreign::encode_object(account_id, native))
    }

    fn foreign_map(
        account_id: &str,
        account: JmapMailAccount,
    ) -> Arc<HashMap<crate::core::id::AccountId, JmapMailAccount>> {
        Arc::new(HashMap::from([(account_id.into(), account)]))
    }

    /// A stale (v1) cursor must be refused at the `changes_stream` DOOR,
    /// not merely inside the cursor decoder: the door is what the engine
    /// calls, and what it yields is what drives the recovery. The v1
    /// encoding minted foreign thread ids bare, so resuming one would skip
    /// the inventory pass that re-mints them - reseeding is the migration.
    #[tokio::test]
    async fn a_v1_cursor_is_refused_at_the_changes_door_before_any_request() {
        // No replies armed: reaching the wire at all is a failure.
        let client = scripted_client([]);
        let primary = client
            .primary_account::<capability::Mail>()
            .expect("primary mail account");
        let scope = CursorScope::Type(ObjectType::Email);
        let mut cursor =
            state::cursor_for_scope(scope.clone(), "primary", "s1").expect("scope encodes");
        cursor.server_state.envelope_version = bifrost_types::PayloadVersion::new(1);

        let mut stream = crate::sync::changes::stream(
            {
                let mut slot = crate::sync::registry::Slot::from_test(
                    primary,
                    state_map(&[("primary", "s1")]),
                );
                slot.limits = super::capabilities::ObjectLimits {
                    max_objects_in_get: std::num::NonZeroUsize::new(4).unwrap(),
                    max_objects_in_set: std::num::NonZeroUsize::new(4).unwrap(),
                };
                slot
            },
            cursor,
        );

        match stream.next().await {
            Some(bifrost_types::SyncEvent::Terminated(err)) => {
                assert_eq!(
                    err.kind(),
                    &bifrost_types::AccountErrorKind::SyncState(
                        bifrost_types::SyncStateErrorKind::SchemaIncompatible
                    )
                );
                // The directive is the point: the engine drops every
                // durable cursor and re-establishes through inventory,
                // which re-mints the ids under the new encoding.
                assert_eq!(
                    err.recovery(),
                    &bifrost_types::RecoveryClass::Engine(
                        bifrost_types::EngineDirective::SchemaIncompatible
                    )
                );
            }
            other => panic!("expected a schema-incompatible termination, got {other:?}"),
        }
        assert!(
            requests(&client).is_empty(),
            "a stale cursor must not reach Email/changes at all"
        );
    }

    /// A mis-keyed cursor row - wrong protocol tag, or a payload whose
    /// scope disagrees with the `ChangeCursor` it rode in on - is a
    /// consumer/store bug, not schema drift. It must classify
    /// `CursorInvalid` and derive `Engine(RestartScope(scope))`: heal the
    /// one bogus row, not the account-wide schema clear that now also
    /// drops every backfill checkpoint and forces a full re-hydration.
    #[tokio::test]
    async fn a_mis_keyed_cursor_restarts_its_scope_instead_of_reseeding_the_account() {
        let limits = super::capabilities::ObjectLimits {
            max_objects_in_get: std::num::NonZeroUsize::new(4).unwrap(),
            max_objects_in_set: std::num::NonZeroUsize::new(4).unwrap(),
        };
        let scope = CursorScope::Type(ObjectType::Email);

        // Wrong protocol tag on the envelope.
        let mut foreign_protocol =
            state::cursor_for_scope(scope.clone(), "primary", "s1").expect("scope encodes");
        foreign_protocol.server_state.protocol = bifrost_types::ProtocolKind::Gmail;

        // Payload scope disagreeing with the ChangeCursor scope.
        let mut scope_mismatch =
            state::cursor_for_scope(CursorScope::Type(ObjectType::Mailbox), "primary", "s1")
                .expect("scope encodes");
        scope_mismatch.scope = scope.clone();

        // A foreign protocol tag is unreadable state (schema incompatible);
        // only a readable cursor filed under the wrong scope restarts that scope.
        for (wrong_protocol, cursor) in [(true, foreign_protocol), (false, scope_mismatch)] {
            // No replies armed: reaching the wire at all is a failure.
            let client = scripted_client([]);
            let primary = client
                .primary_account::<capability::Mail>()
                .expect("primary mail account");
            let mut stream = crate::sync::changes::stream(
                {
                    let mut slot = crate::sync::registry::Slot::from_test(
                        primary,
                        state_map(&[("primary", "s1")]),
                    );
                    slot.limits = limits;
                    slot
                },
                cursor,
            );
            match stream.next().await {
                Some(bifrost_types::SyncEvent::Terminated(err)) => {
                    assert_eq!(
                        err.kind(),
                        &bifrost_types::AccountErrorKind::SyncState(if wrong_protocol {
                            bifrost_types::SyncStateErrorKind::SchemaIncompatible
                        } else {
                            bifrost_types::SyncStateErrorKind::CursorInvalid
                        })
                    );
                    assert_eq!(
                        err.recovery(),
                        &bifrost_types::RecoveryClass::Engine(if wrong_protocol {
                            bifrost_types::EngineDirective::SchemaIncompatible
                        } else {
                            bifrost_types::EngineDirective::RestartScope(scope.clone())
                        })
                    );
                }
                other => panic!("expected a cursor-invalid termination, got {other:?}"),
            }
            assert!(
                requests(&client).is_empty(),
                "a mis-keyed cursor must not reach Email/changes at all"
            );
        }
    }

    #[tokio::test]
    async fn a_foreign_thread_hydration_runs_in_the_share_and_requalifies_its_members() {
        let client = scripted_client([
            thread_get_reply("shared", "T9", &["M9"]),
            thread_email_get_reply("shared", "M9", "T9"),
        ]);
        let primary = client
            .primary_account::<capability::Mail>()
            .expect("primary mail account");
        let shared = JmapMailAccount::new(client.clone(), JmapAccountId::new("shared"));
        let thread = foreign_thread("shared", "T9");

        let hydration = crate::sync::pim::thread_hydrate(
            std::sync::Arc::new(crate::sync::registry::Registry::from_test(
                primary,
                foreign_map("shared", shared),
            )),
            thread.clone(),
        )
        .await
        .expect("the share answers its own thread");

        // The hydration echoes the caller's id verbatim, so a round trip
        // through this door is byte-stable.
        assert_eq!(hydration.id, thread);
        let message = match &hydration.messages[..] {
            [message] => message,
            other => panic!("expected the one thread member, got {other:?}"),
        };
        // Every member id comes back in the share's namespace so the
        // consumer's follow-on blob read / container join / per-message
        // mutation stays in the same account.
        assert_eq!(message.id.0, foreign::encode_object("shared", "M9"));
        assert_eq!(
            message.thread_id.as_ref().map(|id| id.0.as_str()),
            Some(foreign::encode_object("shared", "T9").as_str())
        );
        assert_eq!(
            message.memberships,
            vec![
                bifrost_types::MembershipScope::Folder(foreign::encode_foreign("shared", "inbox")),
                bifrost_types::MembershipScope::Owner(bifrost_types::PrincipalId("shared".into())),
            ]
        );

        let requests = requests(&client);
        assert_eq!(requests.len(), 2);
        let thread_get = &requests[0]["methodCalls"][0];
        assert_eq!(thread_get[0], "Thread/get");
        assert_eq!(
            thread_get[1]["accountId"], "shared",
            "a foreign thread must never be expanded against the primary account"
        );
        assert_eq!(thread_get[1]["ids"][0], "T9");
        assert_eq!(requests[1]["methodCalls"][0][1]["accountId"], "shared");
    }

    /// A thread id naming the primary hydrates against the primary account,
    /// and its members come back named for it: no owner tag, the personal
    /// `Mailbox` membership spelling, every id qualified.
    #[tokio::test]
    async fn a_primary_thread_id_hydrates_against_the_primary_account() {
        let client = scripted_client([
            thread_get_reply("primary", "T9", &["M9"]),
            thread_email_get_reply("primary", "M9", "T9"),
        ]);
        let primary = client
            .primary_account::<capability::Mail>()
            .expect("primary mail account");
        let shared = JmapMailAccount::new(client.clone(), JmapAccountId::new("shared"));
        let thread = foreign::encode_object("primary", "T9");

        let hydration = crate::sync::pim::thread_hydrate(
            std::sync::Arc::new(crate::sync::registry::Registry::from_test(
                primary,
                foreign_map("shared", shared),
            )),
            bifrost_types::ThreadId(thread.clone()),
        )
        .await
        .expect("the primary answers its own thread");

        assert_eq!(hydration.id.0, thread);
        let message = &hydration.messages[0];
        assert_eq!(message.id.0, foreign::encode_object("primary", "M9"));
        assert_eq!(
            message.thread_id.as_ref().map(|id| id.0.as_str()),
            Some(thread.as_str())
        );
        assert_eq!(
            message.memberships,
            vec![bifrost_types::MembershipScope::Mailbox(
                bifrost_types::MailboxId(foreign::encode_foreign("primary", "inbox").0)
            )]
        );

        let requests = requests(&client);
        assert_eq!(requests[0]["methodCalls"][0][1]["accountId"], "primary");
        assert_eq!(requests[0]["methodCalls"][0][1]["ids"][0], "T9");
    }

    /// BITES the legacy refusal at the thread door: an unqualified thread
    /// id names no account, so even with a same-id thread in the primary
    /// it is answered `NotFound` without a request.
    #[tokio::test]
    async fn an_unqualified_thread_id_is_refused_without_a_request() {
        let client = scripted_client([]);
        let primary = client
            .primary_account::<capability::Mail>()
            .expect("primary mail account");
        let error = crate::sync::pim::thread_hydrate(
            std::sync::Arc::new(crate::sync::registry::Registry::from_test(
                primary,
                Arc::new(HashMap::<crate::core::id::AccountId, JmapMailAccount>::new()),
            )),
            bifrost_types::ThreadId("T9".to_string()),
        )
        .await
        .expect_err("an unqualified thread id names no account");
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::NotFound(bifrost_types::ResourceKind::Thread)
        );
        assert!(requests(&client).is_empty());
    }

    /// `set_keyword` / `set_is_read` / `set_importance` on a thread target
    /// all funnel through `resolve_target` + `send_email_set_with_retry`,
    /// so pinning one pins the expansion contract for all three: the
    /// `Thread/get` carries the NATIVE id inside the share, and the
    /// `Email/set` that follows names the same account.
    #[tokio::test]
    async fn a_foreign_thread_keyword_expands_and_writes_inside_the_share() {
        let client = scripted_client([
            thread_get_reply("shared", "T9", &["M9"]),
            email_set_reply("shared", "shared-state", "shared-next", "M9"),
        ]);
        let shared = JmapMailAccount::new(client.clone(), JmapAccountId::new("shared"));

        crate::sync::pim::set_keyword(
            crate::sync::registry::Slot::from_test(
                shared.clone(),
                state_map(&[("primary", "primary-state"), ("shared", "shared-state")]),
            ),
            MutationTarget::Thread(foreign_thread("shared", "T9")),
            "$seen".into(),
            true,
        )
        .await
        .expect("the share accepts a keyword on its own thread");

        let requests = requests(&client);
        assert_eq!(requests.len(), 2);
        let thread_get = &requests[0]["methodCalls"][0];
        assert_eq!(thread_get[0], "Thread/get");
        assert_eq!(thread_get[1]["accountId"], "shared");
        assert_eq!(
            thread_get[1]["ids"][0], "T9",
            "the qualification is stripped only for the owning account"
        );
        let set = &requests[1]["methodCalls"][0];
        assert_eq!(set[0], "Email/set");
        assert_eq!(set[1]["accountId"], "shared");
        assert!(set[1].get("ifInState").is_none());
        assert_eq!(set[1]["update"]["M9"]["keywords/$seen"], true);
    }

    /// The collision the whole change exists to prevent, pinned at the
    /// wire.
    ///
    /// The account doors refuse a thread id qualified for an account this
    /// session no longer holds before any request. This pins the defense
    /// below them: handed to another account's slot anyway, the id must stay
    /// LITERAL. Stripped to its native id it would be indistinguishable from
    /// that account's own thread id, and its `Thread/get` would happily
    /// resolve an unrelated same-id thread whose messages the mutation
    /// then rewrites. What pins it is the id that actually goes on the
    /// wire: the primary account here HOLDS a thread called `T9` (with
    /// entirely different messages), so if the qualification is ever
    /// stripped on the primary route the recorded `ids[0]` becomes `T9`
    /// and this test fails - loudly - instead of quietly mutating a thread
    /// the caller never named. Only one reply is armed, so a mutation
    /// reaching the wire also fails rather than passing.
    #[tokio::test]
    async fn a_departed_shares_thread_id_can_never_resolve_a_primary_thread() {
        let client = scripted_client([method_reply(vec![json!([
            "Thread/get",
            {"accountId": "primary", "state": "t-1", "list": [],
             "notFound": [foreign::encode_object("revoked", "T9")]},
            "s0"
        ])])]);
        let primary = client
            .primary_account::<capability::Mail>()
            .expect("primary mail account");

        let error = crate::sync::pim::set_keyword(
            crate::sync::registry::Slot::from_test(
                primary.clone(),
                state_map(&[("primary", "primary-state")]),
            ),
            MutationTarget::Thread(foreign_thread("revoked", "T9")),
            "$seen".into(),
            true,
        )
        .await
        .expect_err("an unreachable thread must fail, not hit a same-id primary thread");
        assert_eq!(
            error.operation(),
            Some(bifrost_types::AccountOperation::SetKeyword)
        );

        let requests = requests(&client);
        assert_eq!(
            requests.len(),
            1,
            "the mutation must never be sent: {requests:?}"
        );
        assert_eq!(
            requests[0]["methodCalls"][0][1]["ids"][0],
            foreign::encode_object("revoked", "T9"),
            "the id stays literal on the primary route, so it names no real thread"
        );
    }

    #[tokio::test]
    async fn a_foreign_thread_move_files_into_the_shares_own_mailbox() {
        let client = scripted_client([
            thread_get_reply("shared", "T9", &["M9"]),
            eligibility_reply("shared", "shared-state", "M9"),
            email_set_reply("shared", "shared-state", "shared-next", "M9"),
        ]);
        let shared = JmapMailAccount::new(client.clone(), JmapAccountId::new("shared"));

        crate::sync::pim::move_thread(
            crate::sync::registry::Slot::from_test(
                shared.clone(),
                state_map(&[("shared", "shared-state")]),
            ),
            foreign_thread("shared", "T9"),
            ContainerId(foreign::encode_foreign("shared", "archive").0),
            None,
        )
        .await
        .expect("a share-local move is expressible");

        let requests = requests(&client);
        assert_eq!(requests.len(), 3);
        assert_eq!(requests[0]["methodCalls"][0][1]["accountId"], "shared");
        assert_eq!(requests[0]["methodCalls"][0][1]["ids"][0], "T9");
        let set = &requests[2]["methodCalls"][0];
        assert_eq!(set[1]["accountId"], "shared");
        assert_eq!(
            set[1]["update"]["M9"]["mailboxIds/archive"], true,
            "the container qualification is stripped for the owning account"
        );
    }

    /// A foreign thread paired with a PRIMARY container id is
    /// inexpressible: `Email/set` names one accountId and resolves both
    /// operands inside it, so a bare "archive" addressed to the share
    /// files the thread into whatever mailbox the share holds under that
    /// id, with no error. Before thread ids were qualified this guard
    /// could not fire at all, because a thread always claimed primary
    /// ownership.
    #[tokio::test]
    async fn a_foreign_thread_move_into_a_primary_container_never_reaches_the_wire() {
        let client = scripted_client([
            thread_get_reply("shared", "T9", &["M9"]),
            email_set_reply("shared", "shared-state", "shared-next", "M9"),
        ]);
        let shared = JmapMailAccount::new(client.clone(), JmapAccountId::new("shared"));

        let error = crate::sync::pim::move_thread(
            crate::sync::registry::Slot::from_test(
                shared.clone(),
                state_map(&[("shared", "shared-state")]),
            ),
            foreign_thread("shared", "T9"),
            ContainerId(foreign::encode_foreign("primary", "archive").0),
            None,
        )
        .await
        .expect_err("a cross-account destination is not expressible");
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
        );
        assert!(
            requests(&client).is_empty(),
            "the owner disagreement is caught before anything is sent"
        );
    }

    /// `delete_thread` is the sharp edge: routed to the wrong account it
    /// destroys an unrelated thread's messages. The Trash it resolves must
    /// also be the SHARE's Trash, minted in the share's namespace so the
    /// cross-account guard sees one account rather than a bare id that
    /// reads as primary.
    #[tokio::test]
    async fn a_foreign_thread_delete_resolves_and_trashes_inside_the_share() {
        let client = scripted_client([
            method_reply(vec![json!([
                "Mailbox/get",
                {"accountId": "shared", "state": "mailbox-s", "list": [
                    {"id": "shared-trash", "name": "Trash", "role": "trash"}
                ], "notFound": []},
                "s0"
            ])]),
            thread_get_reply("shared", "T9", &["M9"]),
            eligibility_reply("shared", "shared-state", "M9"),
            email_set_reply("shared", "shared-state", "shared-next", "M9"),
        ]);
        let shared = JmapMailAccount::new(client.clone(), JmapAccountId::new("shared"));

        crate::sync::pim::delete_thread(
            crate::sync::registry::Slot::from_test(
                shared.clone(),
                state_map(&[("shared", "shared-state")]),
            ),
            foreign_thread("shared", "T9"),
            None,
        )
        .await
        .expect("the share trashes its own thread");

        let requests = requests(&client);
        assert_eq!(requests.len(), 4);
        for request in &requests {
            assert_eq!(
                request["methodCalls"][0][1]["accountId"], "shared",
                "every leg of the delete stays in the share: {request}"
            );
        }
        assert_eq!(requests[1]["methodCalls"][0][1]["ids"][0], "T9");
        assert_eq!(
            requests[3]["methodCalls"][0][1]["update"]["M9"]["mailboxIds/shared-trash"],
            true
        );
    }

    /// The DESTRUCTIVE branch of the same door: a foreign thread whose
    /// `current` container already IS the share's Trash must compare
    /// equal against the owner-qualified Trash the delete resolves (one
    /// namespace, not a bare id that reads as primary) and then DESTROY
    /// inside the share - the sharpest consequence a routing regression
    /// has.
    #[tokio::test]
    async fn a_foreign_thread_already_in_the_shares_trash_is_destroyed_in_the_share() {
        let client = scripted_client([
            method_reply(vec![json!([
                "Mailbox/get",
                {"accountId": "shared", "state": "mailbox-s", "list": [
                    {"id": "shared-trash", "name": "Trash", "role": "trash"}
                ], "notFound": []},
                "s0"
            ])])
            .for_account("shared"),
            thread_get_reply("shared", "T9", &["M9"]).for_account("shared"),
            method_reply(vec![json!([
                "Email/get",
                {"accountId": "shared", "state": "membership-state", "list": [
                    {"id": "M9", "keywords": {}, "mailboxIds": {"shared-trash": true}}
                ], "notFound": []},
                "s0"
            ])])
            .for_account("shared"),
            method_reply(vec![json!([
                "Email/set",
                {
                    "accountId": "shared",
                    "oldState": "membership-state",
                    "newState": "shared-next",
                    "destroyed": ["M9"],
                    "notDestroyed": {}
                },
                "s0"
            ])])
            .for_account("shared"),
        ]);
        let shared = JmapMailAccount::new(client.clone(), JmapAccountId::new("shared"));

        crate::sync::pim::delete_thread(
            crate::sync::registry::Slot::from_test(
                shared.clone(),
                state_map(&[("shared", "shared-state")]),
            ),
            foreign_thread("shared", "T9"), // The caller's container id arrives owner-qualified, the way
            // `containers_list` mints it for a share.
            Some(ContainerId(foreign::encode_object(
                "shared",
                "shared-trash",
            ))),
        )
        .await
        .expect("the share destroys its own trashed thread");

        let requests = requests(&client);
        assert_eq!(requests.len(), 4);
        for request in &requests {
            assert_eq!(
                request["methodCalls"][0][1]["accountId"], "shared",
                "every leg of the destroy stays in the share: {request}"
            );
        }
        assert_eq!(requests[1]["methodCalls"][0][1]["ids"][0], "T9");
        assert_eq!(requests[2]["methodCalls"][0][0], "Email/get");
        assert_eq!(requests[2]["methodCalls"][0][1]["ids"][0], "M9");
        let set_args = &requests[3]["methodCalls"][0][1];
        assert_eq!(set_args["ifInState"], "membership-state");
        assert_eq!(set_args["destroy"][0], "M9");
        assert!(
            set_args.get("update").is_none(),
            "already-in-Trash must destroy, not move: {set_args}"
        );
    }
    /// A qualifier naming the primary is the primary's own id: the request
    /// doors strip it to the native id the primary issued, and never send
    /// the qualified form on the wire.
    #[tokio::test]
    async fn primary_qualified_ids_strip_to_native_at_mail_request_doors() {
        let qualified = foreign::encode_object("primary", "M1");
        let client = scripted_client([email_set_reply("primary", "s1", "s2", "M1")]);
        let mail = JmapMailAccount::new(client.clone(), "primary");
        let slot = Slot::from_mail(
            mail,
            capabilities::validate_session(&client.session()).unwrap(),
        );
        crate::sync::pim::set_keyword(
            slot,
            MutationTarget::Message(ObjectId(qualified.clone())),
            "$seen".into(),
            true,
        )
        .await
        .expect("script acknowledges the submitted identity");
        let calls = requests(&client);
        assert!(calls[0]["methodCalls"][0][1]["update"].get("M1").is_some());
        assert!(
            calls[0]["methodCalls"][0][1]["update"]
                .get(&qualified)
                .is_none()
        );

        let updated = serde_json::Map::from_iter([("M1".to_owned(), Value::Null)]);
        let client = scripted_client([method_reply(vec![json!([
            "Mailbox/set", {"accountId": "primary", "oldState": "m1", "newState": "m2", "updated": updated}, "s0"
        ])])]);
        let slot = Slot::from_mail(
            JmapMailAccount::new(client.clone(), "primary"),
            capabilities::validate_session(&client.session()).unwrap(),
        );
        crate::sync::pim::container_rename(
            slot,
            ContainerId(qualified.clone()),
            "renamed".into(),
            None,
        )
        .await
        .expect("script acknowledges the submitted container");
        let calls = requests(&client);
        assert!(calls[0]["methodCalls"][0][1]["update"].get("M1").is_some());
        assert!(
            calls[0]["methodCalls"][0][1]["update"]
                .get(&qualified)
                .is_none()
        );
    }

    #[tokio::test]
    async fn topology_preserves_a_failed_share_without_withholding_primary_authority() {
        use bifrost_types::{
            NamespaceDisposition, ScopePresence, SyncEvent, TopologyDiscovery, TopologyEvidence,
        };

        let client = scripted_client([
            open_reply("primary", "p"),
            method_error("shared", "forbidden"),
        ]);
        let primary = client.primary_account::<capability::Mail>().unwrap();
        let seeded = validate_and_seed(&client, &primary).await.unwrap();
        let mut topology = super::super::discover::topology(&seeded.registry);
        let Some(SyncEvent::Batch(batch)) = topology.next().await else {
            panic!("expected topology evidence");
        };
        let mut evidence = TopologyEvidence::default();
        for item in batch.items {
            match item {
                TopologyDiscovery::Namespace(namespace) => evidence.namespaces.push(namespace),
                TopologyDiscovery::Families {
                    authoritative,
                    complete,
                } => {
                    evidence.authoritative_families = authoritative;
                    evidence.families_complete = complete;
                }
                _ => panic!("unexpected JMAP topology evidence"),
            }
        }
        let primary = &evidence.namespaces[0];
        let shared = &evidence.namespaces[1];
        assert_eq!(primary.namespace.key, "primary");
        assert_eq!(shared.namespace.key, "shared");
        assert!(matches!(
            primary.disposition,
            NamespaceDisposition::Complete
        ));
        assert!(
            matches!(&shared.disposition, NamespaceDisposition::Incomplete(skips)
            if skips.len() == 1 && skips[0].scope == seeded.skipped_scopes[0].scope)
        );
        let email = CursorScope::Type(ObjectType::Email);
        let share_scope = CursorScope::Folder(foreign::encode_foreign_account("shared"));
        assert_eq!(
            evidence.presence(&email, &primary.namespace),
            ScopePresence::Present
        );
        assert_eq!(
            evidence.presence(&share_scope, &shared.namespace),
            ScopePresence::Unknown
        );
        assert!(evidence.families_complete);
        assert_eq!(
            evidence.authoritative_families,
            vec![primary.namespace.family.clone()]
        );
        assert!(!evidence.discovery_complete());
        assert!(matches!(topology.next().await, Some(SyncEvent::Done(None))));
    }

    #[tokio::test]
    async fn seeded_registry_keeps_scopes_and_guards_with_their_handles() {
        let client = scripted_client([open_reply("primary", "p"), open_reply("shared", "s")]);
        let primary = client.primary_account::<capability::Mail>().unwrap();
        let seeded = validate_and_seed(&client, &primary).await.unwrap();
        assert!(seeded.skipped_scopes.is_empty());
        let registry = seeded.registry;
        assert_eq!(registry.primary.id_str(), "primary");
        assert_eq!(
            registry.primary.email_states.guard().await.as_deref(),
            Some("email-p")
        );
        let shared = registry.shared_slot("shared").unwrap();
        assert_eq!(shared.id_str(), "shared");
        assert_eq!(
            shared.email_states.guard().await.as_deref(),
            Some("email-s")
        );
        assert_eq!(
            registry.push_scope("shared"),
            Some(&CursorScope::Folder(foreign::encode_foreign_account(
                "shared"
            )))
        );
        assert_eq!(
            registry.memberships(),
            vec![MembershipScope::Owner("shared".into())]
        );
        assert_eq!(registry.cursor_scopes().len(), 3);
    }
}
