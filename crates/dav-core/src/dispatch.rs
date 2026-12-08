//! The shared DAV request dispatcher: credentials, the origin trust gate, the
//! redirect walk, and the generic WebDAV verbs.
//!
//! This is the security-sensitive half of the duplication. Both crates carried
//! `send_raw_request`, `auth_headers`, `admit_discovered_urls`, `is_trusted_url`
//! and `resolve_url` byte for byte - the credential gate, the downgrade refusal
//! and the redirect walk included. A divergence here is a credential leak or a
//! silent downgrade, which is the worst possible place to keep two copies.
//!
//! Net owns the redirect, retry, one-shot 401 refresh and total deadline engine.
//! DAV supplies origin credential admission, method preservation, Destination
//! rebasing and dialect target checks through a per-request hop policy.

use crate::error::net_account_error as into_account_error;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use base64::Engine as _;
use bifrost_net::{
    AccessToken, AccountNet, AccountSpec, CoordinatedTokenSource, Error as NetError,
    FollowRedirects, HopCredential, HopPolicy, MethodRewrite, Net, coordinate,
};
use bifrost_types::{
    AccountError, AccountId, AccountOperation, Application, ContactId, ErrorScope, EventId,
    PartialCommitBuilder, PrimaryLeg, ReconcileAction, RecoveryClass, StepEffect, StepReplay,
    StepTargets, TargetRef, TargetRole,
};
use bytes::Bytes;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use reqwest::{Method, StatusCode, Url};
#[cfg(test)]
use tokio::time::Instant;

/// The WebDAV `Destination` header, lowercased so it is both a valid
/// `HeaderName::from_static` argument and the key `HeaderMap` stores it under.
const DESTINATION: &str = "destination";

use crate::error::{
    DavProtocol, item_status_error, local_error, response_read_error, status_error, transport_error,
};
use crate::transport::{
    DAV_CLIENT_TIMEOUT, DavBody, DavRequest, DavResponse, origin_is_secure, settle_body,
};

/// Shared HTTP credentials; dispatch additionally enforces token coordination.
pub use bifrost_net::credentials::HttpCredentials as DavCredentials;

// Keep raw-source ergonomics at the public input boundary, but make bypassing
// coordination impossible in the dispatcher's stored credentials.
#[derive(Clone)]
enum DispatchCredentials {
    Basic {
        username: String,
        password: bifrost_net::credentials::Secret,
    },
    Bearer {
        token_source: CoordinatedTokenSource,
    },
}

impl From<DavCredentials> for DispatchCredentials {
    fn from(credentials: DavCredentials) -> Self {
        match credentials {
            DavCredentials::Password { username, password } => Self::Basic { username, password },
            DavCredentials::OAuth2 {
                identity: (),
                token_source,
            } => Self::Bearer {
                token_source: coordinate(token_source),
            },
            _ => unreachable!("unsupported HTTP credential shape"),
        }
    }
}

/// The account spec every DAV account attaches under.
///
/// `token_source` stays `None` and every request opts out of bearer injection:
/// the origin gate decides whether a credential may be minted at all, and the
/// transport cannot make that call. An injected AccountNet can belong to a
/// different composed leg, so its source must not replace DAV credentials.
/// DAV stores its own coordinated source and supplies it through the hop policy.
fn dav_account_spec() -> AccountSpec {
    let mut spec = AccountSpec::new(None);
    spec.execution_timeout = Some(DAV_CLIENT_TIMEOUT);
    spec.follow_redirects = FollowRedirects::default();
    spec
}

/// Dialect policy checked before every wire hop, for its target and any
/// Destination header after redirect rebasing. Origin trust remains separate.
pub trait DavRequestGuard: Send + Sync {
    fn check_target(
        &self,
        method: &Method,
        url: &str,
        operation: AccountOperation,
    ) -> Result<(), AccountError>;
}

/// Inbound response-body bytes attributed to one DAV account stream.
///
/// A metered dispatcher records request-local net counters here, including
/// error drains, retries and redirect hops. Separate streams own separate
/// tallies even when they share an account transport.
#[derive(Clone, Default)]
pub struct DavByteTally(Arc<AtomicU64>);

impl DavByteTally {
    fn add(&self, n: u64) {
        self.0.fetch_add(n, Ordering::Relaxed);
    }

    /// Take the bytes recorded since the preceding batch boundary.
    #[must_use]
    pub fn take(&self) -> u64 {
        self.0.swap(0, Ordering::Relaxed)
    }
}

/// A DAV client's transport half: the account handle, credentials, and the set
/// of origins those credentials may reach.
///
/// The transport handle stays private to this module. Account controls expose
/// only setters, so a dialect verb cannot skip admission, credentials or the
/// redirect policy by obtaining the underlying handle. Enterprise users expect
/// the same credential boundary for every DAV operation.
///
/// This must not compile: restoring a raw handle accessor would let dialect
/// verbs send requests without DAV policy.
///
/// ```compile_fail
/// use bifrost_dav_core::DavDispatch;
/// use bifrost_net::AccountNet;
/// fn bypass(dispatch: &DavDispatch) -> &AccountNet {
///     dispatch.net()
/// }
/// ```
#[derive(Clone)]
pub struct DavDispatch {
    net: AccountNet,
    base_url: Result<crate::DavHref, String>,
    credentials: DispatchCredentials,
    trusted_origins: bifrost_net::TrustedOrigins,
    protocol: DavProtocol,
    request_guard: Option<Arc<dyn DavRequestGuard>>,
    byte_tally: Option<DavByteTally>,
}

impl DavDispatch {
    /// Attach a DAV account to the process-wide shared transport.
    ///
    /// The shared `Net` is the same one the other HTTP protocol crates use, so a
    /// DAV leg joins the existing per-host rate-limit buckets and connection
    /// pool rather than opening a private client beside them.
    #[must_use]
    pub fn new(
        account_id: AccountId,
        base_url: &str,
        credentials: DavCredentials,
        protocol: DavProtocol,
    ) -> Self {
        let net = Net::shared_default().attach_account(account_id, dav_account_spec());
        Self::around(net, base_url, credentials, protocol)
    }

    /// Attach through a supplied transport, resolving its budget before discovery.
    #[must_use]
    pub fn on_net(
        net: &Net,
        account_id: AccountId,
        base_url: &str,
        credentials: DavCredentials,
        protocol: DavProtocol,
    ) -> Self {
        Self::around(
            net.attach_account(account_id, dav_account_spec()),
            base_url,
            credentials,
            protocol,
        )
    }

    /// Build over a caller-supplied `AccountNet`.
    ///
    /// Two callers: an account composed into an IMAP-shaped account, which hands
    /// down the handle carrying that account's bandwidth meter and priority so
    /// the DAV legs are metered and capped with the rest of it; and tests, which
    /// hand down a handle attached to a scripted wire dispatcher.
    #[must_use]
    pub fn with_account_net(
        net: AccountNet,
        base_url: &str,
        credentials: DavCredentials,
        protocol: DavProtocol,
    ) -> Self {
        Self::around(net, base_url, credentials, protocol)
    }

    fn around(
        net: AccountNet,
        base_url: &str,
        credentials: DavCredentials,
        protocol: DavProtocol,
    ) -> Self {
        let base_url = base_url.trim_end_matches('/').to_string();
        let mut trusted_origins = bifrost_net::TrustedOrigins::default();
        // An invalid base leaves an empty, fail-closed credential policy.
        let _ = trusted_origins.trust(&base_url);
        let base_url = crate::DavHref::parse(&base_url).map_err(|_| base_url);
        Self {
            net,
            base_url,
            credentials: credentials.into(),
            trusted_origins,
            protocol,
            request_guard: None,
            byte_tally: None,
        }
    }

    /// Clone this dispatcher with a fresh stream-local byte tally.
    /// The transport, credentials and request guard retain their identity.
    #[must_use]
    pub fn metered(&self) -> (Self, DavByteTally) {
        let tally = DavByteTally::default();
        let mut dispatch = self.clone();
        dispatch.byte_tally = Some(tally.clone());
        (dispatch, tally)
    }

    /// Install a dialect policy before sharing the account. The policy may
    /// maintain monotone exclusions shared by cloned dispatchers.
    pub fn set_request_guard(&mut self, guard: Arc<dyn DavRequestGuard>) {
        self.request_guard = Some(guard);
    }

    fn check_request_targets(
        &self,
        request: &DavRequest,
        operation: AccountOperation,
    ) -> Result<(), AccountError> {
        if let Some(guard) = &self.request_guard {
            guard.check_target(&request.method, request.url(), operation)?;
            if let Some(destination) = request
                .headers
                .get(DESTINATION)
                .and_then(|v| v.to_str().ok())
            {
                guard.check_target(&request.method, destination, operation)?;
            }
        }
        Ok(())
    }

    #[must_use]
    pub fn protocol(&self) -> DavProtocol {
        self.protocol
    }

    #[must_use]
    pub fn base_url(&self) -> &str {
        match &self.base_url {
            Ok(href) => href.as_str(),
            Err(raw) => raw,
        }
    }

    /// Update account admission priority without exposing a wire-capable handle.
    pub fn set_priority(&self, priority: bifrost_types::Priority) {
        self.net.set_priority(priority);
    }

    /// Update the shared account bandwidth cap without exposing its transport.
    pub fn set_bandwidth_cap(&self, bps: Option<bifrost_types::BandwidthCap>) {
        self.net.set_bandwidth_cap(bps);
    }

    /// Start a request the caller will finish with its own headers and body.
    #[must_use]
    pub fn request(&self, method: Method, url: &str) -> DavRequest {
        DavRequest::new(method, url)
    }

    /// Turn a native id into an absolute request URL.
    ///
    /// An absolute HTTP(S) href is returned verbatim. A root-relative href (`/cal/x`)
    /// replaces the base's path, which is what RFC 3986 says and what a server
    /// naming such an href in a Multi-Status means. A RELATIVE href lands under
    /// the configured base path.
    ///
    /// That last case is why the base is given its trailing slash back before
    /// joining. `around()` trims it, and `Url::join` reads a base whose path has
    /// no trailing slash as naming a RESOURCE, so a relative href replaces the
    /// base's last segment instead of landing beneath it: an account configured
    /// at `https://host/dav` resolved `cal/one.ics` to `https://host/cal/one.ics`,
    /// silently relocating the id out of the collection the account lives in.
    /// Appending is also what the unparseable-base fallback below has always
    /// done, so the two branches now agree on the shape they share.
    #[must_use]
    pub fn resolve_url(&self, href: &str) -> String {
        if crate::DavHref::parse(href).is_ok() {
            return href.to_string();
        }
        // Native DAV ids name HTTP resources. Users expect scheme-like names
        // such as mailto:one.ics to stay beneath their configured collection,
        // rather than selecting a different transport. The ./ makes Url::join
        // treat a non-HTTP scheme as path text instead of an absolute URI.
        let relative = Url::parse(href).is_ok().then(|| format!("./{href}"));
        let join_href = relative.as_deref().unwrap_or(href);
        if let Some(base) = self.join_base()
            && let Ok(resolved) = base.join(join_href)
        {
            return resolved.to_string();
        }
        // `around()` trims the trailing slash from base_url, so only the
        // href side decides whether a separator is needed.
        if href.starts_with('/') {
            format!("{}{href}", self.base_url())
        } else {
            format!("{}/{href}", self.base_url())
        }
    }

    /// The base URL as a directory, so relative hrefs resolve beneath it.
    fn join_base(&self) -> Option<Url> {
        let mut base = self.base_url.as_ref().ok()?.as_url().clone();
        if !base.cannot_be_a_base() && !base.path().ends_with('/') {
            let path = format!("{}/", base.path());
            base.set_path(&path);
        }
        Some(base)
    }

    /// Admit successfully discovered DAV origins to the credential gate.
    ///
    /// Discovery is server-steered: the collection home (and, for CalDAV, the
    /// scheduling outbox) comes out of the principal's own PROPFIND response,
    /// so a compromised or hostile server picks these origins. Two rules bound
    /// what it can pick. A discovered origin must parse, and it must never
    /// weaken the transport guarantee the configured base URL already
    /// established - an HTTPS-configured account never trusts a plaintext
    /// discovered home, because that would turn discovery into a downgrade
    /// channel for the account credential. A cross-origin HTTPS home is still
    /// admitted; that is a real deployment shape, where the principal and the
    /// home live on different hosts of the same service. Admission happens only
    /// after the complete authenticated discovery result is available, before
    /// the account is shared or a home request can be in flight.
    pub fn admit_discovered_urls(&mut self, urls: impl IntoIterator<Item = String>) {
        for url in urls {
            if self
                .base_url
                .as_ref()
                .is_ok_and(|href| href.as_url().scheme() == "https")
                && !origin_is_secure(&url)
            {
                continue;
            }
            // Enterprise DAV deployments delegate homes across HTTPS origins.
            // Only authenticated discovery widens this leg's copied policy.
            let _ = self.trusted_origins.trust(&url);
        }
    }

    #[must_use]
    pub fn is_trusted_url(&self, url: &str) -> bool {
        self.trusted_origins.admit(url).is_ok()
    }

    /// Build the per-request auth headers.
    ///
    /// Standalone header minting is bounded by the DAV request timeout. Request
    /// wrappers leave minting to `send_raw_request` so it shares their deadline.
    /// The bearer token is read from the shared source on every call, so a
    /// token rotated mid-sync is honored on the next DAV request without
    /// reopening the account.
    ///
    /// The origin allowlist is a deliberate trade, and it is consumer-visible.
    /// A server that names hrefs on a THIRD origin - neither the configured
    /// base nor an origin admitted by `admit_discovered_urls` - now gets a hard
    /// LOCAL error here, with no request going out at all, where the
    /// pre-gate behaviour was to send the account credential to whatever origin
    /// the server named. Failing a legitimate-but-unusual deployment locally is
    /// accepted as the cheaper failure than leaking a credential to an origin
    /// the account never authenticated against. The way to widen it is to admit
    /// the origin through discovery, not to relax this check.
    pub async fn auth_headers(
        &self,
        url: &str,
        operation: AccountOperation,
    ) -> Result<HeaderMap, AccountError> {
        tokio::time::timeout(DAV_CLIENT_TIMEOUT, self.mint_auth(url, operation))
            .await
            .unwrap_or_else(|_| {
                Err(self.redirect_error(
                    NetError::Timeout {
                        transmission_state: bifrost_types::TransmissionState::Unsent,
                    },
                    operation,
                ))
            })
            .map(|(headers, _)| headers)
    }

    async fn mint_auth(
        &self,
        url: &str,
        operation: AccountOperation,
    ) -> Result<(HeaderMap, Option<AccessToken>), AccountError> {
        // Keep this credential gate even though the request dispatcher also
        // checks trust: standalone `auth_headers` calls enter here directly.
        if !self.is_trusted_url(url) {
            return Err(local_error(
                operation,
                format!(
                    "refusing to send DAV credentials to untrusted URL: {}",
                    crate::url::diagnostic_origin(url)
                ),
                self.protocol,
            ));
        }
        let mut headers = HeaderMap::new();
        let mut used = None;
        // A header-invalid byte in a credential (e.g. a stray `\n` from a
        // sloppy config file) must fail loudly here. Swallowing it sent the
        // request UNAUTHENTICATED and surfaced as a mystifying 401 instead
        // of a local "credential is malformed" error. (base64 output is
        // always header-safe, so the Basic arm can only trip on this via a
        // future refactor; the Bearer token is user-supplied input.)
        match &self.credentials {
            DispatchCredentials::Basic { username, password } => {
                let credentials = base64::engine::general_purpose::STANDARD
                    .encode(format!("{username}:{}", password.as_str()));
                let value =
                    HeaderValue::from_str(&format!("Basic {credentials}")).map_err(|_| {
                        local_error(
                            operation,
                            "Basic credential contains header-invalid bytes",
                            self.protocol,
                        )
                    })?;
                headers.insert(AUTHORIZATION, value);
            }
            DispatchCredentials::Bearer { token_source } => {
                let token = token_source
                    .current()
                    .await
                    .map_err(|error| self.token_read_error(error, operation))?;
                let value =
                    HeaderValue::from_str(&format!("Bearer {}", token.as_str())).map_err(|_| {
                        local_error(
                            operation,
                            "bearer token contains header-invalid bytes",
                            self.protocol,
                        )
                    })?;
                headers.insert(AUTHORIZATION, value);
                used = Some(token);
            }
        }
        Ok((headers, used))
    }

    /// Classify a `TokenSource::current()` failure.
    ///
    /// Folding every one of these into `transport_error` was survivable while
    /// that constructor claimed `InFlight` - the result reconciled and stopped.
    /// It now claims `Unsent`, which derives `Retry(SameRequest)`, and a
    /// PERMANENT credential failure retried as a transport blip is a retry storm
    /// that never emits the reauthorization signal the consumer needs. So the
    /// two auth-bearing net errors go through `net_account_error`, which passes
    /// DAV's explicit account throttle scope to
    /// `bifrost_net::into_account_error_with_throttle_scope`. It maps `AuthLost`
    /// to `Auth(ReauthorizationRequired)` and `RefreshFailed` to
    /// `Auth(RefreshTransient)`. A token source whose own issuer request met a
    /// proxy CONNECT 407 (`ProxyAuthentication`, possibly under attempt history)
    /// goes there too, to the terminal `Transport(ProxyAuthentication)`: folded
    /// into the generic transport error it would retry and re-send the rejected
    /// proxy password. Only the remainder keeps the `Unsent` transport
    /// classification, which is correct for it: no request left this process and
    /// there is nothing at the target to reconcile against.
    fn token_read_error(&self, error: NetError, operation: AccountOperation) -> AccountError {
        if matches!(
            error,
            NetError::AuthLost { .. } | NetError::RefreshFailed { .. }
        ) || error.is_proxy_authentication_refusal()
        {
            return into_account_error(error, self.protocol, operation);
        }
        transport_error(
            operation,
            // Token sources are foreign code and may quote credentials in errors.
            "failed to read OAuth access token".to_string(),
            self.protocol,
        )
    }

    /// Use the shared classification funnel for standalone credential timeout.
    fn redirect_error(&self, error: NetError, operation: AccountOperation) -> AccountError {
        into_account_error(error, self.protocol, operation)
    }

    /// Send one logical DAV exchange through net's retry and hop engine.
    ///
    /// DAV consumes client refusals and unsupported-method answers as data:
    /// sync-collection reads 403/410, MOVE reads 405/501 and PUT reads 412.
    /// Authentication, timeout and rate-limit responses keep net's recovery;
    /// other server failures retain its retry budget and complete history.
    /// Selected bodies use the normal buffered ceiling, not diagnostic excerpts.
    async fn dispatch_once(
        &self,
        request: &DavRequest,
        operation: AccountOperation,
        timeout: std::time::Duration,
    ) -> Result<DavResponse, AccountError> {
        self.dispatch_evidenced(request, operation, timeout, None)
            .await
            .map(|evidenced| evidenced.response)
    }

    async fn dispatch_evidenced(
        &self,
        request: &DavRequest,
        operation: AccountOperation,
        timeout: std::time::Duration,
        committed: Option<(StepEffect, &StepTargets)>,
    ) -> Result<Evidenced, AccountError> {
        // A header the record could not carry, and a header value the transport
        // cannot express as text, are the same failure seen one layer apart:
        // the request would go out MISSING something the caller asked for. Both
        // refuse locally instead, so the caller sees `Request(Malformed)`
        // rather than a server answering a request it was never sent.
        if let Some(name) = request.invalid_header() {
            return Err(local_error(
                operation,
                format!("DAV request header {name} is not a valid HTTP header"),
                self.protocol,
            ));
        }
        // Preserve raw href spelling for native ids, but dispatch exactly the
        // parsed target. Admission sees raw userinfo before parsing can erase it.
        if !self.is_trusted_url(request.url()) {
            return Err(local_error(
                operation,
                format!(
                    "refusing to send DAV credentials to untrusted URL: {}",
                    crate::url::diagnostic_origin(request.url())
                ),
                self.protocol,
            ));
        }
        let target = request.url.as_ref().map_err(|_| {
            local_error(
                operation,
                "DAV target is not an absolute HTTP(S) URL",
                self.protocol,
            )
        })?;
        self.check_request_targets(request, operation)?;
        let policy = Arc::new(DavHopPolicy {
            dispatch: self.clone(),
            operation,
            effective_url: std::sync::Mutex::new(target.clone()),
            sent_destination: std::sync::Mutex::new(None),
            redirected_targets: std::sync::Mutex::new(Vec::new()),
            tracks_destination: request.method == *crate::MOVE,
            tracks_request_url: tracks_request_url(&request.method, &request.headers),
        });
        let mut builder = self
            .net
            .request(request.method.clone(), target.as_url().clone())
            .without_bearer_auth()
            .statuses_as_data(
                (400..500)
                    .filter(|code| !matches!(code, 401 | 408 | 429))
                    .map(|code| StatusCode::from_u16(code).expect("HTTP client status"))
                    .chain([StatusCode::NOT_IMPLEMENTED]),
            )
            .follow_redirects(FollowRedirects::default())
            .hop_policy(Arc::clone(&policy) as Arc<dyn HopPolicy>)
            .timeout(timeout);
        for (name, value) in &request.headers {
            let Ok(value) = value.to_str() else {
                return Err(local_error(
                    operation,
                    format!("DAV request header {name} carries a non-ASCII value"),
                    self.protocol,
                ));
            };
            builder = builder.header(name.as_str(), value);
        }
        // Keep request-level safety distinct from the operation default:
        // EventUpdate/ContactUpdate also enclose MOVE and create-PUT legs.
        // Using operation.is_idempotent() here would replay those legs, while
        // removing the matching error override would authorize engine replay.
        // Net resolves the forwarded declaration with the same
        // `request_is_replayable` rule `DavRequest::replayable` uses, against
        // the same headers plus the minted `Authorization`, which is not a
        // precondition, so both sides agree by construction.
        if let Some(replay) = request.replay {
            builder = builder.replay(replay);
        }
        if let Some(body) = &request.body {
            builder = builder.body(body.clone());
        }
        // A request that resolves unreplayable on the wire must classify
        // that way too, whichever failure it hits. Net already narrows its own
        // ambiguous outcomes; the stamp below also covers failures minted here,
        // such as the oversized-response error. The `AccountOperation` table
        // is the default source of idempotency and it is keyed on the logical
        // operation, not on the request: the copy leg of the MOVE fallback is a
        // create-PUT (`If-None-Match: *`) issued under
        // `EventUpdate`/`ContactUpdate`, which the table calls idempotent.
        // Every `Err` arm below is routed by that flag - the transport arm
        // through `derive`'s transmission-state branch, the oversized-response
        // arm through `derive_protocol` - so the decoration wraps the whole
        // result rather than one arm. Left on one arm it let an oversized
        // response on that copy leg derive `Retry(SameRequest)`, whose replay
        // answers 412 at the destination the first attempt already occupied,
        // forever.
        let counter = bifrost_net::RequestByteCounter::new();
        let outcome = builder.count_bytes_into(counter.clone()).send().await;
        if let Some(tally) = &self.byte_tally {
            tally.add(counter.bytes_in());
        }
        let mut effective_request = request.clone();
        effective_request.url = Ok(policy
            .effective_url
            .lock()
            .expect("DAV effective URL lock")
            .clone());
        let sent_destination = policy
            .sent_destination
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        let mut redirected_targets = std::mem::take(
            &mut *policy
                .redirected_targets
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        let effect = if request.method == *crate::MOVE {
            StepEffect::Moved
        } else if request.method == Method::DELETE {
            StepEffect::Deleted
        } else {
            put_effect(operation, &request.headers)
        };
        let mut candidates = Vec::new();
        if let Some(target) = reconciliation_target(
            &effective_request.method,
            effective_request.url(),
            &effective_request.headers,
            sent_destination.as_deref(),
        ) {
            let include_current = match &outcome {
                Ok(response) => response.status.is_success(),
                Err(error) => current_hop_may_have_committed(error, redirected_targets.len()),
            };
            if include_current {
                candidates.push(target.to_owned());
            }
        }
        let delete_redirect = request.method == Method::DELETE && !redirected_targets.is_empty();
        candidates.append(&mut redirected_targets);
        match self.wire_outcome(&effective_request, operation, outcome) {
            Ok(mut evidenced) => {
                evidenced.sent_destination = sent_destination;
                evidenced.reconciliation_targets = candidates;
                Ok(evidenced)
            }
            Err(error) => {
                let error = if request.replayable() && !delete_redirect {
                    error
                } else {
                    error
                        .into_builder()
                        .idempotency_override(false)
                        .try_build()
                        .expect("declaring a DAV failure unreplayable cannot invalidate it")
                };
                if delete_redirect && !checks_target(&error) {
                    let unresolved = response_read_error(
                        operation,
                        "DAV DELETE ended with an earlier target unresolved".to_owned(),
                        self.protocol,
                    )
                    .into_builder()
                    .idempotency_override(false);
                    let unresolved = error
                        .chain()
                        .iter()
                        .cloned()
                        .fold(unresolved, bifrost_types::AccountErrorBuilder::push_cause)
                        .try_build()
                        .expect("valid redirected DELETE reconciliation");
                    return Err(
                        self.scope_uncertain_write(unresolved, effect, candidates, committed)
                    );
                }
                Err(self.scope_uncertain_write(error, effect, candidates, committed))
            }
        }
    }

    fn scope_uncertain_write(
        &self,
        error: AccountError,
        effect: StepEffect,
        candidates: Vec<String>,
        committed: Option<(StepEffect, &StepTargets)>,
    ) -> AccountError {
        if candidates.is_empty() || !checks_target(&error) {
            return error;
        }

        // Users need the actual candidate URLs to check for duplicate copies
        // or edits to another resource before they can safely retry.
        let mut scopes = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for candidate in candidates {
            if !seen.insert(crate::dav_href_key(&candidate)) {
                continue;
            }
            let scope = match self.protocol {
                DavProtocol::CalDav => ErrorScope::Event {
                    id: EventId(candidate),
                },
                DavProtocol::CardDav => ErrorScope::Contact {
                    id: ContactId(candidate),
                },
            };
            scopes.push(scope);
        }
        let mut builder = error.into_builder().scope(scopes[0].clone());
        // With one cleanup target, the relocation caller can attach the copy
        // using its ordinary replay policy. Several targets need one record here.
        let committed =
            committed.filter(|(effect, _)| *effect != StepEffect::Copied || scopes.len() > 1);
        if scopes.len() > 1 || committed.is_some() {
            let role = if matches!(effect, StepEffect::Updated | StepEffect::Deleted) {
                TargetRole::Subject
            } else {
                TargetRole::Destination
            };
            let mut record = PartialCommitBuilder::new(PrimaryLeg::new(
                effect,
                StepTargets::complete(
                    scopes
                        .into_iter()
                        .map(|scope| TargetRef::new(role, scope))
                        .collect(),
                ),
                StepReplay::Blocking,
                Application::Uncertain,
            ));
            if let Some((effect, targets)) = committed {
                record.committed(effect, targets.clone(), StepReplay::Blocking);
            }
            builder = builder.partial_commit(record);
        }
        builder
            .try_build()
            .expect("valid DAV write reconciliation targets")
    }

    fn confirm_write_target(
        &self,
        operation: AccountOperation,
        effect: StepEffect,
        candidates: &[String],
        committed: Option<(StepEffect, &StepTargets)>,
    ) -> Result<(), AccountError> {
        // For a completed hop, dispatch_evidenced puts its target first.
        if let Some((final_target, earlier_targets)) = candidates.split_first()
            && earlier_targets
                .iter()
                .any(|target| !crate::same_dav_url(target, final_target))
        {
            // A successful final hop confirms only its own target. The user
            // needs to check the result at other URLs before treating the
            // operation as complete.
            return Err(self.uncertain_write_response(
                operation,
                effect,
                "DAV write succeeded at the final hop with an earlier target unresolved".to_owned(),
                candidates.to_vec(),
                committed,
            ));
        }
        Ok(())
    }

    fn uncertain_write_response(
        &self,
        operation: AccountOperation,
        effect: StepEffect,
        message: String,
        candidates: Vec<String>,
        committed: Option<(StepEffect, &StepTargets)>,
    ) -> AccountError {
        // The operation table calls EventUpdate and ContactUpdate idempotent.
        // Replaying an uncertain write can revisit a changed source or validator.
        let error = response_read_error(operation, message, self.protocol)
            .into_builder()
            .idempotency_override(false)
            .try_build()
            .expect("valid uncertain DAV write classification");
        self.scope_uncertain_write(error, effect, candidates, committed)
    }

    /// Turn one `bifrost-net` outcome into a `DavResponse` or a classified
    /// `AccountError`. Split out of [`Self::dispatch_once`] so the unreplayable
    /// declaration can decorate every failing arm at one point.
    fn wire_outcome(
        &self,
        request: &DavRequest,
        operation: AccountOperation,
        outcome: Result<bifrost_net::Response, NetError>,
    ) -> Result<Evidenced, AccountError> {
        let url = request.url.as_ref().map_err(|_| {
            local_error(
                operation,
                "DAV target is not an absolute HTTP(S) URL",
                self.protocol,
            )
        })?;
        match outcome {
            Ok(response) => {
                // Check only earlier attempts: a direct terminal refusal is a
                // complete answer. Net's ledger owns the possible-commit rule,
                // including its proven-refusal predicate. A 429 then 412 is a
                // real conflict; a possibly committed redirect then 412 needs
                // read-back. An enterprise user must not blindly retry a write
                // whose earlier result is unknown. A terminal 405/501 only
                // refuses that hop. After an uncertain MOVE, the user needs
                // read-back before the copy-and-delete fallback can write.
                let method_refused = matches!(
                    response.status,
                    StatusCode::METHOD_NOT_ALLOWED | StatusCode::NOT_IMPLEMENTED
                );
                let earlier_may_have_committed = earlier_attempt_may_have_committed(&response);
                if !request.replayable()
                    && !response.status.is_success()
                    && (!method_refused
                        || request.method == *crate::MOVE
                        || tracks_request_url(&request.method, &request.headers))
                    && earlier_may_have_committed
                {
                    return Err(into_account_error(
                        response.into_status_error(),
                        self.protocol,
                        operation,
                    ));
                }
                Ok(Evidenced {
                    response: DavResponse {
                        status: response.status,
                        headers: response.headers,
                        body: decode_body(&response.body),
                        retry_after: response.retry_after,
                        url: url.clone(),
                    },
                    earlier_may_have_committed,
                    sent_destination: None,
                    reconciliation_targets: Vec::new(),
                })
            }
            Err(error) => {
                // A body past the buffered ceiling is acknowledged but unreadable:
                // an unreplayable mutation must reconcile rather than replay.
                if let NetError::ResponseTooLarge { limit } = error.terminal() {
                    let limit = *limit;
                    return Err(response_read_error_with_history(
                        error,
                        limit,
                        operation,
                        self.protocol,
                    ));
                }
                Err(into_account_error(error, self.protocol, operation))
            }
        }
    }

    /// [`Self::send_raw_request`], also reporting whether an attempt before the
    /// final answer may have committed the request (net's ledger rule, with
    /// its proven-refusal predicate). A 404 to a DELETE, or a 412 to an
    /// `If-Match: *` PUT, is proof of prior absence only when this is false.
    pub async fn send_evidenced_request(
        &self,
        request: DavRequest,
        operation: AccountOperation,
    ) -> Result<Evidenced, AccountError> {
        self.dispatch_evidenced(&request, operation, DAV_CLIENT_TIMEOUT, None)
            .await
    }

    /// Send through net's one redirect, refresh and deadline engine.
    pub async fn send_raw_request(
        &self,
        request: DavRequest,
        operation: AccountOperation,
    ) -> Result<DavResponse, AccountError> {
        self.dispatch_once(&request, operation, DAV_CLIENT_TIMEOUT)
            .await
    }

    pub async fn send_body_request(
        &self,
        request: DavRequest,
        operation: AccountOperation,
    ) -> Result<DavBody, AccountError> {
        let response = self.send_raw_request(request, operation).await?;
        settle_body(response, operation, self.protocol)
    }

    pub async fn send_status_request(
        &self,
        request: DavRequest,
        operation: AccountOperation,
    ) -> Result<(), AccountError> {
        let response = self.send_raw_request(request, operation).await?;
        if response.status.is_success() {
            Ok(())
        } else {
            Err(status_error(
                response.retry_after,
                operation,
                response.status,
                response.body,
                self.protocol,
            ))
        }
    }

    /// [`Self::send_status_request`] for a request that addresses ONE item
    /// resource, so a 403 / 404 names the item rather than its collection.
    pub async fn send_item_status_request(
        &self,
        request: DavRequest,
        operation: AccountOperation,
    ) -> Result<(), AccountError> {
        let response = if request.method == Method::DELETE {
            self.send_delete_request(request, operation, None)
                .await?
                .response
        } else {
            self.send_raw_request(request, operation).await?
        };
        if response.status.is_success() {
            Ok(())
        } else {
            Err(item_status_error(
                response.retry_after,
                operation,
                response.status,
                response.body,
                self.protocol,
            ))
        }
    }

    pub async fn propfind_raw(
        &self,
        url: &str,
        depth: crate::Depth,
        body: &str,
        operation: AccountOperation,
    ) -> Result<DavBody, AccountError> {
        let method = crate::PROPFIND.clone();
        let request = DavRequest::new(method, url)
            .header(CONTENT_TYPE, "application/xml; charset=utf-8")
            .header("Depth", depth.as_str())
            // A read: replaying after a dropped connection cannot change state.
            .replay(bifrost_net::ReplayPolicy::Idempotent)
            .body(body.to_string());
        self.send_body_request(request, operation).await
    }

    /// A `REPORT` returning the raw response, so a caller that must inspect a
    /// non-2xx status before it becomes an error can do so. Two kinds of caller
    /// do: CalDAV's `sync-collection`, which reads 403 `valid-sync-token` and
    /// 410 as cursor invalidation rather than failure; and both crates'
    /// `href_query_leg`, which reads a refused filter (`filter_unsupported`)
    /// as "run the query locally instead" rather than as a failed listing.
    pub async fn report_raw_response(
        &self,
        url: &str,
        depth: crate::Depth,
        body: &str,
        operation: AccountOperation,
    ) -> Result<DavResponse, AccountError> {
        let method = crate::REPORT.clone();
        let request = DavRequest::new(method, url)
            .header(CONTENT_TYPE, "application/xml; charset=utf-8")
            .header("Depth", depth.as_str())
            .replay(bifrost_net::ReplayPolicy::Idempotent)
            .body(body.to_string());
        self.send_raw_request(request, operation).await
    }

    pub async fn report_raw(
        &self,
        url: &str,
        depth: crate::Depth,
        body: &str,
        operation: AccountOperation,
    ) -> Result<DavBody, AccountError> {
        let response = self
            .report_raw_response(url, depth, body, operation)
            .await?;
        settle_body(response, operation, self.protocol)
    }

    pub(crate) async fn send_put_request(
        &self,
        request: DavRequest,
        operation: AccountOperation,
        committed_move: Option<&StepTargets>,
    ) -> Result<Evidenced, AccountError> {
        let effect = put_effect(operation, &request.headers);
        let committed_move = committed_move.map(|targets| (StepEffect::Moved, targets));
        let mut evidence = self
            .dispatch_evidenced(&request, operation, DAV_CLIENT_TIMEOUT, committed_move)
            .await?;
        let response = &evidence.response;
        if !response.status.is_success() {
            return Ok(evidence);
        }
        let verdict = successful_mutation_verdict(response, true);
        let why = match verdict {
            MutationVerdict::Completed => {
                self.confirm_write_target(
                    operation,
                    effect,
                    &evidence.reconciliation_targets,
                    committed_move,
                )?;
                return Ok(evidence);
            }
            MutationVerdict::Failed(status) if !evidence.earlier_may_have_committed => {
                return Err(item_status_error(
                    response.retry_after,
                    operation,
                    status,
                    evidence.response.body,
                    self.protocol,
                ));
            }
            MutationVerdict::Failed(_) => {
                if !evidence.reconciliation_targets.is_empty() {
                    evidence.reconciliation_targets.remove(0);
                }
                "a member refusal after an earlier attempt that may have committed"
            }
            MutationVerdict::Unreadable(why) => why,
        };
        // The user expects confirmation that the item was saved. Read back
        // an uncertain write before retrying a create or sending another
        // scheduling update.
        Err(self.uncertain_write_response(
            operation,
            effect,
            format!(
                "DAV PUT answered {} with an uncertain outcome: {why}",
                response.status
            ),
            evidence.reconciliation_targets,
            committed_move,
        ))
    }

    pub(crate) async fn send_delete_request(
        &self,
        request: DavRequest,
        operation: AccountOperation,
        committed_copy: Option<&StepTargets>,
    ) -> Result<Evidenced, AccountError> {
        let committed = committed_copy.map(|targets| (StepEffect::Copied, targets));
        let mut evidence = self
            .dispatch_evidenced(&request, operation, DAV_CLIENT_TIMEOUT, committed)
            .await?;
        let response = &evidence.response;
        let candidates = &mut evidence.reconciliation_targets;
        if !response.status.is_success() {
            // The final answer speaks for its URL. A user deleting an item
            // still needs to know the result at any distinct earlier URL.
            candidates.retain(|target| !crate::same_dav_url(target, response.url.as_str()));
            if !candidates.is_empty() {
                return Err(self.uncertain_write_response(
                    operation,
                    StepEffect::Deleted,
                    format!(
                        "DAV DELETE answered {} with an earlier target unresolved",
                        response.status
                    ),
                    std::mem::take(candidates),
                    committed,
                ));
            }
            return Ok(evidence);
        }

        // A user expects a deleted item to be gone. A 202 acknowledges the
        // request, and a 207 member refusal can leave the target in place
        // (RFC 4918 section 9.6.1).
        let why = match successful_mutation_verdict(response, false) {
            MutationVerdict::Completed => {
                self.confirm_write_target(operation, StepEffect::Deleted, candidates, committed)?;
                return Ok(evidence);
            }
            MutationVerdict::Failed(_) if evidence.earlier_may_have_committed => {
                "a member refusal after an earlier attempt that may have committed"
            }
            // Only an outer 404/410 proves the target absent. In particular,
            // relocation cleanup treats an item NotFound as a completed move.
            MutationVerdict::Failed(status) if delete_target_already_gone(status) => {
                "an absent member does not establish absence of the DELETE target"
            }
            MutationVerdict::Failed(status) => {
                return Err(item_status_error(
                    response.retry_after,
                    operation,
                    status,
                    evidence.response.body,
                    self.protocol,
                ));
            }
            MutationVerdict::Unreadable(why) => why,
        };
        Err(self.uncertain_write_response(
            operation,
            StepEffect::Deleted,
            format!(
                "DAV DELETE answered {} with an uncertain outcome: {why}",
                response.status
            ),
            std::mem::take(candidates),
            committed,
        ))
    }

    /// `DELETE` one resource. A target that is already gone is a success.
    ///
    /// RULED 2026-09-07 (dav-D1). A DELETE is REPLAYABLE, as HTTP says, and
    /// a 404 or 410 answer is absorbed here rather than classified: a delete
    /// whose target does not exist has reached its intended end state. That is
    /// what makes the replay safe. A DELETE dropped mid-flight before the
    /// server saw it replays and succeeds; one dropped after it landed replays,
    /// answers 404, and succeeds too - with no consumer probe either way. The
    /// alternative, declaring the DELETE unreplayable and sending every drop to
    /// `Reconcile(CheckTarget)`, cost a probe on every drop to keep one signal:
    /// a "resource never existed" for a consumer deleting by a stale id. That
    /// signal is absorbed here, deliberately. The account doors (CalDAV's
    /// `delete_event`, CardDAV's `delete_vcard`) keep replay but recover the
    /// signal from the request's attempt evidence: a 404 with no earlier
    /// attempt that may have committed is prior absence and is `NotFound`
    /// under the shared absent-target policy (`collection::DeleteOutcome`).
    pub async fn delete_resource(
        &self,
        url: &str,
        operation: AccountOperation,
    ) -> Result<(), AccountError> {
        let request = DavRequest::new(Method::DELETE, url)
            .replay(bifrost_net::ReplayPolicy::IdempotentUnlessConditional);
        let response = self
            .send_delete_request(request, operation, None)
            .await?
            .response;
        if response.status.is_success() || delete_target_already_gone(response.status) {
            Ok(())
        } else {
            Err(item_status_error(
                response.retry_after,
                operation,
                response.status,
                response.body,
                self.protocol,
            ))
        }
    }

    /// WebDAV `MOVE` of one resource into another collection.
    ///
    /// `Overwrite: F` so a name collision at the destination is refused rather
    /// than silently destroying whatever already sits there. `Destination` must
    /// be an absolute URI (RFC 4918 s10.3).
    ///
    /// The destination is gated by the same admitted-origin set as the source:
    /// it is a URL this client asks the server to write to, and a
    /// consumer-supplied collection id must not be able to steer it anywhere
    /// the credential gate would refuse.
    ///
    /// `if_match` conditions the move on the SOURCE's version (RFC 4918
    /// s10.6: `If-Match` applies to the Request-URI), so a resource edited
    /// since it was read is refused before anything moves.
    ///
    /// `Ok(None)` means the server does not implement MOVE, so the caller can
    /// fall back to copy-then-delete. `Ok(Some(destination))` names where the
    /// resource now lives: a redirect of the source rebases the `Destination`
    /// on the same hop, so it can differ from `to`. An inconclusive 2xx
    /// requires reconciliation. Every other non-2xx is a
    /// real error - in particular 412 (the destination is occupied, or the
    /// source no longer matches `if_match`; both are a conflict and the answer
    /// does not say which) and 502 (the server refuses the destination) are
    /// failures, not fallback triggers.
    pub async fn move_resource(
        &self,
        from: &str,
        to: &str,
        if_match: Option<&crate::StrongTag>,
        operation: AccountOperation,
    ) -> Result<Option<String>, AccountError> {
        if !self.is_trusted_url(to) {
            return Err(local_error(
                operation,
                format!(
                    "refusing to name an untrusted DAV move destination: {}",
                    crate::url::diagnostic_origin(to)
                ),
                self.protocol,
            ));
        }
        let method = crate::MOVE.clone();
        let destination = HeaderValue::from_str(to)
            .map_err(|error| local_error(operation, error.to_string(), self.protocol))?;
        let mut request = DavRequest::new(method, from)
            .header(DESTINATION, destination)
            .header("Overwrite", "F")
            // `MOVE` is an extension method, so `bifrost-net` never replays it
            // on the wire - but the CLASSIFICATION of a mid-flight drop is
            // decided by the `AccountOperation` table, and a relocate runs
            // under `EventUpdate`/`ContactUpdate`, which that table calls
            // idempotent. Without this declaration the drop derives
            // `Retry(SameRequest)`, the engine re-issues the update, and the
            // re-issue GETs a source URL the committed MOVE already emptied:
            // 404 -> `NotFound` -> `ProviderRefused`, a move that succeeded
            // reported as a permanent refusal. Declaring it unreplayable
            // routes the drop to `Reconcile(CheckTarget)` instead.
            .replay(bifrost_net::ReplayPolicy::Never);
        if let Some(tag) = if_match {
            let value = HeaderValue::from_str(&tag.to_header())
                .map_err(|error| local_error(operation, error.to_string(), self.protocol))?;
            request = request.header(reqwest::header::IF_MATCH, value);
        }
        let Evidenced {
            response,
            sent_destination,
            earlier_may_have_committed,
            mut reconciliation_targets,
        } = self.send_evidenced_request(request, operation).await?;
        // RFC 4918 section 9.9.4: a 207 reports a MOVE that failed for some
        // member, and a server may answer one even for a single resource. An
        // Outlook user whose move the server refused expects the item where it
        // was and an error, never a "moved" pointing at a destination that may
        // not exist, so a 207 naming a failed member is that member's refusal.
        // A 207 that cannot be read as either a refusal or a completed move
        // says only that the server answered: the move may or may not have
        // landed, so it is reported as an outcome to reconcile against the
        // target (`Reconcile(CheckTarget)`), never as moved and never as a
        // refusal the user could retry into a source that is already gone.
        if response.status.is_success() {
            let verdict = match successful_mutation_verdict(&response, false) {
                // The refusal speaks for the answered hop only. An earlier hop
                // that may have committed (net refuses an outer non-2xx in that
                // case, but a 207 is 2xx) leaves the move unresolved.
                MutationVerdict::Failed(_) if earlier_may_have_committed => {
                    if !reconciliation_targets.is_empty() {
                        reconciliation_targets.remove(0);
                    }
                    MutationVerdict::Unreadable(
                        "a member refusal after an earlier attempt that may have committed",
                    )
                }
                verdict => verdict,
            };
            match verdict {
                MutationVerdict::Failed(status) => {
                    return Err(item_status_error(
                        response.retry_after,
                        operation,
                        status,
                        response.body,
                        self.protocol,
                    ));
                }
                MutationVerdict::Unreadable(why) => {
                    return Err(self.uncertain_write_response(
                        operation,
                        StepEffect::Moved,
                        format!(
                            "DAV MOVE answered {} with an uncertain outcome: {why}",
                            response.status
                        ),
                        reconciliation_targets,
                        None,
                    ));
                }
                MutationVerdict::Completed => {}
            }
            self.confirm_write_target(operation, StepEffect::Moved, &reconciliation_targets, None)?;
            // The Destination the answered hop carried is where the resource
            // went. Reconstructing it from the first and final URLs is wrong
            // across several redirects, since each hop rebases the previous
            // hop's Destination, not the original one.
            let Some(moved_to) = sent_destination else {
                return Err(local_error(
                    operation,
                    "DAV MOVE succeeded without a recorded Destination",
                    self.protocol,
                ));
            };
            return Ok(Some(moved_to));
        }
        if matches!(
            response.status,
            StatusCode::METHOD_NOT_ALLOWED | StatusCode::NOT_IMPLEMENTED
        ) {
            return Ok(None);
        }
        Err(item_status_error(
            response.retry_after,
            operation,
            response.status,
            response.body,
            self.protocol,
        ))
    }
}

/// DAV's per-request hop policy for net's shared redirect walk.
///
/// DAV policy has no exchange loop or clock. An enterprise user expects a
/// relocation to preserve the query/write and its destination namespace, while
/// credentials reach only explicitly admitted origins. Net owns all evidence.
struct DavHopPolicy {
    dispatch: DavDispatch,
    operation: AccountOperation,
    effective_url: std::sync::Mutex<crate::DavHref>,
    /// The `Destination` header of the last hop sent, if it carried one.
    sent_destination: std::sync::Mutex<Option<String>>,
    redirected_targets: std::sync::Mutex<Vec<String>>,
    tracks_destination: bool,
    tracks_request_url: bool,
}

impl DavHopPolicy {
    fn local(&self, message: impl Into<String>) -> NetError {
        NetError::HopPolicy(Box::new(local_error(
            self.operation,
            message,
            self.dispatch.protocol,
        )))
    }
}

// The shared net error intentionally retains inline response evidence.
#[allow(clippy::result_large_err)]
impl HopPolicy for DavHopPolicy {
    fn method_rewrite(&self) -> MethodRewrite {
        // A GET representation cannot satisfy a DAV query or conditional write.
        // Return 303 to the caller rather than reporting that different work as done.
        MethodRewrite::PreserveAndRefuse303
    }

    fn admit(&self, _prior: Option<&Url>, next: &Url) -> Result<HopCredential, NetError> {
        if self.dispatch.trusted_origins.admit_url(next).is_err() {
            return Err(self.local(format!(
                "refusing to send DAV credentials to untrusted URL: {}",
                crate::url::diagnostic_origin(next.as_str())
            )));
        }
        match &self.dispatch.credentials {
            DispatchCredentials::Basic { username, password } => {
                let encoded = base64::engine::general_purpose::STANDARD
                    .encode(format!("{username}:{}", password.as_str()));
                let value = HeaderValue::from_str(&format!("Basic {encoded}"))
                    .map_err(|_| self.local("Basic credential contains header-invalid bytes"))?;
                Ok(HopCredential::Header(value))
            }
            DispatchCredentials::Bearer { token_source } => {
                Ok(HopCredential::Bearer(token_source.clone()))
            }
        }
    }

    fn rewrite_headers(
        &self,
        prior: &Url,
        next: &Url,
        headers: &mut HeaderMap,
    ) -> Result<(), NetError> {
        // Relocate the destination relative to the source's new namespace.
        // A destination on another origin is independent and stays verbatim.
        let rebased = headers
            .get(DESTINATION)
            .and_then(|value| value.to_str().ok())
            .and_then(|destination| rebase_destination(prior.as_str(), next, destination));
        if let Some(rebased) = rebased {
            if !self.dispatch.is_trusted_url(&rebased) {
                return Err(self.local(format!(
                    "refusing to name an untrusted DAV move destination after a redirect: {}",
                    crate::url::diagnostic_origin(&rebased)
                )));
            }
            let value =
                HeaderValue::from_str(&rebased).map_err(|error| self.local(error.to_string()))?;
            headers.insert(HeaderName::from_static(DESTINATION), value);
        }
        let target = if self.tracks_destination {
            self.sent_destination
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take()
        } else {
            self.tracks_request_url.then(|| {
                self.effective_url
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .as_str()
                    .to_owned()
            })
        };
        if let Some(target) = target {
            self.redirected_targets
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(target);
        }
        Ok(())
    }

    fn check_target(
        &self,
        method: &Method,
        url: &Url,
        headers: &HeaderMap,
    ) -> Result<(), NetError> {
        // A Destination header names a second write target (MOVE, COPY). It is
        // gated by the same admitted-origin set as the request URL, here rather
        // than in `move_resource`, because every DAV request - wrapper-built or
        // raw through `send_raw_request` - passes this check before each wire
        // hop, the first included. A consumer-supplied or redirect-rebased
        // destination must not steer a write to an origin the credential gate
        // would refuse. A Destination that is not absolute text names no
        // origin and is refused the same way.
        if let Some(destination) = headers.get(DESTINATION) {
            let trusted = destination
                .to_str()
                .is_ok_and(|destination| self.dispatch.is_trusted_url(destination));
            if !trusted {
                return Err(self.local(format!(
                    "refusing to name an untrusted DAV {method} destination: {}",
                    crate::url::diagnostic_origin(destination.to_str().unwrap_or_default())
                )));
            }
        }
        if let Some(guard) = &self.dispatch.request_guard {
            guard
                .check_target(method, url.as_str(), self.operation)
                .map_err(|error| NetError::HopPolicy(Box::new(error)))?;
            if let Some(destination) = headers
                .get(DESTINATION)
                .and_then(|value| value.to_str().ok())
            {
                guard
                    .check_target(method, destination, self.operation)
                    .map_err(|error| NetError::HopPolicy(Box::new(error)))?;
            }
        }
        // A poisoned lock still holds a plain href; overwriting it is sound.
        *self
            .effective_url
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) =
            crate::DavHref::from_url(url.clone()).map_err(|detail| self.local(detail))?;
        // The Destination this hop carries, recorded with its URL once both
        // guards passed: on a successful answer it is where the resource
        // went, whatever hop-by-hop rebasing produced it.
        *self
            .sent_destination
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = headers
            .get(DESTINATION)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        Ok(())
    }
}

/// What the response establishes about the mutation.
#[derive(Debug, PartialEq, Eq)]
enum MutationVerdict {
    /// A member refused the mutation.
    Failed(StatusCode),
    /// The response reports completion.
    Completed,
    /// The response proves neither; the reason is for diagnostics.
    Unreadable(&'static str),
}

fn successful_mutation_verdict(response: &DavResponse, single_target: bool) -> MutationVerdict {
    // A user moving an item expects the destination to hold it before we edit
    // that destination or remove the source. A 202 only acknowledges receipt.
    match response.status.as_u16() {
        200 | 201 | 204 => MutationVerdict::Completed,
        207 => read_mutation_multistatus(&response.body, single_target),
        _ => MutationVerdict::Unreadable("a status without a completion code"),
    }
}

/// Read a MOVE or DELETE 207 using response-level statuses. Propstats
/// describe properties and carry no evidence of mutation completion.
///
/// Each member must be a direct child of the root with an href and exactly
/// one response-level status. A well-shaped refusal (300 to 599) counts
/// even before a malformed tail. Completion requires a well-formed document
/// with at least one member and a terminal success (200, 201 or 204) for
/// each member. The request identifies the operation, so hrefs need no
/// source or destination matching.
fn read_mutation_multistatus(body: &str, single_target: bool) -> MutationVerdict {
    use crate::multistatus::{MultiStatusSink, PropSet, ResponseParts};
    use crate::xml::{DAV_NAMESPACE, XmlName};
    #[derive(Default)]
    struct NoProps;
    impl PropSet for NoProps {
        fn commit_from(&mut self, _staged: Self) {}
    }
    #[derive(Default)]
    struct Reader {
        failure: Option<u16>,
        members: usize,
        /// A member broke the shape: no verdict, refusal included, stands.
        malformed: Option<&'static str>,
        /// A well-shaped member gave no completion code.
        incomplete: Option<&'static str>,
    }
    impl MultiStatusSink for Reader {
        type Props = NoProps;
        fn element(
            &mut self,
            name: &XmlName,
            stack: &[XmlName],
            _parts: &mut ResponseParts<NoProps>,
        ) {
            if name.is(DAV_NAMESPACE, "response") && stack.len() != 1 {
                self.malformed
                    .get_or_insert("a response nested below the multistatus root");
            }
        }
        fn finish_response(&mut self, parts: &ResponseParts<NoProps>) {
            self.members += 1;
            if parts.response_status_has_child() {
                self.malformed
                    .get_or_insert("a member status with child markup");
                return;
            }
            if parts.response_status_count() != 1 {
                self.malformed
                    .get_or_insert("a member without exactly one status");
                return;
            }
            if parts.href().is_none() {
                self.malformed.get_or_insert("a member without an href");
                return;
            }
            match parts.response_status() {
                Some(code @ 300..=599) => {
                    self.failure.get_or_insert(code);
                }
                Some(200 | 201 | 204) => {}
                Some(_) => {
                    self.incomplete
                        .get_or_insert("a member without a completion code");
                }
                None => {
                    self.incomplete
                        .get_or_insert("a member without a readable status");
                }
            }
        }
    }
    let mut reader = Reader::default();
    let parsed = crate::multistatus::parse_multistatus(body, &mut reader);
    if let Some(why) = reader.malformed {
        return MutationVerdict::Unreadable(why);
    }
    // A PUT writes one resource. Multiple member outcomes cannot establish
    // what happened to that resource, even if some members report refusal.
    if single_target && (parsed.is_err() || reader.members != 1) {
        return MutationVerdict::Unreadable("expected a complete document with one PUT member");
    }
    if let Some(status) = reader
        .failure
        .and_then(|code| StatusCode::from_u16(code).ok())
    {
        return MutationVerdict::Failed(status);
    }
    if parsed.is_err() {
        return MutationVerdict::Unreadable("a malformed or truncated body");
    }
    if let Some(why) = reader.incomplete {
        return MutationVerdict::Unreadable(why);
    }
    if reader.members == 0 {
        return MutationVerdict::Unreadable("no member");
    }
    MutationVerdict::Completed
}

/// Re-express `destination` against the URL the source was redirected to.
///
/// The hop is applied as a relative resolution rather than as a string rewrite:
/// the destination is made relative to the pre-hop request URL, then joined onto
/// the post-hop one. That is what keeps a cross-collection move
/// cross-collection, where prefix arithmetic on the two paths would not:
/// `/cal/a/one.ics` to `/cal/b/one.ics`, redirected to `/dav/cal/a/one.ics`,
/// yields `/dav/cal/b/one.ics` rather than losing the `b`.
///
/// `None` when the hop does not apply: an unparseable URL on either side, or a
/// destination on a different origin than the source, which the source's own
/// relocation says nothing about. The caller then keeps the destination it had.
fn rebase_destination(previous: &str, next: &Url, destination: &str) -> Option<String> {
    let previous = Url::parse(previous).ok()?;
    let destination = Url::parse(destination).ok()?;
    let relative = previous.make_relative(&destination)?;
    Some(next.join(&relative).ok()?.to_string())
}

/// Decode a DAV response body.
///
/// RFC 4918 bodies are XML, whose declared default encoding is UTF-8. Lossy
/// rather than strict keeps a malformed byte behaving as it always has - a
/// replacement character, not a failed request.
fn decode_body(body: &Bytes) -> String {
    String::from_utf8_lossy(body).into_owned()
}

impl std::fmt::Debug for DavDispatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DavDispatch")
            .field("base_url", &self.base_url)
            .field("protocol", &self.protocol)
            .finish_non_exhaustive()
    }
}

/// Whether a DELETE's answer says the target is already gone, which is the end
/// state the DELETE was asking for. 404 and 410 both say so; nothing else does.
#[must_use]
/// A DAV response together with what the attempts before it prove.
#[derive(Debug)]
#[non_exhaustive]
pub struct Evidenced {
    pub response: DavResponse,
    /// An attempt before the final answer may have committed the request.
    pub earlier_may_have_committed: bool,
    /// The `Destination` header the final hop carried (MOVE, COPY), as
    /// rewritten for that hop after any redirects.
    pub sent_destination: Option<String>,
    reconciliation_targets: Vec<String>,
}

fn checks_target(error: &AccountError) -> bool {
    matches!(
        error.recovery(),
        RecoveryClass::Reconcile(advice)
            if advice.guidance.actions.contains(&ReconcileAction::CheckTarget)
    )
}

fn current_hop_may_have_committed(error: &NetError, followed_redirects: usize) -> bool {
    if matches!(
        error.terminal(),
        NetError::Status {
            code: StatusCode::PRECONDITION_FAILED,
            ..
        }
    ) {
        return false;
    }
    let mut direct = bifrost_net::AttemptLedger::default();
    let ledger = match error {
        NetError::AttemptHistory { evidence, .. } | NetError::LocalHold { evidence, .. } => {
            evidence.ledger()
        }
        _ => {
            direct.record_error(error, false);
            &direct
        }
    };
    let mut outcomes = ledger.outcomes().iter();
    // Each header rewrite follows a recorded redirect response. Earlier
    // same-hop attempts (including auth/rate refusals) belong to that URL.
    for _ in 0..followed_redirects {
        if outcomes.find(|outcome| matches!(outcome, bifrost_net::AttemptOutcome::Response(status) if status.is_redirection())).is_none() {
            return false;
        }
    }
    let mut current = bifrost_net::AttemptLedger::default();
    for outcome in outcomes {
        current.record(*outcome, false);
    }
    current.verdict() == bifrost_net::CommitEvidence::MayHaveCommitted
}

fn put_effect(operation: AccountOperation, headers: &HeaderMap) -> StepEffect {
    if !creates_with_put(headers) {
        return StepEffect::Updated;
    }
    // A create-only PUT during an update is the relocation fallback's copy.
    // Read-back can check its known destination without a client-id search.
    match operation {
        AccountOperation::ContactUpdate | AccountOperation::EventUpdate => StepEffect::Copied,
        _ => StepEffect::Created,
    }
}

fn creates_with_put(headers: &HeaderMap) -> bool {
    headers
        .get(reqwest::header::IF_NONE_MATCH)
        .is_some_and(|value| value == "*")
}

fn tracks_request_url(method: &Method, headers: &HeaderMap) -> bool {
    *method == Method::DELETE
        || (*method == Method::PUT
            && (creates_with_put(headers) || headers.contains_key(reqwest::header::IF_MATCH)))
}

fn reconciliation_target<'a>(
    method: &Method,
    url: &'a str,
    headers: &HeaderMap,
    destination: Option<&'a str>,
) -> Option<&'a str> {
    if method == *crate::MOVE {
        destination
    } else {
        tracks_request_url(method, headers).then_some(url)
    }
}

/// The one reading of "an earlier attempt may have committed": replay every
/// outcome before the final one into a fresh ledger as unreplayable, so net's
/// rule (a proven refusal such as 401 commits nothing) decides. The final
/// answer is excluded: it is the response being judged.
fn earlier_attempt_may_have_committed(response: &bifrost_net::Response) -> bool {
    let outcomes = response.evidence().ledger().outcomes();
    let mut prior = bifrost_net::AttemptLedger::default();
    for outcome in outcomes.iter().take(outcomes.len().saturating_sub(1)) {
        prior.record(*outcome, false);
    }
    prior.verdict() == bifrost_net::CommitEvidence::MayHaveCommitted
}

pub fn delete_target_already_gone(status: StatusCode) -> bool {
    crate::multistatus::is_missing_status(status.as_u16())
}

fn response_read_error_with_history(
    error: NetError,
    limit: usize,
    operation: AccountOperation,
    protocol: DavProtocol,
) -> AccountError {
    let mut builder = response_read_error(
        operation,
        format!("DAV response body exceeded the buffered ceiling ({limit} bytes)"),
        protocol,
    )
    .into_builder();
    let evidence = into_account_error(error, protocol, operation);
    for cause in evidence.chain().iter() {
        builder = builder.push_cause(cause.clone());
    }
    builder
        .try_build()
        .expect("valid DAV body failure evidence")
}

#[cfg(test)]
mod tests {
    use bifrost_net::{NetConfig, RetryPolicy, test_support::Canned};
    use bifrost_types::{
        AccountErrorKind, AuthErrorKind, Cause, ProtocolErrorKind, TransmissionState,
    };
    use reqwest::header::HeaderMap;
    use std::sync::atomic::Ordering;

    use super::*;
    use crate::test_support::{
        DavTranscript, dav_dropped_after_send, dav_redirect, dav_script, dav_script_empty,
        scripted_dav_net, scripted_dav_net_capped, transcripts,
    };
    use bifrost_net::TokenSource;

    const BASE: &str = "https://dav.example.test";

    #[tokio::test]
    async fn refused_url_diagnostics_never_contain_credentials_or_tokens() {
        for protocol in [DavProtocol::CalDav, DavProtocol::CardDav] {
            for raw in [
                "https://private-user:private-password@dav.example.test/cal?private-token#private-fragment",
                "https://private-user:private-password@[invalid/",
            ] {
                let script = dav_script_empty();
                let dispatch = DavDispatch::with_account_net(
                    scripted_dav_net(&script),
                    BASE,
                    DavCredentials::Password {
                        username: "account-user".to_string(),
                        password: "account-password".into(),
                    },
                    protocol,
                );
                let operation = AccountOperation::Discover;
                let errors = [
                    dispatch.auth_headers(raw, operation).await.unwrap_err(),
                    dispatch
                        .send_raw_request(DavRequest::new(Method::GET, raw), operation)
                        .await
                        .unwrap_err(),
                    dispatch
                        .move_resource(BASE, raw, None, operation)
                        .await
                        .unwrap_err(),
                    dispatch
                        .send_raw_request(
                            DavRequest::new(crate::MOVE.clone(), BASE).header(DESTINATION, raw),
                            operation,
                        )
                        .await
                        .unwrap_err(),
                ];
                for error in errors {
                    let diagnostic = format!("{error:?}");
                    assert!(diagnostic.contains("refusing"), "{diagnostic}");
                    assert!(!diagnostic.contains("private-"), "{diagnostic}");
                }
                assert!(script.requests().is_empty());
            }
            let script = dav_script([dav_redirect(
                StatusCode::TEMPORARY_REDIRECT,
                "https://private-user:private-password@dav.example.test/next?private-token",
            )]);
            let dispatch = DavDispatch::with_account_net(
                scripted_dav_net(&script),
                BASE,
                DavCredentials::Password {
                    username: "account-user".to_string(),
                    password: "account-password".into(),
                },
                protocol,
            );
            let error = dispatch
                .send_raw_request(
                    DavRequest::new(Method::GET, BASE),
                    AccountOperation::Discover,
                )
                .await
                .unwrap_err();
            // Inspect the local refusal, separately from retained server headers.
            assert!(
                error
                    .diagnostics()
                    .text
                    .iter()
                    .all(|text| !text.as_str().contains("private-"))
            );
            assert_eq!(script.requests().len(), 1);
        }
    }

    struct DispatchReachedGuard(std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>);

    impl DavRequestGuard for DispatchReachedGuard {
        fn check_target(
            &self,
            _method: &Method,
            _url: &str,
            _operation: AccountOperation,
        ) -> Result<(), AccountError> {
            if let Some(entered) = self
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take()
            {
                let _ = entered.send(());
            }
            Ok(())
        }
    }

    fn dispatch_at(net: AccountNet, base_url: &str) -> DavDispatch {
        DavDispatch::with_account_net(
            net,
            base_url,
            DavCredentials::Password {
                username: "user".to_string(),
                password: "pass".into(),
            },
            DavProtocol::CalDav,
        )
    }

    fn scripted_dispatch(net: AccountNet) -> DavDispatch {
        dispatch_at(net, BASE)
    }

    fn reconciles(error: &AccountError) -> bool {
        matches!(
            error.recovery(),
            RecoveryClass::Reconcile(advice)
                if advice.guidance.actions.contains(&ReconcileAction::CheckTarget)
        )
    }

    fn protocol_dispatch(net: AccountNet, protocol: DavProtocol) -> DavDispatch {
        DavDispatch::with_account_net(
            net,
            BASE,
            DavCredentials::Password {
                username: "user".into(),
                password: "pass".into(),
            },
            protocol,
        )
    }

    /// Parsing can erase empty userinfo. The raw spelling must be refused
    /// before the trusted parsed origin can dispatch any credentials.
    #[tokio::test]
    async fn raw_userinfo_is_refused_before_dispatch_for_both_protocols() {
        for protocol in [DavProtocol::CalDav, DavProtocol::CardDav] {
            let script = dav_script([answer(StatusCode::OK)]);
            let dispatch = protocol_dispatch(scripted_dav_net(&script), protocol);
            for url in [
                "https://@dav.example.test/private",
                "https://user:pass@dav.example.test/private",
            ] {
                let error = dispatch
                    .send_raw_request(
                        dispatch.request(Method::GET, url),
                        AccountOperation::SyncInventory,
                    )
                    .await
                    .expect_err("raw userinfo must be refused before normalization");
                assert!(matches!(error.kind(), AccountErrorKind::Request(_)));
                assert!(transcripts(&script).is_empty());
            }
        }
    }

    #[tokio::test]
    async fn credential_origins_and_redirect_admission_hold_for_both_protocols() {
        for protocol in [DavProtocol::CalDav, DavProtocol::CardDav] {
            let script = dav_script([
                answer(StatusCode::OK),
                dav_redirect(StatusCode::FOUND, "https://evil.test/stolen"),
            ]);
            let dispatch = protocol_dispatch(scripted_dav_net(&script), protocol);
            let get = |url| dispatch.request(Method::GET, url);
            dispatch
                .send_raw_request(get(BASE), AccountOperation::SyncInventory)
                .await
                .unwrap();
            dispatch
                .send_raw_request(
                    get("https://evil.test/stolen"),
                    AccountOperation::SyncInventory,
                )
                .await
                .unwrap_err();
            dispatch
                .send_raw_request(get(BASE), AccountOperation::SyncInventory)
                .await
                .unwrap_err();
            let sent = transcripts(&script);
            assert_eq!(sent.len(), 2);
            for request in sent {
                assert!(request.url.starts_with(BASE));
                assert_eq!(request.headers[AUTHORIZATION], "Basic dXNlcjpwYXNz");
            }
        }
    }

    #[tokio::test]
    async fn admitted_https_redirects_receive_credentials_but_plaintext_homes_do_not() {
        for protocol in [DavProtocol::CalDav, DavProtocol::CardDav] {
            let script = dav_script([
                dav_redirect(
                    StatusCode::MOVED_PERMANENTLY,
                    "https://homes.example.test/next/",
                ),
                answer(StatusCode::MULTI_STATUS),
            ]);
            let mut dispatch = protocol_dispatch(scripted_dav_net(&script), protocol);
            dispatch.admit_discovered_urls([
                "https://homes.example.test/home/".into(),
                "http://plain.example.test/home/".into(),
            ]);
            let response = dispatch
                .send_raw_request(
                    dispatch
                        .request(crate::PROPFIND.clone(), BASE)
                        .replay(bifrost_net::ReplayPolicy::Idempotent),
                    AccountOperation::SyncInventory,
                )
                .await
                .unwrap();
            assert_eq!(response.url.as_str(), "https://homes.example.test/next/");
            dispatch
                .send_raw_request(
                    dispatch.request(Method::GET, "http://plain.example.test/home/"),
                    AccountOperation::SyncInventory,
                )
                .await
                .unwrap_err();
            let sent = transcripts(&script);
            assert_eq!(sent.len(), 2);
            assert!(
                sent.iter()
                    .all(|request| request.url.starts_with("https://")),
                "no request, including its credentials, may reach the refused plaintext home"
            );
            assert_eq!(sent[0].url, format!("{BASE}/"));
            assert_eq!(sent[1].url, "https://homes.example.test/next/");
            assert_eq!(sent[1].method, *crate::PROPFIND);
            assert_eq!(
                sent[1].headers[AUTHORIZATION],
                sent[0].headers[AUTHORIZATION]
            );

            // A refusal after an admitted HTTPS hop must not put either a
            // request or its freshly minted credential on the refused wire.
            for refused in [
                "http://plain.example.test/home/",
                "https://unadmitted.example.test/home/",
            ] {
                let script = dav_script([dav_redirect(StatusCode::FOUND, refused)]);
                let mut dispatch = protocol_dispatch(scripted_dav_net(&script), protocol);
                dispatch.admit_discovered_urls([
                    "https://homes.example.test/home/".into(),
                    "http://plain.example.test/home/".into(),
                ]);
                dispatch
                    .send_raw_request(
                        dispatch.request(Method::GET, "https://homes.example.test/home/"),
                        AccountOperation::SyncInventory,
                    )
                    .await
                    .expect_err("unadmitted redirect is refused");
                let sent = transcripts(&script);
                assert_eq!(sent.len(), 1);
                assert_eq!(sent[0].url, "https://homes.example.test/home/");
                assert_eq!(sent[0].headers[AUTHORIZATION], "Basic dXNlcjpwYXNz");
                assert!(sent.iter().all(|request| request.url != refused));
            }
        }
    }

    #[tokio::test]
    async fn both_protocols_allow_the_configured_redirect_hop_count() {
        for protocol in [DavProtocol::CalDav, DavProtocol::CardDav] {
            let max_hops = usize::from(bifrost_net::DEFAULT_MAX_HOPS);
            let script = dav_script(
                (0..max_hops)
                    .map(|_| dav_redirect(StatusCode::TEMPORARY_REDIRECT, "/next"))
                    .chain([answer(StatusCode::NO_CONTENT)]),
            );
            let dispatch = protocol_dispatch(scripted_dav_net(&script), protocol);
            dispatch
                .delete_resource(&format!("{BASE}/next"), AccountOperation::SyncInventory)
                .await
                .unwrap();
            assert_eq!(transcripts(&script).len(), max_hops + 1);
        }
    }

    #[tokio::test]
    async fn statuses_as_data_preserves_complete_dav_bodies_without_status_retries() {
        for protocol in [DavProtocol::CalDav, DavProtocol::CardDav] {
            for status in [
                StatusCode::FORBIDDEN,
                StatusCode::GONE,
                StatusCode::PRECONDITION_FAILED,
                StatusCode::NOT_IMPLEMENTED,
            ] {
                let body = format!(
                    "{}<D:valid-sync-token/>",
                    " ".repeat(bifrost_net::STATUS_BODY_CAP + 1)
                );
                let script = dav_script([Canned::Response {
                    status,
                    headers: HeaderMap::new(),
                    body: Bytes::from(body.clone()),
                }]);
                let dispatch = protocol_dispatch(scripted_dav_net(&script), protocol);
                let (dispatch, tally) = dispatch.metered();
                let response = dispatch
                    .send_raw_request(
                        dispatch
                            .request(crate::REPORT.clone(), BASE)
                            .replay(bifrost_net::ReplayPolicy::Idempotent),
                        AccountOperation::SyncChanges,
                    )
                    .await
                    .unwrap();
                assert_eq!(response.status, status);
                assert_eq!(response.body, body);
                assert_eq!(tally.take(), body.len() as u64);
                assert_eq!(transcripts(&script).len(), 1);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn batch_tally_counts_raw_bodies_across_retries_and_redirects() {
        let response = |status, body: &'static [u8]| Canned::Response {
            status,
            headers: HeaderMap::new(),
            body: Bytes::from_static(body),
        };
        let mut redirect_headers = HeaderMap::new();
        redirect_headers.insert(reqwest::header::LOCATION, "/next".parse().unwrap());
        let script = dav_script([
            response(StatusCode::SERVICE_UNAVAILABLE, b"retry"),
            Canned::Response {
                status: StatusCode::TEMPORARY_REDIRECT,
                headers: redirect_headers,
                body: Bytes::from_static(b"hop"),
            },
            response(StatusCode::OK, b"\xff\xfe"),
            response(StatusCode::OK, b"unrelated"),
            response(StatusCode::OK, b"second"),
        ]);
        let dispatch = scripted_dispatch(scripted_dav_net(&script));
        let (first, first_tally) = dispatch.metered();
        let (second, second_tally) = dispatch.metered();
        let operation = AccountOperation::SyncInventory;
        let result = first
            .send_raw_request(first.request(Method::GET, BASE), operation)
            .await
            .unwrap();
        assert_eq!(result.body.len(), 6, "lossy UTF-8 expands the two bytes");
        dispatch
            .send_raw_request(dispatch.request(Method::GET, BASE), operation)
            .await
            .unwrap();
        second
            .send_raw_request(second.request(Method::GET, BASE), operation)
            .await
            .unwrap();
        assert_eq!(
            first_tally.take(),
            10,
            "retry + redirect + raw success body"
        );
        assert_eq!(second_tally.take(), 6, "other streams cannot contribute");
        assert_eq!(first_tally.take(), 0, "a batch consumes its tally once");
        assert_eq!(transcripts(&script).len(), 5);
    }

    /// A `MOVE` dropped mid-flight must reconcile, not replay.
    ///
    /// `MOVE` is an extension method, so `bifrost-net` never replays it on the
    /// wire - but classification is a separate question, decided by the
    /// `AccountOperation` table, and a relocate runs under `EventUpdate` /
    /// `ContactUpdate`, which that table calls idempotent. Without the
    /// request-level declaration the drop derives `Retry(SameRequest)`; the
    /// engine re-issues the update, which GETs the source URL the committed
    /// MOVE already emptied, and a move that SUCCEEDED is reported as
    /// `NotFound` -> `ProviderRefused`.
    ///
    /// Exactly one drop is scripted, so a replay would exhaust the script and
    /// panic rather than pass quietly.
    #[tokio::test]
    async fn a_dropped_move_reconciles_rather_than_replaying() {
        let script = dav_script([dav_dropped_after_send()]);
        let dispatch = scripted_dispatch(scripted_dav_net(&script));

        let error = dispatch
            .move_resource(
                &format!("{BASE}/cal/a/one.ics"),
                &format!("{BASE}/cal/b/one.ics"),
                None,
                AccountOperation::EventUpdate,
            )
            .await
            .expect_err("a dropped MOVE must fail");

        assert_eq!(
            transcripts(&script).len(),
            1,
            "the dropped MOVE must not be replayed"
        );
        assert!(
            reconciles(&error),
            "a dropped MOVE must reconcile against the destination: {:?}",
            error.recovery()
        );
    }

    /// BITES the 207 MOVE: a Multi-Status naming a failed member is that
    /// member's refusal, not a committed move. A 207 naming only successes
    /// still moves.
    #[tokio::test]
    async fn a_move_answered_207_with_a_failed_member_is_refused() {
        let multistatus = |status: &str| Canned::Response {
            status: StatusCode::MULTI_STATUS,
            headers: HeaderMap::new(),
            body: Bytes::from(format!(
                r#"<?xml version="1.0"?><d:multistatus xmlns:d="DAV:"><d:response><d:href>/cal/a/one.ics</d:href><d:status>HTTP/1.1 {status}</d:status></d:response></d:multistatus>"#
            )),
        };
        let script = dav_script([multistatus("423 Locked"), multistatus("201 Created")]);
        let dispatch = scripted_dispatch(scripted_dav_net(&script));
        let (from, to) = (
            format!("{BASE}/cal/a/one.ics"),
            format!("{BASE}/cal/b/one.ics"),
        );
        let relocate = || dispatch.move_resource(&from, &to, None, AccountOperation::EventUpdate);
        let error = relocate().await.expect_err("a refused member is no move");
        assert_eq!(
            error.diagnostics().status,
            Some(423),
            "the member's own status classifies it: {error:?}"
        );
        assert_eq!(
            relocate()
                .await
                .expect("a 207 of successes moves")
                .as_deref(),
            Some(format!("{BASE}/cal/b/one.ics").as_str())
        );
    }

    /// BITES the unreadable 207 MOVE: a Multi-Status that proves neither a
    /// refusal nor a completed move is an outcome to reconcile against the
    /// target, never a committed move and never a retryable refusal.
    #[tokio::test]
    async fn a_move_answered_207_with_an_unreadable_body_reconciles() {
        let member = |status: &str| {
            format!(
                "<d:response><d:href>/cal/a/one.ics</d:href><d:status>{status}</d:status></d:response>"
            )
        };
        let document = |inner: String| {
            format!(r#"<?xml version="1.0"?><d:multistatus xmlns:d="DAV:">{inner}</d:multistatus>"#)
        };
        let bodies = [
            // Truncated before `</response>`.
            r#"<?xml version="1.0"?><d:multistatus xmlns:d="DAV:"><d:response><d:href>/cal/a/one.ics</d:href><d:status>HTTP/1.1 201 Cre"#.to_string(),
            // Truncated after a complete success member.
            format!(
                r#"<?xml version="1.0"?><d:multistatus xmlns:d="DAV:">{}<d:resp"#,
                member("HTTP/1.1 201 Created")
            ),
            "not xml at all".to_string(),
            document(String::new()),
            document(member("garbage")),
            document(member("bad<d:x/>HTTP/1.1 204 No Content")),
            document(member("bad<d:x></d:x>HTTP/1.1 423 Locked")),
            document(format!(
                "{}{}",
                member("HTTP/1.1 423 Locked"),
                member("bad<d:x/>HTTP/1.1 204 No Content")
            )),
            document("<d:response><d:href>/cal/a/one.ics</d:href><d:status/></d:response>".to_string()),
            document(member("HTTP/1.1 202 Accepted")),
            document(member("HTTP/1.1 207 Multi-Status")),
            document("<d:response><d:status>HTTP/1.1 201 Created</d:status></d:response>".to_string()),
            document("<d:response><d:href>/intended<d:x/>/other</d:href><d:status>HTTP/1.1 201 Created</d:status></d:response>".to_string()),
            // A garbled response status beside a failed propstat: the
            // propstat describes a property, not the move.
            document("<d:response><d:href>/cal/a/one.ics</d:href><d:status>garbage</d:status><d:propstat><d:prop/><d:status>HTTP/1.1 404 Not Found</d:status></d:propstat></d:response>".to_string()),
            document("<d:response><d:href>/cal/a/one.ics</d:href><d:status>HTTP/1.1 201 Created</d:status><d:status>HTTP/1.1 201 Created</d:status></d:response>".to_string()),
            document(format!("<x:wrap xmlns:x=\"urn:x\">{}</x:wrap>", member("HTTP/1.1 201 Created"))),
            // A nested refusal is no more evidence than a nested success.
            document(format!("<x:wrap xmlns:x=\"urn:x\">{}</x:wrap>", member("HTTP/1.1 423 Locked"))),
            // An empty status hidden behind a readable one.
            document("<d:response><d:href>/cal/a/one.ics</d:href><d:status/><d:status>HTTP/1.1 201 Created</d:status></d:response>".to_string()),
            document("<d:response><d:href>/cal/a/one.ics</d:href><d:status/><d:status>HTTP/1.1 503 Service Unavailable</d:status></d:response>".to_string()),
            document("<d:response><d:status>HTTP/1.1 503 Service Unavailable</d:status></d:response>".to_string()),
            document(member("HTTP/1.1 100 Continue")),
            // Text after the root closes.
            format!("{}trailing", document(member("HTTP/1.1 201 Created"))),
        ];
        for body in bodies {
            let script = dav_script([Canned::Response {
                status: StatusCode::MULTI_STATUS,
                headers: HeaderMap::new(),
                body: Bytes::from(body.clone()),
            }]);
            let dispatch = scripted_dispatch(scripted_dav_net(&script));
            let error = dispatch
                .move_resource(
                    &format!("{BASE}/cal/a/one.ics"),
                    &format!("{BASE}/cal/b/one.ics"),
                    None,
                    AccountOperation::EventUpdate,
                )
                .await
                .expect_err(&format!("an unreadable 207 is no move: {body}"));
            assert!(
                matches!(
                    error.kind(),
                    AccountErrorKind::Protocol(ProtocolErrorKind::PartialResponse)
                ),
                "{body}: {:?}",
                error.kind()
            );
            assert!(acknowledged(&error), "{body}");
            assert!(reconciles(&error), "{body}: {:?}", error.recovery());
        }
        // A refusal closed before a malformed tail still refuses.
        assert_eq!(
            read_mutation_multistatus(
                &format!(
                    r#"<?xml version="1.0"?><d:multistatus xmlns:d="DAV:">{}<d:resp"#,
                    member("HTTP/1.1 423 Locked")
                ),
                false
            ),
            MutationVerdict::Failed(StatusCode::LOCKED)
        );
        for code in ["200 OK", "201 Created", "204 No Content"] {
            assert_eq!(
                read_mutation_multistatus(&document(member(&format!("HTTP/1.1 {code}"))), false),
                MutationVerdict::Completed,
                "{code}"
            );
        }
    }

    /// A relative native id lands UNDER the configured base path, and the two
    /// resolution branches agree on that.
    ///
    /// `around()` trims the base's trailing slash, and `Url::join` reads a
    /// slashless path as naming a resource, so the parsed branch used to replace
    /// the base's last segment: an account configured at `/dav` resolved
    /// `cal/one.ics` to `/cal/one.ics`, outside the collection it lives in. The
    /// string fallback for an unparseable base appended instead, so the same id
    /// resolved two different ways depending on whether the base parsed.
    ///
    /// The root-relative and absolute cases are pinned alongside because they
    /// are deliberately NOT append: an href the server names with a leading `/`
    /// is root-relative per RFC 3986, and replacing the base's whole path is the
    /// right answer for it.
    #[test]
    fn a_relative_id_resolves_under_the_base_path_on_both_branches() {
        let dispatch = dispatch_at(
            scripted_dav_net(&dav_script_empty()),
            "https://dav.example.test/dav/",
        );
        assert_eq!(
            dispatch.resolve_url("cal/one.ics"),
            "https://dav.example.test/dav/cal/one.ics",
            "a relative id belongs under the configured base path"
        );
        assert_eq!(
            dispatch.resolve_url("/cal/one.ics"),
            "https://dav.example.test/cal/one.ics",
            "a root-relative href replaces the base path"
        );
        assert_eq!(
            dispatch.resolve_url("https://other.example.test/cal/one.ics"),
            "https://other.example.test/cal/one.ics",
            "an absolute href is returned verbatim"
        );

        for href in ["mailto:one.ics", "urn:uuid:one", "ftp://other.test/one.ics"] {
            assert_eq!(
                dispatch.resolve_url(href),
                format!("https://dav.example.test/dav/{href}")
            );
        }
        assert_eq!(
            dispatch.resolve_url("HTTPS://other.example.test/cal/one.ics"),
            "HTTPS://other.example.test/cal/one.ics"
        );

        // The fallback branch, reached only when the base does not parse, must
        // give a relative id the same shape.
        let unparseable = dispatch_at(scripted_dav_net(&dav_script_empty()), "not a url/dav");
        assert_eq!(
            unparseable.resolve_url("cal/one.ics"),
            "not a url/dav/cal/one.ics"
        );
    }

    /// A first hop to an origin discovery never admitted is refused before
    /// anything is sent. `DavRequest::new` is public, so an external caller
    /// can skip `auth_headers`; the empty script panics if the walk sends.
    #[tokio::test]
    async fn an_untrusted_first_hop_is_refused_before_sending() {
        let script = dav_script_empty();
        let dispatch = scripted_dispatch(scripted_dav_net(&script));

        let error = dispatch
            .send_raw_request(
                DavRequest::new(Method::GET, "https://elsewhere.example.test/cal/"),
                AccountOperation::EventGet,
            )
            .await
            .expect_err("an untrusted first hop must be refused");

        assert!(transcripts(&script).is_empty(), "nothing may be sent");
        assert!(
            matches!(error.kind(), AccountErrorKind::Request(_)),
            "a local refusal, not a wire failure: {:?}",
            error.kind()
        );
    }

    /// A raw MOVE or COPY naming a Destination on an unadmitted origin is
    /// refused before anything is sent, exactly as `move_resource` refuses it.
    /// `DavRequest::new` is public, so the Destination gate cannot live only on
    /// the wrapper. The request URL itself is trusted here; the empty script
    /// panics if the walk sends.
    #[tokio::test]
    async fn a_raw_move_or_copy_to_an_untrusted_destination_is_refused_before_sending() {
        for method in [b"MOVE".as_slice(), b"COPY".as_slice()] {
            let script = dav_script_empty();
            let dispatch = scripted_dispatch(scripted_dav_net(&script));
            let method = Method::from_bytes(method).unwrap();
            let error = dispatch
                .send_raw_request(
                    DavRequest::new(method.clone(), format!("{BASE}/cal/a/one.ics"))
                        .header(DESTINATION, "https://elsewhere.example.test/cal/b/one.ics")
                        .replay(bifrost_net::ReplayPolicy::Never),
                    AccountOperation::EventUpdate,
                )
                .await
                .expect_err("an untrusted destination must be refused");
            assert!(
                transcripts(&script).is_empty(),
                "{method}: nothing may be sent"
            );
            assert!(
                matches!(error.kind(), AccountErrorKind::Request(_)),
                "{method}: a local refusal, not a wire failure: {:?}",
                error.kind()
            );
        }
    }

    #[tokio::test]
    async fn dav_relocations_preserve_report_and_surface_303_as_data() {
        for status in [
            StatusCode::MOVED_PERMANENTLY,
            StatusCode::FOUND,
            StatusCode::SEE_OTHER,
            StatusCode::TEMPORARY_REDIRECT,
            StatusCode::PERMANENT_REDIRECT,
        ] {
            let script = dav_script([dav_redirect(status, "/relocated"), answer(StatusCode::OK)]);
            let dispatch = scripted_dispatch(scripted_dav_net(&script));
            let method = Method::from_bytes(b"REPORT").unwrap();
            let response = dispatch
                .send_raw_request(
                    DavRequest::new(method.clone(), format!("{BASE}/start")).body("query"),
                    AccountOperation::EventGet,
                )
                .await
                .unwrap();
            let sent = transcripts(&script);
            if status == StatusCode::SEE_OTHER {
                assert_eq!(response.status, status);
                assert_eq!(sent.len(), 1);
            } else {
                assert_eq!(sent.len(), 2);
                assert_eq!(sent[1].method, method);
                assert_eq!(sent[1].body, "query");
                assert_eq!(response.url.as_str(), format!("{BASE}/relocated"));
            }
        }
    }

    /// A redirect of the SOURCE rebases the `Destination` on the same hop.
    ///
    /// The walk rebuilds each hop from the previous request's headers, so a MOVE
    /// redirected into a new collection namespace kept a `Destination` naming
    /// the pre-redirect one - the server was asked to write where it had just
    /// said the source no longer lives. The move here is cross-collection, which
    /// is the shape prefix arithmetic gets wrong: `b` must survive the rebase.
    #[tokio::test]
    async fn a_redirected_move_rebases_its_destination_on_the_same_hop() {
        let script = dav_script([
            dav_redirect(StatusCode::MOVED_PERMANENTLY, "/dav/cal/a/one.ics"),
            Canned::Response {
                status: StatusCode::NO_CONTENT,
                headers: HeaderMap::new(),
                body: Bytes::new(),
            },
        ]);
        let dispatch = scripted_dispatch(scripted_dav_net(&script));

        let error = dispatch
            .move_resource(
                &format!("{BASE}/cal/a/one.ics"),
                &format!("{BASE}/cal/b/one.ics"),
                None,
                AccountOperation::EventUpdate,
            )
            .await
            .expect_err("the earlier destination is still unresolved");
        assert!(reconciles(&error));
        assert_eq!(
            error.scope().and_then(ErrorScope::object_id),
            Some(format!("{BASE}/dav/cal/b/one.ics").as_str()),
            "the final destination is the first read-back target"
        );

        let sent = transcripts(&script);
        assert_eq!(sent.len(), 2, "one hop, then the redirected MOVE");
        let destination = |hop: &DavTranscript| {
            hop.headers
                .get(DESTINATION)
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default()
                .to_string()
        };
        assert_eq!(
            destination(&sent[0]),
            format!("{BASE}/cal/b/one.ics"),
            "the first attempt names the destination the caller gave"
        );
        assert_eq!(sent[1].url, format!("{BASE}/dav/cal/a/one.ics"));
        assert_eq!(
            destination(&sent[1]),
            format!("{BASE}/dav/cal/b/one.ics"),
            "the destination must follow the source into the new namespace"
        );
    }

    /// A DELETE replays after a mid-flight drop, and a target already gone is
    /// a success - the two halves of the dav-D1 ruling, which only hold
    /// together: the replay is safe BECAUSE the 404 a replayed landed DELETE
    /// answers is absorbed. Ablation: with the 404 arm removed the second case
    /// reports a successful delete as `NotFound`; with the request declared
    /// unreplayable the first case starves on the script.
    #[tokio::test]
    async fn a_delete_replays_and_reads_a_gone_target_as_success() {
        let gone = |status: StatusCode| Canned::Response {
            status,
            headers: HeaderMap::new(),
            body: bytes::Bytes::new(),
        };
        for (script, requests, label) in [
            (
                dav_script([dav_dropped_after_send(), gone(StatusCode::NO_CONTENT)]),
                2,
                "a drop before the server saw the DELETE replays and lands",
            ),
            (
                dav_script([dav_dropped_after_send(), gone(StatusCode::NOT_FOUND)]),
                2,
                "a drop after the DELETE landed replays, answers 404, and succeeds",
            ),
            (
                dav_script([gone(StatusCode::GONE)]),
                1,
                "a target already gone is the delete's end state",
            ),
        ] {
            let dispatch = scripted_dispatch(scripted_dav_net(&script));
            dispatch
                .delete_resource(
                    &format!("{BASE}/cal/one.ics"),
                    AccountOperation::EventDelete,
                )
                .await
                .unwrap_or_else(|error| panic!("{label}: {error:?}"));
            assert_eq!(transcripts(&script).len(), requests, "{label}");
        }
    }

    #[tokio::test]
    async fn a_put_answered_207_checks_the_write_outcome() {
        let member = |status: &str| {
            format!(
                "<d:response><d:href>/item.ics</d:href><d:status>{status}</d:status></d:response>"
            )
        };
        let response = |members: &str| {
            replay_dav_response(
                StatusCode::MULTI_STATUS,
                &format!(r#"<d:multistatus xmlns:d="DAV:">{members}</d:multistatus>"#),
            )
        };
        let completed = member("HTTP/1.1 201 Created");
        let refused = member("HTTP/1.1 423 Locked");
        let script = dav_script([
            response(&refused),
            response(&completed),
            response(""),
            response(&format!("{completed}{refused}")),
            response(&member("bad<d:x/>HTTP/1.1 204 No Content")),
            dav_dropped_after_send(),
            response(&refused),
        ]);
        let dispatch = scripted_dispatch(scripted_dav_net(&script));
        let put = |operation, replay| {
            dispatch.send_put_request(
                DavRequest::new(Method::PUT, format!("{BASE}/item.ics")).replay(replay),
                operation,
                None,
            )
        };
        let never = bifrost_net::ReplayPolicy::Never;
        let error = put(AccountOperation::EventUpdate, never)
            .await
            .expect_err("a refused member prevents the write");
        assert_eq!(error.diagnostics().status, Some(423));
        let evidence = put(AccountOperation::EventCreate, never)
            .await
            .expect("a completed member confirms the write");
        assert_eq!(evidence.response.url.as_str(), format!("{BASE}/item.ics"));
        for (operation, replay) in [
            (AccountOperation::EventCreate, never),
            (AccountOperation::EventUpdate, never),
            (AccountOperation::EventUpdate, never),
            (
                AccountOperation::ContactUpdate,
                bifrost_net::ReplayPolicy::IdempotentUnlessConditional,
            ),
        ] {
            let error = put(operation, replay)
                .await
                .expect_err("the PUT outcome is uncertain");
            assert!(acknowledged(&error));
            assert!(reconciles(&error));
        }
        assert_eq!(transcripts(&script).len(), 7);
    }

    #[tokio::test]
    async fn a_delete_answered_207_checks_member_outcomes() {
        let member = |status: &str| {
            format!(
                "<d:response><d:href>/item.ics</d:href><d:status>HTTP/1.1 {status}</d:status></d:response>"
            )
        };
        let response = |members: &str, tail: &str| {
            replay_dav_response(
                StatusCode::MULTI_STATUS,
                &format!(r#"<d:multistatus xmlns:d="DAV:">{members}</d:multistatus>{tail}"#),
            )
        };
        let completed = member("204 No Content");
        let refused = member("423 Locked");
        let script = dav_script([
            response(&format!("{completed}{refused}"), ""),
            response(&completed, ""),
            response(&completed, "garbage>"),
            response("", ""),
            response(&member("404 Not Found"), ""),
            dav_dropped_after_send(),
            response(&refused, ""),
            response(&refused, ""),
        ]);
        let dispatch = scripted_dispatch(scripted_dav_net(&script));
        let url = format!("{BASE}/item.ics");
        let delete = || dispatch.delete_resource(&url, AccountOperation::EventDelete);
        let error = delete()
            .await
            .expect_err("a refused member prevents deletion");
        assert_eq!(error.diagnostics().status, Some(423));
        delete()
            .await
            .expect("a completed member confirms deletion");
        for _ in 0..4 {
            let error = delete().await.expect_err("the DELETE outcome is uncertain");
            assert!(acknowledged(&error));
            assert!(reconciles(&error));
        }
        let conditional = DavRequest::new(Method::DELETE, &url)
            .header("If-Match", r#""v1""#)
            .replay(bifrost_net::ReplayPolicy::Never);
        let error = dispatch
            .send_item_status_request(conditional, AccountOperation::EventDelete)
            .await
            .expect_err("a conditional DELETE also reads member refusals");
        assert_eq!(error.diagnostics().status, Some(423));
        assert_eq!(transcripts(&script).len(), 8);
    }

    fn replay_dav_response(status: StatusCode, body: &str) -> Canned {
        Canned::Response {
            status,
            headers: HeaderMap::new(),
            body: Bytes::copy_from_slice(body.as_bytes()),
        }
    }

    #[tokio::test]
    async fn an_undeclared_conditional_put_drop_reconciles() {
        let script = dav_script([
            dav_dropped_after_send(),
            replay_dav_response(StatusCode::NO_CONTENT, ""),
        ]);
        let dispatch = scripted_dispatch(scripted_dav_net(&script));
        let error = dispatch
            .send_raw_request(
                DavRequest::new(Method::PUT, format!("{BASE}/one.ics")).header("If-Match", "v1"),
                AccountOperation::EventUpdate,
            )
            .await
            .unwrap_err();
        assert!(reconciles(&error));
        assert_eq!(transcripts(&script).len(), 1);
    }

    #[tokio::test]
    async fn a_status_after_a_possible_commit_is_not_read_as_data() {
        for (method, code, operation) in [
            (Method::PUT, 412, AccountOperation::EventUpdate),
            (Method::DELETE, 404, AccountOperation::EventDelete),
            (crate::MOVE.clone(), 404, AccountOperation::EventUpdate),
        ] {
            let script = dav_script([
                dav_redirect(StatusCode::TEMPORARY_REDIRECT, "/relocated"),
                answer(StatusCode::from_u16(code).unwrap()),
            ]);
            let dispatch = scripted_dispatch(scripted_dav_net(&script));
            let error = dispatch
                .send_raw_request(
                    DavRequest::new(method, format!("{BASE}/one.ics"))
                        .replay(bifrost_net::ReplayPolicy::Never),
                    operation,
                )
                .await
                .unwrap_err();
            assert!(reconciles(&error), "status {code}: {error:?}");
            assert_eq!(transcripts(&script).len(), 2);
        }
        // A refusal on the new hop leaves the earlier MOVE unresolved.
        for code in [StatusCode::METHOD_NOT_ALLOWED, StatusCode::NOT_IMPLEMENTED] {
            let script = dav_script([
                dav_redirect(StatusCode::TEMPORARY_REDIRECT, "/relocated"),
                answer(code),
            ]);
            let dispatch = scripted_dispatch(scripted_dav_net(&script));
            let error = dispatch
                .send_raw_request(
                    DavRequest::new(crate::MOVE.clone(), format!("{BASE}/one.ics"))
                        .replay(bifrost_net::ReplayPolicy::Never),
                    AccountOperation::EventUpdate,
                )
                .await
                .unwrap_err();
            assert!(reconciles(&error));
            assert_eq!(transcripts(&script).len(), 2);
        }
    }

    #[tokio::test]
    async fn an_unreplayable_dav_status_stops_before_the_next_reply() {
        for (method, terminal) in [
            (Method::PUT, StatusCode::PRECONDITION_FAILED),
            (Method::DELETE, StatusCode::NOT_FOUND),
            (
                Method::from_bytes(b"MOVE").unwrap(),
                StatusCode::METHOD_NOT_ALLOWED,
            ),
        ] {
            let script = dav_script([
                replay_dav_response(StatusCode::SERVICE_UNAVAILABLE, "unknown"),
                replay_dav_response(terminal, "unused"),
            ]);
            let dispatch = scripted_dispatch(scripted_dav_net(&script));
            // PUT and DELETE are unreplayable because they are conditional;
            // MOVE is unreplayable by its method default.
            let mut request = DavRequest::new(method.clone(), format!("{BASE}/one.ics"));
            if method != Method::from_bytes(b"MOVE").unwrap() {
                request = request.header("If-Match", "v1");
            }
            let error = dispatch
                .send_raw_request(request, AccountOperation::EventUpdate)
                .await
                .unwrap_err();
            assert!(reconciles(&error));
            assert_eq!(transcripts(&script).len(), 1);
            assert_eq!(script.remaining(), 1);
        }
        for status in [StatusCode::METHOD_NOT_ALLOWED, StatusCode::NOT_IMPLEMENTED] {
            // Both refusals are selected as data before retry handling. One
            // response is sufficient even for the otherwise retryable 501.
            let script = dav_script([replay_dav_response(status, "unsupported")]);
            let dispatch = scripted_dispatch(scripted_dav_net(&script));
            assert!(
                dispatch
                    .move_resource(
                        &format!("{BASE}/one.ics"),
                        &format!("{BASE}/two.ics"),
                        None,
                        AccountOperation::EventUpdate
                    )
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        let script = dav_script([replay_dav_response(
            StatusCode::PRECONDITION_FAILED,
            "conflict",
        )]);
        let dispatch = scripted_dispatch(scripted_dav_net(&script));
        let error = dispatch
            .send_status_request(
                DavRequest::new(Method::PUT, format!("{BASE}/one.ics")).header("If-Match", "v1"),
                AccountOperation::EventUpdate,
            )
            .await
            .unwrap_err();
        assert_eq!(error.kind(), &AccountErrorKind::ConcurrencyConflict);
        let script = dav_script([
            answer(StatusCode::UNAUTHORIZED),
            answer(StatusCode::PRECONDITION_FAILED),
        ]);
        let refreshes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let dispatch = DavDispatch::with_account_net(
            scripted_dav_net(&script),
            BASE,
            DavCredentials::OAuth2 {
                identity: (),
                token_source: Arc::new(RotatingTokenSource {
                    refreshes: Arc::clone(&refreshes),
                }),
            },
            DavProtocol::CalDav,
        );
        let error = dispatch
            .send_status_request(
                DavRequest::new(Method::PUT, format!("{BASE}/one.ics")).header("If-Match", "v1"),
                AccountOperation::EventUpdate,
            )
            .await
            .unwrap_err();
        assert_eq!(error.kind(), &AccountErrorKind::ConcurrencyConflict);
        assert_eq!(refreshes.load(Ordering::Relaxed), 1);
        assert_eq!(transcripts(&script).len(), 2);
    }

    /// An oversized response on an unreplayable request reconciles too.
    ///
    /// `response_read_error` mints `Protocol(PartialResponse)` with an
    /// ACKNOWLEDGED attempt, and `derive_protocol` routes that purely by
    /// idempotency - so this arm needs the same declaration the transport arm
    /// does. The case that bites is the copy leg of the MOVE fallback: a
    /// create-PUT under `EventUpdate`, which the operation table calls
    /// idempotent, deriving `Retry(SameRequest)` whose replay answers 412 at
    /// the destination the first attempt already occupied - forever.
    #[tokio::test]
    async fn an_oversized_response_on_an_unreplayable_request_reconciles() {
        let oversized = || Canned::Response {
            status: StatusCode::CREATED,
            headers: HeaderMap::new(),
            body: Bytes::from(vec![b'x'; 64]),
        };
        for idempotent in [true, false] {
            let script = dav_script([oversized()]);
            let dispatch = scripted_dispatch(scripted_dav_net_capped(&script, Some(8)));
            let url = format!("{BASE}/cal/b/one.ics");
            let request = DavRequest::new(Method::PUT, &url)
                .header("If-None-Match", "*")
                .headers(
                    dispatch
                        .auth_headers(&url, AccountOperation::EventUpdate)
                        .await
                        .expect("credentials mint for the base origin"),
                )
                .idempotent(idempotent)
                .body("BEGIN:VCALENDAR\r\nEND:VCALENDAR\r\n".to_string());

            let error = dispatch
                .send_raw_request(request, AccountOperation::EventUpdate)
                .await
                .expect_err("an oversized body must fail");

            assert!(
                matches!(
                    error.kind(),
                    AccountErrorKind::Protocol(ProtocolErrorKind::PartialResponse)
                ),
                "idempotent={idempotent}: {:?}",
                error.kind()
            );
            if idempotent {
                // The control: an ordinary replayable request keeps the retry
                // classification, so the assertion below is about the
                // declaration rather than about the arm as a whole.
                assert!(
                    matches!(error.recovery(), RecoveryClass::Retry(_)),
                    "a replayable request may retry: {:?}",
                    error.recovery()
                );
            } else {
                assert!(
                    reconciles(&error),
                    "an unreplayable request must reconcile: {:?}",
                    error.recovery()
                );
            }
        }
    }

    fn acknowledged(error: &AccountError) -> bool {
        error.chain().iter().any(|cause| {
            matches!(
                cause,
                bifrost_types::Cause::Attempt(attempt)
                    if attempt.transmission_state == TransmissionState::Acknowledged
            )
        })
    }

    /// A redirect the walk will not follow is the PROVIDER's contract fault,
    /// classified exactly as `bifrost-net` classifies its own redirect loop:
    /// `Protocol(ContractViolation)` with an acknowledged attempt.
    ///
    /// Against the code before the reclassification every case fails the kind
    /// assertion: the loop and the unresolvable `Location` were
    /// `local_error` (`Request(Malformed)` -> `ClientBug`, no attempt), and a
    /// `Location` that would not decode was not an error at all - the 3xx was
    /// handed back as a response and classified by the status ladder as a
    /// server refusal of status 302.
    #[tokio::test]
    async fn a_redirect_the_walk_will_not_follow_is_the_providers_contract_fault() {
        let max_hops = usize::from(bifrost_net::DEFAULT_MAX_HOPS);
        let looping = (0..=max_hops)
            .map(|_| dav_redirect(StatusCode::TEMPORARY_REDIRECT, "/next"))
            .collect::<Vec<_>>();
        let mut undecodable = HeaderMap::new();
        undecodable.insert(
            reqwest::header::LOCATION,
            HeaderValue::from_bytes(b"/caf\xe9").expect("obs-text is a legal header value"),
        );
        for (steps, requests, label) in [
            (looping, max_hops + 1, "a chain past the hop cap"),
            (
                vec![dav_redirect(StatusCode::FOUND, "https://")],
                1,
                "a Location with no host will not resolve",
            ),
            (
                vec![Canned::Response {
                    status: StatusCode::FOUND,
                    headers: undecodable,
                    body: Bytes::new(),
                }],
                1,
                "a Location that is not valid UTF-8",
            ),
        ] {
            let script = dav_script(steps);
            let dispatch = scripted_dispatch(scripted_dav_net(&script));

            let error = dispatch
                .propfind_raw(
                    &format!("{BASE}/start"),
                    crate::Depth::Zero,
                    "<propfind/>",
                    AccountOperation::Discover,
                )
                .await
                .expect_err(label);

            assert_eq!(transcripts(&script).len(), requests, "{label}");
            assert!(
                matches!(
                    error.kind(),
                    AccountErrorKind::Protocol(ProtocolErrorKind::ContractViolation)
                ),
                "{label}: {:?}",
                error.kind()
            );
            assert!(acknowledged(&error), "{label}: the server answered a hop");
            assert_eq!(
                error.recovery(),
                &RecoveryClass::ProviderContractViolation,
                "{label}"
            );
        }
    }

    /// A redirect to an origin the credential gate never admitted is refused
    /// locally - the next hop never goes out - but the refusal carries the
    /// ACKNOWLEDGED attempt the answered first hop earned.
    ///
    /// Against the code before the stamp the evidence assertion fails: the
    /// refusal was a bare `local_error` with no attempt cause, which read as
    /// `Unsent` though the server had answered. The kind stays
    /// `Request(Malformed)`, because the well-known fallback predicate reads a
    /// refused redirect by it; the first-hop gate in `auth_headers`, where
    /// nothing has been sent, stays unstamped.
    #[tokio::test]
    async fn a_refused_redirect_says_the_first_hop_was_answered() {
        let script = dav_script([dav_redirect(StatusCode::FOUND, "https://evil.test/dav/")]);
        let dispatch = scripted_dispatch(scripted_dav_net(&script));

        let error = dispatch
            .propfind_raw(
                &format!("{BASE}/start"),
                crate::Depth::Zero,
                "<propfind/>",
                AccountOperation::Discover,
            )
            .await
            .expect_err("a redirect to an unadmitted origin is refused");

        assert_eq!(
            transcripts(&script).len(),
            1,
            "the refused hop must not go out"
        );
        assert_eq!(
            error.kind(),
            &AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
        );
        assert!(
            acknowledged(&error),
            "the server answered the first hop: {error:?}"
        );
        assert!(crate::should_fallback_discovery(
            &error,
            DavProtocol::CalDav
        ));

        let first_hop = dispatch
            .auth_headers("https://evil.test/dav/", AccountOperation::Discover)
            .await
            .expect_err("the gate refuses an unadmitted first hop");
        assert!(
            !acknowledged(&first_hop),
            "nothing was sent before a first-hop refusal: {first_hop:?}"
        );
    }

    struct RawProvider {
        refreshes: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl TokenSource for RawProvider {
        fn current(&self) -> bifrost_types::AccountFuture<Result<AccessToken, NetError>> {
            Box::pin(async { Ok(AccessToken::new("uncoordinated", None)) })
        }

        fn refresh(&self) -> bifrost_types::AccountFuture<Result<AccessToken, NetError>> {
            let generation = self.refreshes.fetch_add(1, Ordering::Relaxed);
            Box::pin(async move { Ok(AccessToken::new(format!("generation-{generation}"), None)) })
        }
    }

    #[tokio::test]
    async fn raw_bearer_provider_is_coordinated_across_dispatch_clones() {
        for protocol in [DavProtocol::CalDav, DavProtocol::CardDav] {
            let refreshes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let dispatch = DavDispatch::with_account_net(
                scripted_dav_net(&dav_script_empty()),
                BASE,
                DavCredentials::OAuth2 {
                    identity: (),
                    token_source: Arc::new(RawProvider {
                        refreshes: Arc::clone(&refreshes),
                    }),
                },
                protocol,
            );
            let clone = dispatch.clone();
            let (first, second) = tokio::join!(
                dispatch.auth_headers(BASE, AccountOperation::Discover),
                clone.auth_headers(BASE, AccountOperation::Discover),
            );
            assert_eq!(first.unwrap()[AUTHORIZATION], "Bearer generation-0");
            assert_eq!(second.unwrap()[AUTHORIZATION], "Bearer generation-0");
            assert_eq!(refreshes.load(Ordering::Relaxed), 1);
            let DispatchCredentials::Bearer { token_source } = &dispatch.credentials else {
                panic!("bearer credentials expected");
            };
            let used = token_source.current().await.unwrap();
            let (first, second) = tokio::join!(
                token_source.refresh_if_unchanged(used.clone()),
                token_source.refresh_if_unchanged(used),
            );
            assert_eq!(first.unwrap().as_str(), "generation-1");
            assert_eq!(second.unwrap().as_str(), "generation-1");
            assert_eq!(refreshes.load(Ordering::Relaxed), 2);
        }
    }

    struct RotatingTokenSource {
        refreshes: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl TokenSource for RotatingTokenSource {
        // This double models a live coordinating cache: its per-read behavior
        // drives the dispatcher's replay, error or deadline contract directly.
        fn is_coordinating(&self) -> bool {
            true
        }

        fn current(&self) -> bifrost_types::AccountFuture<Result<AccessToken, NetError>> {
            // Deliberately remains stale: the dispatcher must use the refresh
            // return value, not assume a simple source stores it in current().
            Box::pin(async { Ok(AccessToken::new("old", None)) })
        }

        fn refresh(&self) -> bifrost_types::AccountFuture<Result<AccessToken, NetError>> {
            self.refreshes.fetch_add(1, Ordering::Relaxed);
            Box::pin(async { Ok(AccessToken::new("fresh", None)) })
        }

        fn refresh_if_unchanged(
            &self,
            used: AccessToken,
        ) -> bifrost_types::AccountFuture<Result<AccessToken, NetError>> {
            assert_eq!(
                used.as_str(),
                "old",
                "refresh uses the token sent on the wire"
            );
            self.refresh()
        }
    }

    fn answer(status: StatusCode) -> Canned {
        Canned::Response {
            status,
            headers: HeaderMap::new(),
            body: Bytes::new(),
        }
    }

    #[tokio::test]
    async fn bearer_401_refreshes_once_and_replays_the_exact_body() {
        for terminal in [StatusCode::CREATED, StatusCode::UNAUTHORIZED] {
            let script = dav_script([answer(StatusCode::UNAUTHORIZED), answer(terminal)]);
            let refreshes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let dispatch = DavDispatch::with_account_net(
                scripted_dav_net(&script),
                BASE,
                DavCredentials::OAuth2 {
                    identity: (),
                    token_source: Arc::new(RotatingTokenSource {
                        refreshes: Arc::clone(&refreshes),
                    }),
                },
                DavProtocol::CalDav,
            );
            let result = dispatch
                .send_status_request(
                    DavRequest::new(Method::PUT, format!("{BASE}/one.ics"))
                        .replay(bifrost_net::ReplayPolicy::Never)
                        .body("calendar bytes"),
                    AccountOperation::EventCreate,
                )
                .await;
            if terminal.is_success() {
                result.expect("refresh recovers the request");
            } else {
                assert_eq!(
                    result.expect_err("second 401 is terminal").recovery(),
                    &RecoveryClass::AuthLost
                );
            }
            assert_eq!(refreshes.load(Ordering::Relaxed), 1);
            let sent = transcripts(&script);
            assert_eq!(sent.len(), 2);
            assert_eq!(sent[0].headers[AUTHORIZATION], "Bearer old");
            assert_eq!(sent[1].headers[AUTHORIZATION], "Bearer fresh");
            assert_eq!(sent[0].body, "calendar bytes");
            assert_eq!(sent[1].body, sent[0].body);
        }
    }

    #[tokio::test]
    async fn a_move_through_two_redirects_to_one_destination_completes() {
        let script = dav_script([
            dav_redirect(StatusCode::TEMPORARY_REDIRECT, "/a/b/c/first.vcf"),
            dav_redirect(StatusCode::TEMPORARY_REDIRECT, "/a/b/c/second.vcf"),
            answer(StatusCode::CREATED),
        ]);
        let dispatch = scripted_dispatch(scripted_dav_net(&script));
        let moved = dispatch
            .move_resource(
                &format!("{BASE}/a/b/c/card.vcf"),
                &format!("{BASE}/a/d/card.vcf"),
                None,
                AccountOperation::ContactUpdate,
            )
            .await
            .expect("moved")
            .expect("MOVE is supported");
        let sent = transcripts(&script);
        assert_eq!(sent.len(), 3);
        for hop in sent {
            assert_eq!(moved, hop.headers[DESTINATION]);
        }
    }

    #[tokio::test]
    async fn an_uncertain_move_names_each_candidate_destination() {
        for (protocol, operation) in [
            (DavProtocol::CalDav, AccountOperation::EventUpdate),
            (DavProtocol::CardDav, AccountOperation::ContactUpdate),
        ] {
            for (outcome, final_is_candidate) in [
                (answer(StatusCode::CREATED), true),
                (completed_mutation_multistatus(), true),
                (dav_dropped_after_send(), true),
                (answer(StatusCode::MULTI_STATUS), true),
                (answer(StatusCode::PRECONDITION_FAILED), false),
                (answer(StatusCode::METHOD_NOT_ALLOWED), false),
                (
                    replay_dav_response(
                        StatusCode::MULTI_STATUS,
                        r#"<multistatus xmlns="DAV:"><response><href>/card.vcf</href><status>HTTP/1.1 412 Precondition Failed</status></response></multistatus>"#,
                    ),
                    false,
                ),
            ] {
                let script = dav_script([
                    dav_redirect(StatusCode::TEMPORARY_REDIRECT, "/x/card.vcf"),
                    dav_redirect(StatusCode::TEMPORARY_REDIRECT, "/p/q/r/card.vcf"),
                    outcome,
                ]);
                let dispatch = protocol_dispatch(scripted_dav_net(&script), protocol);
                let destination = format!("{BASE}/a/d/card.vcf");
                let error = dispatch
                    .move_resource(
                        &format!("{BASE}/a/b/c/card.vcf"),
                        &destination,
                        None,
                        operation,
                    )
                    .await
                    .expect_err("the outcome is unknown");
                assert!(reconciles(&error));
                let sent = transcripts(&script);
                assert_eq!(sent.len(), 3);
                let sent_destinations: Vec<_> = sent
                    .iter()
                    .map(|hop| hop.headers[DESTINATION].to_str().unwrap())
                    .collect();
                let record = error.partial_commit().expect("multiple MOVE targets");
                assert_eq!(record.primary().effect, Some(StepEffect::Moved));
                let targets = &record.primary().targets.refs;
                let ids: Vec<_> = targets
                    .iter()
                    .map(|target| {
                        assert_eq!(target.role, TargetRole::Destination);
                        match (protocol, &target.scope) {
                            (DavProtocol::CalDav, ErrorScope::Event { id }) => id.0.as_str(),
                            (DavProtocol::CardDav, ErrorScope::Contact { id }) => id.0.as_str(),
                            _ => panic!("expected a typed MOVE destination: {:?}", target.scope),
                        }
                    })
                    .collect();
                if final_is_candidate {
                    assert_eq!(
                        ids,
                        [
                            sent_destinations[2],
                            sent_destinations[0],
                            sent_destinations[1]
                        ]
                    );
                } else {
                    assert_eq!(ids, sent_destinations[..2]);
                }
                assert_eq!(
                    error.scope().and_then(ErrorScope::object_id),
                    ids.first().copied()
                );
            }
        }
    }

    #[tokio::test]
    async fn an_uncertain_create_put_names_its_effective_destination() {
        for (protocol, operation) in [
            (DavProtocol::CalDav, AccountOperation::EventUpdate),
            (DavProtocol::CardDav, AccountOperation::ContactUpdate),
        ] {
            for outcome in [
                answer(StatusCode::CREATED),
                completed_mutation_multistatus(),
                dav_dropped_after_send(),
                answer(StatusCode::MULTI_STATUS),
            ] {
                let script = dav_script([
                    answer(StatusCode::METHOD_NOT_ALLOWED),
                    dav_redirect(StatusCode::TEMPORARY_REDIRECT, "/effective-copy"),
                    outcome,
                ]);
                let dispatch = protocol_dispatch(scripted_dav_net(&script), protocol);
                let destination = format!("{BASE}/copy");
                assert!(
                    dispatch
                        .move_resource(&format!("{BASE}/original"), &destination, None, operation)
                        .await
                        .unwrap()
                        .is_none()
                );
                let error = dispatch
                    .send_put_request(
                        DavRequest::new(Method::PUT, &destination)
                            .replay(bifrost_net::ReplayPolicy::Never)
                            .header("If-None-Match", "*")
                            .body("copy"),
                        operation,
                        None,
                    )
                    .await
                    .expect_err("the copy is unconfirmed");
                assert!(reconciles(&error));
                assert_eq!(
                    error.scope().and_then(ErrorScope::object_id),
                    Some(format!("{BASE}/effective-copy").as_str())
                );
                let sent = transcripts(&script);
                assert_eq!(sent.len(), 3);
                assert_eq!(sent[2].method, Method::PUT);
                let record = error
                    .partial_commit()
                    .expect("both copy locations are possible");
                assert_eq!(record.primary().effect, Some(StepEffect::Copied));
                let targets: Vec<_> = record
                    .primary()
                    .targets
                    .refs
                    .iter()
                    .map(|target| target.scope.object_id().unwrap())
                    .collect();
                assert_eq!(targets, [format!("{BASE}/effective-copy"), destination]);
            }
        }
    }

    #[tokio::test]
    async fn redirected_conditional_put_tracks_distinct_subjects() {
        for (protocol, operation, validator) in [
            (DavProtocol::CalDav, AccountOperation::EventUpdate, "\"v1\""),
            (DavProtocol::CardDav, AccountOperation::ContactUpdate, "*"),
        ] {
            let original = format!("{BASE}/one");
            let effective = format!("{BASE}/other");
            for (target, final_status) in [
                ("/%6Fne", StatusCode::NO_CONTENT),
                ("/other", StatusCode::NO_CONTENT),
                ("/other", StatusCode::METHOD_NOT_ALLOWED),
            ] {
                let script = dav_script([
                    dav_redirect(StatusCode::TEMPORARY_REDIRECT, target),
                    answer(final_status),
                ]);
                let dispatch = protocol_dispatch(scripted_dav_net(&script), protocol);
                let outcome = dispatch
                    .send_put_request(
                        DavRequest::new(Method::PUT, &original).header("If-Match", validator),
                        operation,
                        None,
                    )
                    .await;
                if target == "/%6Fne" {
                    assert!(outcome.is_ok(), "an equivalent URL identifies one subject");
                    continue;
                }
                let error = outcome.expect_err("the earlier edit needs read-back");
                assert!(reconciles(&error));
                let scope = error.scope().and_then(ErrorScope::object_id);
                if final_status == StatusCode::METHOD_NOT_ALLOWED {
                    assert_eq!(scope, Some(original.as_str()));
                    assert!(error.partial_commit().is_none());
                    continue;
                }
                assert_eq!(scope, Some(effective.as_str()));
                let primary = error.partial_commit().expect("two edit subjects").primary();
                assert_eq!(primary.effect, Some(StepEffect::Updated));
                let targets: Vec<_> = primary
                    .targets
                    .refs
                    .iter()
                    .map(|target| {
                        assert_eq!(target.role, TargetRole::Subject);
                        target.scope.object_id().unwrap()
                    })
                    .collect();
                assert_eq!(targets, [effective.as_str(), original.as_str()]);
            }
        }
    }

    #[tokio::test]
    async fn redirected_delete_reconciles_earlier_removal_candidates() {
        for (protocol, operation) in [
            (DavProtocol::CalDav, AccountOperation::EventDelete),
            (DavProtocol::CardDav, AccountOperation::ContactDelete),
        ] {
            let original = format!("{BASE}/one");
            let effective = format!("{BASE}/other");
            for (target, final_status) in [
                ("/%6Fne", StatusCode::NO_CONTENT),
                ("/other", StatusCode::NO_CONTENT),
                ("/other", StatusCode::ACCEPTED),
                ("/other", StatusCode::NOT_FOUND),
                ("/other", StatusCode::METHOD_NOT_ALLOWED),
            ] {
                let script = dav_script([
                    dav_redirect(StatusCode::TEMPORARY_REDIRECT, target),
                    answer(final_status),
                ]);
                let dispatch = protocol_dispatch(scripted_dav_net(&script), protocol);
                let result = dispatch.delete_resource(&original, operation).await;
                assert_eq!(transcripts(&script).len(), 2);
                if target == "/%6Fne" {
                    result.expect("equivalent URLs identify one DELETE target");
                    continue;
                }
                let error = result.expect_err("the earlier DELETE needs read-back");
                assert!(reconciles(&error));
                let scope = error.scope().and_then(ErrorScope::object_id);
                if !final_status.is_success() {
                    assert_eq!(scope, Some(original.as_str()));
                    continue;
                }
                assert_eq!(scope, Some(effective.as_str()));
                let primary = error
                    .partial_commit()
                    .expect("two DELETE targets")
                    .primary();
                assert_eq!(primary.effect, Some(StepEffect::Deleted));
                let targets: Vec<_> = primary
                    .targets
                    .refs
                    .iter()
                    .map(|target| {
                        assert_eq!(target.role, TargetRole::Subject);
                        target.scope.object_id().unwrap()
                    })
                    .collect();
                assert_eq!(targets, [effective.as_str(), original.as_str()]);
            }
        }
    }

    fn completed_mutation_multistatus() -> Canned {
        replay_dav_response(
            StatusCode::MULTI_STATUS,
            r#"<multistatus xmlns="DAV:"><response><href>/card.vcf</href><status>HTTP/1.1 201 Created</status></response></multistatus>"#,
        )
    }

    #[tokio::test]
    async fn a_429_refusal_preserves_move_fallback_and_a_real_create_conflict() {
        let script = dav_script([
            answer(StatusCode::TOO_MANY_REQUESTS),
            answer(StatusCode::METHOD_NOT_ALLOWED),
        ]);
        let dispatch = scripted_dispatch(scripted_dav_net(&script));
        assert!(
            dispatch
                .move_resource(
                    &format!("{BASE}/a.ics"),
                    &format!("{BASE}/b.ics"),
                    None,
                    AccountOperation::EventUpdate
                )
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(transcripts(&script).len(), 2);
        let script = dav_script([
            answer(StatusCode::TOO_MANY_REQUESTS),
            answer(StatusCode::PRECONDITION_FAILED),
        ]);
        let dispatch = scripted_dispatch(scripted_dav_net(&script));
        let error = dispatch
            .send_status_request(
                DavRequest::new(Method::PUT, format!("{BASE}/new.ics"))
                    .replay(bifrost_net::ReplayPolicy::Never)
                    .header("If-None-Match", "*")
                    .body("calendar"),
                AccountOperation::EventCreate,
            )
            .await
            .unwrap_err();
        assert_eq!(error.kind(), &AccountErrorKind::ConcurrencyConflict);
        assert_eq!(transcripts(&script).len(), 2);
    }

    #[test]
    fn an_ambiguous_prior_attempt_cannot_be_hidden_by_a_terminal_status() {
        let dispatch = scripted_dispatch(scripted_dav_net(&dav_script_empty()));
        let request = DavRequest::new(Method::PUT, format!("{BASE}/new.ics"))
            .replay(bifrost_net::ReplayPolicy::Never);
        let error = dispatch
            .wire_outcome(
                &request,
                AccountOperation::EventCreate,
                Err(NetError::AttemptHistory {
                    source: Box::new(NetError::Status {
                        code: StatusCode::PRECONDITION_FAILED,
                        headers: HeaderMap::new(),
                        body: Bytes::new(),
                        retry_after: None,
                    }),
                    evidence: bifrost_net::RequestEvidence::new(
                        vec![NetError::Network {
                            message: "lost response".into(),
                            transmission_state: TransmissionState::InFlight,
                            source: None,
                        }],
                        bifrost_net::CommitEvidence::MayHaveCommitted,
                    ),
                }),
            )
            .expect_err("an ambiguous create must reconcile");
        assert!(reconciles(&error));
    }

    #[tokio::test]
    async fn an_acknowledged_unreplayable_redirect_is_kept_on_a_later_unsent_failure() {
        use bifrost_net::test_support::scripted_net;

        let script = dav_script([
            dav_redirect(StatusCode::TEMPORARY_REDIRECT, "/next"),
            Canned::Error(NetError::Timeout {
                transmission_state: TransmissionState::Unsent,
            }),
        ]);
        let mut spec = AccountSpec::new(None);
        spec.follow_redirects = FollowRedirects::Disabled;
        let mut retry = RetryPolicy::default();
        retry.max_attempts = 1;
        retry.initial_backoff = std::time::Duration::ZERO;
        retry.max_backoff = std::time::Duration::ZERO;
        spec.default_retry = retry;
        let account_net = scripted_net(&script, NetConfig::default())
            .attach_account(AccountId("dav-redirect-history".to_string()), spec);
        let dispatch = dispatch_at(account_net, BASE);
        let error = dispatch
            .send_raw_request(
                DavRequest::new(Method::PUT, format!("{BASE}/start"))
                    .replay(bifrost_net::ReplayPolicy::Never),
                AccountOperation::EventUpdate,
            )
            .await
            .expect_err("the second hop times out before admission");

        assert!(
            matches!(
                error.kind(),
                AccountErrorKind::Protocol(ProtocolErrorKind::PartialResponse)
            ),
            "the first hop may have committed: {error:?}"
        );
        assert!(
            reconciles(&error),
            "the redirect chain is ambiguous: {error:?}"
        );
        let states: Vec<_> = error
            .chain()
            .iter()
            .filter_map(|cause| match cause {
                Cause::Attempt(attempt) => Some(attempt.transmission_state),
                _ => None,
            })
            .collect();
        assert!(
            states.contains(&TransmissionState::Acknowledged),
            "{states:?}"
        );
        assert!(states.contains(&TransmissionState::InFlight), "{states:?}");
        assert!(states.contains(&TransmissionState::Unsent), "{states:?}");
        assert_eq!(script.requests().len(), 2);
    }

    struct RedirectFailingTokenSource {
        reads: std::sync::atomic::AtomicUsize,
        fail_refresh: bool,
    }

    impl TokenSource for RedirectFailingTokenSource {
        // This double models a live coordinating cache: its per-read behavior
        // drives the dispatcher's replay, error or deadline contract directly.
        fn is_coordinating(&self) -> bool {
            true
        }

        fn current(&self) -> bifrost_types::AccountFuture<Result<AccessToken, NetError>> {
            let read = self.reads.fetch_add(1, Ordering::Relaxed);
            let succeeds = read == 0 || self.fail_refresh;
            Box::pin(async move {
                if succeeds {
                    Ok(AccessToken::new("token", None))
                } else {
                    Err(redirect_refresh_failure())
                }
            })
        }

        fn refresh(&self) -> bifrost_types::AccountFuture<Result<AccessToken, NetError>> {
            Box::pin(async { Err(redirect_refresh_failure()) })
        }
    }

    fn redirect_refresh_failure() -> NetError {
        NetError::RefreshFailed {
            retry_after: None,
            source: Arc::new(NetError::Timeout {
                transmission_state: TransmissionState::Unsent,
            }),
        }
    }

    #[tokio::test]
    async fn credential_failure_after_an_unreplayable_redirect_requires_reconciliation() {
        for protocol in [DavProtocol::CalDav, DavProtocol::CardDav] {
            for fail_refresh in [false, true] {
                let mut responses = vec![dav_redirect(StatusCode::TEMPORARY_REDIRECT, "/next")];
                if fail_refresh {
                    responses.push(answer(StatusCode::UNAUTHORIZED));
                }
                let script = dav_script(responses);
                let dispatch = DavDispatch::with_account_net(
                    scripted_dav_net(&script),
                    BASE,
                    DavCredentials::OAuth2 {
                        identity: (),
                        token_source: Arc::new(RedirectFailingTokenSource {
                            reads: std::sync::atomic::AtomicUsize::new(0),
                            fail_refresh,
                        }),
                    },
                    protocol,
                );
                let error = dispatch
                    .send_raw_request(
                        DavRequest::new(Method::PUT, format!("{BASE}/start"))
                            .replay(bifrost_net::ReplayPolicy::Never),
                        AccountOperation::EventUpdate,
                    )
                    .await
                    .expect_err("credential failure must preserve the earlier possible commit");

                assert!(reconciles(&error), "{error:?}");
                assert!(acknowledged(&error), "{error:?}");
                assert!(
                    error
                        .chain()
                        .iter()
                        .any(|cause| matches!(cause, Cause::Auth(_)))
                );
                assert_eq!(script.requests().len(), if fail_refresh { 2 } else { 1 });
            }
        }
    }

    struct AdvancingTokenSource;

    impl TokenSource for AdvancingTokenSource {
        // This double models a live coordinating cache: its per-read behavior
        // drives the dispatcher's replay, error or deadline contract directly.
        fn is_coordinating(&self) -> bool {
            true
        }

        fn current(&self) -> bifrost_types::AccountFuture<Result<AccessToken, NetError>> {
            Box::pin(async {
                tokio::time::advance(std::time::Duration::from_secs(2)).await;
                Ok(AccessToken::new("token", None))
            })
        }

        fn refresh(&self) -> bifrost_types::AccountFuture<Result<AccessToken, NetError>> {
            self.current()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn redirect_hops_use_the_remaining_logical_request_deadline() {
        let script = dav_script([
            dav_redirect(StatusCode::TEMPORARY_REDIRECT, "/next"),
            answer(StatusCode::OK),
        ]);
        let dispatch = DavDispatch::with_account_net(
            scripted_dav_net(&script),
            BASE,
            DavCredentials::OAuth2 {
                identity: (),
                token_source: Arc::new(AdvancingTokenSource),
            },
            DavProtocol::CalDav,
        );
        // Model twenty seconds already spent reading credentials or prior hops.
        let remaining = std::time::Duration::from_secs(10);
        dispatch
            .dispatch_once(
                &DavRequest::new(Method::GET, format!("{BASE}/start")),
                AccountOperation::EventGet,
                remaining,
            )
            .await
            .expect("both hops complete inside the remaining budget");
        let requests = script.requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].timeout, Some(std::time::Duration::from_secs(8)));
        assert_eq!(requests[1].timeout, Some(std::time::Duration::from_secs(6)));
    }

    #[test]
    fn exhausted_retry_history_does_not_become_terminal_advice_for_a_final_response_without_one() {
        let dispatch = scripted_dispatch(scripted_dav_net(&dav_script_empty()));
        let request = DavRequest::new(Method::GET, BASE);
        let error = dispatch
            .wire_outcome(
                &request,
                AccountOperation::EventGet,
                Err(NetError::RetryBudgetExhausted {
                    final_response: Some(bifrost_net::FinalResponse {
                        status: StatusCode::SERVICE_UNAVAILABLE,
                        headers: HeaderMap::new(),
                        body: Bytes::new(),
                        retry_after: None,
                    }),
                    retry_after_history: vec![bifrost_types::RetryHint::After(
                        std::time::Duration::from_secs(300),
                    )],
                    stop_reason: bifrost_net::RetryStopReason::AttemptBudget,
                }),
            )
            .expect_err("exhaustion surfaces the final response");
        // Terminal retry advice comes only from the final response; an earlier
        // hint stays history, so a stale 300s wait cannot be imposed on a
        // response that carried none.
        assert!(error.chain().iter().any(|cause| matches!(
            cause,
            bifrost_types::Cause::Server(bifrost_types::ServerCause::Unavailable {
                retry_hint: None,
            })
        )));
        assert!(!error.chain().iter().any(|cause| matches!(
            cause,
            bifrost_types::Cause::Server(bifrost_types::ServerCause::Unavailable {
                retry_hint: Some(_),
            })
        )));
    }

    struct PendingTokenSource;

    impl TokenSource for PendingTokenSource {
        fn current(&self) -> bifrost_types::AccountFuture<Result<AccessToken, NetError>> {
            Box::pin(std::future::pending())
        }
        fn refresh(&self) -> bifrost_types::AccountFuture<Result<AccessToken, NetError>> {
            self.current()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn credential_wait_is_inside_the_logical_deadline() {
        let script = dav_script_empty();
        let dispatch = DavDispatch::with_account_net(
            scripted_dav_net(&script),
            BASE,
            DavCredentials::OAuth2 {
                identity: (),
                token_source: Arc::new(PendingTokenSource),
            },
            DavProtocol::CalDav,
        );
        let start = Instant::now();
        let error = dispatch
            .send_raw_request(
                DavRequest::new(Method::GET, BASE),
                AccountOperation::EventGet,
            )
            .await
            .expect_err("stalled credential read times out without wire traffic");
        assert_eq!(start.elapsed(), DAV_CLIENT_TIMEOUT);
        assert!(script.requests().is_empty());
        assert!(!acknowledged(&error));
        assert!(!reconciles(&error));
    }

    #[tokio::test(start_paused = true)]
    async fn timeout_waiting_for_net_admission_is_unsent() {
        use bifrost_net::test_support::scripted_net;

        let script = dav_script([Canned::Pending]);
        let mut spec = AccountSpec::new(None);
        spec.execution_timeout = Some(DAV_CLIENT_TIMEOUT);
        spec.response_headers_timeout = bifrost_net::ResponseHeadersTimeout::Unbounded;
        spec.follow_redirects = FollowRedirects::Disabled;
        spec.concurrency_limit = Some(bifrost_net::ConcurrencyLimit::new(1));
        let account_net = scripted_net(&script, NetConfig::default())
            .attach_account(AccountId("dav-admission-timeout".to_string()), spec);
        let holding_net = account_net.clone();
        let holding_request = tokio::spawn(async move {
            holding_net
                .get(BASE)
                .without_bearer_auth()
                .without_execution_budget()
                .timeout(std::time::Duration::from_secs(60))
                .send()
                .await
        });
        for _ in 0..100 {
            if script.requests().len() == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(script.requests().len(), 1, "the permit holder is in flight");

        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let mut dispatch = dispatch_at(account_net, BASE);
        dispatch.set_request_guard(Arc::new(DispatchReachedGuard(std::sync::Mutex::new(Some(
            entered_tx,
        )))));
        let waiting_request = tokio::spawn(async move {
            dispatch
                .send_raw_request(
                    DavRequest::new(Method::PUT, format!("{BASE}/waiting"))
                        .replay(bifrost_net::ReplayPolicy::Never),
                    AccountOperation::EventUpdate,
                )
                .await
        });
        entered_rx
            .await
            .expect("DAV request reached its guard before admission");
        assert_eq!(
            script.requests().len(),
            1,
            "the DAV request is still waiting for concurrency admission"
        );

        tokio::time::advance(DAV_CLIENT_TIMEOUT + std::time::Duration::from_millis(1)).await;
        let waiting_error = waiting_request
            .await
            .expect("waiting task completes")
            .expect_err("admission wait times out");
        assert!(
            matches!(waiting_error.recovery(), RecoveryClass::Retry(_)),
            "the PUT that never passed admission is safe to retry: {waiting_error:?}"
        );
        assert!(
            waiting_error.chain().iter().any(|cause| matches!(
                cause,
                Cause::Attempt(attempt)
                    if attempt.transmission_state == TransmissionState::Unsent
            )),
            "the expired admission wait is unsent: {waiting_error:?}"
        );
        assert_eq!(
            script.requests().len(),
            1,
            "the waiting PUT never dispatched"
        );
        holding_request.abort();
        let _ = holding_request.await;
    }

    #[tokio::test(start_paused = true)]
    async fn public_wrappers_bound_pending_credentials_before_dispatch() {
        for protocol in [DavProtocol::CalDav, DavProtocol::CardDav] {
            for wrapper in 0..5 {
                let script = dav_script_empty();
                let dispatch = DavDispatch::with_account_net(
                    scripted_dav_net(&script),
                    BASE,
                    DavCredentials::OAuth2 {
                        identity: (),
                        token_source: Arc::new(PendingTokenSource),
                    },
                    protocol,
                );
                let start = Instant::now();
                let operation = AccountOperation::Discover;
                let result = match wrapper {
                    0 => dispatch
                        .propfind_raw(BASE, crate::Depth::Zero, "", operation)
                        .await
                        .map(|_| ()),
                    1 => dispatch
                        .report_raw_response(BASE, crate::Depth::One, "", operation)
                        .await
                        .map(|_| ()),
                    2 => dispatch.delete_resource(BASE, operation).await,
                    3 => dispatch
                        .move_resource(BASE, &format!("{BASE}/target"), None, operation)
                        .await
                        .map(|_| ()),
                    _ => dispatch.auth_headers(BASE, operation).await.map(|_| ()),
                };
                let error = result.expect_err("pending credentials must time out");
                assert_eq!(start.elapsed(), DAV_CLIENT_TIMEOUT);
                assert!(script.requests().is_empty());
                assert!(!acknowledged(&error));
                assert!(!reconciles(&error));
                assert!(matches!(error.kind(), AccountErrorKind::Transport(_)));
            }
        }
    }

    /// A token source that always fails, with the error the case under test
    /// needs.
    struct FailingTokenSource(fn() -> NetError);

    impl TokenSource for FailingTokenSource {
        // This double models a live coordinating cache: its per-read behavior
        // drives the dispatcher's replay, error or deadline contract directly.
        fn is_coordinating(&self) -> bool {
            true
        }

        fn current(&self) -> bifrost_types::AccountFuture<Result<AccessToken, NetError>> {
            let make = self.0;
            Box::pin(async move { Err(make()) })
        }

        fn refresh(&self) -> bifrost_types::AccountFuture<Result<AccessToken, NetError>> {
            self.current()
        }
    }

    fn bearer_dispatch(make: fn() -> NetError) -> DavDispatch {
        DavDispatch::with_account_net(
            scripted_dav_net(&dav_script_empty()),
            BASE,
            DavCredentials::OAuth2 {
                identity: (),
                token_source: Arc::new(FailingTokenSource(make)),
            },
            DavProtocol::CalDav,
        )
    }

    #[test]
    fn token_source_diagnostics_do_not_quote_foreign_error_text() {
        for make in [
            (|| NetError::Network {
                message: "Bearer secret-token password=secret-password".into(),
                transmission_state: bifrost_types::TransmissionState::Unsent,
                source: None,
            }) as fn() -> NetError,
            || NetError::RefreshFailed {
                retry_after: None,
                source: Arc::new(NetError::Network {
                    message: "Bearer secret-token password=secret-password".into(),
                    transmission_state: bifrost_types::TransmissionState::Unsent,
                    source: None,
                }),
            },
        ] {
            let dispatch = bearer_dispatch(make);
            let error = dispatch.token_read_error(make(), AccountOperation::SyncChanges);
            let export = format!("{:?}", error.support_internal());
            assert!(!export.contains("secret-token"), "{export}");
            assert!(!export.contains("secret-password"), "{export}");
        }
    }

    /// A credential the token source cannot mint is classified by WHY.
    ///
    /// `transport_error` now stamps `Unsent`, which derives
    /// `Retry(SameRequest)`. That is right for a transient read failure and
    /// wrong for a permanently revoked token: folding every `TokenSource`
    /// failure into it turns a dead credential into a retry storm that never
    /// raises a reauthorization signal. So the two auth-bearing net errors go
    /// through `net_account_error`, which passes DAV's explicit account
    /// throttle scope to `bifrost_net::into_account_error_with_throttle_scope`,
    /// and only the remainder keeps the `Unsent` transport classification.
    ///
    /// Nothing is scripted, so a case that reaches the wire panics on an
    /// exhausted script rather than passing.
    #[tokio::test]
    async fn a_token_source_failure_is_classified_by_why_it_failed() {
        let revoked = bearer_dispatch(|| NetError::AuthLost {
            transmission_state: None,
            final_response: None,
            claims: None,
        })
        .auth_headers(&format!("{BASE}/cal/"), AccountOperation::EventUpdate)
        .await
        .expect_err("a revoked token cannot mint a credential");
        assert!(
            matches!(
                revoked.kind(),
                AccountErrorKind::Authentication(AuthErrorKind::ReauthorizationRequired)
            ),
            "a revoked bearer token must ask for reauthorization: {:?}",
            revoked.kind()
        );
        assert!(
            !matches!(revoked.recovery(), RecoveryClass::Retry(_)),
            "a revoked bearer token must not retry: {:?}",
            revoked.recovery()
        );

        let refresh = bearer_dispatch(|| NetError::RefreshFailed {
            retry_after: None,
            source: Arc::new(NetError::Timeout {
                transmission_state: TransmissionState::Unsent,
            }),
        })
        .auth_headers(&format!("{BASE}/cal/"), AccountOperation::EventUpdate)
        .await
        .expect_err("a failed refresh cannot mint a credential");
        assert!(
            matches!(
                refresh.kind(),
                AccountErrorKind::Authentication(AuthErrorKind::RefreshTransient)
            ),
            "a failed refresh is transient auth, not transport: {:?}",
            refresh.kind()
        );

        // A token source whose own issuer request met a proxy CONNECT 407:
        // folded into the generic transport error it would retry and re-send
        // the rejected proxy password.
        let proxy = bearer_dispatch(|| NetError::ProxyAuthentication)
            .auth_headers(&format!("{BASE}/cal/"), AccountOperation::EventUpdate)
            .await
            .expect_err("a proxy-refused token read cannot mint a credential");
        assert_eq!(
            proxy.kind(),
            &AccountErrorKind::Transport(bifrost_types::TransportErrorKind::ProxyAuthentication)
        );
        assert_eq!(proxy.recovery(), &RecoveryClass::ProxyCredentialsRejected);

        let other = bearer_dispatch(|| NetError::Cancelled)
            .auth_headers(&format!("{BASE}/cal/"), AccountOperation::EventUpdate)
            .await
            .expect_err("a cancelled token read cannot mint a credential");
        assert!(
            matches!(other.kind(), AccountErrorKind::Transport(_)),
            "every other token failure stays a transport error: {:?}",
            other.kind()
        );
        assert!(
            matches!(other.recovery(), RecoveryClass::Retry(_)),
            "nothing was sent, so the same request may be retried: {:?}",
            other.recovery()
        );
    }
}
