//! Shared HTTP status classification and provider-declared refinements.

use bifrost_types::{
    AbsenceEvidence, AccessCause, AuthCause, CursorScope, DiagnosticText, ErrorScope, PrimaryCause,
    RequestCause, ResourceKind, RetryHint, ServerCause, StateCause, ThrottleBudget, ThrottleScope,
};

/// A provider exception to the common HTTP table. Typed response-body signals
/// remain in the provider boundary and take precedence over status fallback.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub enum StatusOverride {
    ConcurrencyConflict,
    CursorInvalid,
}

/// Provider facts needed by status fallback, including responses without a
/// provider envelope. Resource hints take precedence over the diagnostic scope.
#[derive(Clone, Debug, Default)]
pub struct StatusPolicy {
    pub resource: Option<ResourceKind>,
    pub overrides: &'static [(u16, StatusOverride)],
    /// The cursor a status-level cursor refusal restarts: set only by a
    /// request that presented (or started) that cursor's server position.
    ///
    /// Remote cursor loss is evidence about the request, never about the
    /// error's diagnostic scope. A profile probe, label fetch or full scan
    /// filed under a cursor scope for support has no server position to
    /// lose, and an enterprise user expects its 404 or 410 to leave sync
    /// progress alone rather than resync the mailbox. Without a target the
    /// `CursorInvalid` override is inert and 410 keeps its server-error
    /// classification.
    pub cursor_recovery_target: Option<CursorScope>,
    /// Whether a 403 carrying a Bearer `insufficient_claims` challenge is the
    /// resource asking for a token with more claims
    /// (`Authentication(ReauthorizationRequired)`) rather than a permission
    /// refusal. Opt-in per provider: the header promotes a 403 to an
    /// account-wide sign-in, so only a provider that documents the challenge
    /// on 403 (Microsoft Graph) sets it. A 401's challenge is read for every
    /// provider, since a 401 is already a reauthorization.
    pub claims_challenge_on_403: bool,
}

/// Attach a response's claims challenge to its status classification: a 401
/// (already a reauthorization) gains the challenge, and a 403 becomes a
/// reauthorization carrying it when the provider opted in.
#[must_use]
pub fn apply_claims_challenge(
    cause: PrimaryCause,
    code: u16,
    headers: &http::HeaderMap,
    policy: &StatusPolicy,
) -> PrimaryCause {
    if code != 401 && !(code == 403 && policy.claims_challenge_on_403) {
        return cause;
    }
    match crate::claims::claims_challenge(headers) {
        Some(challenge) => PrimaryCause::Auth(AuthCause::ReauthorizationRequired {
            challenge: Some(challenge),
        }),
        None => cause,
    }
}

/// Status and throttle policy carried through the complete transport funnel.
#[derive(Clone, Debug, Default)]
pub struct HttpErrorPolicy {
    pub status: StatusPolicy,
    pub throttle_scope: Option<ThrottleScope>,
    pub throttle_budget: Option<ThrottleBudget>,
}

impl From<Option<ThrottleScope>> for HttpErrorPolicy {
    fn from(throttle_scope: Option<ThrottleScope>) -> Self {
        Self {
            throttle_scope,
            ..Self::default()
        }
    }
}

impl HttpErrorPolicy {
    /// Stamp provider throttle identity once, only on the final classification.
    #[must_use]
    pub fn apply_throttle(&self, mut cause: PrimaryCause) -> PrimaryCause {
        if let Some(throttle) = cause.throttle_mut() {
            if let Some(scope) = self.throttle_scope {
                throttle.scope = Some(scope);
            }
            if let Some(budget) = &self.throttle_budget {
                throttle.add_budget(budget.clone());
            }
        }
        cause
    }
}

/// Classify HTTP evidence independently of its body format. An enterprise user
/// expects the same refusal to recover the same way when a proxy or provider
/// changes the response body. A failed precondition refreshes state; a locked
/// DAV resource is declared by that provider. Unknown server statuses preserve
/// net's status-line classification rather than guessing from response prose.
#[must_use]
pub fn classify_status(
    code: u16,
    scope: Option<&ErrorScope>,
    retry_hint: Option<RetryHint>,
    policy: &StatusPolicy,
) -> PrimaryCause {
    let resource = policy
        .resource
        .or_else(|| scope.and_then(ErrorScope::resource));
    let target = policy.cursor_recovery_target.as_ref();
    let override_class = policy.overrides.iter().find(|(status, _)| *status == code);
    match (override_class.map(|(_, class)| class), target) {
        (Some(StatusOverride::ConcurrencyConflict), _) => {
            PrimaryCause::State(StateCause::ConcurrencyConflict)
        }
        (Some(StatusOverride::CursorInvalid), Some(target)) => {
            PrimaryCause::State(StateCause::CursorInvalid {
                scope: target.clone(),
            })
        }
        _ => match code {
            400 | 422 => PrimaryCause::Request(RequestCause::Malformed {
                detail: DiagnosticText::support_only(format!("HTTP {code} malformed request")),
            }),
            401 => PrimaryCause::Auth(AuthCause::reauthorization_required()),
            403 => PrimaryCause::Access(AccessCause::PermissionDenied { resource }),
            404 if resource.is_some() => {
                let what = resource.expect("resource checked");
                PrimaryCause::Request(RequestCause::NotFound {
                    what,
                    id: scope.and_then(ErrorScope::object_id).map(str::to_owned),
                    // RFC 9110 lets a 404 conceal existence too; whether a
                    // provider's 404 is masked is that provider's call, so
                    // the generic table makes no claim.
                    evidence: AbsenceEvidence::Unqualified,
                })
            }
            409 | 412 => PrimaryCause::State(StateCause::ConcurrencyConflict),
            // An enterprise user with an oversized attachment needs a size
            // refusal so they can reduce it, rather than a client-bug report.
            413 => PrimaryCause::Request(RequestCause::PayloadTooLarge {
                detail: DiagnosticText::support_only("HTTP 413 payload too large"),
            }),
            410 => match target {
                Some(target) => PrimaryCause::State(StateCause::CursorInvalid {
                    scope: target.clone(),
                }),
                None => PrimaryCause::Server(ServerCause::Error {
                    status: Some(code),
                    retry_hint,
                }),
            },
            408 | 502 | 503 | 504 => PrimaryCause::Server(ServerCause::Unavailable { retry_hint }),
            429 => PrimaryCause::Server(ServerCause::RateLimited {
                throttle: Default::default(),
                retry_hint,
            }),
            507 => PrimaryCause::Server(ServerCause::QuotaExhausted {
                throttle: Default::default(),
                retry_hint,
            }),
            // The hint rides along: bifrost-net returns a long server wait
            // instead of sleeping it, so dropping it here would let the
            // engine retry before the server asked.
            _ => PrimaryCause::Server(ServerCause::Error {
                status: Some(code),
                retry_hint,
            }),
        },
    }
}
